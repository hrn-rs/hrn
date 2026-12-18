//! Durable WAL `SQLite` state store (`relay.db`) for routes, event idempotency, assisted-mode
//! draft outbox with atomic CAS, source cursors, and anti-loop reply accounting.

use hrn_edge_rt::lock_unpoisoned;
use hrn_kernel::{HrnError, Result};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::Mutex;

/// Level 1 persisted thread-to-tab route binding (`relay_routes`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadRoute {
    /// Owning source identifier.
    pub source_id: String,
    /// Thread or issue identifier.
    pub thread_id: String,
    /// Bound `hrn-mux` tab identifier (`tab_1`, ...).
    pub tab_id: String,
    /// Workspace identifier of the bound tab (if any).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    /// Optional skill identifier previously matched on this thread.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skill: Option<String>,
    /// Last update timestamp in Unix milliseconds.
    pub updated_at_ms: u64,
}

/// Level 2 persisted agent-message-to-tab binding (`relay_message_routes`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageRoute {
    /// Owning source identifier.
    pub source_id: String,
    /// Upstream message identifier posted by this relay.
    pub message_id: String,
    /// Owning thread identifier.
    pub thread_id: String,
    /// Tab that generated the message.
    pub tab_id: String,
    /// Workspace identifier of the tab (if any).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    /// Creation timestamp in Unix milliseconds.
    pub created_at_ms: u64,
}

/// Lifecycle state of an `assisted`-mode outbox draft in `relay_drafts`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DraftStatus {
    /// Waiting for human approval via CLI or `hrn-desk`.
    Pending,
    /// Atomically claimed for delivery (`UPDATE ... WHERE status = 'pending'`).
    Sending,
    /// Successfully published upstream.
    Sent,
    /// Explicitly rejected by an operator.
    Rejected,
    /// Delivery failed after approval (carries `error`).
    Failed,
}

impl DraftStatus {
    /// Canonical lowercase storage tag.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Sending => "sending",
            Self::Sent => "sent",
            Self::Rejected => "rejected",
            Self::Failed => "failed",
        }
    }

    fn parse(raw: &str) -> Self {
        match raw {
            "sending" => Self::Sending,
            "sent" => Self::Sent,
            "rejected" => Self::Rejected,
            "failed" => Self::Failed,
            _ => Self::Pending,
        }
    }
}

/// One persisted draft row in `relay_drafts`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelayDraft {
    /// Unique draft identifier (`drf_...`).
    pub id: String,
    /// Source identifier.
    pub source_id: String,
    /// Triggering upstream event identifier.
    pub event_id: String,
    /// Target thread/issue identifier.
    pub thread_id: String,
    /// Optional upstream message identifier this draft replies to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to_message_id: Option<String>,
    /// Target `hrn-mux` tab that generated the draft.
    pub target_tab: String,
    /// Workspace identifier of the target tab, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    /// Effective LLM provider/model that served the `side-query`.
    pub provider: String,
    /// Loaded `SKILL.md` name, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skill_used: Option<String>,
    /// Redacted digest of the context used for this draft.
    pub prompt_digest: String,
    /// Redacted draft answer body.
    pub answer: String,
    /// `true` if any DLP redaction fired when building this draft.
    pub redacted: bool,
    /// Current outbox status.
    pub status: DraftStatus,
    /// Upstream posted message ID once `status == Sent`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub posted_message_id: Option<String>,
    /// Optional operator rejection reason.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reject_reason: Option<String>,
    /// Creation timestamp in Unix milliseconds.
    pub created_at_ms: u64,
    /// Approval/rejection timestamp in Unix milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decided_at_ms: Option<u64>,
    /// Delivery error detail when `status == Failed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Per-thread reply counter and last reply timestamp for anti-loop checks.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ThreadReplyStats {
    /// Total replies sent to this thread so far.
    pub reply_count: u32,
    /// Timestamp in Unix ms of the most recent reply (`None` if never replied).
    pub last_reply_at_ms: Option<u64>,
}

/// High-level store counters surfaced by `hrn relay status`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelayStoreSummary {
    /// Total deduplicated events recorded in `relay_events`.
    pub total_events: u64,
    /// Total active thread routes in `relay_routes`.
    pub thread_routes: u64,
    /// Total message-reply routes in `relay_message_routes`.
    pub message_routes: u64,
    /// Pending drafts awaiting human approval.
    pub pending_drafts: u64,
    /// Drafts already sent.
    pub sent_drafts: u64,
    /// Drafts rejected by operators.
    pub rejected_drafts: u64,
    /// Persisted `(source_id, last_event_id)` SSE cursors.
    pub cursors: Vec<(String, String)>,
}

/// Status update fields written to `relay_events` via [`RelayStore::update_event_status`].
#[derive(Clone, Copy, Debug)]
pub struct EventStatusUpdate<'a> {
    /// New status tag (`ignored`, `rate_limited`, `unroutable`, `drafted`, `replied`, `failed`, ...).
    pub status: &'a str,
    /// Target tab identifier if routed.
    pub target_tab: Option<&'a str>,
    /// Draft identifier if drafted in `assisted` mode.
    pub draft_id: Option<&'a str>,
    /// Optional diagnostic/reason note.
    pub error: Option<&'a str>,
    /// Update timestamp in Unix milliseconds.
    pub now_ms: u64,
}

/// Thread-safe WAL `SQLite` persistence backing `hrn-chat-relay`.
pub struct RelayStore {
    conn: Mutex<Connection>,
}

impl RelayStore {
    /// Open or initialize a durable WAL `SQLite` database at `path`.
    pub fn open(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent).map_err(|e| {
                HrnError::Store(format!("create relay db dir `{}`: {e}", parent.display()))
            })?;
        }
        let conn = Connection::open(path)
            .map_err(|e| HrnError::Store(format!("open relay db `{}`: {e}", path.display())))?;
        Self::init(conn, true)
    }

    /// Open an isolated in-memory `SQLite` database (for tests).
    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()
            .map_err(|e| HrnError::Store(format!("open in-memory relay db: {e}")))?;
        Self::init(conn, false)
    }

    fn init(conn: Connection, wal: bool) -> Result<Self> {
        let pragma = if wal {
            "PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL; PRAGMA busy_timeout = 5000;"
        } else {
            "PRAGMA busy_timeout = 5000;"
        };
        conn.execute_batch(&format!(
            "{pragma}
             CREATE TABLE IF NOT EXISTS relay_routes (
                 source_id TEXT NOT NULL,
                 thread_id TEXT NOT NULL,
                 tab_id TEXT NOT NULL,
                 workspace_id TEXT,
                 skill TEXT,
                 updated_at_ms INTEGER NOT NULL,
                 PRIMARY KEY (source_id, thread_id)
             );
             CREATE TABLE IF NOT EXISTS relay_message_routes (
                 source_id TEXT NOT NULL,
                 message_id TEXT NOT NULL,
                 thread_id TEXT NOT NULL,
                 tab_id TEXT NOT NULL,
                 workspace_id TEXT,
                 created_at_ms INTEGER NOT NULL,
                 PRIMARY KEY (source_id, message_id)
             );
             CREATE TABLE IF NOT EXISTS relay_events (
                 source_id TEXT NOT NULL,
                 event_id TEXT NOT NULL,
                 thread_id TEXT NOT NULL,
                 status TEXT NOT NULL,
                 target_tab TEXT,
                 draft_id TEXT,
                 error TEXT,
                 received_at_ms INTEGER NOT NULL,
                 updated_at_ms INTEGER NOT NULL,
                 PRIMARY KEY (source_id, event_id)
             );
             CREATE TABLE IF NOT EXISTS relay_drafts (
                 id TEXT PRIMARY KEY,
                 source_id TEXT NOT NULL,
                 event_id TEXT NOT NULL,
                 thread_id TEXT NOT NULL,
                 reply_to_message_id TEXT,
                 target_tab TEXT NOT NULL,
                 workspace_id TEXT,
                 provider TEXT NOT NULL,
                 skill_used TEXT,
                 prompt_digest TEXT NOT NULL,
                 answer TEXT NOT NULL,
                 redacted INTEGER NOT NULL,
                 status TEXT NOT NULL,
                 posted_message_id TEXT,
                 reject_reason TEXT,
                 created_at_ms INTEGER NOT NULL,
                 decided_at_ms INTEGER,
                 error TEXT
             );
             CREATE INDEX IF NOT EXISTS idx_relay_drafts_status_created
                 ON relay_drafts (status, created_at_ms DESC);
             CREATE TABLE IF NOT EXISTS source_cursors (
                 source_id TEXT PRIMARY KEY,
                 last_event_id TEXT NOT NULL,
                 updated_at_ms INTEGER NOT NULL
             );
             CREATE TABLE IF NOT EXISTS thread_replies (
                 source_id TEXT NOT NULL,
                 thread_id TEXT NOT NULL,
                 reply_count INTEGER NOT NULL,
                 last_reply_at_ms INTEGER NOT NULL,
                 PRIMARY KEY (source_id, thread_id)
             );
             CREATE TABLE IF NOT EXISTS reply_log (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 source_id TEXT NOT NULL,
                 thread_id TEXT NOT NULL,
                 replied_at_ms INTEGER NOT NULL
             );
             CREATE INDEX IF NOT EXISTS idx_reply_log_source_time
                 ON reply_log (source_id, replied_at_ms);"
        ))
        .map_err(|e| HrnError::Store(format!("initialize relay schema: {e}")))?;
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    /// Atomically claim `(source_id, event_id)` in `relay_events`.
    /// Returns `Ok(true)` ONLY the very first time this event ID is seen; `Ok(false)` on any
    /// duplicate redelivery (e.g. after SSE reconnect or process restart).
    pub fn try_claim_event(
        &self,
        source_id: &str,
        event_id: &str,
        thread_id: &str,
        now_ms: u64,
    ) -> Result<bool> {
        let conn = lock_unpoisoned(&self.conn);
        let ts = u64_to_i64(now_ms);
        let inserted = conn
            .execute(
                "INSERT OR IGNORE INTO relay_events
                 (source_id, event_id, thread_id, status, received_at_ms, updated_at_ms)
                 VALUES (?1, ?2, ?3, 'processing', ?4, ?4)",
                params![source_id, event_id, thread_id, ts],
            )
            .map_err(|e| HrnError::Store(format!("claim relay event `{event_id}`: {e}")))?;
        Ok(inserted == 1)
    }

    /// Update the processing status of a claimed event in `relay_events`.
    pub fn update_event_status(
        &self,
        source_id: &str,
        event_id: &str,
        update: EventStatusUpdate<'_>,
    ) -> Result<()> {
        let conn = lock_unpoisoned(&self.conn);
        conn.execute(
            "UPDATE relay_events
             SET status = ?3, target_tab = ?4, draft_id = ?5, error = ?6, updated_at_ms = ?7
             WHERE source_id = ?1 AND event_id = ?2",
            params![
                source_id,
                event_id,
                update.status,
                update.target_tab,
                update.draft_id,
                update.error,
                u64_to_i64(update.now_ms),
            ],
        )
        .map_err(|e| HrnError::Store(format!("update relay event `{event_id}`: {e}")))?;
        Ok(())
    }

    /// Read the last persisted SSE cursor (`Last-Event-ID`) for `source_id`.
    pub fn get_cursor(&self, source_id: &str) -> Result<Option<String>> {
        let conn = lock_unpoisoned(&self.conn);
        conn.query_row(
            "SELECT last_event_id FROM source_cursors WHERE source_id = ?1",
            params![source_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(|e| HrnError::Store(format!("read cursor for `{source_id}`: {e}")))
    }

    /// Persist the latest `Last-Event-ID` cursor for `source_id`.
    pub fn set_cursor(&self, source_id: &str, last_event_id: &str, now_ms: u64) -> Result<()> {
        let conn = lock_unpoisoned(&self.conn);
        conn.execute(
            "INSERT INTO source_cursors (source_id, last_event_id, updated_at_ms)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(source_id) DO UPDATE SET
                 last_event_id = excluded.last_event_id,
                 updated_at_ms = excluded.updated_at_ms",
            params![source_id, last_event_id, u64_to_i64(now_ms)],
        )
        .map_err(|e| HrnError::Store(format!("save cursor for `{source_id}`: {e}")))?;
        Ok(())
    }

    /// Look up Level 1 thread binding (`relay_routes`).
    pub fn get_thread_route(
        &self,
        source_id: &str,
        thread_id: &str,
    ) -> Result<Option<ThreadRoute>> {
        let conn = lock_unpoisoned(&self.conn);
        conn.query_row(
            "SELECT source_id, thread_id, tab_id, workspace_id, skill, updated_at_ms
             FROM relay_routes WHERE source_id = ?1 AND thread_id = ?2",
            params![source_id, thread_id],
            |row| {
                Ok(ThreadRoute {
                    source_id: row.get(0)?,
                    thread_id: row.get(1)?,
                    tab_id: row.get(2)?,
                    workspace_id: row.get(3)?,
                    skill: row.get(4)?,
                    updated_at_ms: i64_to_u64(row.get(5)?),
                })
            },
        )
        .optional()
        .map_err(|e| HrnError::Store(format!("query thread route `{thread_id}`: {e}")))
    }

    /// Insert or update a Level 1 thread-to-tab binding in `relay_routes`.
    pub fn upsert_thread_route(&self, route: &ThreadRoute) -> Result<()> {
        let conn = lock_unpoisoned(&self.conn);
        conn.execute(
            "INSERT INTO relay_routes (source_id, thread_id, tab_id, workspace_id, skill, updated_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(source_id, thread_id) DO UPDATE SET
                 tab_id = excluded.tab_id,
                 workspace_id = excluded.workspace_id,
                 skill = COALESCE(excluded.skill, relay_routes.skill),
                 updated_at_ms = excluded.updated_at_ms",
            params![
                route.source_id,
                route.thread_id,
                route.tab_id,
                route.workspace_id,
                route.skill,
                u64_to_i64(route.updated_at_ms),
            ],
        )
        .map_err(|e| HrnError::Store(format!("upsert thread route `{}`: {e}", route.thread_id)))?;
        Ok(())
    }

    /// Look up Level 2 `parent_message_id` reply-to-agent binding (`relay_message_routes`).
    pub fn get_message_route(
        &self,
        source_id: &str,
        message_id: &str,
    ) -> Result<Option<MessageRoute>> {
        let conn = lock_unpoisoned(&self.conn);
        conn.query_row(
            "SELECT source_id, message_id, thread_id, tab_id, workspace_id, created_at_ms
             FROM relay_message_routes WHERE source_id = ?1 AND message_id = ?2",
            params![source_id, message_id],
            |row| {
                Ok(MessageRoute {
                    source_id: row.get(0)?,
                    message_id: row.get(1)?,
                    thread_id: row.get(2)?,
                    tab_id: row.get(3)?,
                    workspace_id: row.get(4)?,
                    created_at_ms: i64_to_u64(row.get(5)?),
                })
            },
        )
        .optional()
        .map_err(|e| HrnError::Store(format!("query message route `{message_id}`: {e}")))
    }

    /// Record a posted reply message ID so future replies to it route straight back to `tab_id`.
    pub fn insert_message_route(&self, route: &MessageRoute) -> Result<()> {
        let conn = lock_unpoisoned(&self.conn);
        conn.execute(
            "INSERT OR REPLACE INTO relay_message_routes
             (source_id, message_id, thread_id, tab_id, workspace_id, created_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                route.source_id,
                route.message_id,
                route.thread_id,
                route.tab_id,
                route.workspace_id,
                u64_to_i64(route.created_at_ms),
            ],
        )
        .map_err(|e| {
            HrnError::Store(format!("insert message route `{}`: {e}", route.message_id))
        })?;
        Ok(())
    }

    /// Persist a new `assisted`-mode draft row in `relay_drafts`.
    pub fn insert_draft(&self, draft: &RelayDraft) -> Result<()> {
        let conn = lock_unpoisoned(&self.conn);
        conn.execute(
            "INSERT INTO relay_drafts
             (id, source_id, event_id, thread_id, reply_to_message_id, target_tab, workspace_id,
              provider, skill_used, prompt_digest, answer, redacted, status, posted_message_id,
              reject_reason, created_at_ms, decided_at_ms, error)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)",
            params![
                draft.id,
                draft.source_id,
                draft.event_id,
                draft.thread_id,
                draft.reply_to_message_id,
                draft.target_tab,
                draft.workspace_id,
                draft.provider,
                draft.skill_used,
                draft.prompt_digest,
                draft.answer,
                i64::from(draft.redacted),
                draft.status.as_str(),
                draft.posted_message_id,
                draft.reject_reason,
                u64_to_i64(draft.created_at_ms),
                draft.decided_at_ms.map(u64_to_i64),
                draft.error,
            ],
        )
        .map_err(|e| HrnError::Store(format!("insert draft `{}`: {e}", draft.id)))?;
        Ok(())
    }

    /// Fetch a single draft by ID.
    pub fn get_draft(&self, id: &str) -> Result<Option<RelayDraft>> {
        let conn = lock_unpoisoned(&self.conn);
        conn.query_row(
            "SELECT id, source_id, event_id, thread_id, reply_to_message_id, target_tab,
                    workspace_id, provider, skill_used, prompt_digest, answer, redacted, status,
                    posted_message_id, reject_reason, created_at_ms, decided_at_ms, error
             FROM relay_drafts WHERE id = ?1",
            params![id],
            decode_draft_row,
        )
        .optional()
        .map_err(|e| HrnError::Store(format!("read draft `{id}`: {e}")))
    }

    /// List pending drafts (or all drafts when `include_decided == true`), newest first.
    pub fn list_drafts(&self, include_decided: bool) -> Result<Vec<RelayDraft>> {
        let conn = lock_unpoisoned(&self.conn);
        let sql = if include_decided {
            "SELECT id, source_id, event_id, thread_id, reply_to_message_id, target_tab,
                    workspace_id, provider, skill_used, prompt_digest, answer, redacted, status,
                    posted_message_id, reject_reason, created_at_ms, decided_at_ms, error
             FROM relay_drafts ORDER BY created_at_ms DESC"
        } else {
            "SELECT id, source_id, event_id, thread_id, reply_to_message_id, target_tab,
                    workspace_id, provider, skill_used, prompt_digest, answer, redacted, status,
                    posted_message_id, reject_reason, created_at_ms, decided_at_ms, error
             FROM relay_drafts WHERE status = 'pending' ORDER BY created_at_ms DESC"
        };
        let mut stmt = conn
            .prepare(sql)
            .map_err(|e| HrnError::Store(format!("prepare list drafts: {e}")))?;
        let rows = stmt
            .query_map([], decode_draft_row)
            .map_err(|e| HrnError::Store(format!("query list drafts: {e}")))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row.map_err(|e| HrnError::Store(format!("decode draft row: {e}")))?);
        }
        Ok(out)
    }

    /// Atomically transition a draft from `pending` -> `sending` (CAS) so concurrent approves
    /// cannot double-post. Returns `Ok(Some(draft))` only to the single winning caller.
    pub fn claim_draft_for_send(&self, id: &str, now_ms: u64) -> Result<Option<RelayDraft>> {
        let mut conn = lock_unpoisoned(&self.conn);
        let tx = conn
            .transaction()
            .map_err(|e| HrnError::Store(format!("begin draft claim tx: {e}")))?;
        let updated = tx
            .execute(
                "UPDATE relay_drafts SET status = 'sending', decided_at_ms = ?2
                 WHERE id = ?1 AND status = 'pending'",
                params![id, u64_to_i64(now_ms)],
            )
            .map_err(|e| HrnError::Store(format!("claim draft `{id}`: {e}")))?;
        if updated != 1 {
            return Ok(None);
        }
        let draft = tx
            .query_row(
                "SELECT id, source_id, event_id, thread_id, reply_to_message_id, target_tab,
                        workspace_id, provider, skill_used, prompt_digest, answer, redacted, status,
                        posted_message_id, reject_reason, created_at_ms, decided_at_ms, error
                 FROM relay_drafts WHERE id = ?1",
                params![id],
                decode_draft_row,
            )
            .map_err(|e| HrnError::Store(format!("reload claimed draft `{id}`: {e}")))?;
        tx.commit()
            .map_err(|e| HrnError::Store(format!("commit draft claim tx: {e}")))?;
        Ok(Some(draft))
    }

    /// Mark a `sending` draft as `sent` and store the posted message ID (plus any updated redaction).
    pub fn mark_draft_sent(
        &self,
        id: &str,
        posted_message_id: &str,
        final_answer: &str,
        redacted: bool,
        now_ms: u64,
    ) -> Result<()> {
        let conn = lock_unpoisoned(&self.conn);
        conn.execute(
            "UPDATE relay_drafts
             SET status = 'sent', posted_message_id = ?2, answer = ?3, redacted = ?4,
                 decided_at_ms = ?5, error = NULL
             WHERE id = ?1",
            params![
                id,
                posted_message_id,
                final_answer,
                i64::from(redacted),
                u64_to_i64(now_ms),
            ],
        )
        .map_err(|e| HrnError::Store(format!("mark draft `{id}` sent: {e}")))?;
        Ok(())
    }

    /// Mark a `sending` draft as `failed` with an error reason.
    pub fn mark_draft_failed(&self, id: &str, error: &str, now_ms: u64) -> Result<()> {
        let conn = lock_unpoisoned(&self.conn);
        conn.execute(
            "UPDATE relay_drafts SET status = 'failed', error = ?2, decided_at_ms = ?3 WHERE id = ?1",
            params![id, error, u64_to_i64(now_ms)],
        )
        .map_err(|e| HrnError::Store(format!("mark draft `{id}` failed: {e}")))?;
        Ok(())
    }

    /// Atomically update the body of a `pending` draft. Returns `Ok(true)` if transitioned.
    pub fn edit_draft(&self, id: &str, answer: &str, redacted: bool) -> Result<bool> {
        let conn = lock_unpoisoned(&self.conn);
        let updated = conn
            .execute(
                "UPDATE relay_drafts
                 SET answer = ?2, redacted = ?3
                 WHERE id = ?1 AND status = 'pending'",
                params![id, answer, i64::from(redacted)],
            )
            .map_err(|e| HrnError::Store(format!("edit draft `{id}`: {e}")))?;
        Ok(updated == 1)
    }

    /// Atomically reject a `pending` draft. Returns `Ok(true)` if transitioned.
    pub fn reject_draft(
        &self,
        id: &str,
        reason: Option<&str>,
        now_ms: u64,
    ) -> Result<bool> {
        let conn = lock_unpoisoned(&self.conn);
        let updated = conn
            .execute(
                "UPDATE relay_drafts
                 SET status = 'rejected', reject_reason = ?2, decided_at_ms = ?3
                 WHERE id = ?1 AND status = 'pending'",
                params![id, reason, u64_to_i64(now_ms)],
            )
            .map_err(|e| HrnError::Store(format!("reject draft `{id}`: {e}")))?;
        Ok(updated == 1)
    }

    /// Read per-thread reply counts and last reply timestamp for anti-loop policy checks.
    pub fn get_thread_reply_stats(
        &self,
        source_id: &str,
        thread_id: &str,
    ) -> Result<ThreadReplyStats> {
        let conn = lock_unpoisoned(&self.conn);
        let row = conn
            .query_row(
                "SELECT reply_count, last_reply_at_ms FROM thread_replies
                 WHERE source_id = ?1 AND thread_id = ?2",
                params![source_id, thread_id],
                |r| {
                    let count = u32::try_from(r.get::<_, i64>(0)?).unwrap_or(u32::MAX);
                    let last = i64_to_u64(r.get(1)?);
                    Ok(ThreadReplyStats {
                        reply_count: count,
                        last_reply_at_ms: Some(last),
                    })
                },
            )
            .optional()
            .map_err(|e| HrnError::Store(format!("read thread reply stats: {e}")))?;
        Ok(row.unwrap_or_default())
    }

    /// Increment the reply count and log a reply timestamp for `(source_id, thread_id)`.
    pub fn record_thread_reply(
        &self,
        source_id: &str,
        thread_id: &str,
        now_ms: u64,
    ) -> Result<()> {
        let mut conn = lock_unpoisoned(&self.conn);
        let ts = u64_to_i64(now_ms);
        let tx = conn
            .transaction()
            .map_err(|e| HrnError::Store(format!("begin record_thread_reply tx: {e}")))?;
        tx.execute(
            "INSERT INTO thread_replies (source_id, thread_id, reply_count, last_reply_at_ms)
             VALUES (?1, ?2, 1, ?3)
             ON CONFLICT(source_id, thread_id) DO UPDATE SET
                 reply_count = thread_replies.reply_count + 1,
                 last_reply_at_ms = excluded.last_reply_at_ms",
            params![source_id, thread_id, ts],
        )
        .map_err(|e| HrnError::Store(format!("update thread_replies: {e}")))?;
        tx.execute(
            "INSERT INTO reply_log (source_id, thread_id, replied_at_ms) VALUES (?1, ?2, ?3)",
            params![source_id, thread_id, ts],
        )
        .map_err(|e| HrnError::Store(format!("insert reply_log: {e}")))?;
        tx.commit()
            .map_err(|e| HrnError::Store(format!("commit record_thread_reply tx: {e}")))?;
        Ok(())
    }

    /// Count replies sent by `source_id` at or after `since_ms` (rolling rate-limit window).
    pub fn count_recent_replies(&self, source_id: &str, since_ms: u64) -> Result<u32> {
        let conn = lock_unpoisoned(&self.conn);
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM reply_log WHERE source_id = ?1 AND replied_at_ms >= ?2",
                params![source_id, u64_to_i64(since_ms)],
                |r| r.get(0),
            )
            .map_err(|e| HrnError::Store(format!("count recent replies: {e}")))?;
        Ok(u32::try_from(count).unwrap_or(u32::MAX))
    }

    /// Aggregate summary counts for `hrn relay status`.
    pub fn status_summary(&self) -> Result<RelayStoreSummary> {
        let conn = lock_unpoisoned(&self.conn);
        let count = |sql: &str| -> Result<u64> {
            let n: i64 = conn
                .query_row(sql, [], |r| r.get(0))
                .map_err(|e| HrnError::Store(format!("status query `{sql}`: {e}")))?;
            Ok(i64_to_u64(n))
        };
        let mut stmt = conn
            .prepare("SELECT source_id, last_event_id FROM source_cursors ORDER BY source_id ASC")
            .map_err(|e| HrnError::Store(format!("prepare cursors query: {e}")))?;
        let cursor_rows = stmt
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
            .map_err(|e| HrnError::Store(format!("query cursors: {e}")))?;
        let mut cursors = Vec::new();
        for item in cursor_rows {
            cursors.push(item.map_err(|e| HrnError::Store(format!("decode cursor: {e}")))?);
        }
        Ok(RelayStoreSummary {
            total_events: count("SELECT COUNT(*) FROM relay_events")?,
            thread_routes: count("SELECT COUNT(*) FROM relay_routes")?,
            message_routes: count("SELECT COUNT(*) FROM relay_message_routes")?,
            pending_drafts: count("SELECT COUNT(*) FROM relay_drafts WHERE status = 'pending'")?,
            sent_drafts: count("SELECT COUNT(*) FROM relay_drafts WHERE status = 'sent'")?,
            rejected_drafts: count("SELECT COUNT(*) FROM relay_drafts WHERE status = 'rejected'")?,
            cursors,
        })
    }
}

fn decode_draft_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<RelayDraft> {
    let status_raw: String = row.get(12)?;
    let decided: Option<i64> = row.get(16)?;
    Ok(RelayDraft {
        id: row.get(0)?,
        source_id: row.get(1)?,
        event_id: row.get(2)?,
        thread_id: row.get(3)?,
        reply_to_message_id: row.get(4)?,
        target_tab: row.get(5)?,
        workspace_id: row.get(6)?,
        provider: row.get(7)?,
        skill_used: row.get(8)?,
        prompt_digest: row.get(9)?,
        answer: row.get(10)?,
        redacted: row.get::<_, i64>(11)? != 0,
        status: DraftStatus::parse(&status_raw),
        posted_message_id: row.get(13)?,
        reject_reason: row.get(14)?,
        created_at_ms: i64_to_u64(row.get(15)?),
        decided_at_ms: decided.map(i64_to_u64),
        error: row.get(17)?,
    })
}

fn u64_to_i64(v: u64) -> i64 {
    i64::try_from(v).unwrap_or(i64::MAX)
}

fn i64_to_u64(v: i64) -> u64 {
    u64::try_from(v).unwrap_or(0)
}
