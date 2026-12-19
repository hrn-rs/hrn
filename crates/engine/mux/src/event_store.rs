//! Dedicated WAL `SQLite` store (`tab_events.sqlite`) for durable per-tab structured events and
//! 32 KiB artifact spilling.
//!
//! Invariants:
//! - Separate database from `hrn-edge-store`'s `DagNode` store so third-party CLI tabs never
//!   contend for write locks or pollute native LLM DAG history.
//! - Monotonic `seq >= 1` per `tab_id` across all `generation`s (including restarts and live
//!   transport switches).
//! - Write-before-broadcast: [`TabEventStore::append`] commits to `SQLite` before returning the
//!   sequenced [`TabEventEnvelope`] for fan-out.
//! - Ephemeral deltas (`ThinkingDelta`, `TextDelta`, `ToolDelta`) never enter this store.
//! - Payloads exceeding [`ARTIFACT_SPILL_THRESHOLD_BYTES`] (32 KiB) are spilled to
//!   `<artifacts_dir>/<id>` and replaced with a truncated preview plus [`ArtifactRef`].

use hrn_edge_ipc::auth::now_unix_ms;
use hrn_edge_ipc::{ArtifactRef, TabEvent, TabEventEnvelope};
use hrn_edge_rt::lock_unpoisoned;
use hrn_kernel::{HrnError, Result};
use rusqlite::{Connection, OptionalExtension, params};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

/// Filename inside the daemon `data_dir` storing persisted structured tab events.
pub(crate) const TAB_EVENTS_FILENAME: &str = "tab_events.sqlite";
/// Threshold above which `ToolDone.output` or `FileDiff.unified_diff` spills into an artifact file.
pub(crate) const ARTIFACT_SPILL_THRESHOLD_BYTES: usize = 32 * 1024;
/// Maximum preview bytes kept inline when a payload spills into an artifact file.
const ARTIFACT_PREVIEW_BYTES: usize = 4 * 1024;
/// Per-tab budget for spilled artifact files; oldest spills are pruned past this.
pub(crate) const MAX_TAB_ARTIFACT_BYTES: u64 = 64 * 1024 * 1024;
/// Spilled artifacts older than this are pruned on the next spill into the same tab.
pub(crate) const ARTIFACT_TTL: std::time::Duration = std::time::Duration::from_hours(24);
/// File name prefixes produced by [`spill_content`] (only these are subject to pruning).
const SPILL_PREFIXES: &[&str] = &["tool-", "diff-"];
/// Default maximum rows returned in a single `read_after` / `read_latest_after` replay batch.
pub(crate) const DEFAULT_REPLAY_LIMIT: usize = 5_000;
/// Default maximum persisted events retained per tab in `tab_events.sqlite`.
pub(crate) const DEFAULT_MAX_EVENTS_PER_TAB: usize = 5_000;
/// Amortize per-tab compaction on write so `append` does not run a `DELETE` on every row.
const MAX_COMPACT_STRIDE: u64 = 250;

static ARTIFACT_SEQ: AtomicU64 = AtomicU64::new(1);

/// Optional correlation metadata attached to a persisted [`TabEventEnvelope`].
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct EventMeta<'a> {
    pub(crate) generation: u64,
    pub(crate) turn_id: Option<&'a str>,
    pub(crate) step_id: Option<&'a str>,
    pub(crate) sub_id: Option<&'a str>,
}

/// Thread-safe handle to `<data_dir>/tab_events.sqlite`.
pub(crate) struct TabEventStore {
    conn: Mutex<Connection>,
    seq_cache: Mutex<HashMap<String, u64>>,
    max_events_per_tab: usize,
}

impl TabEventStore {
    /// Open or create `<data_dir>/tab_events.sqlite` in WAL mode.
    pub(crate) fn open(data_dir: &Path) -> Result<Self> {
        Self::open_with_retention(data_dir, DEFAULT_MAX_EVENTS_PER_TAB)
    }

    /// Open or create `<data_dir>/tab_events.sqlite` with a custom per-tab retention limit.
    pub(crate) fn open_with_retention(data_dir: &Path, max_events_per_tab: usize) -> Result<Self> {
        std::fs::create_dir_all(data_dir).map_err(|e| {
            HrnError::Store(format!("create data dir `{}`: {e}", data_dir.display()))
        })?;
        let path = data_dir.join(TAB_EVENTS_FILENAME);
        let conn = Connection::open(&path)
            .map_err(|e| HrnError::Store(format!("open `{}`: {e}", path.display())))?;
        Self::init_conn(conn, max_events_per_tab)
    }

    /// Open an isolated in-memory store (fallback if disk open fails and for unit tests).
    pub(crate) fn open_in_memory() -> Result<Self> {
        Self::open_in_memory_with_retention(DEFAULT_MAX_EVENTS_PER_TAB)
    }

    /// Open an isolated in-memory store with a custom per-tab retention limit.
    pub(crate) fn open_in_memory_with_retention(max_events_per_tab: usize) -> Result<Self> {
        let conn = Connection::open_in_memory()
            .map_err(|e| HrnError::Store(format!("open in-memory tab_events store: {e}")))?;
        Self::init_conn(conn, max_events_per_tab)
    }

    fn init_conn(conn: Connection, max_events_per_tab: usize) -> Result<Self> {
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA busy_timeout = 5000;
             CREATE TABLE IF NOT EXISTS tab_events (
                 tab_id TEXT NOT NULL,
                 generation INTEGER NOT NULL,
                 seq INTEGER NOT NULL,
                 ts_ms INTEGER NOT NULL,
                 turn_id TEXT,
                 step_id TEXT,
                 sub_id TEXT,
                 kind TEXT NOT NULL,
                 payload_json TEXT NOT NULL,
                 PRIMARY KEY (tab_id, seq)
             );
             CREATE INDEX IF NOT EXISTS idx_tab_events_tab_seq
                 ON tab_events (tab_id, seq);",
        )
        .map_err(|e| HrnError::Store(format!("initialize tab_events schema: {e}")))?;
        init_transcript_schema(&conn)?;
        Ok(Self {
            conn: Mutex::new(conn),
            seq_cache: Mutex::new(HashMap::new()),
            max_events_per_tab: max_events_per_tab.max(1),
        })
    }

    fn compact_stride(&self) -> u64 {
        u64::try_from(self.max_events_per_tab / 10)
            .unwrap_or(MAX_COMPACT_STRIDE)
            .clamp(1, MAX_COMPACT_STRIDE)
    }

    /// Return the highest persisted sequence number for `tab_id` (`0` if none).
    pub(crate) fn last_seq(&self, tab_id: &str) -> u64 {
        if let Some(&cached) = lock_unpoisoned(&self.seq_cache).get(tab_id) {
            return cached;
        }
        let db_max = {
            let conn = lock_unpoisoned(&self.conn);
            query_max_seq(&conn, tab_id).unwrap_or(0)
        };
        lock_unpoisoned(&self.seq_cache).insert(tab_id.to_owned(), db_max);
        db_max
    }

    /// Durably append `event` to `tab_events.sqlite` with the next monotonic per-tab `seq` and
    /// return the committed [`TabEventEnvelope`] (write-before-broadcast).
    pub(crate) fn append(
        &self,
        tab_id: &str,
        meta: EventMeta<'_>,
        event: TabEvent,
    ) -> Result<TabEventEnvelope> {
        let ts_ms = now_unix_ms();
        let kind = event.kind_tag();
        let payload_json = serde_json::to_string(&event)?;

        let conn = lock_unpoisoned(&self.conn);
        let mut cache = lock_unpoisoned(&self.seq_cache);
        let prev = match cache.get(tab_id) {
            Some(&v) => v,
            None => query_max_seq(&conn, tab_id)?,
        };
        let seq = prev.saturating_add(1);
        conn.execute(
            "INSERT INTO tab_events
             (tab_id, generation, seq, ts_ms, turn_id, step_id, sub_id, kind, payload_json)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![
                tab_id,
                i64::try_from(meta.generation).unwrap_or(i64::MAX),
                i64::try_from(seq).unwrap_or(i64::MAX),
                i64::try_from(ts_ms).unwrap_or(i64::MAX),
                meta.turn_id,
                meta.step_id,
                meta.sub_id,
                kind,
                payload_json,
            ],
        )
        .map_err(|e| HrnError::Store(format!("insert tab_event ({tab_id} seq={seq}): {e}")))?;
        let max_u64 = u64::try_from(self.max_events_per_tab).unwrap_or(u64::MAX);
        let stride = self.compact_stride();
        if seq > max_u64 && seq % stride == 0 {
            let _ = compact_tab_conn(&conn, tab_id, self.max_events_per_tab);
        }
        cache.insert(tab_id.to_owned(), seq);

        Ok(TabEventEnvelope {
            tab_id: tab_id.to_owned(),
            seq,
            generation: meta.generation,
            timestamp_ms: ts_ms,
            turn_id: meta.turn_id.map(str::to_owned),
            step_id: meta.step_id.map(str::to_owned),
            sub_id: meta.sub_id.map(str::to_owned),
            event,
        })
    }

    /// Read persisted events for `tab_id` with `seq > after_seq`, ordered ascending by `seq`.
    #[cfg(test)]
    pub(crate) fn read_after(
        &self,
        tab_id: &str,
        after_seq: u64,
        limit: usize,
    ) -> Result<Vec<TabEventEnvelope>> {
        let conn = lock_unpoisoned(&self.conn);
        let mut stmt = conn
            .prepare(
                "SELECT generation, seq, ts_ms, turn_id, step_id, sub_id, payload_json
                 FROM tab_events
                 WHERE tab_id = ?1 AND seq > ?2
                 ORDER BY seq ASC
                 LIMIT ?3",
            )
            .map_err(|e| HrnError::Store(format!("prepare tab_events replay: {e}")))?;

        let rows = stmt
            .query_map(
                params![
                    tab_id,
                    i64::try_from(after_seq).unwrap_or(i64::MAX),
                    i64::try_from(limit).unwrap_or(i64::MAX),
                ],
                |row| {
                    let generation = u64::try_from(row.get::<_, i64>(0)?).unwrap_or(0);
                    let seq = u64::try_from(row.get::<_, i64>(1)?).unwrap_or(0);
                    let ts_ms = u64::try_from(row.get::<_, i64>(2)?).unwrap_or(0);
                    let turn_id: Option<String> = row.get(3)?;
                    let step_id: Option<String> = row.get(4)?;
                    let sub_id: Option<String> = row.get(5)?;
                    let payload_json: String = row.get(6)?;
                    Ok((
                        generation,
                        seq,
                        ts_ms,
                        turn_id,
                        step_id,
                        sub_id,
                        payload_json,
                    ))
                },
            )
            .map_err(|e| HrnError::Store(format!("query tab_events replay: {e}")))?;

        let mut out = Vec::new();
        for item in rows {
            let (generation, seq, ts_ms, turn_id, step_id, sub_id, payload_json) =
                item.map_err(|e| HrnError::Store(format!("decode tab_events row: {e}")))?;
            let event =
                serde_json::from_str::<TabEvent>(&payload_json).unwrap_or(TabEvent::Unknown);
            out.push(TabEventEnvelope {
                tab_id: tab_id.to_owned(),
                seq,
                generation,
                timestamp_ms: ts_ms,
                turn_id,
                step_id,
                sub_id,
                event,
            });
        }
        Ok(out)
    }

    /// Read at most `limit` of the *latest* persisted events for `tab_id` with `seq > after_seq`,
    /// ordered ascending by `seq` so replay always reaches the live tail without unbounded growth.
    pub(crate) fn read_latest_after(
        &self,
        tab_id: &str,
        after_seq: u64,
        limit: usize,
    ) -> Result<Vec<TabEventEnvelope>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let conn = lock_unpoisoned(&self.conn);
        let mut stmt = conn
            .prepare(
                "SELECT generation, seq, ts_ms, turn_id, step_id, sub_id, payload_json
                 FROM tab_events
                 WHERE tab_id = ?1 AND seq > ?2
                 ORDER BY seq DESC
                 LIMIT ?3",
            )
            .map_err(|e| HrnError::Store(format!("prepare tab_events tail replay: {e}")))?;

        let rows = stmt
            .query_map(
                params![
                    tab_id,
                    i64::try_from(after_seq).unwrap_or(i64::MAX),
                    i64::try_from(limit).unwrap_or(i64::MAX),
                ],
                |row| {
                    let generation = u64::try_from(row.get::<_, i64>(0)?).unwrap_or(0);
                    let seq = u64::try_from(row.get::<_, i64>(1)?).unwrap_or(0);
                    let ts_ms = u64::try_from(row.get::<_, i64>(2)?).unwrap_or(0);
                    let turn_id: Option<String> = row.get(3)?;
                    let step_id: Option<String> = row.get(4)?;
                    let sub_id: Option<String> = row.get(5)?;
                    let payload_json: String = row.get(6)?;
                    Ok((
                        generation,
                        seq,
                        ts_ms,
                        turn_id,
                        step_id,
                        sub_id,
                        payload_json,
                    ))
                },
            )
            .map_err(|e| HrnError::Store(format!("query tab_events tail replay: {e}")))?;

        let mut out = Vec::new();
        for item in rows {
            let (generation, seq, ts_ms, turn_id, step_id, sub_id, payload_json) =
                item.map_err(|e| HrnError::Store(format!("decode tab_events row: {e}")))?;
            let event =
                serde_json::from_str::<TabEvent>(&payload_json).unwrap_or(TabEvent::Unknown);
            out.push(TabEventEnvelope {
                tab_id: tab_id.to_owned(),
                seq,
                generation,
                timestamp_ms: ts_ms,
                turn_id,
                step_id,
                sub_id,
                event,
            });
        }
        out.reverse();
        Ok(out)
    }

    /// Load the persisted PTY transcript tail cursor for `tab_id`.
    pub(crate) fn load_transcript_cursor(&self, tab_id: &str) -> Option<TranscriptCursor> {
        let conn = lock_unpoisoned(&self.conn);
        conn.query_row(
            "SELECT path, byte_offset, generation, state_json
             FROM pty_transcript_cursors WHERE tab_id = ?1",
            params![tab_id],
            |row| {
                Ok(TranscriptCursor {
                    path: row.get(0)?,
                    offset: u64::try_from(row.get::<_, i64>(1)?).unwrap_or(0),
                    generation: u64::try_from(row.get::<_, i64>(2)?).unwrap_or(0),
                    state_json: row.get(3)?,
                })
            },
        )
        .optional()
        .ok()
        .flatten()
    }

    /// Atomically append mapped transcript `entries` (skipping any whose `uuid` was already
    /// ingested for `tab_id`) and advance the tail cursor in one transaction, so a crash can
    /// neither drop nor duplicate events.
    pub(crate) fn commit_transcript_batch(
        &self,
        tab_id: &str,
        entries: Vec<TranscriptEntry>,
        cursor: &TranscriptCursor,
    ) -> Result<Vec<TabEventEnvelope>> {
        let store_err = |what: &str, e: rusqlite::Error| {
            HrnError::Store(format!("{what} transcript batch for `{tab_id}`: {e}"))
        };
        let mut conn = lock_unpoisoned(&self.conn);
        let mut cache = lock_unpoisoned(&self.seq_cache);
        let mut seq = match cache.get(tab_id) {
            Some(&v) => v,
            None => query_max_seq(&conn, tab_id)?,
        };
        let initial_seq = seq;
        let generation = i64::try_from(cursor.generation).unwrap_or(i64::MAX);
        let tx = conn.transaction().map_err(|e| store_err("begin", e))?;
        let mut out = Vec::new();
        for entry in entries {
            if let Some(uuid) = entry.uuid.as_deref() {
                let fresh = tx
                    .execute(
                        "INSERT OR IGNORE INTO pty_transcript_seen (tab_id, entry_uuid)
                         VALUES (?1, ?2)",
                        params![tab_id, uuid],
                    )
                    .map_err(|e| store_err("dedupe", e))?;
                if fresh == 0 {
                    continue;
                }
            }
            for (turn_id, event) in entry.events {
                seq = seq.saturating_add(1);
                let ts_ms = now_unix_ms();
                let payload_json = serde_json::to_string(&event)?;
                tx.execute(
                    "INSERT INTO tab_events
                     (tab_id, generation, seq, ts_ms, turn_id, step_id, sub_id, kind, payload_json)
                     VALUES (?1, ?2, ?3, ?4, ?5, NULL, NULL, ?6, ?7)",
                    params![
                        tab_id,
                        generation,
                        i64::try_from(seq).unwrap_or(i64::MAX),
                        i64::try_from(ts_ms).unwrap_or(i64::MAX),
                        turn_id.as_deref(),
                        event.kind_tag(),
                        payload_json,
                    ],
                )
                .map_err(|e| store_err("insert", e))?;
                out.push(TabEventEnvelope {
                    tab_id: tab_id.to_owned(),
                    seq,
                    generation: cursor.generation,
                    timestamp_ms: ts_ms,
                    turn_id,
                    step_id: None,
                    sub_id: None,
                    event,
                });
            }
        }
        tx.execute(
            "INSERT INTO pty_transcript_cursors (tab_id, path, byte_offset, generation, state_json)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(tab_id) DO UPDATE SET path = excluded.path,
                 byte_offset = excluded.byte_offset, generation = excluded.generation,
                 state_json = excluded.state_json",
            params![
                tab_id,
                cursor.path,
                i64::try_from(cursor.offset).unwrap_or(i64::MAX),
                generation,
                cursor.state_json,
            ],
        )
        .map_err(|e| store_err("save cursor", e))?;
        let max_u64 = u64::try_from(self.max_events_per_tab).unwrap_or(u64::MAX);
        let stride = self.compact_stride();
        if seq > max_u64 && (initial_seq / stride) < (seq / stride) {
            let _ = compact_tab_conn(&tx, tab_id, self.max_events_per_tab);
        }
        tx.commit().map_err(|e| store_err("commit", e))?;
        cache.insert(tab_id.to_owned(), seq);
        Ok(out)
    }

    /// Forget the PTY transcript cursor and dedupe set for `tab_id` (on tab close).
    pub(crate) fn delete_transcript_state(&self, tab_id: &str) {
        let conn = lock_unpoisoned(&self.conn);
        let _ = conn.execute(
            "DELETE FROM pty_transcript_cursors WHERE tab_id = ?1",
            params![tab_id],
        );
        let _ = conn.execute(
            "DELETE FROM pty_transcript_seen WHERE tab_id = ?1",
            params![tab_id],
        );
    }

    /// Highest `N` among persisted `tab_N` ids (`0` if none). Tab ids restart at `tab_1` on
    /// every boot, so a new tab must start past this or it inherits an old tab's history.
    pub(crate) fn max_tab_index(&self) -> usize {
        let conn = lock_unpoisoned(&self.conn);
        let Ok(mut stmt) = conn.prepare(
            "SELECT DISTINCT tab_id FROM tab_events
             UNION SELECT tab_id FROM pty_transcript_cursors",
        ) else {
            return 0;
        };
        let Ok(rows) = stmt.query_map([], |row| row.get::<_, String>(0)) else {
            return 0;
        };
        rows.flatten()
            .filter_map(|id| id.strip_prefix("tab_")?.parse::<usize>().ok())
            .max()
            .unwrap_or(0)
    }

    /// Delete persisted events and transcript state for `tab_id` (used when closing a tab).
    pub(crate) fn delete_tab(&self, tab_id: &str) -> Result<()> {
        let mut conn = lock_unpoisoned(&self.conn);
        let tx = conn
            .transaction()
            .map_err(|e| HrnError::Store(format!("begin delete tab `{tab_id}`: {e}")))?;
        tx.execute("DELETE FROM tab_events WHERE tab_id = ?1", params![tab_id])
            .map_err(|e| HrnError::Store(format!("delete tab_events for `{tab_id}`: {e}")))?;
        tx.execute(
            "DELETE FROM pty_transcript_cursors WHERE tab_id = ?1",
            params![tab_id],
        )
        .map_err(|e| {
            HrnError::Store(format!("delete pty_transcript_cursors for `{tab_id}`: {e}"))
        })?;
        tx.execute(
            "DELETE FROM pty_transcript_seen WHERE tab_id = ?1",
            params![tab_id],
        )
        .map_err(|e| HrnError::Store(format!("delete pty_transcript_seen for `{tab_id}`: {e}")))?;
        tx.commit()
            .map_err(|e| HrnError::Store(format!("commit delete tab `{tab_id}`: {e}")))?;
        lock_unpoisoned(&self.seq_cache).remove(tab_id);
        Ok(())
    }

    /// Delete persisted event rows and transcript state for every `tab_id` not in `active_tabs`.
    /// Returns the number of orphaned tabs removed.
    pub(crate) fn prune_orphaned_tabs(&self, active_tabs: &HashSet<String>) -> Result<usize> {
        let mut conn = lock_unpoisoned(&self.conn);
        let stored: Vec<String> = {
            let mut stmt = conn
                .prepare(
                    "SELECT DISTINCT tab_id FROM tab_events
                     UNION SELECT tab_id FROM pty_transcript_cursors
                     UNION SELECT DISTINCT tab_id FROM pty_transcript_seen",
                )
                .map_err(|e| HrnError::Store(format!("list stored tab ids: {e}")))?;
            let rows = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(|e| HrnError::Store(format!("query stored tab ids: {e}")))?;
            rows.flatten().collect()
        };
        let orphans: Vec<String> = stored
            .into_iter()
            .filter(|id| !active_tabs.contains(id))
            .collect();
        if orphans.is_empty() {
            return Ok(0);
        }
        let tx = conn
            .transaction()
            .map_err(|e| HrnError::Store(format!("begin orphan tab prune: {e}")))?;
        {
            let mut del_events = tx
                .prepare("DELETE FROM tab_events WHERE tab_id = ?1")
                .map_err(|e| HrnError::Store(format!("prepare prune tab_events: {e}")))?;
            let mut del_cursors = tx
                .prepare("DELETE FROM pty_transcript_cursors WHERE tab_id = ?1")
                .map_err(|e| HrnError::Store(format!("prepare prune cursors: {e}")))?;
            let mut del_seen = tx
                .prepare("DELETE FROM pty_transcript_seen WHERE tab_id = ?1")
                .map_err(|e| HrnError::Store(format!("prepare prune seen: {e}")))?;
            for tab_id in &orphans {
                del_events
                    .execute(params![tab_id])
                    .map_err(|e| HrnError::Store(format!("prune tab_events `{tab_id}`: {e}")))?;
                del_cursors
                    .execute(params![tab_id])
                    .map_err(|e| HrnError::Store(format!("prune cursor `{tab_id}`: {e}")))?;
                del_seen
                    .execute(params![tab_id])
                    .map_err(|e| HrnError::Store(format!("prune seen `{tab_id}`: {e}")))?;
            }
        }
        tx.commit()
            .map_err(|e| HrnError::Store(format!("commit orphan tab prune: {e}")))?;
        let mut cache = lock_unpoisoned(&self.seq_cache);
        for tab_id in &orphans {
            cache.remove(tab_id);
        }
        Ok(orphans.len())
    }

    /// Compact `tab_id` in place to keep at most `keep_latest` most-recent rows (at least 1 so
    /// `MAX(seq)` stays monotonic across restarts). Returns the number of deleted rows.
    #[cfg(test)]
    pub(crate) fn compact_tab(&self, tab_id: &str, keep_latest: usize) -> Result<usize> {
        let conn = lock_unpoisoned(&self.conn);
        compact_tab_conn(&conn, tab_id, keep_latest)
    }

    /// Compact every tab currently in `tab_events` down to the configured retention limit.
    /// Returns the total number of deleted rows.
    pub(crate) fn compact_all_tabs(&self) -> Result<usize> {
        let conn = lock_unpoisoned(&self.conn);
        let tab_ids: Vec<String> = {
            let mut stmt = conn
                .prepare("SELECT DISTINCT tab_id FROM tab_events")
                .map_err(|e| HrnError::Store(format!("list tabs for compaction: {e}")))?;
            let rows = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(|e| HrnError::Store(format!("query tabs for compaction: {e}")))?;
            rows.flatten().collect()
        };
        let mut deleted = 0usize;
        for tab_id in &tab_ids {
            deleted =
                deleted.saturating_add(compact_tab_conn(&conn, tab_id, self.max_events_per_tab)?);
        }
        Ok(deleted)
    }
}

fn compact_tab_conn(conn: &Connection, tab_id: &str, keep_latest: usize) -> Result<usize> {
    let keep = keep_latest.max(1);
    conn.execute(
        "DELETE FROM tab_events
         WHERE tab_id = ?1
           AND seq <= (
               SELECT seq FROM tab_events
               WHERE tab_id = ?1
               ORDER BY seq DESC
               LIMIT 1 OFFSET ?2
           )",
        params![tab_id, i64::try_from(keep).unwrap_or(i64::MAX)],
    )
    .map_err(|e| HrnError::Store(format!("compact tab_events for `{tab_id}`: {e}")))
}

/// Summary of orphan `tab_events.sqlite` inspection or pruning performed by `hrn gc`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TabEventsGcReport {
    /// Distinct orphan `tab_id`s that are neither in `active_tabs` nor in `pty_transcript_cursors`.
    pub orphan_tabs: usize,
    /// Total orphan rows in `tab_events`.
    pub orphan_rows: usize,
    /// Total JSON payload bytes of orphan rows in `tab_events`.
    pub orphan_bytes: u64,
    /// Whether `PRAGMA wal_checkpoint(TRUNCATE)` executed.
    pub checkpointed: bool,
}

/// Inspect (when `apply == false`, strictly read-only) or prune orphan `tab_events` rows whose
/// `tab_id` is neither in `active_tabs` (preserving live structured tabs that have no PTY
/// transcript cursor) nor present in `pty_transcript_cursors`, then run
/// `PRAGMA wal_checkpoint(TRUNCATE)` when `apply == true`.
///
/// # Errors
/// Returns `HrnError::Store` if `tab_events.sqlite` cannot be opened or updated.
pub fn gc_tab_events<S: std::hash::BuildHasher>(
    data_dir: &Path,
    active_tabs: &HashSet<String, S>,
    apply: bool,
) -> Result<TabEventsGcReport> {
    let path = data_dir.join(TAB_EVENTS_FILENAME);
    if !path.is_file() {
        return Ok(TabEventsGcReport::default());
    }
    let flags = if apply {
        rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX
    } else {
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX
    };
    let conn = Connection::open_with_flags(&path, flags)
        .map_err(|e| HrnError::Store(format!("open `{}`: {e}", path.display())))?;
    let _ = conn.busy_timeout(std::time::Duration::from_secs(5));

    if !sqlite_has_table(&conn, "tab_events") {
        return Ok(TabEventsGcReport::default());
    }

    let live_tabs = collect_live_tabs_for_gc(&conn, active_tabs)?;
    let (orphan_ids, orphan_rows, orphan_bytes) = scan_orphan_tab_events(&conn, &live_tabs)?;

    let mut report = TabEventsGcReport {
        orphan_tabs: orphan_ids.len(),
        orphan_rows,
        orphan_bytes,
        checkpointed: false,
    };

    if !apply {
        return Ok(report);
    }

    if !orphan_ids.is_empty() {
        delete_orphan_tab_events(&conn, &orphan_ids)?;
    }

    conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
        .map_err(|e| HrnError::Store(format!("checkpoint tab_events WAL: {e}")))?;
    report.checkpointed = true;
    Ok(report)
}

fn sqlite_has_table(conn: &Connection, name: &str) -> bool {
    conn.query_row(
        "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1 LIMIT 1",
        params![name],
        |_| Ok(()),
    )
    .optional()
    .ok()
    .flatten()
    .is_some()
}

fn collect_live_tabs_for_gc<S: std::hash::BuildHasher>(
    conn: &Connection,
    active_tabs: &HashSet<String, S>,
) -> Result<HashSet<String>> {
    let mut live_tabs: HashSet<String> = active_tabs.iter().cloned().collect();
    if sqlite_has_table(conn, "pty_transcript_cursors") {
        let mut stmt = conn
            .prepare("SELECT tab_id FROM pty_transcript_cursors")
            .map_err(|e| HrnError::Store(format!("list pty_transcript_cursors: {e}")))?;
        let rows = stmt
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(|e| HrnError::Store(format!("query pty_transcript_cursors: {e}")))?;
        for id in rows.flatten() {
            live_tabs.insert(id);
        }
    }
    Ok(live_tabs)
}

fn scan_orphan_tab_events(
    conn: &Connection,
    live_tabs: &HashSet<String>,
) -> Result<(Vec<String>, usize, u64)> {
    let mut stmt = conn
        .prepare(
            "SELECT tab_id, COUNT(*), COALESCE(SUM(LENGTH(payload_json)), 0)
             FROM tab_events
             GROUP BY tab_id",
        )
        .map_err(|e| HrnError::Store(format!("scan orphan tab_events: {e}")))?;
    let rows = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?,
            ))
        })
        .map_err(|e| HrnError::Store(format!("query orphan tab_events: {e}")))?;
    let mut ids = Vec::new();
    let mut total_rows = 0usize;
    let mut total_bytes = 0u64;
    for item in rows {
        let (tab_id, count, bytes) =
            item.map_err(|e| HrnError::Store(format!("decode orphan tab_events row: {e}")))?;
        if !live_tabs.contains(&tab_id) {
            ids.push(tab_id);
            total_rows = total_rows.saturating_add(usize::try_from(count.max(0)).unwrap_or(0));
            total_bytes = total_bytes.saturating_add(u64::try_from(bytes.max(0)).unwrap_or(0));
        }
    }
    Ok((ids, total_rows, total_bytes))
}

fn delete_orphan_tab_events(conn: &Connection, orphan_ids: &[String]) -> Result<()> {
    let has_seen = sqlite_has_table(conn, "pty_transcript_seen");
    let tx = conn
        .unchecked_transaction()
        .map_err(|e| HrnError::Store(format!("begin tab_events gc tx: {e}")))?;
    {
        let mut del_events = tx
            .prepare("DELETE FROM tab_events WHERE tab_id = ?1")
            .map_err(|e| HrnError::Store(format!("prepare delete orphan tab_events: {e}")))?;
        let mut del_seen = if has_seen {
            Some(
                tx.prepare("DELETE FROM pty_transcript_seen WHERE tab_id = ?1")
                    .map_err(|e| HrnError::Store(format!("prepare delete orphan seen: {e}")))?,
            )
        } else {
            None
        };
        for tab_id in orphan_ids {
            del_events.execute(params![tab_id]).map_err(|e| {
                HrnError::Store(format!("delete orphan tab_events `{tab_id}`: {e}"))
            })?;
            if let Some(stmt) = del_seen.as_mut() {
                let _ = stmt.execute(params![tab_id]);
            }
        }
    }
    tx.commit()
        .map_err(|e| HrnError::Store(format!("commit tab_events gc tx: {e}")))?;
    Ok(())
}

/// Persisted resume point for a PTY tab's JSONL transcript tail.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct TranscriptCursor {
    pub(crate) path: String,
    /// Byte offset just past the last fully ingested line.
    pub(crate) offset: u64,
    pub(crate) generation: u64,
    /// Serialized mapper state (open turn, pending tool calls).
    pub(crate) state_json: String,
}

/// Events mapped from one transcript line, deduplicated by the line's `uuid` when present.
#[derive(Clone, Debug)]
pub(crate) struct TranscriptEntry {
    pub(crate) uuid: Option<String>,
    pub(crate) events: Vec<(Option<String>, TabEvent)>,
}

fn init_transcript_schema(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS pty_transcript_cursors (
             tab_id TEXT PRIMARY KEY,
             path TEXT NOT NULL,
             byte_offset INTEGER NOT NULL,
             generation INTEGER NOT NULL,
             state_json TEXT NOT NULL
         );
         CREATE TABLE IF NOT EXISTS pty_transcript_seen (
             tab_id TEXT NOT NULL,
             entry_uuid TEXT NOT NULL,
             PRIMARY KEY (tab_id, entry_uuid)
         );",
    )
    .map_err(|e| HrnError::Store(format!("initialize pty transcript schema: {e}")))
}

fn query_max_seq(conn: &Connection, tab_id: &str) -> Result<u64> {
    let raw: Option<i64> = conn
        .query_row(
            "SELECT MAX(seq) FROM tab_events WHERE tab_id = ?1",
            params![tab_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(|e| HrnError::Store(format!("query max seq for `{tab_id}`: {e}")))?
        .flatten();
    Ok(raw.and_then(|v| u64::try_from(v).ok()).unwrap_or(0))
}

/// Spill oversized `ToolDone.output` or `FileDiff.unified_diff` (>32 KiB) into `artifacts_dir`
/// and attach an [`ArtifactRef`] while retaining a UTF-8-safe truncated inline preview.
pub(crate) fn apply_artifact_spills(artifacts_dir: &Path, event: TabEvent) -> TabEvent {
    match event {
        TabEvent::ToolDone {
            call_id,
            name,
            output,
            is_error,
            duration_ms,
            exit_code,
            artifact,
        } => {
            if artifact.is_none() && output.len() > ARTIFACT_SPILL_THRESHOLD_BYTES {
                let (preview, spilled) =
                    spill_content(artifacts_dir, "tool", &output, "text/plain");
                TabEvent::ToolDone {
                    call_id,
                    name,
                    output: preview,
                    is_error,
                    duration_ms,
                    exit_code,
                    artifact: spilled,
                }
            } else {
                TabEvent::ToolDone {
                    call_id,
                    name,
                    output,
                    is_error,
                    duration_ms,
                    exit_code,
                    artifact,
                }
            }
        }
        TabEvent::FileDiff {
            call_id,
            path,
            unified_diff,
            state,
            artifact,
            added,
            removed,
        } => {
            if artifact.is_none() && unified_diff.len() > ARTIFACT_SPILL_THRESHOLD_BYTES {
                let (preview, spilled) =
                    spill_content(artifacts_dir, "diff", &unified_diff, "text/x-diff");
                TabEvent::FileDiff {
                    call_id,
                    path,
                    unified_diff: preview,
                    state,
                    artifact: spilled,
                    added,
                    removed,
                }
            } else {
                TabEvent::FileDiff {
                    call_id,
                    path,
                    unified_diff,
                    state,
                    artifact,
                    added,
                    removed,
                }
            }
        }
        other => other,
    }
}

/// Write `content` to `<artifacts_dir>/<id>` and return `(truncated_preview, Some(ArtifactRef))`.
pub(crate) fn spill_content(
    artifacts_dir: &Path,
    prefix: &str,
    content: &str,
    mime: &str,
) -> (String, Option<ArtifactRef>) {
    let seq = ARTIFACT_SEQ.fetch_add(1, Ordering::Relaxed);
    let ext = if mime == "text/x-diff" { "diff" } else { "txt" };
    let id = format!("{prefix}-{}-{seq}.{ext}", now_unix_ms());
    let preview = truncate_utf8_preview(content, ARTIFACT_PREVIEW_BYTES);
    let bytes = u64::try_from(content.len()).unwrap_or(u64::MAX);
    if bytes > MAX_TAB_ARTIFACT_BYTES {
        return (preview, None);
    }
    if std::fs::create_dir_all(artifacts_dir).is_ok()
        && std::fs::write(artifacts_dir.join(&id), content).is_ok()
    {
        prune_tab_artifacts(
            artifacts_dir,
            &id,
            MAX_TAB_ARTIFACT_BYTES,
            ARTIFACT_TTL,
            std::time::SystemTime::now(),
        );
        (
            preview,
            Some(ArtifactRef {
                id,
                bytes,
                mime: mime.to_owned(),
            }),
        )
    } else {
        (preview, None)
    }
}

/// Enforce the per-tab spill budget: drop spills older than `ttl`, then the oldest spills until
/// the total fits `max_total_bytes`. `keep` (the spill just written) is never removed.
pub(crate) fn prune_tab_artifacts(
    artifacts_dir: &Path,
    keep: &str,
    max_total_bytes: u64,
    ttl: std::time::Duration,
    now: std::time::SystemTime,
) {
    let Ok(rd) = std::fs::read_dir(artifacts_dir) else {
        return;
    };
    let mut spills: Vec<(std::time::SystemTime, String, u64)> = Vec::new();
    for entry in rd.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if !SPILL_PREFIXES.iter().any(|p| name.starts_with(p)) {
            continue;
        }
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if !meta.is_file() {
            continue;
        }
        let mtime = meta.modified().unwrap_or(now);
        let expired = now.duration_since(mtime).is_ok_and(|age| age > ttl);
        if expired && name != keep {
            let _ = std::fs::remove_file(entry.path());
            continue;
        }
        spills.push((mtime, name, meta.len()));
    }
    let mut total: u64 = spills.iter().map(|(_, _, len)| *len).sum();
    if total <= max_total_bytes {
        return;
    }
    spills.sort();
    for (_, name, len) in spills {
        if total <= max_total_bytes {
            break;
        }
        if name == keep {
            continue;
        }
        if std::fs::remove_file(artifacts_dir.join(&name)).is_ok() {
            total = total.saturating_sub(len);
        }
    }
}

/// MIME type for an artifact file name served over HTTP.
pub(crate) fn artifact_mime(artifact_id: &str) -> &'static str {
    let ext = Path::new(artifact_id)
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    match ext.as_str() {
        "diff" | "patch" => "text/x-diff",
        "txt" | "log" => "text/plain; charset=utf-8",
        "md" => "text/markdown; charset=utf-8",
        "json" => "application/json",
        _ => "application/octet-stream",
    }
}

fn truncate_utf8_preview(content: &str, max_bytes: usize) -> String {
    if content.len() <= max_bytes {
        return content.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !content.is_char_boundary(end) {
        end -= 1;
    }
    let slice = content.get(..end).unwrap_or("");
    format!("{slice}\n... [truncated; full output in artifact]")
}

#[cfg(test)]
mod tests {
    use super::*;
    use hrn_edge_ipc::DiagnosticSeverity;

    #[test]
    fn monotonic_seq_persists_across_generations_and_replays_after_seq() {
        let dir = std::env::temp_dir().join(format!(
            "hrn-tab-events-test-{}-{}",
            std::process::id(),
            now_unix_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let store = TabEventStore::open(&dir).expect("open store");

        let e1 = store
            .append(
                "tab_1",
                EventMeta {
                    generation: 1,
                    turn_id: Some("t1"),
                    step_id: None,
                    sub_id: None,
                },
                TabEvent::TurnStart {
                    turn_id: "t1".to_owned(),
                    user_text: "hello".to_owned(),
                    client_msg_id: Some("cm_1".to_owned()),
                },
            )
            .expect("append e1");
        assert_eq!(e1.seq, 1);
        assert_eq!(e1.generation, 1);

        let e2 = store
            .append(
                "tab_1",
                EventMeta {
                    generation: 2,
                    turn_id: Some("t1"),
                    step_id: Some("s1"),
                    sub_id: None,
                },
                TabEvent::Diagnostic {
                    severity: DiagnosticSeverity::Info,
                    message: "switched".to_owned(),
                    artifact: None,
                },
            )
            .expect("append e2");
        assert_eq!(
            e2.seq, 2,
            "seq must remain strictly monotonic across generations"
        );
        assert_eq!(e2.generation, 2);

        // Re-open fresh handle from disk and verify seq continuity and `after_seq` replay.
        drop(store);
        let reopened = TabEventStore::open(&dir).expect("reopen store");
        assert_eq!(reopened.last_seq("tab_1"), 2);
        let e3 = reopened
            .append(
                "tab_1",
                EventMeta {
                    generation: 2,
                    turn_id: Some("t1"),
                    step_id: None,
                    sub_id: None,
                },
                TabEvent::TurnDone {
                    turn_id: "t1".to_owned(),
                    model: Some("gpt-5".to_owned()),
                    text: "done".to_owned(),
                    usage: None,
                    context_window: Some(200_000),
                    context_used: None,
                },
            )
            .expect("append e3");
        assert_eq!(e3.seq, 3);

        let replayed = reopened
            .read_after("tab_1", 1, DEFAULT_REPLAY_LIMIT)
            .expect("replay");
        assert_eq!(replayed.len(), 2);
        assert_eq!(replayed[0].seq, 2);
        assert_eq!(replayed[1].seq, 3);
        assert_eq!(replayed[0].step_id.as_deref(), Some("s1"));

        reopened.delete_tab("tab_1").expect("delete");
        assert_eq!(reopened.last_seq("tab_1"), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn gc_tab_events_dry_run_is_readonly_and_apply_prunes_orphans_with_checkpoint() {
        let dir = std::env::temp_dir().join(format!(
            "hrn-tab-gc-test-{}-{}",
            std::process::id(),
            now_unix_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);

        let empty_active = HashSet::new();
        // Missing file -> zero report without creating tab_events.sqlite.
        assert_eq!(
            gc_tab_events(&dir, &empty_active, false).expect("dry-run missing"),
            TabEventsGcReport::default()
        );
        assert!(!dir.join(TAB_EVENTS_FILENAME).exists());

        let store = TabEventStore::open(&dir).expect("open");
        // Live tab with persisted cursor.
        let cursor = TranscriptCursor {
            path: "/tmp/live.jsonl".to_owned(),
            offset: 10,
            generation: 1,
            state_json: "{}".to_owned(),
        };
        store
            .commit_transcript_batch(
                "tab_live",
                vec![TranscriptEntry {
                    uuid: Some("u-live".to_owned()),
                    events: vec![(
                        Some("t1".to_owned()),
                        TabEvent::TurnDone {
                            turn_id: "t1".to_owned(),
                            model: Some("gpt-5".to_owned()),
                            text: "live".to_owned(),
                            usage: None,
                            context_window: None,
                            context_used: None,
                        },
                    )],
                }],
                &cursor,
            )
            .expect("commit live");
        // Orphan tab whose cursor was already deleted.
        store
            .append(
                "tab_orphan",
                EventMeta::default(),
                TabEvent::TurnDone {
                    turn_id: "t-orphan".to_owned(),
                    model: None,
                    text: "orphan payload".to_owned(),
                    usage: None,
                    context_window: None,
                    context_used: None,
                },
            )
            .expect("append orphan");
        drop(store);

        let dry = gc_tab_events(&dir, &empty_active, false).expect("dry-run");
        assert_eq!(dry.orphan_tabs, 1);
        assert_eq!(dry.orphan_rows, 1);
        assert!(dry.orphan_bytes > 0);
        assert!(!dry.checkpointed);

        let reopened = TabEventStore::open(&dir).expect("reopen after dry-run");
        assert_eq!(
            reopened.last_seq("tab_orphan"),
            1,
            "dry-run must not delete orphan rows"
        );
        drop(reopened);

        let applied = gc_tab_events(&dir, &empty_active, true).expect("apply");
        assert_eq!(applied.orphan_tabs, 1);
        assert_eq!(applied.orphan_rows, 1);
        assert!(applied.checkpointed);

        let reopened = TabEventStore::open(&dir).expect("reopen after apply");
        assert_eq!(reopened.last_seq("tab_orphan"), 0);
        assert_eq!(reopened.last_seq("tab_live"), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn gc_tab_events_preserves_live_structured_tab_without_transcript_cursor() {
        let dir = std::env::temp_dir().join(format!(
            "hrn-tab-gc-structured-{}-{}",
            std::process::id(),
            now_unix_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);

        let store = TabEventStore::open(&dir).expect("open");
        // Live structured tab has events in tab_events but NO row in pty_transcript_cursors.
        store
            .append(
                "tab_structured_live",
                EventMeta::default(),
                TabEvent::TurnDone {
                    turn_id: "t-struct".to_owned(),
                    model: Some("claude-sonnet".to_owned()),
                    text: "live structured response".to_owned(),
                    usage: None,
                    context_window: None,
                    context_used: None,
                },
            )
            .expect("append structured");
        assert!(
            store
                .load_transcript_cursor("tab_structured_live")
                .is_none()
        );

        // Dead tab has neither cursor nor active entry.
        store
            .append(
                "tab_dead",
                EventMeta::default(),
                TabEvent::TurnDone {
                    turn_id: "t-dead".to_owned(),
                    model: None,
                    text: "dead payload".to_owned(),
                    usage: None,
                    context_window: None,
                    context_used: None,
                },
            )
            .expect("append dead");
        drop(store);

        let active: HashSet<String> = ["tab_structured_live".to_owned()].into();
        let dry = gc_tab_events(&dir, &active, false).expect("dry-run");
        assert_eq!(dry.orphan_tabs, 1);
        assert_eq!(dry.orphan_rows, 1);
        assert!(!dry.checkpointed);

        let applied = gc_tab_events(&dir, &active, true).expect("apply");
        assert_eq!(applied.orphan_tabs, 1);
        assert_eq!(applied.orphan_rows, 1);
        assert!(applied.checkpointed);

        let reopened = TabEventStore::open(&dir).expect("reopen");
        assert_eq!(
            reopened.last_seq("tab_structured_live"),
            1,
            "live structured tab events must not be deleted without pty_transcript_cursors"
        );
        assert_eq!(reopened.last_seq("tab_dead"), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn oversized_tool_output_spills_to_artifact_ref() {
        let dir = std::env::temp_dir().join(format!(
            "hrn-tab-spill-test-{}-{}",
            std::process::id(),
            now_unix_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let big = "x".repeat(ARTIFACT_SPILL_THRESHOLD_BYTES + 1024);
        let ev = apply_artifact_spills(
            &dir,
            TabEvent::ToolDone {
                call_id: "c1".to_owned(),
                name: "bash".to_owned(),
                output: big.clone(),
                is_error: false,
                duration_ms: Some(12),
                exit_code: Some(0),
                artifact: None,
            },
        );
        match ev {
            TabEvent::ToolDone {
                output,
                artifact: Some(art),
                ..
            } => {
                assert!(output.len() < big.len());
                assert_eq!(art.bytes, u64::try_from(big.len()).unwrap_or(0));
                assert_eq!(art.mime, "text/plain");
                let on_disk = std::fs::read_to_string(dir.join(&art.id)).expect("read artifact");
                assert_eq!(on_disk, big);
            }
            other => panic!("expected spilled ToolDone, got {other:?}"),
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn prune_orphaned_tabs_removes_dead_tabs_and_preserves_active_tabs() {
        let store = TabEventStore::open_in_memory().expect("open store");
        let diag = |msg: &str| TabEvent::Diagnostic {
            severity: DiagnosticSeverity::Info,
            message: msg.to_owned(),
            artifact: None,
        };
        for tab in ["tab_0", "tab_1", "tab_2", "tab_dead_a", "tab_dead_b"] {
            store
                .append(tab, EventMeta::default(), diag(tab))
                .expect("append");
        }
        // Also seed a transcript cursor for a dead tab to verify full cleanup.
        store
            .commit_transcript_batch(
                "tab_dead_b",
                vec![TranscriptEntry {
                    uuid: Some("u1".into()),
                    events: vec![(None, diag("tr"))],
                }],
                &TranscriptCursor {
                    path: "/tmp/t.jsonl".into(),
                    offset: 10,
                    generation: 1,
                    state_json: "{}".into(),
                },
            )
            .expect("commit cursor");

        let active: HashSet<String> = ["tab_0".to_owned(), "tab_2".to_owned()].into();
        let pruned = store.prune_orphaned_tabs(&active).expect("prune");
        assert_eq!(pruned, 3);

        assert_eq!(store.last_seq("tab_0"), 1);
        assert_eq!(store.last_seq("tab_2"), 1);
        assert_eq!(store.last_seq("tab_1"), 0);
        assert_eq!(store.last_seq("tab_dead_a"), 0);
        assert_eq!(store.last_seq("tab_dead_b"), 0);
        assert!(store.load_transcript_cursor("tab_dead_b").is_none());
        assert_eq!(
            store
                .read_latest_after("tab_0", 0, DEFAULT_REPLAY_LIMIT)
                .expect("read tab_0")
                .len(),
            1
        );
    }

    #[test]
    fn bounded_compaction_and_tail_replay_preserve_monotonic_seq() {
        let dir = std::env::temp_dir().join(format!(
            "hrn-tab-compact-test-{}-{}",
            std::process::id(),
            now_unix_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let store = TabEventStore::open_with_retention(&dir, 50).expect("open store");
        for i in 1..=120u64 {
            let env = store
                .append(
                    "tab_0",
                    EventMeta::default(),
                    TabEvent::Diagnostic {
                        severity: DiagnosticSeverity::Info,
                        message: format!("ev-{i}"),
                        artifact: None,
                    },
                )
                .expect("append");
            assert_eq!(env.seq, i);
        }
        assert_eq!(store.last_seq("tab_0"), 120);

        // Tail replay returns only the latest 50 rows in ascending seq order.
        let latest = store
            .read_latest_after("tab_0", 0, 50)
            .expect("read latest");
        assert_eq!(latest.len(), 50);
        assert_eq!(latest.first().map(|e| e.seq), Some(71));
        assert_eq!(latest.last().map(|e| e.seq), Some(120));

        // Incremental cursor resume still returns the exact suffix.
        let suffix = store
            .read_latest_after("tab_0", 115, 50)
            .expect("read suffix");
        assert_eq!(
            suffix.iter().map(|e| e.seq).collect::<Vec<_>>(),
            vec![116, 117, 118, 119, 120]
        );

        // Reopen from disk after compaction: MAX(seq) stays 120 and next append is 121.
        let _ = store.compact_tab("tab_0", 50).expect("compact");
        drop(store);
        let reopened = TabEventStore::open_with_retention(&dir, 50).expect("reopen");
        assert_eq!(reopened.last_seq("tab_0"), 120);
        let next = reopened
            .append(
                "tab_0",
                EventMeta::default(),
                TabEvent::Diagnostic {
                    severity: DiagnosticSeverity::Info,
                    message: "ev-121".into(),
                    artifact: None,
                },
            )
            .expect("append after reopen");
        assert_eq!(next.seq, 121);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
