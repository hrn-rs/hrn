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
use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

/// Filename inside the daemon `data_dir` storing persisted structured tab events.
pub(crate) const TAB_EVENTS_FILENAME: &str = "tab_events.sqlite";
/// Threshold above which `ToolDone.output` or `FileDiff.unified_diff` spills into an artifact file.
pub(crate) const ARTIFACT_SPILL_THRESHOLD_BYTES: usize = 32 * 1024;
/// Maximum preview bytes kept inline when a payload spills into an artifact file.
const ARTIFACT_PREVIEW_BYTES: usize = 4 * 1024;
/// Default maximum rows returned in a single `read_after` replay batch.
pub(crate) const DEFAULT_REPLAY_LIMIT: usize = 5_000;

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
}

impl TabEventStore {
    /// Open or create `<data_dir>/tab_events.sqlite` in WAL mode.
    pub(crate) fn open(data_dir: &Path) -> Result<Self> {
        std::fs::create_dir_all(data_dir).map_err(|e| {
            HrnError::Store(format!("create data dir `{}`: {e}", data_dir.display()))
        })?;
        let path = data_dir.join(TAB_EVENTS_FILENAME);
        let conn = Connection::open(&path)
            .map_err(|e| HrnError::Store(format!("open `{}`: {e}", path.display())))?;
        Self::init_conn(conn)
    }

    /// Open an isolated in-memory store (fallback if disk open fails and for unit tests).
    pub(crate) fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()
            .map_err(|e| HrnError::Store(format!("open in-memory tab_events store: {e}")))?;
        Self::init_conn(conn)
    }

    fn init_conn(conn: Connection) -> Result<Self> {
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
        Ok(Self {
            conn: Mutex::new(conn),
            seq_cache: Mutex::new(HashMap::new()),
        })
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

    /// Delete persisted events for `tab_id` (used when cleaning up closed ephemeral tabs if desired).
    #[cfg(test)]
    pub(crate) fn delete_tab(&self, tab_id: &str) -> Result<()> {
        let conn = lock_unpoisoned(&self.conn);
        conn.execute("DELETE FROM tab_events WHERE tab_id = ?1", params![tab_id])
            .map_err(|e| HrnError::Store(format!("delete tab_events for `{tab_id}`: {e}")))?;
        lock_unpoisoned(&self.seq_cache).remove(tab_id);
        Ok(())
    }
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
    if std::fs::create_dir_all(artifacts_dir).is_ok()
        && std::fs::write(artifacts_dir.join(&id), content).is_ok()
    {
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
}
