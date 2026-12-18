//! `MuxManager` glue for PTY transcript events and tab artifact reads.

use super::{MuxManager, TabEntry};
use crate::event_store::artifact_mime;
use crate::pty_transcript::{
    TRANSCRIPT_POLL_INTERVAL, TabTranscriptTail, TailTarget, poll_transcript, transcript_source,
};
use hrn_edge_ipc::{TabArtifact, TabEvent, TabEventEnvelope, is_valid_artifact_id};
use hrn_edge_rt::lock_unpoisoned;
use hrn_kernel::{HrnError, Result};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::sync::broadcast;

/// Live fan-out capacity per PTY tab event stream.
const PTY_EVENT_CAPACITY: usize = 256;

type TailSlots = HashMap<String, Option<TabTranscriptTail>>;

impl MuxManager {
    /// Start the background PTY transcript tailer (idempotent).
    pub(super) fn ensure_transcript_tailer(self: &Arc<Self>) {
        if self
            .transcript_tailer_started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        if tokio::runtime::Handle::try_current().is_err() {
            self.transcript_tailer_started
                .store(false, Ordering::Release);
            return;
        }
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut slots: TailSlots = HashMap::new();
            loop {
                tokio::time::sleep(TRANSCRIPT_POLL_INTERVAL).await;
                let Some(mgr) = weak.upgrade() else {
                    break;
                };
                if mgr.shutting_down.load(Ordering::Acquire) {
                    break;
                }
                slots = mgr.transcript_tick(slots).await;
            }
        });
    }

    async fn transcript_tick(self: &Arc<Self>, mut slots: TailSlots) -> TailSlots {
        let targets = self.transcript_tail_targets();
        slots.retain(|tab_id, _| targets.iter().any(|t| &t.tab_id == tab_id));
        let Some(store) = self.event_store.clone() else {
            return slots;
        };
        if targets.is_empty() {
            return slots;
        }
        let joined = tokio::task::spawn_blocking(move || {
            let mut published = Vec::new();
            for target in &targets {
                let slot = slots.entry(target.tab_id.clone()).or_insert(None);
                if let Ok(envs) = poll_transcript(&store, slot, target)
                    && !envs.is_empty()
                {
                    published.push((target.tab_id.clone(), envs));
                }
            }
            (slots, published)
        })
        .await;
        let Ok((slots, published)) = joined else {
            return HashMap::new();
        };
        for (tab_id, envs) in published {
            self.publish_transcript_events(&tab_id, envs);
        }
        slots
    }

    fn transcript_tail_targets(&self) -> Vec<TailTarget> {
        let guard = lock_unpoisoned(&self.state);
        guard.tabs.values().filter_map(transcript_target).collect()
    }

    fn publish_transcript_events(&self, tab_id: &str, envs: Vec<TabEventEnvelope>) {
        let max_seq = envs.iter().map(|e| e.seq).max().unwrap_or(0);
        self.track_pty_turns(tab_id, &envs);
        let tx = lock_unpoisoned(&self.pty_event_txs).get(tab_id).cloned();
        if let Some(tx) = tx {
            for env in envs {
                let _ = tx.send(env);
            }
        }
        let mut guard = lock_unpoisoned(&self.state);
        if let Some(tab) = guard.tabs.get_mut(tab_id) {
            tab.dto.last_seq = tab.dto.last_seq.max(max_seq);
        }
    }

    /// Persist (when an event store is configured) and broadcast a synthetic PTY lifecycle event
    /// such as an AGY screen-detected tool permission prompt.
    pub(super) fn publish_pty_event(&self, tab_id: &str, generation: u64, event: TabEvent) {
        let meta = crate::event_store::EventMeta {
            generation,
            ..Default::default()
        };
        let env = self.append_tab_event(tab_id, meta, event);
        let max_seq = env.seq;
        let tx = lock_unpoisoned(&self.pty_event_txs).get(tab_id).cloned();
        if let Some(tx) = tx {
            let _ = tx.send(env);
        }
        let mut guard = lock_unpoisoned(&self.state);
        if let Some(tab) = guard.tabs.get_mut(tab_id) {
            tab.dto.last_seq = tab.dto.last_seq.max(max_seq);
        }
    }

    fn track_pty_turns(&self, tab_id: &str, envs: &[TabEventEnvelope]) {
        let mut running = lock_unpoisoned(&self.pty_running_turns);
        for env in envs {
            match &env.event {
                TabEvent::TurnStart { turn_id, .. } => {
                    running.insert(tab_id.to_owned(), turn_id.clone());
                }
                TabEvent::TurnDone { turn_id, .. } | TabEvent::TurnError { turn_id, .. }
                    if running.get(tab_id) == Some(turn_id) =>
                {
                    running.remove(tab_id);
                }
                _ => {}
            }
        }
    }

    /// Live receiver for a non-structured tab. It closes when the tab closes, also for tabs whose
    /// driver has no transcript to tail and so never publish.
    pub(super) fn pty_live_subscribe(
        &self,
        tab: &TabEntry,
    ) -> broadcast::Receiver<TabEventEnvelope> {
        let mut txs = lock_unpoisoned(&self.pty_event_txs);
        let tx = txs
            .entry(tab.dto.id.clone())
            .or_insert_with(|| broadcast::channel(PTY_EVENT_CAPACITY).0);
        tx.subscribe()
    }

    /// Drop live subscribers, persisted tail cursor, and `tab_events` rows of a closed tab.
    pub(super) fn forget_transcript_tab(&self, tab_id: &str) {
        lock_unpoisoned(&self.pty_event_txs).remove(tab_id);
        lock_unpoisoned(&self.pty_running_turns).remove(tab_id);
        if let Some(store) = &self.event_store {
            store.delete_transcript_state(tab_id);
            let _ = store.delete_tab(tab_id);
        }
    }

    pub(super) async fn read_tab_artifact_inner(
        &self,
        tab_id: &str,
        artifact_id: &str,
    ) -> Result<TabArtifact> {
        if !is_valid_artifact_id(artifact_id) {
            return Err(HrnError::Config(format!(
                "invalid artifact id `{artifact_id}`"
            )));
        }
        let dir: PathBuf = {
            let guard = lock_unpoisoned(&self.state);
            guard
                .tabs
                .get(tab_id)
                .map(|t| t.artifacts_dir.clone())
                .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{tab_id}`")))?
        };
        let path = dir.join(artifact_id);
        let meta = tokio::fs::symlink_metadata(&path)
            .await
            .map_err(|_| HrnError::NotFound(format!("unknown artifact `{artifact_id}`")))?;
        if !meta.is_file() {
            return Err(HrnError::NotFound(format!(
                "unknown artifact `{artifact_id}`"
            )));
        }
        let bytes = tokio::fs::read(&path)
            .await
            .map_err(|e| HrnError::Io(format!("read artifact `{artifact_id}`: {e}")))?;
        Ok(TabArtifact {
            mime: artifact_mime(artifact_id).to_owned(),
            bytes,
        })
    }
}

fn transcript_target(tab: &TabEntry) -> Option<TailTarget> {
    if tab.backing.as_structured().is_some() {
        return None;
    }
    let source = transcript_source(tab.dto.driver)?;
    let path = tab
        .dto
        .transcript_path
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    Some(TailTarget {
        tab_id: tab.dto.id.clone(),
        source,
        path: PathBuf::from(path),
        generation: tab.pane_gen,
        artifacts_dir: tab.artifacts_dir.clone(),
        launch_model: tab.dto.model.clone(),
        cwd: tab.cwd.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::super::MuxBackendHandle;
    use super::super::tests::{insert_virtual_tab, make_test_manager};
    use crate::event_store::ARTIFACT_SPILL_THRESHOLD_BYTES;
    use hrn_edge_ipc::{
        AgentDriverKind, MuxBackend, MuxConfigDto, TabEvent, TabEventEnvelope, TabRole,
    };
    use hrn_edge_rt::lock_unpoisoned;
    use hrn_kernel::HrnError;
    use serde_json::json;
    use std::io::Write as _;
    use std::path::Path;
    use std::time::Duration;
    use tokio::sync::broadcast;

    fn append(path: &Path, value: &serde_json::Value) {
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .expect("open transcript");
        writeln!(f, "{value}").expect("append");
    }

    async fn next_durable(rx: &mut broadcast::Receiver<TabEventEnvelope>) -> TabEventEnvelope {
        tokio::time::timeout(Duration::from_secs(10), rx.recv())
            .await
            .expect("live event timeout")
            .expect("live channel open")
    }

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "end-to-end PTY transcript tail: live stream, artifacts, replay, and close"
    )]
    async fn pty_claude_transcript_streams_events_and_serves_artifacts() {
        let (mgr, base) = make_test_manager("pty-transcript", MuxConfigDto::default());
        let work_dir = base.join("work");
        insert_virtual_tab(
            &mgr,
            "tab_5",
            5,
            None,
            TabRole::Session,
            AgentDriverKind::Claude,
            &work_dir,
        );
        let transcript = base.join("claude-projects").join("sess-1.jsonl");
        std::fs::create_dir_all(transcript.parent().expect("parent")).expect("mkdir");
        append(
            &transcript,
            &json!({"type": "user", "uuid": "u1", "timestamp": "2026-01-01T00:00:00Z",
                    "message": {"role": "user", "content": "list files"}}),
        );
        {
            let mut guard = lock_unpoisoned(&mgr.state);
            let tab = guard.tabs.get_mut("tab_5").expect("tab");
            tab.dto.transcript_path = Some(transcript.to_string_lossy().into_owned());
        }
        let handle = MuxBackendHandle(std::sync::Arc::clone(&mgr));
        let mut att = handle
            .subscribe_tab_events("tab_5".to_owned(), 0)
            .await
            .expect("subscribe");
        assert!(att.replay.is_empty(), "{:?}", att.replay);
        mgr.ensure_transcript_tailer();

        let first = next_durable(&mut att.live_rx).await;
        assert_eq!(first.seq, 1);
        assert_eq!(first.turn_id.as_deref(), Some("u1"));
        assert!(matches!(
            first.event,
            TabEvent::TurnStart { ref user_text, .. } if user_text == "list files"
        ));

        let big = "z".repeat(ARTIFACT_SPILL_THRESHOLD_BYTES + 100);
        append(
            &transcript,
            &json!({"type": "assistant", "uuid": "a1", "timestamp": "2026-01-01T00:00:01Z",
            "message": {"role": "assistant", "content": [
                {"type": "tool_use", "id": "t1", "name": "Bash", "input": {"command": "ls"}}
            ]}}),
        );
        append(
            &transcript,
            &json!({"type": "user", "uuid": "u2", "timestamp": "2026-01-01T00:00:03Z",
            "message": {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "t1", "content": big}
            ]}}),
        );
        let start = next_durable(&mut att.live_rx).await;
        assert!(matches!(start.event, TabEvent::ToolStart { ref name, .. } if name == "Bash"));
        let done = next_durable(&mut att.live_rx).await;
        let art = match done.event {
            TabEvent::ToolDone {
                artifact: Some(art),
                duration_ms,
                ..
            } => {
                assert_eq!(duration_ms, Some(2000));
                art
            }
            other => panic!("expected spilled ToolDone, got {other:?}"),
        };
        let fetched = handle
            .read_tab_artifact("tab_5".to_owned(), art.id.clone())
            .await
            .expect("artifact");
        assert_eq!(fetched.bytes, big.as_bytes());
        assert!(fetched.mime.starts_with("text/plain"));
        assert!(matches!(
            handle
                .read_tab_artifact("tab_5".to_owned(), "../tab_events.sqlite".to_owned())
                .await,
            Err(HrnError::Config(_))
        ));
        assert!(matches!(
            handle
                .read_tab_artifact("tab_5".to_owned(), "tool-missing.txt".to_owned())
                .await,
            Err(HrnError::NotFound(_))
        ));
        assert!(matches!(
            handle
                .read_tab_artifact("tab_404".to_owned(), art.id.clone())
                .await,
            Err(HrnError::NotFound(_))
        ));

        let replay = handle
            .subscribe_tab_events("tab_5".to_owned(), 1)
            .await
            .expect("resubscribe")
            .replay;
        assert_eq!(replay.iter().map(|e| e.seq).collect::<Vec<_>>(), vec![2, 3]);
        assert_eq!(
            lock_unpoisoned(&mgr.state)
                .tabs
                .get("tab_5")
                .map(|t| t.dto.last_seq),
            Some(3)
        );

        handle.close_tab("tab_5".to_owned()).await.expect("close");
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(5), att.live_rx.recv()).await,
            Ok(Err(broadcast::error::RecvError::Closed))
        ));
        let store = mgr.event_store.as_ref().expect("store");
        assert!(store.load_transcript_cursor("tab_5").is_none());
        assert_eq!(
            store.last_seq("tab_5"),
            0,
            "closing a tab must delete its tab_events rows"
        );
        assert_eq!(
            store
                .read_after("tab_5", 0, 100)
                .expect("read after close"),
            Vec::new()
        );
        drop(handle);
        drop(mgr);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn event_stream_without_a_source_stays_open_until_the_tab_closes() {
        let (mgr, base) = make_test_manager("pty-no-source", MuxConfigDto::default());
        let work_dir = base.join("work");
        insert_virtual_tab(
            &mgr,
            "tab_6",
            6,
            None,
            TabRole::Session,
            AgentDriverKind::Shell,
            &work_dir,
        );
        let handle = MuxBackendHandle(std::sync::Arc::clone(&mgr));
        let mut att = handle
            .subscribe_tab_events("tab_6".to_owned(), 0)
            .await
            .expect("subscribe");
        assert!(
            tokio::time::timeout(Duration::from_millis(300), att.live_rx.recv())
                .await
                .is_err(),
            "the live stream of an open tab must not end"
        );
        handle.close_tab("tab_6".to_owned()).await.expect("close");
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(5), att.live_rx.recv()).await,
            Ok(Err(broadcast::error::RecvError::Closed))
        ));
        drop(handle);
        drop(mgr);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn pty_cancel_is_scoped_to_the_transcript_turn() {
        use hrn_edge_ipc::mux_protocol::{TabCancelRequest, TabMutationOutcome};
        let (mgr, base) = make_test_manager("pty-cancel-turn", MuxConfigDto::default());
        insert_virtual_tab(
            &mgr,
            "tab_7",
            7,
            None,
            TabRole::Session,
            AgentDriverKind::Claude,
            &base.join("work"),
        );
        let handle = MuxBackendHandle(std::sync::Arc::clone(&mgr));
        let env = |event: TabEvent| TabEventEnvelope {
            tab_id: "tab_7".to_owned(),
            seq: 1,
            generation: 0,
            timestamp_ms: 0,
            turn_id: None,
            step_id: None,
            sub_id: None,
            event,
        };
        let cancel = |turn: &str| TabCancelRequest {
            turn_id: Some(turn.to_owned()),
        };
        mgr.publish_transcript_events(
            "tab_7",
            vec![env(TabEvent::TurnStart {
                turn_id: "u1".to_owned(),
                user_text: "list files".to_owned(),
                client_msg_id: None,
            })],
        );
        assert_eq!(
            handle
                .cancel_tab_turn("tab_7".to_owned(), cancel("u0"))
                .await
                .expect("stale"),
            TabMutationOutcome::Noop
        );
        // Virtual tabs are ACP-backed: a cancel that passes the turn check hits the ACP refusal.
        assert!(matches!(
            handle
                .cancel_tab_turn("tab_7".to_owned(), cancel("u1"))
                .await,
            Err(HrnError::Config(_))
        ));
        mgr.publish_transcript_events(
            "tab_7",
            vec![env(TabEvent::TurnDone {
                turn_id: "u1".to_owned(),
                model: None,
                text: String::new(),
                usage: None,
                context_window: None,
                context_used: None,
            })],
        );
        assert_eq!(
            handle
                .cancel_tab_turn("tab_7".to_owned(), cancel("u1"))
                .await
                .expect("finished"),
            TabMutationOutcome::Noop
        );
        drop(handle);
        drop(mgr);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn spill_budget_prunes_oldest_and_expired_but_keeps_newest() {
        use crate::event_store::prune_tab_artifacts;
        use std::time::SystemTime;
        let dir = std::env::temp_dir().join(format!(
            "hrn-artifact-budget-{}-{}",
            std::process::id(),
            hrn_edge_ipc::auth::now_unix_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("mkdir");
        for name in ["tool-1-1.txt", "tool-2-2.txt", "diff-3-3.diff"] {
            std::fs::write(dir.join(name), vec![b'a'; 100]).expect("write");
            std::thread::sleep(Duration::from_millis(20));
        }
        std::fs::write(dir.join("sub_1.md"), vec![b'b'; 1000]).expect("write md");
        prune_tab_artifacts(
            &dir,
            "diff-3-3.diff",
            150,
            Duration::from_hours(1),
            SystemTime::now(),
        );
        assert!(!dir.join("tool-1-1.txt").exists());
        assert!(!dir.join("tool-2-2.txt").exists());
        assert!(dir.join("diff-3-3.diff").exists());
        assert!(
            dir.join("sub_1.md").exists(),
            "non-spill files are never pruned"
        );

        let later = SystemTime::now() + Duration::from_hours(48);
        std::fs::write(dir.join("tool-4-4.txt"), b"x").expect("write");
        prune_tab_artifacts(
            &dir,
            "tool-4-4.txt",
            u64::MAX,
            Duration::from_hours(24),
            later,
        );
        assert!(!dir.join("diff-3-3.diff").exists(), "expired spill pruned");
        assert!(dir.join("tool-4-4.txt").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
