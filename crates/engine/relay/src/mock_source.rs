//! Local in-memory / JSONL-file loopback adapter (`LoopbackMockSource`) implementing [`ChatSource`]
//! for deterministic end-to-end integration testing and offline dry-runs.

use crate::source::{
    ChatEventStream, ChatSource, ClaimOutcome, IncomingChatEvent, PostReplyRequest,
    PostReplyResult, ThreadContext, ThreadMessage,
};
use hrn_edge_rt::lock_unpoisoned;
use hrn_kernel::{BoxFuture, CancelFlag, HrnError, Result};
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

#[derive(Default)]
struct MockState {
    events: VecDeque<IncomingChatEvent>,
    threads: HashMap<String, ThreadContext>,
    pre_claimed: HashSet<(String, String)>,
    claimed_leases: HashMap<(String, String), String>,
    posted_replies: Vec<PostReplyRequest>,
    next_msg_seq: u64,
}

/// Deterministic loopback [`ChatSource`] backed by in-memory queues (or loaded from a JSONL file).
#[derive(Clone)]
pub struct LoopbackMockSource {
    id: String,
    state: Arc<Mutex<MockState>>,
}

impl LoopbackMockSource {
    /// Create an empty mock source with identifier `id`.
    #[must_use]
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            state: Arc::new(Mutex::new(MockState::default())),
        }
    }

    /// Load queued [`IncomingChatEvent`]s from a local JSONL file (one JSON object per non-empty line).
    pub fn from_jsonl_file(id: impl Into<String>, path: &Path) -> Result<Self> {
        let source = Self::new(id);
        let raw = std::fs::read_to_string(path).map_err(|e| {
            HrnError::Io(format!("read mock events file `{}`: {e}", path.display()))
        })?;
        for (idx, line) in raw.lines().enumerate() {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            let mut ev: IncomingChatEvent = serde_json::from_str(trimmed).map_err(|e| {
                HrnError::Config(format!(
                    "parse mock event line {} in `{}`: {e}",
                    idx + 1,
                    path.display()
                ))
            })?;
            if ev.source_id.trim().is_empty() {
                ev.source_id.clone_from(&source.id);
            }
            source.push_event(ev);
        }
        Ok(source)
    }

    /// Enqueue an incoming event and append it to the local thread history.
    pub fn push_event(&self, mut event: IncomingChatEvent) {
        if event.source_id.trim().is_empty() {
            event.source_id.clone_from(&self.id);
        }
        let mut st = lock_unpoisoned(&self.state);
        let entry = st
            .threads
            .entry(event.thread_id.clone())
            .or_insert_with(|| ThreadContext {
                thread_id: event.thread_id.clone(),
                title: event.title.clone(),
                labels: event.labels.clone(),
                messages: Vec::new(),
            });
        if entry.title.is_none() {
            entry.title.clone_from(&event.title);
        }
        entry.messages.push(ThreadMessage {
            message_id: event.message_id.clone(),
            author_id: event.author_id.clone(),
            author_name: event.author_name.clone(),
            body: event.body.clone(),
            timestamp_ms: event.timestamp_ms,
        });
        st.events.push_back(event);
    }

    /// Seed explicit historical thread context.
    pub fn set_thread(&self, ctx: ThreadContext) {
        lock_unpoisoned(&self.state)
            .threads
            .insert(ctx.thread_id.clone(), ctx);
    }

    /// Mark `(thread_id, event_id)` as already claimed by another worker (for lease conflict tests).
    pub fn pre_claim(&self, thread_id: &str, event_id: &str) {
        lock_unpoisoned(&self.state)
            .pre_claimed
            .insert((thread_id.to_owned(), event_id.to_owned()));
    }

    /// Snapshot every reply published through [`ChatSource::post_reply`].
    #[must_use]
    pub fn posted_replies(&self) -> Vec<PostReplyRequest> {
        lock_unpoisoned(&self.state).posted_replies.clone()
    }
}

impl ChatSource for LoopbackMockSource {
    fn id(&self) -> &str {
        &self.id
    }

    fn subscribe_events(
        &self,
        last_event_id: Option<String>,
        cancel: CancelFlag,
    ) -> BoxFuture<Result<ChatEventStream>> {
        let state = Arc::clone(&self.state);
        let stream_cancel = cancel.child();
        Box::pin(async move {
            let drained: Vec<IncomingChatEvent> = {
                let mut st = lock_unpoisoned(&state);
                let mut all: Vec<IncomingChatEvent> = st.events.drain(..).collect();
                if let Some(after_id) = last_event_id.as_deref()
                    && let Some(pos) = all.iter().position(|e| e.event_id == after_id)
                {
                    all = all.split_off(pos + 1);
                }
                all
            };
            let (tx, rx) = mpsc::channel(drained.len().max(16));
            tokio::spawn(async move {
                for ev in drained {
                    if tx.send(Ok(ev)).await.is_err() {
                        break;
                    }
                }
            });
            Ok(ChatEventStream::new(rx, stream_cancel))
        })
    }

    fn fetch_thread(&self, thread_id: &str, limit: usize) -> BoxFuture<Result<ThreadContext>> {
        let tid = thread_id.to_owned();
        let ctx = {
            let st = lock_unpoisoned(&self.state);
            let mut base = st
                .threads
                .get(&tid)
                .cloned()
                .unwrap_or_else(|| ThreadContext {
                    thread_id: tid.clone(),
                    ..ThreadContext::default()
                });
            if base.messages.len() > limit {
                let start = base.messages.len().saturating_sub(limit);
                base.messages = base.messages.split_off(start);
            }
            base
        };
        Box::pin(async move { Ok(ctx) })
    }

    fn claim_reply(
        &self,
        thread_id: &str,
        event_id: &str,
        _lease_ttl_secs: u64,
    ) -> BoxFuture<Result<ClaimOutcome>> {
        let key = (thread_id.to_owned(), event_id.to_owned());
        let outcome = {
            let mut st = lock_unpoisoned(&self.state);
            if st.pre_claimed.contains(&key) {
                ClaimOutcome::AlreadyClaimed {
                    owner: Some("other-relay".to_owned()),
                }
            } else {
                let lease_id = format!("mock_lease_{}", key.1);
                st.claimed_leases.insert(key, lease_id.clone());
                ClaimOutcome::Claimed { lease_id }
            }
        };
        Box::pin(async move { Ok(outcome) })
    }

    fn post_reply(&self, req: PostReplyRequest) -> BoxFuture<Result<PostReplyResult>> {
        let message_id = {
            let mut st = lock_unpoisoned(&self.state);
            st.next_msg_seq = st.next_msg_seq.saturating_add(1);
            let msg_id = format!("mock_reply_{}", st.next_msg_seq);
            st.posted_replies.push(req);
            msg_id
        };
        Box::pin(async move { Ok(PostReplyResult { message_id }) })
    }
}
