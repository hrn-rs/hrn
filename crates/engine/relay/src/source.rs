//! Abstract [`ChatSource`] adapter contract and canonical external chat/tracker DTOs.

use hrn_kernel::{BoxFuture, CancelFlag, Result};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

/// Normalized incoming event emitted by a [`ChatSource`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IncomingChatEvent {
    /// Stable upstream event identifier (used for idempotency & `Last-Event-ID`).
    pub event_id: String,
    /// Owning relay source identifier (`SourceConfig::id`).
    pub source_id: String,
    /// Thread, issue, or conversation identifier.
    pub thread_id: String,
    /// Message or comment identifier within the thread.
    pub message_id: String,
    /// Parent message identifier if this message directly replies to an earlier message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_message_id: Option<String>,
    /// Upstream author identifier.
    pub author_id: String,
    /// Optional human-readable author display name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author_name: Option<String>,
    /// Whether upstream marked the author as a bot/automation account.
    #[serde(default)]
    pub author_is_bot: bool,
    /// Optional thread/issue title.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Message text body (UNTRUSTED external data).
    pub body: String,
    /// Optional issue/thread labels or tags.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub labels: Vec<String>,
    /// Optional workspace hint extracted from tracker metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_hint: Option<String>,
    /// Optional skill hint extracted from tracker metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skill_hint: Option<String>,
    /// Event creation timestamp in Unix milliseconds.
    #[serde(default)]
    pub timestamp_ms: u64,
}

/// One historical message in a fetched thread context.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadMessage {
    /// Upstream message identifier.
    pub message_id: String,
    /// Author identifier.
    pub author_id: String,
    /// Optional display name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author_name: Option<String>,
    /// Message text body.
    pub body: String,
    /// Unix epoch timestamp in milliseconds.
    #[serde(default)]
    pub timestamp_ms: u64,
}

/// Thread/issue context returned by [`ChatSource::fetch_thread`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadContext {
    /// Thread/issue identifier.
    pub thread_id: String,
    /// Optional title.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Thread/issue labels.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub labels: Vec<String>,
    /// Ordered messages (oldest first).
    #[serde(default)]
    pub messages: Vec<ThreadMessage>,
}

/// Result of attempting to acquire an atomic reply lease via [`ChatSource::claim_reply`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ClaimOutcome {
    /// Lease acquired; caller owns the exclusive right to reply for `lease_id`.
    Claimed {
        /// Upstream lease/claim identifier.
        lease_id: String,
    },
    /// Another worker or relay instance already holds the reply lease for this event/thread.
    AlreadyClaimed {
        /// Optional identifier of the current lease holder.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        owner: Option<String>,
    },
}

/// Payload passed to [`ChatSource::post_reply`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PostReplyRequest {
    /// Target thread/issue identifier.
    pub thread_id: String,
    /// Optional parent message identifier to reply under.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to_message_id: Option<String>,
    /// Lease identifier obtained from [`ChatSource::claim_reply`], if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_id: Option<String>,
    /// Redacted reply body ready to publish.
    pub body: String,
    /// Deterministic idempotency key (`source:event_id` or `draft_id`) forwarded to upstream.
    pub idempotency_key: String,
}

/// Result returned by [`ChatSource::post_reply`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PostReplyResult {
    /// Upstream identifier of the newly posted message/comment (saved in `relay_message_routes`).
    pub message_id: String,
}

/// Asynchronous stream of incoming [`IncomingChatEvent`] items from a [`ChatSource`].
pub struct ChatEventStream {
    rx: mpsc::Receiver<Result<IncomingChatEvent>>,
    cancel: CancelFlag,
}

impl ChatEventStream {
    /// Construct a stream backed by an `mpsc::Receiver` and cancellation flag.
    #[must_use]
    pub const fn new(rx: mpsc::Receiver<Result<IncomingChatEvent>>, cancel: CancelFlag) -> Self {
        Self { rx, cancel }
    }

    /// Receive the next incoming event, or `None` when the stream ends cleanly.
    pub async fn next(&mut self) -> Option<Result<IncomingChatEvent>> {
        self.rx.recv().await
    }

    /// Cancel the underlying producer task.
    pub fn cancel(&self) {
        self.cancel.cancel();
    }
}

impl Drop for ChatEventStream {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

/// Adapter trait connecting `hrn-chat-relay` to any external chat, issue tracker, or local mock.
pub trait ChatSource: Send + Sync + 'static {
    /// Stable source identifier matching [`crate::config::SourceConfig::id`].
    fn id(&self) -> &str;

    /// Subscribe to live incoming events starting after `last_event_id` (if known).
    fn subscribe_events(
        &self,
        last_event_id: Option<String>,
        cancel: CancelFlag,
    ) -> BoxFuture<Result<ChatEventStream>>;

    /// Fetch recent thread/issue messages for digest assembly.
    fn fetch_thread(&self, thread_id: &str, limit: usize) -> BoxFuture<Result<ThreadContext>>;

    /// Atomically claim a reply lease for `(thread_id, event_id)` before posting.
    fn claim_reply(
        &self,
        thread_id: &str,
        event_id: &str,
        lease_ttl_secs: u64,
    ) -> BoxFuture<Result<ClaimOutcome>>;

    /// Publish a redacted reply into `req.thread_id`.
    fn post_reply(&self, req: PostReplyRequest) -> BoxFuture<Result<PostReplyResult>>;
}
