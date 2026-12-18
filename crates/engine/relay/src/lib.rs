//! `hrn-chat-relay`: chat & issue-tracker sidecar relay for `hrn daemon` read-only `side-query`.
//!
//! Architecture summary:
//! - Runs outside `hrn daemon` (communicating strictly over loopback HTTP IPC).
//! - Connects to external streams via [`ChatSource`] (`SseTrackerSource` with `Last-Event-ID`
//!   exponential-backoff reconnect, and `LoopbackMockSource` for deterministic tests).
//! - Routes deterministically across 4 levels (`relay_routes` -> `parent_message_id` ->
//!   workspace/skill/title -> L2 Sub-director / opt-in L3 Director `#0`).
//! - Enforces fail-closed `workspace_allowlist`, anti-loop/cooldown/rate limits, nonce-delimited
//!   prompt-injection framing, and multi-pass DLP secret & private-path redaction.
//! - Defaults to `assisted` mode (durable SQLite outbox with atomic CAS approve/reject and a
//!   loopback HTTP control API for `hrn-desk`).

pub mod config;
pub mod control_http;
pub mod digest;
pub mod dlp;
pub mod engine;
pub mod mock_source;
pub mod policy;
pub mod router;
pub mod source;
pub mod sse_source;
pub mod store;

pub use config::{
    ControlServerConfig, DaemonConnectionConfig, DeliveryMode, DlpConfig, RelayFileConfig,
    SkillRouteRule, SourceConfig, SourceKind,
};
pub use control_http::{RelayControlHandle, RelayControlServer};
pub use digest::{BuiltQuery, DigestBuilder};
pub use dlp::{DlpRedactor, DlpReport};
pub use engine::{
    DaemonSideQueryBackend, EventOutcome, RelayEngine, RelayStatusReport, RunOnceReport,
    SideQueryBackend, SourceStatusDto,
};
pub use mock_source::LoopbackMockSource;
pub use policy::{PolicyDecision, PolicyGuard};
pub use router::{RouteDecision, RouteLevel, Router};
pub use source::{
    ChatEventStream, ChatSource, ClaimOutcome, IncomingChatEvent, PostReplyRequest,
    PostReplyResult, ThreadContext, ThreadMessage,
};
pub use sse_source::{SseTrackerSource, compute_reconnect_backoff, parse_sse_chat_event};
pub use store::{
    DraftStatus, EventStatusUpdate, MessageRoute, RelayDraft, RelayStore, RelayStoreSummary,
    ThreadReplyStats, ThreadRoute,
};
