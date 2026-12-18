//! `hrn-mux`: multi-agent `ConPTY` and structured protocol multiplexer engine, native CLI
//! drivers (`claude`, `codex`, `agy`, `hrn`), dual-channel hook/transcript ingestion, durable
//! per-tab event storage (`tab_events.sqlite`), and flat (`depth = 1`) leaf subagents.

pub(crate) mod attachments;
pub mod config_store;
pub mod drivers;
pub(crate) mod event_store;
pub(crate) mod hooks;
pub mod host;
pub(crate) mod manager;
pub(crate) mod notify;
pub(crate) mod pty_transcript;
pub(crate) mod session_store;
pub(crate) mod side_query;
pub(crate) mod structured;
pub(crate) mod subagents;
pub(crate) mod tool_bridge;
pub mod turn_hook;

pub use event_store::{TabEventsGcReport, gc_tab_events};
pub use host::{MuxHost, NoopMuxHost};
pub use manager::{MuxBackendHandle, MuxManager};
