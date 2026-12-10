//! `hrn-mux`: multi-agent `ConPTY` multiplexer engine, native CLI drivers (`claude`, `codex`,
//! `agy`, `hrn`), dual-channel hook/transcript ingestion, and flat (`depth = 1`) leaf subagents.

pub mod config_store;
pub mod drivers;
pub(crate) mod hooks;
pub mod host;
pub(crate) mod manager;
pub(crate) mod notify;
pub(crate) mod session_store;
pub(crate) mod subagents;
pub(crate) mod tool_bridge;
pub mod turn_hook;

pub use host::{MuxHost, NoopMuxHost};
pub use manager::{MuxBackendHandle, MuxManager};
