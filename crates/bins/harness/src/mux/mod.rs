//! `hrn-mux`: multi-agent `ConPTY` multiplexer, native CLI drivers (`claude`, `codex`, `agy`,
//! `hrn`), dual-channel hook/transcript ingestion, and flat (`depth = 1`) leaf subagents.

pub(crate) mod bootstrap;
pub(crate) mod config_store;
pub(crate) mod drivers;
pub(crate) mod hooks;
pub(crate) mod manager;
pub(crate) mod notify;
pub(crate) mod session_store;
pub(crate) mod statusline;
pub(crate) mod subagents;
pub(crate) mod tool_bridge;
pub(crate) mod tui_client;
pub(crate) mod turn_hook;

pub(crate) use manager::{MuxBackendHandle, MuxManager};
