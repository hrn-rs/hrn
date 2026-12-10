//! `hrn-agents`: unified structured agent protocol clients, NDJSON JSON-RPC framing, sanitized
//! worker environment helpers, and process/watchdog supervision.

pub mod acp_client;
pub mod env;
pub mod rpc;
pub mod supervise;

pub use acp_client::{
    AcpCapabilities, AcpClientEvent, AcpSessionClient, AcpSpawnSpec, AcpWorkerEvent,
    AcpWorkerProcess, extract_model_from_session_result, extract_prompt_text,
    extract_session_id_param, inject_agy_system_prompt, parse_initialize_caps,
};
pub use env::{PRESERVED_HRN_ENV_KEYS, apply_sanitized_worker_env, build_sanitized_worker_env};
pub use rpc::{
    RPC_INTERNAL_ERROR, RPC_INVALID_PARAMS, RPC_METHOD_NOT_FOUND, RpcMessage, acp_stderr_log,
    read_ndjson_line, rpc_id_key, spawn_ndjson_writer,
};
pub use supervise::{
    DEFAULT_AGY_IDLE_WATCHDOG, DEFAULT_AGY_RSS_LIMIT_BYTES, IdleWatchdog, RssWatchdog, StderrRing,
};
