//! `hrn-agents`: unified structured agent protocol clients, NDJSON JSON-RPC framing, sanitized
//! worker environment helpers, and process/watchdog supervision.

pub mod acp_client;
pub mod agy;
pub mod claude;
pub mod codex;
mod diff;
pub mod env;
pub mod hrn_acp;
pub mod rpc;
pub mod session;
pub mod supervise;

pub use acp_client::{
    AcpCapabilities, AcpClientEvent, AcpSessionClient, AcpSpawnSpec, AcpWorkerEvent,
    AcpWorkerProcess, extract_model_from_session_result, extract_prompt_text,
    extract_session_id_param, inject_agy_system_prompt, parse_initialize_caps,
};
pub use agy::{
    AgyAcpLaunchConfig, AgyAcpSession, agy_caps_from_initialize, build_agy_acp_args,
    build_agy_session_new_params,
};
pub use claude::{
    ClaudeStreamJsonLaunchConfig, ClaudeStreamJsonSession, build_claude_stream_json_args,
    claude_caps, parse_claude_todo_write,
};
pub use codex::{
    CodexAppServerLaunchConfig, CodexAppServerSession, build_codex_app_server_args,
    verify_codex_app_server_schema,
};
pub use env::{PRESERVED_HRN_ENV_KEYS, apply_sanitized_worker_env, build_sanitized_worker_env};
pub use hrn_acp::{HrnAcpLaunchConfig, HrnAcpSession};
pub use rpc::{
    RPC_INTERNAL_ERROR, RPC_INVALID_PARAMS, RPC_METHOD_NOT_FOUND, RpcMessage, acp_stderr_log,
    read_ndjson_line, rpc_id_key, spawn_ndjson_writer,
};
pub use session::{
    AcpPermissionOption, AgentSession, AgentSessionUpdate, MappedAcpUpdate,
    acp_permission_response, map_acp_session_update, parse_acp_permission_options,
    parse_acp_permission_request,
};
pub use supervise::{
    DEFAULT_AGY_IDLE_WATCHDOG, DEFAULT_AGY_RSS_LIMIT_BYTES, IdleWatchdog, RssWatchdog, StderrRing,
};
