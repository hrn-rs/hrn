//! Wire protocol DTOs for the `hrn` loopback HTTP + SSE daemon API (`/v1/*`).

use hrn_kernel::{AgentEvent, AgentStatus, PermissionMode, ThinkingLevel};
use serde::{Deserialize, Serialize};

/// Current wire protocol contract version across HTTP/SSE/WS, `HRN_TOOL_SOCK`, hooks,
/// `AcpCredProxy`, `RunFile`, and `HRN_*` environment contracts.
pub const IPC_PROTOCOL_VERSION: u32 = 1;

pub(crate) const fn default_protocol_version() -> u32 {
    IPC_PROTOCOL_VERSION
}

/// Capability: `TabEvent::FileDiff` is emitted by structured backends.
pub const CAP_FILE_DIFF: &str = "file_diff";
/// Capability: `TabEvent::ToolDone.duration_ms` is populated when measurable.
pub const CAP_TOOL_DURATION: &str = "tool_duration";
/// Capability: tool lifecycle status (`is_error`, `exit_code`) is reported on tool events.
pub const CAP_TOOL_STATUS: &str = "tool_status";
/// Capability: interactive PTY tabs get a structured stream tailed from the CLI JSONL transcript.
pub const CAP_PTY_JSONL_TRANSCRIPT: &str = "pty_jsonl_transcript";
/// Capability: oversized payloads are served at `GET /v1/mux/tabs/{id}/artifacts/{artifact_id}`.
pub const CAP_ARTIFACTS: &str = "artifacts";
/// Capability: `GET /v1/mux/tabs/{id}/events` SSE stream is available.
pub const CAP_TAB_EVENTS_SSE: &str = "tab_events_sse";

/// Capability: `TabEvent::LlmCall` / `TabEvent::TurnDone` carry `context_window` whenever the
/// backend reports one or the model family is known.
pub const CAP_CONTEXT_WINDOW: &str = "context_window";
/// Capability: read-only `POST /v1/tabs/{id}/side-query` endpoint is available.
pub const CAP_SIDE_QUERY: &str = "side_query";

/// Capability: `GET /v1/mux/events` resumes from `after_seq` / `Last-Event-ID` and announces a
/// gap with an `event: resync` frame.
pub const CAP_MUX_EVENTS_REPLAY: &str = "mux_events_replay";

/// Capability: error bodies carry a stable `code` and statuses follow one kind-to-status table.
pub const CAP_TYPED_ERRORS: &str = "typed_errors";

/// Capability: a prompt to a busy structured tab is queued daemon-side (FIFO, drained when the
/// turn ends), listed in `TabDto::queued_prompts`, and can be cancelled or steered.
pub const CAP_PROMPT_QUEUE: &str = "prompt_queue";

/// Capability: `/v1/remote/*` manages the opt-in phone listener, pairing QR codes, and paired
/// devices.
pub const CAP_REMOTE_PAIRING: &str = "remote_pairing";

/// Capability: phones reach the remote listener through the `pq-e2ee-v1` tunnel on `/ws/c`,
/// paired through `POST /v1/remote/pairings` and the long-poll confirm.
pub const CAP_REMOTE_E2EE_V1: &str = "remote_e2ee_v1";

/// Capability: the daemon dials a relay v2 (`hrn-relay` or the Cloudflare Worker) configured
/// with `relay_url` and `relay_token` in `PUT /v1/remote/config`.
pub const CAP_REMOTE_RELAY_V2: &str = "remote_relay_v2";

/// Capability: `GET /v1/update`, `POST /v1/update/check` and `POST /v1/update/stage`.
pub const CAP_UPDATE: &str = "update";

/// Capability: `POST /v1/mux/tabs/{id}/attachments` stores an image and
/// `SendPromptRequest::attachments` sends it with a prompt (loopback admin API only).
pub const CAP_ATTACHMENTS: &str = "attachments";

/// Additive feature flags advertised by this daemon build on `/v1/health` and `run.json`.
pub const DAEMON_CAPABILITIES: &[&str] = &[
    CAP_FILE_DIFF,
    CAP_TOOL_DURATION,
    CAP_TOOL_STATUS,
    CAP_PTY_JSONL_TRANSCRIPT,
    CAP_ARTIFACTS,
    CAP_TAB_EVENTS_SSE,
    CAP_CONTEXT_WINDOW,
    CAP_MUX_EVENTS_REPLAY,
    CAP_TYPED_ERRORS,
    CAP_PROMPT_QUEUE,
    CAP_REMOTE_PAIRING,
    CAP_REMOTE_E2EE_V1,
    CAP_REMOTE_RELAY_V2,
    CAP_UPDATE,
    CAP_ATTACHMENTS,
    CAP_SIDE_QUERY,
];

/// Owned copy of [`DAEMON_CAPABILITIES`] for wire payloads.
#[must_use]
pub fn daemon_capabilities() -> Vec<String> {
    DAEMON_CAPABILITIES
        .iter()
        .map(|s| (*s).to_owned())
        .collect()
}

/// Response payload for `GET /v1/health`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HealthResponse {
    /// Static `"ok"` status marker.
    pub status: String,
    /// Daemon process ID.
    pub pid: u32,
    /// `hrn` crate version.
    pub version: String,
    /// Persistent daemon host-key fingerprint (`SHA256:<hex>`).
    pub host_key: String,
    /// Number of known sessions.
    pub sessions: usize,
    /// Wire protocol contract version (defaults to `1` for legacy daemons).
    #[serde(default = "default_protocol_version")]
    pub protocol_version: u32,
    /// Additive feature flags (see [`DAEMON_CAPABILITIES`]); empty for legacy daemons.
    #[serde(default)]
    pub capabilities: Vec<String>,
}

/// Compact session summary returned by `/v1/sessions`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionSummaryDto {
    /// Session identifier.
    pub id: String,
    /// Human-readable session title.
    pub title: String,
    /// Working directory of the session.
    pub cwd: String,
    /// Configured model alias or ID.
    pub model: Option<String>,
    /// Current agent status.
    pub status: AgentStatus,
    /// Whether this daemon currently owns a running turn for the session.
    #[serde(default)]
    pub active_turn: bool,
    /// Last update timestamp in Unix milliseconds.
    pub updated_at_ms: u64,
}

/// Request body for `POST /v1/sessions`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CreateSessionRequest {
    /// Session title.
    pub title: String,
    /// Working directory on the daemon host.
    pub cwd: String,
    /// Optional model alias or role.
    #[serde(default)]
    pub model: Option<String>,
    /// Thinking effort level.
    #[serde(default)]
    pub thinking: ThinkingLevel,
    /// Permission mode for tool calls.
    #[serde(default)]
    pub permission_mode: PermissionMode,
}

/// Request body for `POST /v1/sessions/{id}/turns`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StartTurnRequest {
    /// User prompt for the turn.
    pub prompt: String,
    /// Optional auto-approve flag for mutating tools in headless daemon turns.
    #[serde(default)]
    pub auto_approve: bool,
}

/// Request body for `POST /v1/sessions/{id}/steer`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SteerRequest {
    /// Steering guidance injected into the active turn.
    pub text: String,
}

/// Request body for `POST /v1/sessions/{id}/approve`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ApproveRequest {
    /// Tool call identifier awaiting approval.
    pub call_id: String,
    /// `true` to allow the tool call, `false` to deny it.
    pub approved: bool,
}

/// Request body for `POST /v1/sessions/{id}/restore`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct RestoreSessionRequest {
    /// Optional auto-approve flag for mutating tools in headless daemon turns.
    #[serde(default)]
    pub auto_approve: bool,
}

/// Response body for `POST /v1/sessions/{id}/restore`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreSessionResponse {
    /// `true` when an interrupted turn was restored and started; `false` when nothing was pending.
    pub restored: bool,
}

/// Generic acknowledgement response.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OkResponse {
    /// Always `true` on success.
    pub ok: bool,
}

/// JSON error envelope returned for non-2xx responses.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorResponse {
    /// Human-readable error message.
    pub error: String,
    /// Stable machine-readable error kind (see `docs/DAEMON_HTTP_API.md`); absent on daemons
    /// without [`CAP_TYPED_ERRORS`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
}

/// One SSE event envelope emitted on `GET /v1/sessions/{id}/events`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DaemonEvent {
    /// Monotonic event sequence number within the session.
    pub seq: u64,
    /// Session identifier.
    pub session_id: String,
    /// Kernel agent lifecycle event.
    pub event: AgentEvent,
}
