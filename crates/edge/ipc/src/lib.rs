//! Loopback multi-agent HTTP+SSE daemon IPC and SSH-tunneled remoting.

pub mod auth;
pub mod bridge;
pub mod client;
pub mod collab;
pub mod context_window;
pub mod cred_proxy;
pub mod hook_sink;
pub mod http_util;
pub mod mobile_web;
pub mod mobile_web_auth;
pub mod mux_client;
mod mux_event_log;
pub mod mux_protocol;
pub mod mux_server;
pub mod native_msg;
pub mod protocol;
pub mod qr;
pub mod relay;
pub mod relay_ws;
pub mod remote;
pub mod remote_admin;
pub mod remote_e2ee;
pub mod server;
pub mod tool_cli;
pub mod tunnel;
pub mod update_api;

pub use auth::{
    HostIdentity, RunFile, ct_eq, ensure_host_identity, generate_token, read_run_file,
    remove_run_file_if_owned, sha256, sha256_hex, write_run_file,
};
pub use bridge::{BridgeServer, Reply, ToolBridge, call_bridge, tool_shim};
pub use client::{DaemonEventStream, IpcClient};
pub use context_window::{infer_context_window, launch_aware_context_window, model_context_window};
pub use cred_proxy::AcpCredProxy;
pub use hook_sink::{parse_hook_payload, post_hook_sync, read_hook_stdin_json};
pub use mobile_web::{
    MOBILE_MANIFEST_JSON, MOBILE_PWA_TEMPLATE, MobileApproveRequest, MobileAskAnswerRequest,
    MobileHostInfo, MobileInfoResponse, MobileWebBackend, MobileWebHandle, MobileWebServer,
    PairRequest, PairResponse, SessionTranscriptDto, TrustedProxyUser,
};
pub use mobile_web_auth::{
    DeviceInfo, MobileRole, PairingStore, SessionPolicy, discover_lan_addrs, is_tailscale_ip,
};
pub use mux_client::{
    MuxAcpBridgeReader, MuxAcpBridgeStream, MuxAcpBridgeWriter, MuxEventStream, MuxPtyWsReader,
    MuxPtyWsStream, MuxPtyWsWriter, TabEventStream,
};
pub use mux_event_log::{MUX_EVENT_RETAINED, MuxEventLog};
pub use mux_protocol::{
    AcpBridgeAttachment, AcpBridgeEvent, AcpBridgeRegister, AcpDaemonMessage, AgentDriverKind,
    ArtifactRef, BackendCaps, ChatTurnEntry, CreateTabRequest, CreateWorkspaceRequest,
    DEFAULT_MAX_TABS_PER_WORKSPACE, DEFAULT_MAX_TOTAL_TABS, DEFAULT_NOTIFY_MAX_PER_HOUR,
    DiagnosticSeverity, DiffState, DriverAvailabilityDto, HookIngestBody, MAX_WAIT_TIMEOUT_SECS,
    MuxBackend, MuxConfigDto, MuxEvent, MuxEventEnvelope, MuxEventsAttachment, MuxPtyAttachment,
    MuxResync, MuxResyncReason, MuxStartupView, NotifySound, PaneSnapshotDto, PromptDelivery,
    PromptMode, PruneTabsResponse, PtyInputRequest, PtyResizeRequest, PtyWsControl,
    QueuedPromptDto, RenameTabRequest, RenameWorkspaceRequest, RestartTabFailure,
    RestartTabRequest, RestartTabsRequest, RestartTabsResponse, RoleAgentConfigDto,
    SavedWorkspaceDto, SendPromptRequest, SendPromptResponse, SideQueryRequest, SideQueryResponse,
    StructuredProtocol, SubBatchItem, SubBatchRequest, SubResultDto, SubSpawnRequest,
    SubWaitRequest, SubagentPaneDto, SubagentStatus, SubagentTier, SwitchTransportRequest,
    TabApproveRequest, TabAskAnswerRequest, TabAttention, TabDto, TabEvent, TabEventEnvelope,
    TabEventsAttachment, TabRole, TabSessionActionKind, TabSessionActionRequest, TabStatus,
    TabTransport, WaitTabsMode, WaitTabsRequest, WaitTabsResponse, WorkspaceDto,
};
pub use mux_protocol::{
    AttachmentDto, IMAGE_MARKER_PREFIX, MAX_ARTIFACT_ID_LEN, MAX_ATTACHMENT_BYTES,
    MAX_INLINE_IMAGE_SIDE, MAX_PROMPT_ATTACHMENTS, PromptImage, TabArtifact, image_dimensions,
    is_valid_artifact_id, is_valid_attachment_id, neutralize_image_markers,
    prompt_with_image_markers, sniff_image, test_images,
};
pub use mux_protocol::{ToolStatus, diff_line_counts};
pub use native_msg::{
    MAX_NATIVE_MESSAGE_BYTES, MAX_NATIVE_READ_BYTES, MAX_NATIVE_WRITE_BYTES, read_native_message,
    write_native_message, write_native_message_chunked,
};
pub use protocol::{
    ApproveRequest, CreateSessionRequest, DaemonEvent, ErrorResponse, HealthResponse,
    IPC_PROTOCOL_VERSION, OkResponse, RestoreSessionRequest, RestoreSessionResponse,
    SessionSummaryDto, StartTurnRequest, SteerRequest,
};
pub use protocol::{
    CAP_ARTIFACTS, CAP_ATTACHMENTS, CAP_CONTEXT_WINDOW, CAP_FILE_DIFF, CAP_MUX_EVENTS_REPLAY,
    CAP_PROMPT_QUEUE, CAP_PTY_JSONL_TRANSCRIPT, CAP_SIDE_QUERY, CAP_TAB_EVENTS_SSE,
    CAP_TOOL_DURATION, CAP_TOOL_STATUS, CAP_TYPED_ERRORS, DAEMON_CAPABILITIES, daemon_capabilities,
};
pub use qr::{EcLevel, QrMatrix};
pub use relay_ws::{
    ServerWs, ServerWsEvent, ServerWsReader, ServerWsWriter, accept_loopback_ws, base64_decode,
    ws_accept_key,
};
pub use remote::{
    DoctorReport, HostTrustStore, RemoteTarget, SshTunnel, TrustedHost, doctor_remote,
    fetch_remote_host_key, fetch_remote_run_file, parse_host_spec, parse_remote_target,
    validate_fingerprint,
};
pub use remote_admin::{
    CreatePairingRequest, DecidePairingRequest, DecidePairingResponse, PairingDto, QrDto,
    RelayStatusDto, RemoteCandidate, RemoteConfigDto, RemoteController, RemoteDeviceDto,
    RemoteStatusDto, RevokeAllResponse,
};
pub use server::{DaemonBackend, DaemonHandle, DaemonServer};
pub use update_api::{
    ManagedInstallError, StageError, StagedUpdateDto, UpdateBackend, UpdateStatusDto,
};
