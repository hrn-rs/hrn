//! Client methods on [`IpcClient`] for `hrn-mux` tabs, binary PTY `WebSockets`, SSE mux events,
//! horizontally-scoped `hrn sub` calls, and graceful daemon shutdown.

use crate::auth::ct_eq;
use crate::client::{IpcClient, collect_body, parse_error_response};
use crate::mux_protocol::{
    AcpBridgeEvent, AcpBridgeRegister, AcpDaemonMessage, CreateTabRequest, CreateWorkspaceRequest,
    MAX_WAIT_TIMEOUT_SECS, MuxConfigDto, MuxEventEnvelope, PaneSnapshotDto, PromptMode,
    PruneTabsResponse, PtyInputRequest, PtyResizeRequest, PtyWsControl, RenameTabRequest,
    RenameWorkspaceRequest, RestartTabRequest, RestartTabsRequest, RestartTabsResponse,
    SendPromptRequest, SendPromptResponse, SideQueryRequest, SideQueryResponse, SubBatchRequest,
    SubResultDto, SubSpawnRequest,
    SubWaitRequest, SubagentPaneDto, TabDto, TabEventEnvelope, WaitTabsRequest, WaitTabsResponse,
    WorkspaceDto,
};
use crate::mux_protocol::{TabArtifact, is_valid_artifact_id};
use crate::protocol::OkResponse;
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use bytes::Bytes;
use hrn_edge_http::{SseParser, WsCodec, WsCodecReader, WsCodecWriter, WsEvent, ws_accept_key};
use hrn_kernel::{HrnError, Result};
use http::Method;
use http_body_util::BodyExt;
use hyper::body::Incoming;
use std::collections::VecDeque;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, ReadHalf, WriteHalf};
use tokio::net::TcpStream;

const WS_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const RESTART_TIMEOUT: Duration = Duration::from_mins(1);
const SIDE_QUERY_TIMEOUT: Duration = Duration::from_mins(2);
const MAX_WS_HEAD_BYTES: usize = 32 * 1024;
const WAIT_HTTP_GRACE_SECS: u64 = 15;
const MAX_ARTIFACT_RESPONSE_BYTES: usize = 128 * 1024 * 1024;

const fn wait_http_timeout(requested_secs: Option<u64>, default_secs: u64) -> Duration {
    let clamped = match requested_secs {
        Some(secs) if secs > MAX_WAIT_TIMEOUT_SECS => MAX_WAIT_TIMEOUT_SECS,
        Some(secs) => secs,
        None => default_secs,
    };
    Duration::from_secs(clamped.saturating_add(WAIT_HTTP_GRACE_SECS))
}

/// Streaming SSE subscriber yielding [`MuxEventEnvelope`]s from `GET /v1/mux/events`.
pub struct MuxEventStream {
    body: Incoming,
    parser: SseParser,
    pending: VecDeque<MuxEventEnvelope>,
    eof: bool,
}

impl MuxEventStream {
    /// Receive the next [`MuxEventEnvelope`], or `Ok(None)` when the SSE stream closes cleanly.
    pub async fn next_event(&mut self) -> Result<Option<MuxEventEnvelope>> {
        loop {
            if let Some(ev) = self.pending.pop_front() {
                return Ok(Some(ev));
            }
            if self.eof {
                return Ok(None);
            }
            match self.body.frame().await {
                Some(Ok(frame)) => {
                    if let Some(data) = frame.data_ref() {
                        for sse in self.parser.push(data) {
                            if !sse.data.trim().is_empty()
                                && let Ok(ev) = serde_json::from_str::<MuxEventEnvelope>(&sse.data)
                            {
                                self.pending.push_back(ev);
                            }
                        }
                    }
                }
                Some(Err(err)) => {
                    return Err(HrnError::Io(format!("mux SSE stream error: {err}")));
                }
                None => {
                    self.eof = true;
                    for sse in self.parser.finish() {
                        if !sse.data.trim().is_empty()
                            && let Ok(ev) = serde_json::from_str::<MuxEventEnvelope>(&sse.data)
                        {
                            self.pending.push_back(ev);
                        }
                    }
                }
            }
        }
    }
}

/// Streaming SSE subscriber yielding [`TabEventEnvelope`]s from
/// `GET /v1/mux/tabs/{id}/events?after_seq=N`.
pub struct TabEventStream {
    body: Incoming,
    parser: SseParser,
    pending: VecDeque<TabEventEnvelope>,
    eof: bool,
}

impl TabEventStream {
    /// Receive the next [`TabEventEnvelope`], or `Ok(None)` when the SSE stream closes cleanly.
    pub async fn next_event(&mut self) -> Result<Option<TabEventEnvelope>> {
        loop {
            if let Some(ev) = self.pending.pop_front() {
                return Ok(Some(ev));
            }
            if self.eof {
                return Ok(None);
            }
            match self.body.frame().await {
                Some(Ok(frame)) => {
                    if let Some(data) = frame.data_ref() {
                        for sse in self.parser.push(data) {
                            if !sse.data.trim().is_empty()
                                && let Ok(ev) = serde_json::from_str::<TabEventEnvelope>(&sse.data)
                            {
                                self.pending.push_back(ev);
                            }
                        }
                    }
                }
                Some(Err(err)) => {
                    return Err(HrnError::Io(format!("tab SSE stream error: {err}")));
                }
                None => {
                    self.eof = true;
                    for sse in self.parser.finish() {
                        if !sse.data.trim().is_empty()
                            && let Ok(ev) = serde_json::from_str::<TabEventEnvelope>(&sse.data)
                        {
                            self.pending.push_back(ev);
                        }
                    }
                }
            }
        }
    }
}

/// Authenticated loopback RFC 6455 WebSocket stream connecting `hrn acp` to `hrn daemon`
/// (`/v1/mux/acp/bridge`).
pub struct MuxAcpBridgeStream {
    codec: WsCodec<TcpStream>,
}

/// Read half of a split [`MuxAcpBridgeStream`].
pub type MuxAcpBridgeReader = WsCodecReader<ReadHalf<TcpStream>>;
/// Write half of a split [`MuxAcpBridgeStream`].
pub type MuxAcpBridgeWriter = WsCodecWriter<WriteHalf<TcpStream>>;

impl MuxAcpBridgeStream {
    /// Split into independent concurrent read and write halves.
    #[must_use]
    pub fn into_split(self) -> (MuxAcpBridgeReader, MuxAcpBridgeWriter) {
        self.codec.into_split()
    }

    /// Transmit the initial [`AcpBridgeRegister`] frame.
    pub async fn send_register(&mut self, reg: &AcpBridgeRegister) -> Result<()> {
        let json = serde_json::to_string(reg)?;
        self.codec.send_text(&json).await
    }

    /// Transmit an upstream [`AcpBridgeEvent`] frame.
    pub async fn send_event(&mut self, ev: &AcpBridgeEvent) -> Result<()> {
        let json = serde_json::to_string(ev)?;
        self.codec.send_text(&json).await
    }

    /// Receive and decode the next [`AcpDaemonMessage`] (handling `Ping` frames automatically),
    /// returning `Ok(None)` when the daemon closes the bridge cleanly.
    pub async fn recv_message(&mut self) -> Result<Option<AcpDaemonMessage>> {
        loop {
            match self.codec.next_event().await? {
                WsEvent::Text(text) => {
                    let msg: AcpDaemonMessage = serde_json::from_str(&text).map_err(|e| {
                        HrnError::Io(format!("decode ACP daemon bridge message: {e}"))
                    })?;
                    return Ok(Some(msg));
                }
                WsEvent::Ping(payload) => {
                    self.codec.send_pong(&payload).await?;
                }
                WsEvent::Binary(_) => {}
                WsEvent::Closed => return Ok(None),
            }
        }
    }

    /// Send a clean Close frame.
    pub async fn send_close(&mut self) -> Result<()> {
        self.codec.send_close().await
    }
}

/// Authenticated loopback RFC 6455 WebSocket stream attached to a live `hrn-mux` PTY pane.
pub struct MuxPtyWsStream {
    codec: WsCodec<TcpStream>,
}

/// Read half of a split [`MuxPtyWsStream`].
pub type MuxPtyWsReader = WsCodecReader<ReadHalf<TcpStream>>;
/// Write half of a split [`MuxPtyWsStream`].
pub type MuxPtyWsWriter = WsCodecWriter<WriteHalf<TcpStream>>;

impl MuxPtyWsStream {
    /// Split into independent concurrent read and write halves.
    #[must_use]
    pub fn into_split(self) -> (MuxPtyWsReader, MuxPtyWsWriter) {
        self.codec.into_split()
    }

    /// Send raw terminal input bytes to the attached PTY pane.
    pub async fn send_input(&mut self, data: &[u8]) -> Result<()> {
        self.codec.send_binary(data).await
    }

    /// Send a JSON resize control frame to the attached PTY pane.
    pub async fn send_resize(&mut self, cols: u16, rows: u16) -> Result<()> {
        let json = serde_json::to_string(&PtyWsControl::Resize { cols, rows })?;
        self.codec.send_text(&json).await
    }

    /// Read the next WebSocket event (`Binary` PTY output, `Ping`, or `Closed`).
    pub async fn next_event(&mut self) -> Result<WsEvent> {
        self.codec.next_event().await
    }

    /// Send a clean Close frame.
    pub async fn send_close(&mut self) -> Result<()> {
        self.codec.send_close().await
    }
}

impl IpcClient {
    /// Request graceful shutdown of the local daemon (`POST /v1/shutdown`).
    pub async fn shutdown(&self) -> Result<()> {
        let _: OkResponse = self
            .request_json(Method::POST, "/v1/shutdown", Option::<&()>::None)
            .await?;
        Ok(())
    }

    /// Cached release status (`GET /v1/update`).
    pub async fn update_status(&self) -> Result<crate::UpdateStatusDto> {
        self.request_json(Method::GET, "/v1/update", Option::<&()>::None)
            .await
    }

    /// Query the latest release now (`POST /v1/update/check`).
    pub async fn check_update(&self) -> Result<crate::UpdateStatusDto> {
        self.request_json(Method::POST, "/v1/update/check", Option::<&()>::None)
            .await
    }

    /// Download and verify the latest release into `<exe>.new` (`POST /v1/update/stage`).
    pub async fn stage_update(&self) -> Result<crate::UpdateStatusDto> {
        self.request_json(Method::POST, "/v1/update/stage", Option::<&()>::None)
            .await
    }

    /// Fetch live daemon `[mux]` configuration (`GET /v1/mux/config`).
    pub async fn get_mux_config(&self) -> Result<MuxConfigDto> {
        self.request_json(Method::GET, "/v1/mux/config", Option::<&()>::None)
            .await
    }

    /// Persist and apply updated daemon `[mux]` configuration (`PUT /v1/mux/config`).
    pub async fn update_mux_config(&self, cfg: &MuxConfigDto) -> Result<MuxConfigDto> {
        self.request_json(Method::PUT, "/v1/mux/config", Some(cfg))
            .await
    }

    /// List tabs strictly inside `workspace_id` (`GET /v1/ws/{ws_id}/tabs`).
    pub async fn ws_list_tabs(&self, workspace_id: &str) -> Result<Vec<TabDto>> {
        self.request_json(
            Method::GET,
            &format!("/v1/ws/{workspace_id}/tabs"),
            Option::<&()>::None,
        )
        .await
    }

    /// Fetch one tab strictly inside `workspace_id` (`GET /v1/ws/{ws_id}/tabs/{tab_id}`).
    pub async fn ws_get_tab(&self, workspace_id: &str, tab_id: &str) -> Result<TabDto> {
        self.request_json(
            Method::GET,
            &format!("/v1/ws/{workspace_id}/tabs/{tab_id}"),
            Option::<&()>::None,
        )
        .await
    }

    /// Spawn a new L1 session strictly inside `workspace_id` (`POST /v1/ws/{ws_id}/tabs`).
    pub async fn ws_create_tab(
        &self,
        workspace_id: &str,
        req: &CreateTabRequest,
    ) -> Result<TabDto> {
        self.request_json(
            Method::POST,
            &format!("/v1/ws/{workspace_id}/tabs"),
            Some(req),
        )
        .await
    }

    /// Send a prompt to a tab strictly inside `workspace_id`.
    pub async fn ws_send_tab_prompt(
        &self,
        workspace_id: &str,
        tab_id: &str,
        prompt: String,
    ) -> Result<SendPromptResponse> {
        self.ws_send_tab_prompt_req(
            workspace_id,
            tab_id,
            &SendPromptRequest {
                prompt,
                notify_tab_id: None,
                client_msg_id: None,
                mode: PromptMode::Queue,
                attachments: Vec::new(),
            },
        )
        .await
    }

    /// Send a prompt request (including optional wakeup target) to a tab inside `workspace_id`.
    pub async fn ws_send_tab_prompt_req(
        &self,
        workspace_id: &str,
        tab_id: &str,
        req: &SendPromptRequest,
    ) -> Result<SendPromptResponse> {
        self.request_json(
            Method::POST,
            &format!("/v1/ws/{workspace_id}/tabs/{tab_id}/prompt"),
            Some(req),
        )
        .await
    }

    /// Rename a tab strictly inside `workspace_id`.
    pub async fn ws_rename_tab(
        &self,
        workspace_id: &str,
        tab_id: &str,
        title: String,
    ) -> Result<TabDto> {
        self.request_json(
            Method::POST,
            &format!("/v1/ws/{workspace_id}/tabs/{tab_id}/rename"),
            Some(&RenameTabRequest { title }),
        )
        .await
    }

    /// Close a tab strictly inside `workspace_id`.
    pub async fn ws_close_tab(&self, workspace_id: &str, tab_id: &str) -> Result<()> {
        let _: OkResponse = self
            .request_json(
                Method::POST,
                &format!("/v1/ws/{workspace_id}/tabs/{tab_id}/close"),
                Option::<&()>::None,
            )
            .await?;
        Ok(())
    }

    /// Restart a tab strictly inside `workspace_id` (`POST /v1/ws/{ws_id}/tabs/{tab_id}/restart`).
    pub async fn ws_restart_tab(
        &self,
        workspace_id: &str,
        tab_id: &str,
        req: &RestartTabRequest,
    ) -> Result<TabDto> {
        self.request_json_with_timeout(
            Method::POST,
            &format!("/v1/ws/{workspace_id}/tabs/{tab_id}/restart"),
            Some(req),
            RESTART_TIMEOUT,
        )
        .await
    }

    /// Restart matching L1 tabs strictly inside `workspace_id` (`POST /v1/ws/{ws_id}/tabs/restart`).
    pub async fn ws_restart_tabs(
        &self,
        workspace_id: &str,
        req: &RestartTabsRequest,
    ) -> Result<RestartTabsResponse> {
        self.request_json_with_timeout(
            Method::POST,
            &format!("/v1/ws/{workspace_id}/tabs/restart"),
            Some(req),
            RESTART_TIMEOUT,
        )
        .await
    }

    /// Prune exited or errored non-orchestrator tabs strictly inside `workspace_id`.
    pub async fn ws_prune_tabs(&self, workspace_id: &str) -> Result<PruneTabsResponse> {
        self.request_json(
            Method::POST,
            &format!("/v1/ws/{workspace_id}/tabs/prune"),
            Option::<&()>::None,
        )
        .await
    }

    /// Wait for one or more tabs strictly inside `workspace_id` (`POST /v1/ws/{ws_id}/tabs/wait`).
    pub async fn ws_wait_tabs(
        &self,
        workspace_id: &str,
        req: &WaitTabsRequest,
    ) -> Result<WaitTabsResponse> {
        let timeout = wait_http_timeout(req.timeout_secs, 300);
        self.request_json_with_timeout(
            Method::POST,
            &format!("/v1/ws/{workspace_id}/tabs/wait"),
            Some(req),
            timeout,
        )
        .await
    }

    /// Capture a snapshot of a pane strictly inside `workspace_id`.
    pub async fn ws_pane_snapshot(
        &self,
        workspace_id: &str,
        pane_id: &str,
    ) -> Result<PaneSnapshotDto> {
        self.request_json(
            Method::GET,
            &format!("/v1/ws/{workspace_id}/panes/{pane_id}/snapshot"),
            Option::<&()>::None,
        )
        .await
    }

    /// List all `hrn-mux` workspaces (`GET /v1/mux/workspaces`).
    pub async fn list_workspaces(&self) -> Result<Vec<WorkspaceDto>> {
        self.request_json(Method::GET, "/v1/mux/workspaces", Option::<&()>::None)
            .await
    }

    /// Create a new `hrn-mux` workspace (`POST /v1/mux/workspaces`).
    pub async fn create_workspace(&self, req: &CreateWorkspaceRequest) -> Result<WorkspaceDto> {
        self.request_json(Method::POST, "/v1/mux/workspaces", Some(req))
            .await
    }

    /// Rename an existing workspace (`POST /v1/mux/workspaces/{id}/rename`).
    pub async fn rename_workspace(&self, workspace_id: &str, name: String) -> Result<WorkspaceDto> {
        self.request_json(
            Method::POST,
            &format!("/v1/mux/workspaces/{workspace_id}/rename"),
            Some(&RenameWorkspaceRequest { name }),
        )
        .await
    }

    /// Close a workspace and all its tabs (`POST /v1/mux/workspaces/{id}/close`).
    pub async fn close_workspace(&self, workspace_id: &str) -> Result<()> {
        let _: OkResponse = self
            .request_json(
                Method::POST,
                &format!("/v1/mux/workspaces/{workspace_id}/close"),
                Option::<&()>::None,
            )
            .await?;
        Ok(())
    }

    /// Rename an existing tab (`POST /v1/mux/tabs/{id}/rename`).
    pub async fn rename_tab(&self, tab_id: &str, title: String) -> Result<TabDto> {
        self.request_json(
            Method::POST,
            &format!("/v1/mux/tabs/{tab_id}/rename"),
            Some(&RenameTabRequest { title }),
        )
        .await
    }

    /// List all active `hrn-mux` tabs (`GET /v1/mux/tabs`).
    pub async fn list_tabs(&self) -> Result<Vec<TabDto>> {
        self.request_json(Method::GET, "/v1/mux/tabs", Option::<&()>::None)
            .await
    }

    /// Fetch one `hrn-mux` tab snapshot (`GET /v1/mux/tabs/{id}`).
    pub async fn get_tab(&self, tab_id: &str) -> Result<TabDto> {
        self.request_json(
            Method::GET,
            &format!("/v1/mux/tabs/{tab_id}"),
            Option::<&()>::None,
        )
        .await
    }

    /// Create and spawn a new `hrn-mux` tab (`POST /v1/mux/tabs`).
    pub async fn create_tab(&self, req: &CreateTabRequest) -> Result<TabDto> {
        self.request_json(Method::POST, "/v1/mux/tabs", Some(req))
            .await
    }

    /// Submit a prompt to `tab_id` using its driver's verified submit protocol.
    pub async fn send_tab_prompt(
        &self,
        tab_id: &str,
        prompt: String,
    ) -> Result<SendPromptResponse> {
        self.send_tab_prompt_req(
            tab_id,
            &SendPromptRequest {
                prompt,
                notify_tab_id: None,
                client_msg_id: None,
                mode: PromptMode::Queue,
                attachments: Vec::new(),
            },
        )
        .await
    }

    /// Submit a prompt request (including optional wakeup target) to `tab_id`.
    pub async fn send_tab_prompt_req(
        &self,
        tab_id: &str,
        req: &SendPromptRequest,
    ) -> Result<SendPromptResponse> {
        self.request_json(
            Method::POST,
            &format!("/v1/mux/tabs/{tab_id}/prompt"),
            Some(req),
        )
        .await
    }

    /// Drop a prompt waiting in `tab_id`'s daemon-side queue.
    pub async fn cancel_queued_prompt(&self, tab_id: &str, queued_id: &str) -> Result<TabDto> {
        self.request_json::<(), _>(
            Method::DELETE,
            &format!("/v1/mux/tabs/{tab_id}/queue/{queued_id}"),
            None,
        )
        .await
    }

    /// Move a queued prompt to the front of `tab_id`'s queue and interrupt the running turn.
    pub async fn steer_queued_prompt(&self, tab_id: &str, queued_id: &str) -> Result<TabDto> {
        self.request_json::<(), _>(
            Method::POST,
            &format!("/v1/mux/tabs/{tab_id}/queue/{queued_id}/steer"),
            None,
        )
        .await
    }

    /// Resolve a pending tool approval on a structured tab (`POST /v1/mux/tabs/{id}/approve`).
    pub async fn approve_tab(
        &self,
        tab_id: &str,
        req: &crate::mux_protocol::TabApproveRequest,
    ) -> Result<()> {
        let _: OkResponse = self
            .request_json(
                Method::POST,
                &format!("/v1/mux/tabs/{tab_id}/approve"),
                Some(req),
            )
            .await?;
        Ok(())
    }

    /// Resolve a pending `ask` form on a structured tab (`POST /v1/mux/tabs/{id}/ask`).
    pub async fn answer_tab_ask(
        &self,
        tab_id: &str,
        req: &crate::mux_protocol::TabAskAnswerRequest,
    ) -> Result<()> {
        let _: OkResponse = self
            .request_json(
                Method::POST,
                &format!("/v1/mux/tabs/{tab_id}/ask"),
                Some(req),
            )
            .await?;
        Ok(())
    }

    /// Cancel an active turn on a structured tab (`POST /v1/mux/tabs/{id}/cancel`).
    pub async fn cancel_tab(&self, tab_id: &str) -> Result<()> {
        let _: OkResponse = self
            .request_json(
                Method::POST,
                &format!("/v1/mux/tabs/{tab_id}/cancel"),
                Option::<&()>::None,
            )
            .await?;
        Ok(())
    }

    /// Invoke a session action (`fork`, `rewind`, `compact`, `set_model`, `set_mode`) on a tab.
    pub async fn tab_session_action(
        &self,
        tab_id: &str,
        req: &crate::mux_protocol::TabSessionActionRequest,
    ) -> Result<serde_json::Value> {
        self.request_json(
            Method::POST,
            &format!("/v1/mux/tabs/{tab_id}/command"),
            Some(req),
        )
        .await
    }

    /// Switch a tab's backing transport live (`POST /v1/mux/tabs/{id}/switch-transport`).
    pub async fn switch_tab_transport(
        &self,
        tab_id: &str,
        req: &crate::mux_protocol::SwitchTransportRequest,
    ) -> Result<TabDto> {
        self.request_json(
            Method::POST,
            &format!("/v1/mux/tabs/{tab_id}/switch-transport"),
            Some(req),
        )
        .await
    }

    /// Close `tab_id` and terminate its `ProcessJob` (`POST /v1/mux/tabs/{id}/close`).
    pub async fn close_tab(&self, tab_id: &str) -> Result<()> {
        let _: OkResponse = self
            .request_json(
                Method::POST,
                &format!("/v1/mux/tabs/{tab_id}/close"),
                Option::<&()>::None,
            )
            .await?;
        Ok(())
    }

    /// Restart `tab_id` in place (`POST /v1/mux/tabs/{id}/restart`).
    pub async fn restart_tab(&self, tab_id: &str, req: &RestartTabRequest) -> Result<TabDto> {
        self.request_json_with_timeout(
            Method::POST,
            &format!("/v1/mux/tabs/{tab_id}/restart"),
            Some(req),
            RESTART_TIMEOUT,
        )
        .await
    }

    /// Restart multiple tabs matching `req` in place (`POST /v1/mux/tabs/restart`).
    pub async fn restart_tabs(&self, req: &RestartTabsRequest) -> Result<RestartTabsResponse> {
        self.request_json_with_timeout(
            Method::POST,
            "/v1/mux/tabs/restart",
            Some(req),
            RESTART_TIMEOUT,
        )
        .await
    }

    /// Prune exited or errored non-orchestrator tabs across the daemon (`POST /v1/mux/tabs/prune`).
    pub async fn prune_tabs(&self) -> Result<PruneTabsResponse> {
        self.request_json(Method::POST, "/v1/mux/tabs/prune", Option::<&()>::None)
            .await
    }

    /// Wait for one or more tabs across the daemon (`POST /v1/mux/tabs/wait`).
    pub async fn wait_tabs(&self, req: &WaitTabsRequest) -> Result<WaitTabsResponse> {
        let timeout = wait_http_timeout(req.timeout_secs, 300);
        self.request_json_with_timeout(Method::POST, "/v1/mux/tabs/wait", Some(req), timeout)
            .await
    }

    /// Capture a text + formatted ANSI snapshot of `pane_id`.
    pub async fn pane_snapshot(&self, pane_id: &str) -> Result<PaneSnapshotDto> {
        self.request_json(
            Method::GET,
            &format!("/v1/mux/panes/{pane_id}/snapshot"),
            Option::<&()>::None,
        )
        .await
    }

    /// Send input bytes or bracketed-paste text to `pane_id`.
    pub async fn pane_input(&self, pane_id: &str, req: &PtyInputRequest) -> Result<()> {
        let _: OkResponse = self
            .request_json(
                Method::POST,
                &format!("/v1/mux/panes/{pane_id}/input"),
                Some(req),
            )
            .await?;
        Ok(())
    }

    /// Resize `pane_id` to `(cols, rows)`.
    pub async fn pane_resize(&self, pane_id: &str, cols: u16, rows: u16) -> Result<()> {
        let _: OkResponse = self
            .request_json(
                Method::POST,
                &format!("/v1/mux/panes/{pane_id}/resize"),
                Some(&PtyResizeRequest { cols, rows }),
            )
            .await?;
        Ok(())
    }

    /// Subscribe to live multiplexer SSE events (`GET /v1/mux/events`).
    pub async fn subscribe_mux_events(&self) -> Result<MuxEventStream> {
        let resp = self
            .send_raw(Method::GET, "/v1/mux/events", Bytes::new())
            .await?;
        if !resp.status().is_success() {
            return Err(parse_error_response(resp).await);
        }
        Ok(MuxEventStream {
            body: resp.into_body(),
            parser: SseParser::default(),
            pending: VecDeque::new(),
            eof: false,
        })
    }

    /// Subscribe to a tab's typed event stream (`GET /v1/mux/tabs/{id}/events?after_seq=N`).
    pub async fn subscribe_tab_events(
        &self,
        tab_id: &str,
        after_seq: u64,
    ) -> Result<TabEventStream> {
        let path = format!("/v1/mux/tabs/{tab_id}/events?after_seq={after_seq}");
        let resp = self.send_raw(Method::GET, &path, Bytes::new()).await?;
        if !resp.status().is_success() {
            return Err(parse_error_response(resp).await);
        }
        Ok(TabEventStream {
            body: resp.into_body(),
            parser: SseParser::default(),
            pending: VecDeque::new(),
            eof: false,
        })
    }

    /// Fetch the full body of a spilled tab artifact (`GET /v1/mux/tabs/{id}/artifacts/{aid}`).
    pub async fn tab_artifact(&self, tab_id: &str, artifact_id: &str) -> Result<TabArtifact> {
        if !is_valid_artifact_id(tab_id) || !is_valid_artifact_id(artifact_id) {
            return Err(HrnError::Config(format!(
                "invalid tab or artifact id `{tab_id}`/`{artifact_id}`"
            )));
        }
        let path = format!("/v1/mux/tabs/{tab_id}/artifacts/{artifact_id}");
        let resp = self.send_raw(Method::GET, &path, Bytes::new()).await?;
        if !resp.status().is_success() {
            return Err(parse_error_response(resp).await);
        }
        let mime = resp
            .headers()
            .get(http::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("application/octet-stream")
            .to_owned();
        let bytes = collect_body(
            resp.into_body(),
            MAX_ARTIFACT_RESPONSE_BYTES,
            Duration::from_mins(1),
        )
        .await?;
        Ok(TabArtifact { mime, bytes })
    }

    /// Open an authenticated loopback RFC 6455 binary PTY WebSocket to `pane_id`.
    pub async fn connect_pane_ws(&self, pane_id: &str) -> Result<MuxPtyWsStream> {
        self.connect_pane_ws_sized(pane_id, None).await
    }

    /// Open an authenticated loopback RFC 6455 WebSocket to `/v1/mux/acp/bridge`.
    pub async fn connect_acp_bridge(&self) -> Result<MuxAcpBridgeStream> {
        let codec = self
            .connect_loopback_ws("/v1/mux/acp/bridge", "ACP bridge")
            .await?;
        Ok(MuxAcpBridgeStream { codec })
    }

    /// Open an authenticated loopback RFC 6455 binary PTY WebSocket to `pane_id`, optionally
    /// resizing the pane atomically on the daemon before the initial snapshot frame is captured.
    pub async fn connect_pane_ws_sized(
        &self,
        pane_id: &str,
        size: Option<(u16, u16)>,
    ) -> Result<MuxPtyWsStream> {
        let path = match size {
            Some((cols, rows)) if cols > 0 && rows > 0 => {
                format!("/v1/mux/panes/{pane_id}/ws?cols={cols}&rows={rows}")
            }
            _ => format!("/v1/mux/panes/{pane_id}/ws"),
        };
        let codec = self
            .connect_loopback_ws(&path, &format!("PTY WS `{pane_id}`"))
            .await?;
        Ok(MuxPtyWsStream { codec })
    }

    async fn connect_loopback_ws(&self, path: &str, label: &str) -> Result<WsCodec<TcpStream>> {
        let addr = self.addr();
        let mut stream = tokio::time::timeout(WS_CONNECT_TIMEOUT, TcpStream::connect(addr))
            .await
            .map_err(|_| HrnError::Io(format!("{label} connect timed out for `{addr}`")))?
            .map_err(|e| HrnError::Io(format!("{label} connect failed for `{addr}`: {e}")))?;
        let _ = stream.set_nodelay(true);

        let mut key_bytes = [0u8; 16];
        getrandom::getrandom(&mut key_bytes)
            .map_err(|e| HrnError::Internal(format!("ws key rng failed: {e}")))?;
        let key = B64.encode(key_bytes);

        let req = format!(
            "GET {path} HTTP/1.1\r\n\
             Host: {addr}\r\n\
             Authorization: Bearer {}\r\n\
             Upgrade: websocket\r\n\
             Connection: Upgrade\r\n\
             Sec-WebSocket-Key: {key}\r\n\
             Sec-WebSocket-Version: 13\r\n\r\n",
            self.token_str()
        );
        stream
            .write_all(req.as_bytes())
            .await
            .map_err(|e| HrnError::Io(format!("{label} handshake write failed: {e}")))?;
        stream
            .flush()
            .await
            .map_err(|e| HrnError::Io(format!("{label} handshake flush failed: {e}")))?;

        let mut buf = Vec::with_capacity(512);
        let mut chunk = [0u8; 1024];
        let head_end = loop {
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos;
            }
            if buf.len() > MAX_WS_HEAD_BYTES {
                return Err(HrnError::Io(format!("{label} response headers too large")));
            }
            let n = tokio::time::timeout(WS_CONNECT_TIMEOUT, stream.read(&mut chunk))
                .await
                .map_err(|_| HrnError::Io(format!("{label} handshake timed out")))?
                .map_err(|e| HrnError::Io(format!("{label} handshake read failed: {e}")))?;
            if n == 0 {
                return Err(HrnError::Io(format!(
                    "daemon closed connection before {label} upgrade"
                )));
            }
            if let Some(slice) = chunk.get(..n) {
                buf.extend_from_slice(slice);
            }
        };

        let head = String::from_utf8_lossy(buf.get(..head_end).unwrap_or_default());
        let status_line = head.lines().next().unwrap_or_default();
        if !status_line.contains(" 101 ") {
            return Err(HrnError::Auth(format!(
                "{label} upgrade rejected: `{status_line}`"
            )));
        }
        let expected_accept = ws_accept_key(&key);
        let got_accept = head.lines().skip(1).find_map(|line| {
            let (k, v) = line.split_once(':')?;
            k.trim()
                .eq_ignore_ascii_case("sec-websocket-accept")
                .then(|| v.trim())
        });
        if !got_accept.is_some_and(|val| ct_eq(val.as_bytes(), expected_accept.as_bytes())) {
            return Err(HrnError::Auth(format!(
                "{label} server returned invalid Sec-WebSocket-Accept"
            )));
        }

        let leftover = buf.get(head_end + 4..).unwrap_or_default().to_vec();
        Ok(WsCodec::client(stream, leftover))
    }

    /// List leaf subagents inside `tab_id` (`GET /v1/tabs/{tab_id}/sub`).
    pub async fn sub_list(&self, tab_id: &str) -> Result<Vec<SubagentPaneDto>> {
        self.request_json(
            Method::GET,
            &format!("/v1/tabs/{tab_id}/sub"),
            Option::<&()>::None,
        )
        .await
    }

    /// Spawn a single leaf subagent inside `tab_id` (`POST /v1/tabs/{tab_id}/sub/spawn`).
    pub async fn sub_spawn(&self, tab_id: &str, req: &SubSpawnRequest) -> Result<SubagentPaneDto> {
        self.request_json(
            Method::POST,
            &format!("/v1/tabs/{tab_id}/sub/spawn"),
            Some(req),
        )
        .await
    }

    /// Spawn a batch of leaf subagents inside `tab_id` (`POST /v1/tabs/{tab_id}/sub/batch`).
    pub async fn sub_batch(
        &self,
        tab_id: &str,
        req: &SubBatchRequest,
    ) -> Result<Vec<SubagentPaneDto>> {
        if req.wait {
            let timeout = wait_http_timeout(req.timeout_secs, 600);
            self.request_json_with_timeout(
                Method::POST,
                &format!("/v1/tabs/{tab_id}/sub/batch"),
                Some(req),
                timeout,
            )
            .await
        } else {
            self.request_json(
                Method::POST,
                &format!("/v1/tabs/{tab_id}/sub/batch"),
                Some(req),
            )
            .await
        }
    }

    /// Wait for leaf subagents inside `tab_id` (`POST /v1/tabs/{tab_id}/sub/wait`).
    pub async fn sub_wait(
        &self,
        tab_id: &str,
        req: &SubWaitRequest,
    ) -> Result<Vec<SubagentPaneDto>> {
        let timeout = wait_http_timeout(req.timeout_secs, 600);
        self.request_json_with_timeout(
            Method::POST,
            &format!("/v1/tabs/{tab_id}/sub/wait"),
            Some(req),
            timeout,
        )
        .await
    }

    /// Run a strictly read-only side-query against `tab_id` (`POST /v1/tabs/{tab_id}/side-query`).
    pub async fn side_query(
        &self,
        tab_id: &str,
        req: &SideQueryRequest,
    ) -> Result<SideQueryResponse> {
        self.request_json_with_timeout(
            Method::POST,
            &format!("/v1/tabs/{tab_id}/side-query"),
            Some(req),
            SIDE_QUERY_TIMEOUT,
        )
        .await
    }

    /// Run a strictly read-only side-query as the chat relay sidecar, forcing `read_only = true`
    /// and setting `X-Hrn-Relay: 1` (`POST /v1/tabs/{tab_id}/side-query`).
    pub async fn side_query_as_relay(
        &self,
        tab_id: &str,
        req: &SideQueryRequest,
    ) -> Result<SideQueryResponse> {
        let mut enforced = req.clone();
        enforced.read_only = true;
        self.request_json_with_headers_and_timeout(
            Method::POST,
            &format!("/v1/tabs/{tab_id}/side-query"),
            Some(&enforced),
            &[("x-hrn-relay", "1")],
            SIDE_QUERY_TIMEOUT,
        )
        .await
    }

    /// Run a strictly read-only workspace-scoped side-query (`POST /v1/ws/{ws_id}/tabs/{tab_id}/side-query`).
    pub async fn ws_side_query(
        &self,
        workspace_id: &str,
        tab_id: &str,
        req: &SideQueryRequest,
    ) -> Result<SideQueryResponse> {
        let mut enforced = req.clone();
        enforced.read_only = true;
        self.request_json_with_timeout(
            Method::POST,
            &format!("/v1/ws/{workspace_id}/tabs/{tab_id}/side-query"),
            Some(&enforced),
            SIDE_QUERY_TIMEOUT,
        )
        .await
    }

    /// Fetch the full result & artifact of `sub_id` inside `tab_id`.
    pub async fn sub_result(&self, tab_id: &str, sub_id: &str) -> Result<SubResultDto> {
        self.request_json(
            Method::GET,
            &format!("/v1/tabs/{tab_id}/sub/{sub_id}"),
            Option::<&()>::None,
        )
        .await
    }
}
