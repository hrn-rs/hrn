//! Multi-session [`MobileWebBackend`] backed directly by `AgentRuntime` + `SessionStore`,
//! plus an optional loopback proxy to the local `hrn daemon` multiplexer (`hrn-mux`),
//! powering `hrn remote pair` (`hrn remote web`).

use super::host_display_name;
use crate::mux::bootstrap::connect_or_start_daemon;
use crate::session_hub::{SessionHub, TurnIoOptions, load_session_transcript, session_summary_dto};
use hrn_edge_http::WsEvent;
use hrn_edge_ipc::{
    CreateSessionRequest, CreateTabRequest, CreateWorkspaceRequest, DaemonEvent, HookIngestBody,
    IpcClient, MobileApproveRequest, MobileAskAnswerRequest, MobileHostInfo, MobileWebBackend,
    MuxBackend, MuxEventEnvelope, MuxPtyAttachment, PaneSnapshotDto, PtyInputRequest,
    RestartTabRequest, RestartTabsRequest, RestartTabsResponse, SendPromptRequest,
    SendPromptResponse, SessionSummaryDto, SessionTranscriptDto, StartTurnRequest, SubBatchRequest,
    SubResultDto, SubSpawnRequest, SubWaitRequest, SubagentPaneDto, TabDto, WaitTabsRequest,
    WaitTabsResponse, WorkspaceDto,
};
use hrn_harness::AgentRuntime;
use hrn_kernel::{BoxFuture, HrnError, Result, SessionStore};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::broadcast;

/// Multi-session [`MobileWebBackend`] backed directly by `AgentRuntime` + `SessionStore`,
/// optionally proxying `hrn-mux` tab/PTY routes to the local detached `hrn daemon`.
pub(crate) struct RuntimeMobileBackend {
    runtime: AgentRuntime,
    store: Arc<dyn SessionStore>,
    default_cwd: PathBuf,
    models: Vec<String>,
    host_name: String,
    hub: SessionHub,
    mux_proxy: Option<Arc<dyn MuxBackend>>,
}

impl RuntimeMobileBackend {
    pub(crate) fn new(
        runtime: AgentRuntime,
        store: Arc<dyn SessionStore>,
        default_cwd: PathBuf,
        models: Vec<String>,
        run_file_path: Option<PathBuf>,
    ) -> Self {
        let mux_proxy = run_file_path.map(|path| {
            Arc::new(IpcMuxProxy {
                run_file_path: path,
            }) as Arc<dyn MuxBackend>
        });
        Self {
            runtime,
            store,
            default_cwd,
            models,
            host_name: host_display_name(),
            hub: SessionHub::new(),
            mux_proxy,
        }
    }
}

impl MobileWebBackend for RuntimeMobileBackend {
    fn host_info(&self) -> MobileHostInfo {
        MobileHostInfo {
            host_name: self.host_name.clone(),
            mode: "daemon".to_owned(),
            active_session_id: None,
            models: self.models.clone(),
            version: env!("CARGO_PKG_VERSION").to_owned(),
            capabilities: Vec::new(),
        }
    }

    fn list_sessions(&self) -> BoxFuture<Result<Vec<SessionSummaryDto>>> {
        self.hub.list_sessions(&self.store)
    }

    fn create_session(&self, req: CreateSessionRequest) -> BoxFuture<Result<SessionSummaryDto>> {
        let runtime = self.runtime.clone();
        let default_cwd = self.default_cwd.clone();
        Box::pin(async move {
            let raw_cwd = req.cwd.trim();
            let cwd = if raw_cwd.is_empty() || raw_cwd == "." {
                default_cwd
            } else {
                PathBuf::from(raw_cwd)
            };
            if !cwd.is_dir() {
                return Err(HrnError::Config(format!(
                    "`cwd` is not a directory: {}",
                    cwd.display()
                )));
            }
            let title = if req.title.trim().is_empty() {
                "mobile session".to_owned()
            } else {
                req.title
            };
            let meta = runtime.create_session(
                title,
                &cwd,
                req.model,
                req.thinking,
                req.permission_mode,
            )?;
            Ok(session_summary_dto(meta, false))
        })
    }

    fn session_transcript(&self, session_id: &str) -> BoxFuture<Result<SessionTranscriptDto>> {
        let store = Arc::clone(&self.store);
        let chan = self.hub.channel(session_id);
        let sid = session_id.to_owned();
        Box::pin(async move {
            load_session_transcript(
                store.as_ref(),
                &sid,
                chan.control.is_running(),
                chan.prompts.pending_approvals(),
                chan.prompts.pending_asks(),
            )
        })
    }

    fn start_turn(&self, session_id: String, req: StartTurnRequest) -> BoxFuture<Result<()>> {
        let runtime = self.runtime.clone();
        let store = Arc::clone(&self.store);
        let chan = self.hub.channel(&session_id);
        Box::pin(async move {
            if store.get_session(&session_id)?.is_none() {
                return Err(HrnError::NotFound(format!(
                    "unknown session `{session_id}`"
                )));
            }
            let io = chan.build_turn_io(
                &session_id,
                TurnIoOptions {
                    auto_approve: req.auto_approve,
                    fail_closed_without_subscribers: false,
                    enable_ask: true,
                },
            );
            tokio::spawn(async move {
                let _ = runtime
                    .run_turn(&session_id, &req.prompt, &chan.control, io)
                    .await;
            });
            Ok(())
        })
    }

    fn steer(&self, session_id: String, text: String) -> BoxFuture<Result<()>> {
        self.hub.steer(&session_id, text);
        Box::pin(async { Ok(()) })
    }

    fn interrupt(&self, session_id: String) -> BoxFuture<Result<()>> {
        self.hub.interrupt(&session_id);
        Box::pin(async { Ok(()) })
    }

    fn approve(&self, session_id: String, req: MobileApproveRequest) -> BoxFuture<Result<()>> {
        let res = self.hub.approve_mobile(&session_id, req);
        Box::pin(async move { res })
    }

    fn answer_ask(&self, session_id: String, req: MobileAskAnswerRequest) -> BoxFuture<Result<()>> {
        let res = self.hub.answer_ask_mobile(&session_id, &req);
        Box::pin(async move { res })
    }

    fn subscribe(&self, session_id: String) -> BoxFuture<Result<broadcast::Receiver<DaemonEvent>>> {
        self.hub.subscribe(&self.store, session_id)
    }

    fn mux_backend(&self) -> Option<Arc<dyn MuxBackend>> {
        self.mux_proxy.clone()
    }
}

/// Loopback proxy forwarding Mobile PWA `/api/mux/*` and `/ws/pty/*` requests to the local
/// detached `hrn daemon` discovered via `run.json`.
struct IpcMuxProxy {
    run_file_path: PathBuf,
}

impl IpcMuxProxy {
    fn client(&self) -> Result<IpcClient> {
        IpcClient::from_run_file(&self.run_file_path)
    }
}

impl MuxBackend for IpcMuxProxy {
    fn list_workspaces(&self) -> BoxFuture<Result<Vec<WorkspaceDto>>> {
        let run_file_path = self.run_file_path.clone();
        Box::pin(async move {
            let Ok(client) = IpcClient::from_run_file(&run_file_path) else {
                return Ok(Vec::new());
            };
            Ok(client.list_workspaces().await.unwrap_or_default())
        })
    }

    fn create_workspace(&self, req: CreateWorkspaceRequest) -> BoxFuture<Result<WorkspaceDto>> {
        let run_file_path = self.run_file_path.clone();
        Box::pin(async move {
            let client = connect_or_start_daemon(&run_file_path).await?;
            client.create_workspace(&req).await
        })
    }

    fn rename_workspace(
        &self,
        workspace_id: String,
        name: String,
    ) -> BoxFuture<Result<WorkspaceDto>> {
        let client = self.client();
        Box::pin(async move { client?.rename_workspace(&workspace_id, name).await })
    }

    fn close_workspace(&self, workspace_id: String) -> BoxFuture<Result<()>> {
        let client = self.client();
        Box::pin(async move { client?.close_workspace(&workspace_id).await })
    }

    fn rename_tab(&self, tab_id: String, title: String) -> BoxFuture<Result<TabDto>> {
        let client = self.client();
        Box::pin(async move { client?.rename_tab(&tab_id, title).await })
    }

    fn list_tabs(&self) -> BoxFuture<Result<Vec<TabDto>>> {
        let run_file_path = self.run_file_path.clone();
        Box::pin(async move {
            let Ok(client) = IpcClient::from_run_file(&run_file_path) else {
                return Ok(Vec::new());
            };
            Ok(client.list_tabs().await.unwrap_or_default())
        })
    }

    fn get_tab(&self, tab_id: String) -> BoxFuture<Result<TabDto>> {
        let client = self.client();
        Box::pin(async move { client?.get_tab(&tab_id).await })
    }

    fn create_tab(&self, req: CreateTabRequest) -> BoxFuture<Result<TabDto>> {
        let run_file_path = self.run_file_path.clone();
        Box::pin(async move {
            let client = connect_or_start_daemon(&run_file_path).await?;
            client.create_tab(&req).await
        })
    }

    fn send_prompt(
        &self,
        tab_id: String,
        req: SendPromptRequest,
    ) -> BoxFuture<Result<SendPromptResponse>> {
        let client = self.client();
        Box::pin(async move { client?.send_tab_prompt_req(&tab_id, &req).await })
    }

    fn close_tab(&self, tab_id: String) -> BoxFuture<Result<()>> {
        let client = self.client();
        Box::pin(async move { client?.close_tab(&tab_id).await })
    }

    fn restart_tab(&self, tab_id: String, req: RestartTabRequest) -> BoxFuture<Result<TabDto>> {
        let client = self.client();
        Box::pin(async move { client?.restart_tab(&tab_id, &req).await })
    }

    fn restart_tabs(&self, req: RestartTabsRequest) -> BoxFuture<Result<RestartTabsResponse>> {
        let client = self.client();
        Box::pin(async move { client?.restart_tabs(&req).await })
    }

    fn wait_tabs(&self, req: WaitTabsRequest) -> BoxFuture<Result<WaitTabsResponse>> {
        let client = self.client();
        Box::pin(async move { client?.wait_tabs(&req).await })
    }

    fn pane_snapshot(&self, pane_id: String) -> BoxFuture<Result<PaneSnapshotDto>> {
        let client = self.client();
        Box::pin(async move { client?.pane_snapshot(&pane_id).await })
    }

    fn pane_input(&self, pane_id: String, req: PtyInputRequest) -> BoxFuture<Result<()>> {
        let client = self.client();
        Box::pin(async move { client?.pane_input(&pane_id, &req).await })
    }

    fn pane_resize(&self, pane_id: String, cols: u16, rows: u16) -> BoxFuture<Result<()>> {
        let client = self.client();
        Box::pin(async move { client?.pane_resize(&pane_id, cols, rows).await })
    }

    fn attach_pane_pty(&self, pane_id: String) -> BoxFuture<Result<MuxPtyAttachment>> {
        let client = self.client();
        Box::pin(async move {
            let stream = client?.connect_pane_ws(&pane_id).await?;
            let (mut reader, mut writer) = stream.into_split();
            let (tx, rx) = broadcast::channel::<Vec<u8>>(256);
            tokio::spawn(async move {
                loop {
                    if tx.receiver_count() == 0 {
                        let _ = writer.send_close().await;
                        break;
                    }
                    match reader.next_event().await {
                        Ok(WsEvent::Binary(bytes)) => {
                            if !bytes.is_empty() && tx.send(bytes).is_err() {
                                let _ = writer.send_close().await;
                                break;
                            }
                        }
                        Ok(WsEvent::Ping(payload)) => {
                            if writer.send_pong(&payload).await.is_err() {
                                break;
                            }
                        }
                        Ok(WsEvent::Text(_)) => {}
                        Ok(WsEvent::Closed) | Err(_) => break,
                    }
                }
            });
            // The daemon PTY WebSocket already sends the initial `state_formatted` screen as its
            // first Binary frame immediately upon upgrade, so leave `initial_state` empty here.
            Ok(MuxPtyAttachment {
                cols: 120,
                rows: 36,
                initial_state: Vec::new(),
                output_rx: rx,
            })
        })
    }

    fn subscribe_mux_events(&self) -> BoxFuture<Result<broadcast::Receiver<MuxEventEnvelope>>> {
        let client = self.client();
        Box::pin(async move {
            let mut stream = client?.subscribe_mux_events().await?;
            let (tx, rx) = broadcast::channel::<MuxEventEnvelope>(128);
            tokio::spawn(async move {
                while tx.receiver_count() > 0 {
                    match stream.next_event().await {
                        Ok(Some(env)) => {
                            if tx.send(env).is_err() {
                                break;
                            }
                        }
                        Ok(None) | Err(_) => break,
                    }
                }
            });
            Ok(rx)
        })
    }

    fn verify_hook_token(&self, _tab_id: &str, _token: &str) -> bool {
        false
    }

    fn verify_tab_token(&self, _tab_id: &str, _token: &str) -> bool {
        false
    }

    fn ingest_hook(
        &self,
        _tab_id: String,
        _sub_id: Option<String>,
        _body: HookIngestBody,
    ) -> BoxFuture<Result<()>> {
        Box::pin(async {
            Err(HrnError::Auth(
                "hooks are not exposed over mobile web".to_owned(),
            ))
        })
    }

    fn sub_list(&self, _tab_id: String) -> BoxFuture<Result<Vec<SubagentPaneDto>>> {
        Box::pin(async { Err(HrnError::Auth("sub routes are loopback-only".to_owned())) })
    }

    fn sub_spawn(
        &self,
        _tab_id: String,
        _req: SubSpawnRequest,
    ) -> BoxFuture<Result<SubagentPaneDto>> {
        Box::pin(async { Err(HrnError::Auth("sub routes are loopback-only".to_owned())) })
    }

    fn sub_batch(
        &self,
        _tab_id: String,
        _req: SubBatchRequest,
    ) -> BoxFuture<Result<Vec<SubagentPaneDto>>> {
        Box::pin(async { Err(HrnError::Auth("sub routes are loopback-only".to_owned())) })
    }

    fn sub_wait(
        &self,
        _tab_id: String,
        _req: SubWaitRequest,
    ) -> BoxFuture<Result<Vec<SubagentPaneDto>>> {
        Box::pin(async { Err(HrnError::Auth("sub routes are loopback-only".to_owned())) })
    }

    fn sub_result(&self, _tab_id: String, _sub_id: String) -> BoxFuture<Result<SubResultDto>> {
        Box::pin(async { Err(HrnError::Auth("sub routes are loopback-only".to_owned())) })
    }
}
