//! `MuxBackend` for `hrn remote pair`: forwards the phone's `/api/mux/*` and `/ws/pty/*` calls
//! to the local `hrn daemon` over its loopback API.

use crate::mux::bootstrap::connect_or_start_daemon;
use hrn_edge_http::WsEvent;
use hrn_edge_ipc::{
    CreateTabRequest, CreateWorkspaceRequest, HookIngestBody, IpcClient, MuxBackend,
    MuxEventEnvelope, MuxPtyAttachment, PaneSnapshotDto, PtyInputRequest, RestartTabRequest,
    RestartTabsRequest, RestartTabsResponse, SendPromptRequest, SendPromptResponse,
    SubBatchRequest, SubResultDto, SubSpawnRequest, SubWaitRequest, SubagentPaneDto, TabDto,
    WaitTabsRequest, WaitTabsResponse, WorkspaceDto,
};
use hrn_kernel::{BoxFuture, HrnError, Result};
use std::path::PathBuf;
use tokio::sync::broadcast;

/// Loopback proxy forwarding Mobile PWA `/api/mux/*` and `/ws/pty/*` requests to the local
/// detached `hrn daemon` discovered via `run.json`.
pub(crate) struct IpcMuxProxy {
    run_file_path: PathBuf,
}

impl IpcMuxProxy {
    pub(crate) const fn new(run_file_path: PathBuf) -> Self {
        Self { run_file_path }
    }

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
