//! Async-to-sync daemon bridge powering the fullscreen `hrn-mux` TUI.
//!
//! Spawns a background SSE subscriber (`GET /v1/mux/events`) and manages one swappable RFC 6455
//! binary PTY WebSocket (`/v1/mux/panes/{pane_id}/ws`) for the currently focused pane, feeding
//! updates into [`hrn_tui::run_mux_tui`] over [`hrn_tui::mux_channel`].

use crate::term::out;
use hrn_edge_http::WsEvent;
use hrn_edge_ipc::{
    CreateTabRequest, CreateWorkspaceRequest, IpcClient, MuxConfigDto, PtyWsControl,
    RestartTabRequest, RestartTabsRequest, RestartTabsResponse, SubResultDto, TabDto, WorkspaceDto,
};
use hrn_kernel::{HrnError, Result};
use hrn_tui::{
    MuxExitAction, MuxTuiOptions, MuxUiBackend, MuxUiSender, MuxUiUpdate, mux_channel, run_mux_tui,
};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;
use tokio::runtime::Handle;
use tokio::sync::mpsc as tokio_mpsc;
use tokio::task::JoinHandle;

const SSE_BACKOFF_INITIAL: Duration = Duration::from_millis(250);
const SSE_BACKOFF_MAX: Duration = Duration::from_secs(2);
const PTY_WRITE_COALESCE_MAX_BYTES: usize = 16 * 1024;

/// Hot-swappable handle to the active daemon [`IpcClient`], updated automatically when a
/// restarted local daemon publishes a new `run.json`.
#[derive(Clone)]
struct SharedIpcClient(Arc<RwLock<Arc<IpcClient>>>);

impl SharedIpcClient {
    fn new(client: IpcClient) -> Self {
        Self(Arc::new(RwLock::new(Arc::new(client))))
    }

    fn current(&self) -> Arc<IpcClient> {
        Arc::clone(
            &self
                .0
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    fn replace(&self, next: Arc<IpcClient>) {
        let mut guard = self
            .0
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = next;
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DaemonReloadOutcome {
    /// Reconnected to a newly started daemon discovered via `run.json`.
    Swapped(SocketAddr),
    /// Existing daemon endpoint answered `GET /v1/health` again.
    SameHealthy,
    /// Neither the previous daemon nor any `run.json` replacement is reachable yet.
    Offline,
}

async fn try_reload_daemon_client(
    shared: &SharedIpcClient,
    run_file_path: Option<&Path>,
) -> DaemonReloadOutcome {
    let current = shared.current();
    if let Some(path) = run_file_path
        && let Ok(candidate) = IpcClient::from_run_file(path)
        && !current.same_endpoint(&candidate)
        && candidate.health().await.is_ok()
    {
        let addr = candidate.addr();
        shared.replace(Arc::new(candidate));
        return DaemonReloadOutcome::Swapped(addr);
    }
    if current.health().await.is_ok() {
        return DaemonReloadOutcome::SameHealthy;
    }
    DaemonReloadOutcome::Offline
}

enum PtyWsCmd {
    Bytes(Vec<u8>),
    Resize(u16, u16),
    Pong(Vec<u8>),
}

struct ActivePtyHandle {
    pane_id: String,
    cmd_tx: tokio_mpsc::UnboundedSender<PtyWsCmd>,
    reader_task: JoinHandle<()>,
    writer_task: JoinHandle<()>,
}

impl ActivePtyHandle {
    fn abort(self) {
        self.reader_task.abort();
        self.writer_task.abort();
    }
}

struct IpcMuxUiBackend {
    client: SharedIpcClient,
    rt: Handle,
    ui_tx: MuxUiSender,
    active_pty: Mutex<Option<ActivePtyHandle>>,
}

impl IpcMuxUiBackend {
    fn new(client: SharedIpcClient, rt: Handle, ui_tx: MuxUiSender) -> Self {
        Self {
            client,
            rt,
            ui_tx,
            active_pty: Mutex::new(None),
        }
    }

    fn detach_locked(&self) {
        let mut guard = self
            .active_pty
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(active) = guard.take() {
            active.abort();
        }
    }
}

impl Drop for IpcMuxUiBackend {
    fn drop(&mut self) {
        self.detach_locked();
    }
}

impl MuxUiBackend for IpcMuxUiBackend {
    fn get_config(&self) -> std::result::Result<MuxConfigDto, String> {
        let client = self.client.current();
        self.rt
            .block_on(client.get_mux_config())
            .map_err(|e| e.to_string())
    }

    fn update_config(&self, cfg: MuxConfigDto) -> std::result::Result<MuxConfigDto, String> {
        let client = self.client.current();
        self.rt
            .block_on(client.update_mux_config(&cfg))
            .map_err(|e| e.to_string())
    }

    fn list_workspaces(&self) -> std::result::Result<Vec<WorkspaceDto>, String> {
        let client = self.client.current();
        self.rt
            .block_on(client.list_workspaces())
            .map_err(|e| e.to_string())
    }

    fn create_workspace(
        &self,
        req: CreateWorkspaceRequest,
    ) -> std::result::Result<WorkspaceDto, String> {
        let client = self.client.current();
        self.rt
            .block_on(client.create_workspace(&req))
            .map_err(|e| e.to_string())
    }

    fn rename_workspace(
        &self,
        workspace_id: &str,
        name: String,
    ) -> std::result::Result<WorkspaceDto, String> {
        let client = self.client.current();
        self.rt
            .block_on(client.rename_workspace(workspace_id, name))
            .map_err(|e| e.to_string())
    }

    fn close_workspace(&self, workspace_id: &str) -> std::result::Result<(), String> {
        let client = self.client.current();
        self.rt
            .block_on(client.close_workspace(workspace_id))
            .map_err(|e| e.to_string())
    }

    fn list_tabs(&self) -> std::result::Result<Vec<TabDto>, String> {
        let client = self.client.current();
        self.rt
            .block_on(client.list_tabs())
            .map_err(|e| e.to_string())
    }

    fn create_tab(&self, req: CreateTabRequest) -> std::result::Result<TabDto, String> {
        let client = self.client.current();
        self.rt
            .block_on(client.create_tab(&req))
            .map_err(|e| e.to_string())
    }

    fn rename_tab(&self, tab_id: &str, title: String) -> std::result::Result<TabDto, String> {
        let client = self.client.current();
        self.rt
            .block_on(client.rename_tab(tab_id, title))
            .map_err(|e| e.to_string())
    }

    fn send_prompt(&self, tab_id: &str, prompt: String) -> std::result::Result<(), String> {
        let client = self.client.current();
        self.rt
            .block_on(client.send_tab_prompt(tab_id, prompt))
            .map(drop)
            .map_err(|e| e.to_string())
    }

    fn close_tab(&self, tab_id: &str) -> std::result::Result<(), String> {
        let client = self.client.current();
        self.rt
            .block_on(client.close_tab(tab_id))
            .map_err(|e| e.to_string())
    }

    fn restart_tab(
        &self,
        tab_id: &str,
        req: RestartTabRequest,
    ) -> std::result::Result<TabDto, String> {
        let client = self.client.current();
        self.rt
            .block_on(client.restart_tab(tab_id, &req))
            .map_err(|e| e.to_string())
    }

    fn restart_tabs(
        &self,
        req: RestartTabsRequest,
    ) -> std::result::Result<RestartTabsResponse, String> {
        let client = self.client.current();
        self.rt
            .block_on(client.restart_tabs(&req))
            .map_err(|e| e.to_string())
    }

    fn attach_pane(&self, pane_id: &str, cols: u16, rows: u16) -> std::result::Result<(), String> {
        self.detach_locked();

        let client = self.client.current();
        let pane = pane_id.to_owned();
        let stream = self
            .rt
            .block_on(async move {
                // Pass viewport dimensions on the WS upgrade URI so the daemon resizes ConPTY
                // before capturing the initial snapshot in a single loopback round-trip.
                client
                    .connect_pane_ws_sized(&pane, Some((cols, rows)))
                    .await
            })
            .map_err(|e| e.to_string())?;

        let (mut reader, writer) = stream.into_split();
        let (cmd_tx, cmd_rx) = tokio_mpsc::unbounded_channel::<PtyWsCmd>();
        let writer_task = self.rt.spawn(run_pty_ws_writer(writer, cmd_rx));

        let reader_tx = self.ui_tx.clone();
        let pong_tx = cmd_tx.clone();
        let reader_pane = pane_id.to_owned();
        let reader_task = self.rt.spawn(async move {
            loop {
                match reader.next_event().await {
                    Ok(WsEvent::Binary(bytes)) => {
                        if !bytes.is_empty()
                            && reader_tx
                                .send(MuxUiUpdate::PtyBytes {
                                    pane_id: reader_pane.clone(),
                                    bytes,
                                })
                                .is_err()
                        {
                            break;
                        }
                    }
                    Ok(WsEvent::Ping(payload)) => {
                        let _ = pong_tx.send(PtyWsCmd::Pong(payload));
                    }
                    Ok(WsEvent::Text(_)) => {}
                    Ok(WsEvent::Closed) | Err(_) => {
                        let _ = reader_tx.send(MuxUiUpdate::PtyClosed {
                            pane_id: reader_pane,
                        });
                        break;
                    }
                }
            }
        });

        let mut guard = self
            .active_pty
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = Some(ActivePtyHandle {
            pane_id: pane_id.to_owned(),
            cmd_tx,
            reader_task,
            writer_task,
        });
        Ok(())
    }

    fn detach_pane(&self) {
        self.detach_locked();
    }

    fn send_pty_bytes(&self, pane_id: &str, data: Vec<u8>) -> std::result::Result<(), String> {
        if data.is_empty() {
            return Ok(());
        }
        let guard = self
            .active_pty
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(active) = guard.as_ref().filter(|a| a.pane_id == pane_id) else {
            return Err(format!("pane `{pane_id}` is not attached"));
        };
        active
            .cmd_tx
            .send(PtyWsCmd::Bytes(data))
            .map_err(|_| format!("PTY stream for `{pane_id}` closed"))
    }

    fn resize_pty(&self, pane_id: &str, cols: u16, rows: u16) -> std::result::Result<(), String> {
        let guard = self
            .active_pty
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(active) = guard.as_ref().filter(|a| a.pane_id == pane_id) {
            let _ = active.cmd_tx.send(PtyWsCmd::Resize(cols, rows));
        }
        Ok(())
    }

    fn sub_result(&self, tab_id: &str, sub_id: &str) -> std::result::Result<SubResultDto, String> {
        let client = self.client.current();
        self.rt
            .block_on(client.sub_result(tab_id, sub_id))
            .map_err(|e| e.to_string())
    }

    fn shutdown_daemon(&self) -> std::result::Result<(), String> {
        let client = self.client.current();
        self.rt
            .block_on(client.shutdown())
            .map_err(|e| e.to_string())
    }
}

async fn run_pty_ws_writer<W: tokio::io::AsyncWrite + Unpin>(
    mut writer: hrn_edge_http::WsCodecWriter<W>,
    mut cmd_rx: tokio_mpsc::UnboundedReceiver<PtyWsCmd>,
) {
    let mut pending: Option<PtyWsCmd> = None;
    loop {
        let cmd = match pending.take() {
            Some(cmd) => cmd,
            None => match cmd_rx.recv().await {
                Some(cmd) => cmd,
                None => break,
            },
        };
        let res = match cmd {
            PtyWsCmd::Bytes(mut bytes) => {
                while bytes.len() < PTY_WRITE_COALESCE_MAX_BYTES {
                    match cmd_rx.try_recv() {
                        Ok(PtyWsCmd::Bytes(more)) => bytes.extend_from_slice(&more),
                        Ok(other) => {
                            pending = Some(other);
                            break;
                        }
                        Err(_) => break,
                    }
                }
                writer.send_binary(&bytes).await
            }
            PtyWsCmd::Resize(c, r) => {
                match serde_json::to_string(&PtyWsControl::Resize { cols: c, rows: r }) {
                    Ok(json) => writer.send_text(&json).await,
                    Err(_) => Ok(()),
                }
            }
            PtyWsCmd::Pong(payload) => writer.send_pong(&payload).await,
        };
        if res.is_err() {
            break;
        }
    }
    let _ = writer.send_close().await;
}

async fn push_daemon_snapshots(client: &IpcClient, sse_tx: &MuxUiSender) -> bool {
    if let Ok(cfg) = client.get_mux_config().await
        && sse_tx
            .send(MuxUiUpdate::ConfigSnapshot(Box::new(cfg)))
            .is_err()
    {
        return false;
    }
    if let Ok(workspaces) = client.list_workspaces().await
        && sse_tx
            .send(MuxUiUpdate::WorkspacesSnapshot(workspaces))
            .is_err()
    {
        return false;
    }
    if let Ok(tabs) = client.list_tabs().await
        && sse_tx.send(MuxUiUpdate::TabsSnapshot(tabs)).is_err()
    {
        return false;
    }
    true
}

async fn wait_for_daemon_recovery(
    shared: &SharedIpcClient,
    run_file_path: Option<&Path>,
    sse_tx: &MuxUiSender,
    reported_offline: &mut bool,
) -> bool {
    let mut backoff = SSE_BACKOFF_INITIAL;
    loop {
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(SSE_BACKOFF_MAX);
        match try_reload_daemon_client(shared, run_file_path).await {
            DaemonReloadOutcome::Swapped(addr) => {
                *reported_offline = false;
                return sse_tx
                    .send(MuxUiUpdate::DaemonReconnected {
                        notice: format!("Reconnected to hrn daemon ({addr})"),
                    })
                    .is_ok();
            }
            DaemonReloadOutcome::SameHealthy => {
                *reported_offline = false;
                return true;
            }
            DaemonReloadOutcome::Offline => {
                if !*reported_offline {
                    *reported_offline = true;
                    if sse_tx
                        .send(MuxUiUpdate::Error(
                            "daemon disconnected — waiting for restart".to_owned(),
                        ))
                        .is_err()
                    {
                        return false;
                    }
                }
            }
        }
    }
}

async fn run_sse_reconnect_loop(
    shared: SharedIpcClient,
    run_file_path: Option<PathBuf>,
    sse_tx: MuxUiSender,
) {
    let mut needs_snapshot = false;
    let mut reported_offline = false;
    loop {
        let client = shared.current();
        match client.subscribe_mux_events().await {
            Ok(mut stream) => {
                reported_offline = false;
                if needs_snapshot && !push_daemon_snapshots(&client, &sse_tx).await {
                    return;
                }
                while let Ok(Some(env)) = stream.next_event().await {
                    if sse_tx.send(MuxUiUpdate::MuxEvent(Box::new(env))).is_err() {
                        return;
                    }
                }
            }
            Err(err) => {
                if !reported_offline {
                    reported_offline = true;
                    if sse_tx
                        .send(MuxUiUpdate::Error(format!(
                            "daemon disconnected, waiting for reconnect: {err}"
                        )))
                        .is_err()
                    {
                        return;
                    }
                }
            }
        }
        needs_snapshot = true;
        if !wait_for_daemon_recovery(
            &shared,
            run_file_path.as_deref(),
            &sse_tx,
            &mut reported_offline,
        )
        .await
        {
            return;
        }
    }
}

const UPDATE_BADGE_POLL: Duration = Duration::from_mins(30);

/// Mirror the daemon's cached `/v1/update` answer into the footer badge. Reads the daemon cache
/// only; the daemon decides when to hit the network.
async fn run_update_badge_loop(shared: SharedIpcClient, tx: MuxUiSender) {
    loop {
        if let Ok(status) = shared.current().update_status().await {
            let badge = status
                .latest
                .filter(|_| status.update_available)
                .map(|v| badge_version(&v))
                .filter(|v| !v.is_empty());
            if tx.send(MuxUiUpdate::UpdateAvailable(badge)).is_err() {
                return;
            }
        }
        tokio::time::sleep(UPDATE_BADGE_POLL).await;
    }
}

fn badge_version(raw: &str) -> String {
    raw.chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '+'))
        .take(32)
        .collect()
}

/// Launch the fullscreen interactive `hrn-mux` TUI connected to `client`.
///
/// When `run_file_path` is provided (local daemon mode), dropping the daemon event stream triggers
/// automatic `run.json` reload so the TUI seamlessly attaches to a restarted daemon without
/// exiting.
pub(crate) async fn run_mux_tui_client(
    client: IpcClient,
    default_cwd: PathBuf,
    run_file_path: Option<PathBuf>,
) -> Result<()> {
    let shared = SharedIpcClient::new(client);
    let rt = Handle::current();
    let (ui_tx, ui_rx) = mux_channel();

    let sse_task = tokio::spawn(run_sse_reconnect_loop(
        shared.clone(),
        run_file_path,
        ui_tx.clone(),
    ));

    let badge_task = tokio::spawn(run_update_badge_loop(shared.clone(), ui_tx.clone()));
    let backend = IpcMuxUiBackend::new(shared, rt, ui_tx);
    let action = tokio::task::spawn_blocking(move || {
        run_mux_tui(&backend, &ui_rx, MuxTuiOptions { default_cwd })
    })
    .await
    .map_err(|e| HrnError::Internal(format!("mux TUI task panicked: {e}")))?
    .map_err(|e| HrnError::Io(format!("mux TUI terminal error: {e}")))?;

    sse_task.abort();
    badge_task.abort();

    if action == MuxExitAction::DaemonStopped {
        out("hrn daemon stopped\n");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use hrn_edge_ipc::{HealthResponse, RunFile, write_run_file};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn try_reload_daemon_client_swaps_on_updated_run_file() {
        // Reserve and immediately release an ephemeral port so the initial client is unreachable.
        let dead_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind dead");
        let dead_addr = dead_listener.local_addr().expect("dead addr");
        drop(dead_listener);

        let old_client = IpcClient::new(
            dead_addr,
            "old-token".to_owned(),
            Some("SHA256:old".to_owned()),
        )
        .expect("old client");
        let shared = SharedIpcClient::new(old_client);

        let temp_dir =
            std::env::temp_dir().join(format!("hrn-tui-reconnect-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&temp_dir);
        std::fs::create_dir_all(&temp_dir).expect("mkdir");
        let run_file = temp_dir.join("run.json");

        assert_eq!(
            try_reload_daemon_client(&shared, Some(&run_file)).await,
            DaemonReloadOutcome::Offline
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind live");
        let live_addr = listener.local_addr().expect("live addr");
        let server = tokio::spawn(async move {
            let body = serde_json::to_string(&HealthResponse {
                status: "ok".to_owned(),
                pid: 4242,
                version: "0.1.0".to_owned(),
                host_key: "SHA256:restarted".to_owned(),
                sessions: 0,
                protocol_version: hrn_edge_ipc::IPC_PROTOCOL_VERSION,
                capabilities: Vec::new(),
            })
            .expect("json");
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            for _ in 0..2 {
                let (mut sock, _) = listener.accept().await.expect("accept");
                let mut buf = [0u8; 1024];
                let n = sock.read(&mut buf).await.expect("read req");
                let req = String::from_utf8_lossy(&buf[..n]);
                assert!(
                    req.contains("authorization: Bearer new-token")
                        || req.contains("Authorization: Bearer new-token"),
                    "expected new bearer token in health request: {req}"
                );
                sock.write_all(resp.as_bytes()).await.expect("write resp");
                let _ = sock.shutdown().await;
            }
        });

        write_run_file(
            &run_file,
            &RunFile {
                pid: 4242,
                addr: live_addr.to_string(),
                token: "new-token".to_owned(),
                host_key: "SHA256:restarted".to_owned(),
                started_at_ms: 1,
                protocol_version: hrn_edge_ipc::IPC_PROTOCOL_VERSION,
                capabilities: Vec::new(),
                exe: None,
            },
        )
        .expect("write run.json");

        assert_eq!(
            try_reload_daemon_client(&shared, Some(&run_file)).await,
            DaemonReloadOutcome::Swapped(live_addr)
        );
        assert_eq!(shared.current().addr(), live_addr);

        assert_eq!(
            try_reload_daemon_client(&shared, Some(&run_file)).await,
            DaemonReloadOutcome::SameHealthy
        );

        server.await.expect("mock health server");
        let _ = std::fs::remove_dir_all(&temp_dir);
    }
}
