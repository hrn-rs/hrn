//! Live `hrn daemon` bridge client for `hrn acp`.
//!
//! Strictly connects to an already-running daemon discovered via `run.json` and `/v1/health`.
//! NEVER spawns `hrn daemon` (Zed runs external ACP servers inside a `KILL_ON_JOB_CLOSE` Win32
//! Job Object without `BREAKAWAY_OK`, so any daemon spawned here would die when Zed closes).
//! Automatically reconnects and re-registers live sessions when `hrn daemon` restarts.

use crate::session_hub::lock_unpoisoned;
use hrn_agents::acp_stderr_log;
use hrn_edge_http::WsEvent;
use hrn_edge_ipc::{
    AcpBridgeEvent, AcpBridgeRegister, AcpCredProxy, AcpDaemonMessage, AgentDriverKind, IpcClient,
    MuxAcpBridgeStream, TabDto, TabStatus, read_run_file,
};
use hrn_kernel::{HrnError, Result};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Notify, mpsc};

const RECONNECT_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// Parse an `http://127.0.0.1:<port>` daemon URL into its loopback [`SocketAddr`].
fn parse_loopback_addr(url: &str, fallback: SocketAddr) -> SocketAddr {
    let stripped = url
        .trim()
        .strip_prefix("http://")
        .or_else(|| url.trim().strip_prefix("https://"))
        .unwrap_or_else(|| url.trim());
    let host_port = stripped.split('/').next().unwrap_or(stripped);
    host_port.parse::<SocketAddr>().unwrap_or(fallback)
}

/// Connect to an already-running healthy `hrn daemon` via `run_file` without ever spawning one.
pub(crate) async fn connect_live_daemon(run_file: &Path) -> Result<(IpcClient, SocketAddr)> {
    let rf = read_run_file(run_file).map_err(|_| {
        HrnError::Io(format!(
            "hrn daemon is not running (no run file at `{}`); start it first with `hrn` or `hrn daemon`",
            run_file.display()
        ))
    })?;
    let addr: SocketAddr = rf.addr.parse().map_err(|err| {
        HrnError::Io(format!(
            "invalid daemon address `{}` in `{}`: {err}",
            rf.addr,
            run_file.display()
        ))
    })?;
    let client = IpcClient::from_run_file(run_file)?;
    if client.health().await.is_err() {
        return Err(HrnError::Io(format!(
            "hrn daemon at http://{addr} is unreachable (stale `{}`); start it with `hrn` or `hrn daemon`",
            run_file.display()
        )));
    }
    Ok((client, addr))
}

/// Return `(tab_id, cli_session_id)` pairs for every live non-exited tab using `driver`.
pub(crate) async fn list_live_session_owners(
    run_file: &Path,
    driver: AgentDriverKind,
) -> Vec<(String, String)> {
    let Ok((client, _)) = connect_live_daemon(run_file).await else {
        return Vec::new();
    };
    let Ok(tabs) = client.list_tabs().await else {
        return Vec::new();
    };
    tabs.into_iter()
        .filter(|t| t.driver == driver && !matches!(t.status, TabStatus::Exited | TabStatus::Error))
        .filter_map(|t| t.cli_session_id.map(|sid| (t.id, sid)))
        .collect()
}

/// Snapshot of session metadata replayed on daemon restart re-registration.
#[derive(Clone, Debug)]
pub(crate) struct BridgeSessionMeta {
    pub(crate) driver: AgentDriverKind,
    pub(crate) cwd: String,
    pub(crate) workspace_id: Option<String>,
    pub(crate) title: Option<String>,
    pub(crate) model: Option<String>,
    pub(crate) cli_session_id: Option<String>,
    pub(crate) transcript_path: Option<String>,
    pub(crate) client: Option<String>,
}

impl BridgeSessionMeta {
    fn to_register(&self, takeover: bool) -> AcpBridgeRegister {
        AcpBridgeRegister {
            driver: self.driver,
            cwd: self.cwd.clone(),
            workspace_id: self.workspace_id.clone(),
            title: self.title.clone(),
            model: self.model.clone(),
            cli_session_id: self.cli_session_id.clone(),
            transcript_path: self.transcript_path.clone(),
            client: self.client.clone(),
            takeover,
        }
    }
}

/// Returned on initial registration of an ACP session with `hrn daemon`.
pub(crate) struct BridgeRegistrationResult {
    pub(crate) handle: DaemonBridgeHandle,
    pub(crate) tab: TabDto,
    pub(crate) system_prompt: String,
    pub(crate) inbound_rx: mpsc::UnboundedReceiver<AcpDaemonMessage>,
}

/// Live handle for one ACP session's `/v1/mux/acp/bridge` connection (with auto-reconnect).
#[derive(Clone)]
pub(crate) struct DaemonBridgeHandle {
    local_sid: String,
    cred_proxy: Arc<AcpCredProxy>,
    event_tx: mpsc::UnboundedSender<AcpBridgeEvent>,
    meta: Arc<Mutex<BridgeSessionMeta>>,
    current_tab_id: Arc<Mutex<Option<String>>>,
    closing: Arc<AtomicBool>,
    close_notify: Arc<Notify>,
}

impl DaemonBridgeHandle {
    /// Connect to the live daemon, register an external ACP tab, wire its `AcpCredProxy` route,
    /// and spawn the background bridge + auto-reconnect pump.
    pub(crate) async fn connect_and_register(
        run_file: PathBuf,
        local_sid: String,
        cred_proxy: Arc<AcpCredProxy>,
        initial_meta: BridgeSessionMeta,
        takeover: bool,
    ) -> Result<BridgeRegistrationResult> {
        let (stream, tab, tab_token, daemon_addr, system_prompt) =
            open_and_register(&run_file, &initial_meta.to_register(takeover)).await?;

        cred_proxy.set_session_target(&local_sid, daemon_addr, tab.id.clone(), tab_token);

        let mut meta_state = initial_meta;
        if meta_state.workspace_id.is_none() {
            meta_state.workspace_id.clone_from(&tab.workspace_id);
        }
        let meta = Arc::new(Mutex::new(meta_state));
        let current_tab_id = Arc::new(Mutex::new(Some(tab.id.clone())));
        let closing = Arc::new(AtomicBool::new(false));
        let close_notify = Arc::new(Notify::new());
        let (event_tx, event_rx) = mpsc::unbounded_channel();
        let (inbound_tx, inbound_rx) = mpsc::unbounded_channel();

        let task_ctx = BridgePumpContext {
            run_file,
            local_sid: local_sid.clone(),
            cred_proxy: Arc::clone(&cred_proxy),
            meta: Arc::clone(&meta),
            current_tab_id: Arc::clone(&current_tab_id),
            closing: Arc::clone(&closing),
            close_notify: Arc::clone(&close_notify),
            inbound_tx,
        };
        tokio::spawn(run_bridge_pump(stream, event_rx, task_ctx));

        let handle = Self {
            local_sid,
            cred_proxy,
            event_tx,
            meta,
            current_tab_id,
            closing,
            close_notify,
        };
        Ok(BridgeRegistrationResult {
            handle,
            tab,
            system_prompt,
            inbound_rx,
        })
    }

    /// Send an upstream [`AcpBridgeEvent`] to the daemon (updating cached reconnect metadata too).
    pub(crate) fn send_event(&self, event: AcpBridgeEvent) {
        if let AcpBridgeEvent::Metadata {
            ref title,
            ref model,
            ref cli_session_id,
            ref transcript_path,
        } = event
        {
            let mut guard = lock_unpoisoned(&self.meta);
            if let Some(t) = title.as_deref().filter(|s| !s.trim().is_empty()) {
                guard.title = Some(t.to_owned());
            }
            if let Some(m) = model.as_deref().filter(|s| !s.trim().is_empty()) {
                guard.model = Some(m.to_owned());
            }
            if let Some(sid) = cli_session_id.as_deref().filter(|s| !s.trim().is_empty()) {
                guard.cli_session_id = Some(sid.to_owned());
            }
            if let Some(tp) = transcript_path.as_deref().filter(|s| !s.trim().is_empty()) {
                guard.transcript_path = Some(tp.to_owned());
            }
        }
        let _ = self.event_tx.send(event);
    }

    /// Gracefully notify the daemon that this ACP session closed and stop auto-reconnecting.
    pub(crate) fn close(&self, exit_code: Option<i32>) {
        if self.closing.swap(true, Ordering::AcqRel) {
            return;
        }
        let _ = self.event_tx.send(AcpBridgeEvent::Close { exit_code });
        self.close_notify.notify_waiters();
        self.cred_proxy.remove_session(&self.local_sid);
        *lock_unpoisoned(&self.current_tab_id) = None;
    }

    /// Currently registered daemon tab ID (`None` while disconnected/reconnecting).
    #[must_use]
    pub(crate) fn current_tab_id(&self) -> Option<String> {
        lock_unpoisoned(&self.current_tab_id).clone()
    }
}

async fn open_and_register(
    run_file: &Path,
    req: &AcpBridgeRegister,
) -> Result<(MuxAcpBridgeStream, TabDto, String, SocketAddr, String)> {
    let (client, run_addr) = connect_live_daemon(run_file).await?;
    let mut stream = client.connect_acp_bridge().await?;
    stream.send_register(req).await?;
    let first = stream.recv_message().await?.ok_or_else(|| {
        HrnError::Io("daemon closed ACP bridge before confirming registration".to_owned())
    })?;
    match first {
        AcpDaemonMessage::Registered {
            tab,
            tab_token,
            mux_url,
            system_prompt,
        } => {
            let daemon_addr = parse_loopback_addr(&mux_url, run_addr);
            Ok((stream, *tab, tab_token, daemon_addr, system_prompt))
        }
        AcpDaemonMessage::Error { message } => Err(HrnError::Config(message)),
        other => Err(HrnError::Io(format!(
            "unexpected initial ACP daemon frame: {other:?}"
        ))),
    }
}

struct BridgePumpContext {
    run_file: PathBuf,
    local_sid: String,
    cred_proxy: Arc<AcpCredProxy>,
    meta: Arc<Mutex<BridgeSessionMeta>>,
    current_tab_id: Arc<Mutex<Option<String>>>,
    closing: Arc<AtomicBool>,
    close_notify: Arc<Notify>,
    inbound_tx: mpsc::UnboundedSender<AcpDaemonMessage>,
}

async fn pump_connected_bridge(
    stream: MuxAcpBridgeStream,
    event_rx: &mut mpsc::UnboundedReceiver<AcpBridgeEvent>,
    inbound_tx: &mpsc::UnboundedSender<AcpDaemonMessage>,
) -> bool {
    let (mut reader, mut writer) = stream.into_split();
    loop {
        tokio::select! {
            maybe_ev = event_rx.recv() => {
                if let Some(ev) = maybe_ev {
                    let is_close = matches!(ev, AcpBridgeEvent::Close { .. });
                    let Ok(payload) = serde_json::to_string(&ev) else {
                        continue;
                    };
                    if writer.send_text(&payload).await.is_err() {
                        return false;
                    }
                    if is_close {
                        let _ = writer.send_close().await;
                        return true;
                    }
                } else {
                    return true;
                }
            }
            ws_ev = reader.next_event() => {
                match ws_ev {
                    Ok(WsEvent::Text(text)) => {
                        if let Ok(msg) = serde_json::from_str::<AcpDaemonMessage>(&text) {
                            let is_close = matches!(msg, AcpDaemonMessage::Close);
                            let _ = inbound_tx.send(msg);
                            if is_close {
                                return true;
                            }
                        }
                    }
                    Ok(WsEvent::Ping(payload)) => {
                        if writer.send_pong(&payload).await.is_err() {
                            return false;
                        }
                    }
                    Ok(WsEvent::Binary(_)) => {}
                    Ok(WsEvent::Closed) | Err(_) => return false,
                }
            }
        }
    }
}

async fn run_bridge_pump(
    initial_stream: MuxAcpBridgeStream,
    mut event_rx: mpsc::UnboundedReceiver<AcpBridgeEvent>,
    ctx: BridgePumpContext,
) {
    let mut stream_opt = Some(initial_stream);
    loop {
        if let Some(stream) = stream_opt.take() {
            let terminal = pump_connected_bridge(stream, &mut event_rx, &ctx.inbound_tx).await;
            if terminal || ctx.closing.load(Ordering::Acquire) {
                ctx.cred_proxy.remove_session(&ctx.local_sid);
                *lock_unpoisoned(&ctx.current_tab_id) = None;
                return;
            }
            // Daemon connection dropped (e.g. `hrn daemon` restarted): keep proxy route registered
            // with target cleared so worker `hrn sub` receives clean 503 until re-registered.
            ctx.cred_proxy.clear_session_target(&ctx.local_sid);
            *lock_unpoisoned(&ctx.current_tab_id) = None;
            acp_stderr_log(&format!(
                "daemon bridge disconnected for `{}`; awaiting daemon restart",
                ctx.local_sid
            ));
        }

        // Wait for daemon to return, draining queued events so channel never grows unbounded.
        loop {
            if ctx.closing.load(Ordering::Acquire) {
                ctx.cred_proxy.remove_session(&ctx.local_sid);
                return;
            }
            while let Ok(ev) = event_rx.try_recv() {
                if matches!(ev, AcpBridgeEvent::Close { .. }) {
                    ctx.cred_proxy.remove_session(&ctx.local_sid);
                    return;
                }
            }

            let register = {
                let guard = lock_unpoisoned(&ctx.meta);
                guard.to_register(true)
            };
            if let Ok((new_stream, tab, tab_token, daemon_addr, _)) =
                open_and_register(&ctx.run_file, &register).await
            {
                ctx.cred_proxy.set_session_target(
                    &ctx.local_sid,
                    daemon_addr,
                    tab.id.clone(),
                    tab_token,
                );
                *lock_unpoisoned(&ctx.current_tab_id) = Some(tab.id.clone());
                acp_stderr_log(&format!(
                    "re-registered `{}` with restarted daemon as `{}`",
                    ctx.local_sid, tab.id
                ));
                stream_opt = Some(new_stream);
                break;
            }

            tokio::select! {
                () = tokio::time::sleep(RECONNECT_POLL_INTERVAL) => {}
                () = ctx.close_notify.notified() => {
                    ctx.cred_proxy.remove_session(&ctx.local_sid);
                    return;
                }
            }
        }
    }
}
