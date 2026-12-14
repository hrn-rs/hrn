//! `hrn daemon` and `hrn attach`: multi-agent loopback HTTP+SSE daemon backed by `AgentRuntime`.

use crate::config::Config;
use crate::mcp;
use crate::session_hub::{SessionHub, TurnIoOptions, session_summary_dto};
use crate::term::{err_line, out};
use crate::wiring::{Background, build_runtime_with_tools, open_store};
use hrn_edge_ipc::auth::now_unix_ms;
use hrn_edge_ipc::{
    ApproveRequest, CreateSessionRequest, DaemonBackend, DaemonEvent, DaemonServer, HostTrustStore,
    IpcClient, RestoreSessionRequest, RunFile, SessionSummaryDto, SshTunnel, StartTurnRequest,
    ensure_host_identity, generate_token, parse_remote_target, remove_run_file_if_owned,
    write_run_file,
};
use hrn_edge_mcp::{McpManager, McpToolSet};
use hrn_harness::AgentRuntime;
use hrn_kernel::{
    AgentEvent, AgentStatus, BoxFuture, HrnError, PermissionMode, Result, SessionStore,
    ThinkingLevel,
};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::sync::broadcast;

struct RuntimeDaemonBackend {
    runtime: Arc<RwLock<AgentRuntime>>,
    store: Arc<dyn SessionStore>,
    hub: SessionHub,
}

impl RuntimeDaemonBackend {
    fn new(runtime: Arc<RwLock<AgentRuntime>>, store: Arc<dyn SessionStore>) -> Self {
        Self {
            runtime,
            store,
            hub: SessionHub::new(),
        }
    }

    fn current_runtime(&self) -> AgentRuntime {
        self.runtime
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

impl DaemonBackend for RuntimeDaemonBackend {
    fn list_sessions(&self) -> BoxFuture<Result<Vec<SessionSummaryDto>>> {
        self.hub.list_sessions(&self.store)
    }

    fn create_session(&self, req: CreateSessionRequest) -> BoxFuture<Result<SessionSummaryDto>> {
        let runtime = self.current_runtime();
        Box::pin(async move {
            let cwd = PathBuf::from(&req.cwd);
            if !cwd.is_dir() {
                return Err(HrnError::Config(format!(
                    "`cwd` is not a directory: {}",
                    cwd.display()
                )));
            }
            let meta = runtime.create_session(
                req.title,
                &cwd,
                req.model,
                req.thinking,
                req.permission_mode,
            )?;
            Ok(session_summary_dto(meta, false))
        })
    }

    fn start_turn(&self, session_id: String, req: StartTurnRequest) -> BoxFuture<Result<()>> {
        let runtime = self.current_runtime();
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
                    fail_closed_without_subscribers: true,
                    enable_ask: false,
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

    fn approve(&self, session_id: String, req: ApproveRequest) -> BoxFuture<Result<()>> {
        let res = self
            .hub
            .approve_bool(&session_id, &req.call_id, req.approved);
        Box::pin(async move { res })
    }

    fn restore_session(
        &self,
        session_id: String,
        req: RestoreSessionRequest,
    ) -> BoxFuture<Result<bool>> {
        let runtime = self.current_runtime();
        let chan = self.hub.channel(&session_id);
        let already_running = self.hub.is_active(&session_id);
        Box::pin(async move {
            if already_running {
                return Ok(false);
            }
            if !runtime.diagnose_session(&session_id)?.is_interrupted() {
                return Ok(false);
            }
            let io = chan.build_turn_io(
                &session_id,
                TurnIoOptions {
                    auto_approve: req.auto_approve,
                    fail_closed_without_subscribers: true,
                    enable_ask: false,
                },
            );
            tokio::spawn(async move {
                let _ = runtime.restore_turn(&session_id, &chan.control, io).await;
            });
            Ok(true)
        })
    }

    fn subscribe(&self, session_id: String) -> BoxFuture<Result<broadcast::Receiver<DaemonEvent>>> {
        self.hub.subscribe(&self.store, session_id)
    }
}

/// Run the local loopback `hrn daemon` until `Ctrl+C`.
pub(crate) async fn run_daemon(
    cfg: &Config,
    config_path: Option<PathBuf>,
    db_path: &Path,
    run_file_path: &Path,
    host_key_path: &Path,
    listen: &str,
) -> Result<()> {
    let listen_addr: SocketAddr = listen
        .parse()
        .map_err(|e| HrnError::Config(format!("invalid --listen address `{listen}`: {e}")))?;
    #[cfg(unix)]
    let sighup_task = spawn_sighup_ignore();
    let identity = ensure_host_identity(host_key_path)?;
    let token = generate_token()?;
    let store = open_store(db_path, false)?;
    let cwd = std::env::current_dir()?;
    let cfg = cfg.clone();
    let background = Background::new();
    // Build the initial runtime without waiting for slow/offline MCP servers so the daemon binds
    // its loopback socket and writes `run.json` immediately; MCP warms up asynchronously below.
    let initial_runtime = build_runtime_with_tools(
        &cfg,
        Arc::clone(&store),
        &cwd,
        &McpToolSet::default(),
        &background,
    )?;
    let shared_runtime = Arc::new(RwLock::new(initial_runtime.clone()));

    let data_dir = run_file_dir(run_file_path);
    let mux = Arc::new(hrn_mux::MuxManager::new_with_config(
        Arc::clone(&shared_runtime),
        data_dir.clone(),
        token.clone(),
        cfg.mux.clone(),
        config_path.clone(),
        Arc::new(crate::mux::host::BinMuxHost),
    ));
    let backend = Arc::new(RuntimeDaemonBackend::new(
        Arc::clone(&shared_runtime),
        Arc::clone(&store) as Arc<dyn SessionStore>,
    ));
    let mux_api: Arc<dyn hrn_edge_ipc::MuxBackend> =
        Arc::new(hrn_mux::MuxBackendHandle(Arc::clone(&mux)));
    let handle = DaemonServer::bind_with_mux(
        listen_addr,
        token.clone(),
        identity.fingerprint.clone(),
        backend,
        Some(Arc::clone(&mux_api)),
    )
    .await?;
    let bound = handle.addr();
    let remote_setup = (
        data_dir.as_path(),
        config_path,
        identity.fingerprint.as_str(),
    );
    let remote = crate::remote_daemon::start(&handle, mux_api, remote_setup, &cfg.remote).await;
    start_update_service(&handle, &cfg.update, &data_dir);
    mux.set_daemon_addr(bound);
    mux.restore_saved_workspaces();
    mux.ensure_notification_dispatcher();
    let turn_hook_task = std::env::var_os(hrn_mux::turn_hook::TURN_DONE_CMD_ENV)
        .filter(|v| !v.is_empty())
        .map(|cmd| hrn_mux::turn_hook::spawn_turn_done_hook(mux.subscribe_events(), cmd.into()));
    let mut shutdown_rx = handle.subscribe_shutdown();
    let pid = std::process::id();
    write_daemon_run_file(run_file_path, pid, bound, token, &identity.fingerprint)?;

    let autostart_task = tokio::spawn(Arc::clone(&mux).auto_start_orchestrators(cwd.clone()));
    let mcp_slot: Arc<tokio::sync::Mutex<Option<McpManager>>> =
        Arc::new(tokio::sync::Mutex::new(None));
    let mcp_task = spawn_daemon_mcp_warmup(
        cfg,
        Arc::clone(&store),
        cwd,
        background,
        shared_runtime,
        Arc::clone(&mcp_slot),
    );

    out(&format!(
        "hrn daemon listening on {bound}\nhost-key: {}\nrun-file: {}\nPress Ctrl+C to stop.\n",
        identity.fingerprint,
        run_file_path.display()
    ));

    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = shutdown_rx.changed() => {}
    }
    out("\nshutting down hrn daemon...\n");
    #[cfg(unix)]
    if let Some(task) = sighup_task {
        task.abort();
    }
    autostart_task.abort();
    mcp_task.abort();
    if let Some(task) = turn_hook_task {
        task.abort();
    }
    crate::remote_daemon::stop(remote).await;
    mux.shutdown_all().await;
    handle.shutdown().await;
    if let Some(mcp_manager) = mcp_slot.lock().await.take() {
        mcp_manager.shutdown().await;
    }
    remove_run_file_if_owned(run_file_path, pid);
    Ok(())
}

fn run_file_dir(run_file_path: &Path) -> PathBuf {
    run_file_path
        .parent()
        .map_or_else(|| PathBuf::from("."), Path::to_path_buf)
}

fn start_update_service(
    handle: &hrn_edge_ipc::DaemonHandle,
    cfg: &crate::config::UpdateConfig,
    data_dir: &Path,
) {
    use crate::update::service::{UpdateApi, UpdateService};
    let svc = match UpdateService::for_daemon(cfg, data_dir) {
        Ok(svc) => Arc::new(svc),
        Err(err) => {
            err_line(&format!("warning: update checks disabled: {err}"));
            return;
        }
    };
    handle.attach_update(Arc::new(UpdateApi(Arc::clone(&svc))));
    svc.spawn_background(handle.subscribe_shutdown());
}

fn write_daemon_run_file(
    path: &Path,
    pid: u32,
    bound: SocketAddr,
    token: String,
    host_key: &str,
) -> Result<()> {
    write_run_file(
        path,
        &RunFile {
            pid,
            addr: bound.to_string(),
            token,
            host_key: host_key.to_owned(),
            started_at_ms: now_unix_ms(),
            protocol_version: hrn_edge_ipc::IPC_PROTOCOL_VERSION,
            capabilities: hrn_edge_ipc::daemon_capabilities(),
            exe: std::env::current_exe()
                .ok()
                .map(|p| p.to_string_lossy().into_owned()),
        },
    )
}

/// Ignore `SIGHUP` on Unix so a detached daemon survives its launching PTY or terminal closing.
#[cfg(unix)]
fn spawn_sighup_ignore() -> Option<tokio::task::JoinHandle<()>> {
    let mut sig = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()).ok()?;
    Some(tokio::spawn(
        async move { while sig.recv().await.is_some() {} },
    ))
}

fn spawn_daemon_mcp_warmup(
    cfg: Config,
    store: Arc<hrn_edge_store::SqliteStore>,
    cwd: PathBuf,
    background: Background,
    shared_runtime: Arc<RwLock<AgentRuntime>>,
    mcp_slot: Arc<tokio::sync::Mutex<Option<McpManager>>>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let (servers, mut warnings) = mcp::resolve_servers(&cfg, &cwd);
        if servers.is_empty() {
            for warn in warnings {
                err_line(&format!("warning: {warn}"));
            }
            return;
        }
        let Ok(http) = hrn_edge_http::HttpClient::new() else {
            return;
        };
        let cache = mcp::tool_cache();
        let manager = McpManager::open(servers, http, cache.as_ref()).await;
        background.set_mcp_resources(manager.resources());
        warnings.extend(manager.warnings());
        for warn in warnings {
            err_line(&format!("warning: {warn}"));
        }
        let tools = manager.tool_set(cfg.mcp_tool_budget);
        if let Ok(rebuilt) = build_runtime_with_tools(&cfg, store, &cwd, &tools, &background) {
            *shared_runtime
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = rebuilt;
        }
        *mcp_slot.lock().await = Some(manager);
    })
}

/// `hrn attach <session-or-ssh-url>`: stream live events and allow `/steer`, `/approve`, `/deny`,
/// `/interrupt`, or sending a prompt.
pub(crate) async fn attach(
    target: &str,
    run_file_path: &Path,
    trust_store_path: &Path,
) -> Result<()> {
    let (tunnel_guard, client, summary) = if target.starts_with("ssh://") {
        let remote = parse_remote_target(target)?;
        let trust_store = HostTrustStore::load(trust_store_path)?;
        let tunnel = SshTunnel::connect(&remote, &trust_store).await?;
        let client = tunnel.client().clone();
        let summary = resolve_session(&client, remote.session_id.as_deref()).await?;
        (Some(tunnel), client, summary)
    } else {
        let client = IpcClient::from_run_file(run_file_path)?;
        let _ = client.health().await?;
        let summary = resolve_session(&client, Some(target)).await?;
        (None, client, summary)
    };

    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let session_id = handle_orphan_attach(&client, &summary, &mut lines).await?;

    out(&format!(
        "attached to session `{session_id}` (type a prompt, `/steer <msg>`, `/approve <call_id>`, `/deny <call_id>`, `/interrupt`, or `/quit`)\n"
    ));

    let mut events = client.subscribe_events(&session_id).await?;
    let event_task = tokio::spawn(async move {
        while let Ok(Some(ev)) = events.next_event().await {
            render_daemon_event(&ev);
        }
    });

    while let Ok(Some(line)) = lines.next_line().await {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed == "/quit" || trimmed == "/exit" {
            break;
        }
        if trimmed == "/interrupt" {
            if let Err(e) = client.interrupt(&session_id).await {
                err_line(&format!("error: {e}"));
            }
        } else if let Some(msg) = trimmed.strip_prefix("/steer ") {
            if let Err(e) = client.steer(&session_id, msg.trim().to_owned()).await {
                err_line(&format!("error: {e}"));
            }
        } else if let Some(call_id) = trimmed.strip_prefix("/approve ") {
            if let Err(e) = client
                .approve(&session_id, call_id.trim().to_owned(), true)
                .await
            {
                err_line(&format!("error: {e}"));
            }
        } else if let Some(call_id) = trimmed.strip_prefix("/deny ") {
            if let Err(e) = client
                .approve(&session_id, call_id.trim().to_owned(), false)
                .await
            {
                err_line(&format!("error: {e}"));
            }
        } else if let Err(e) = client
            .start_turn(
                &session_id,
                &StartTurnRequest {
                    prompt: trimmed.to_owned(),
                    auto_approve: false,
                },
            )
            .await
        {
            err_line(&format!("error: {e}"));
        }
    }

    event_task.abort();
    if let Some(tunnel) = tunnel_guard {
        tunnel.close().await;
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OrphanChoice {
    Restore,
    ContinueViewing,
    NewSession,
}

async fn handle_orphan_attach(
    client: &IpcClient,
    summary: &SessionSummaryDto,
    lines: &mut tokio::io::Lines<BufReader<tokio::io::Stdin>>,
) -> Result<String> {
    let session_id = summary.id.clone();
    if summary.status != AgentStatus::Working || summary.active_turn {
        return Ok(session_id);
    }
    out(&format!(
        "session `{session_id}` is marked working with no live owner · [r]estore · [c]ontinue viewing · [n]ew: "
    ));
    let answer = lines.next_line().await.ok().flatten().unwrap_or_default();
    match parse_orphan_choice(&answer) {
        OrphanChoice::Restore => {
            if client.restore_session(&session_id, false).await? {
                out("restored: going on with the interrupted turn…\n");
            } else {
                out("restored: nothing was left unfinished\n");
            }
            Ok(session_id)
        }
        OrphanChoice::ContinueViewing => {
            out("continuing in view mode\n");
            Ok(session_id)
        }
        OrphanChoice::NewSession => {
            let created = client
                .create_session(&CreateSessionRequest {
                    title: "attached session".to_owned(),
                    cwd: summary.cwd.clone(),
                    model: summary.model.clone(),
                    thinking: ThinkingLevel::default(),
                    permission_mode: PermissionMode::default(),
                })
                .await?;
            out(&format!("started new session `{}`\n", created.id));
            Ok(created.id)
        }
    }
}

fn parse_orphan_choice(raw: &str) -> OrphanChoice {
    match raw.trim().to_ascii_lowercase().as_str() {
        "r" | "restore" => OrphanChoice::Restore,
        "n" | "new" => OrphanChoice::NewSession,
        _ => OrphanChoice::ContinueViewing,
    }
}

async fn resolve_session(client: &IpcClient, wanted: Option<&str>) -> Result<SessionSummaryDto> {
    let sessions = client.list_sessions().await?;
    match wanted.map(str::trim).filter(|s| !s.is_empty()) {
        Some(prefix) => {
            let matches: Vec<&SessionSummaryDto> = sessions
                .iter()
                .filter(|s| s.id == prefix || s.id.starts_with(prefix))
                .collect();
            match matches.as_slice() {
                [only] => Ok((*only).clone()),
                [] => Err(HrnError::Store(format!(
                    "no daemon session matching `{prefix}`"
                ))),
                _ => Err(HrnError::Config(format!(
                    "ambiguous session prefix `{prefix}` ({} matches)",
                    matches.len()
                ))),
            }
        }
        None => sessions
            .into_iter()
            .next()
            .ok_or_else(|| HrnError::Store("remote daemon has no sessions yet".to_owned())),
    }
}

fn render_daemon_event(ev: &DaemonEvent) {
    match &ev.event {
        AgentEvent::TextDelta { delta } => out(delta),
        AgentEvent::ToolStart {
            name, arguments, ..
        } => {
            let preview: String = arguments.chars().take(120).collect();
            out(&format!("\n[tool:{name}] {preview}\n"));
        }
        AgentEvent::ToolDone { name, is_error, .. } => {
            let tag = if *is_error { "ERR" } else { "ok" };
            out(&format!("[tool:{name} {tag}]\n"));
        }
        AgentEvent::ApprovalRequested { request } => {
            out(&format!(
                "\n[approval needed] id={} tool={} — {} (use `/approve {}` or `/deny {}`)\n",
                request.id, request.tool_name, request.summary, request.id, request.id
            ));
        }
        AgentEvent::AdvisorNote { model, note } => {
            out(&format!("\n[advisor · {model}]\n{note}\n"));
        }
        AgentEvent::AssistantNote { text } if !text.is_empty() => {
            out(&format!("\n{text}\n"));
        }
        AgentEvent::TurnDone { steps, .. } => {
            out(&format!("\n[turn done in {steps} steps]\n"));
        }
        AgentEvent::TurnError { code, message, .. } => {
            err_line(&format!("[turn error {code}] {message}"));
        }
        _ => {}
    }
}

#[cfg(test)]
#[path = "daemon_tests.rs"]
mod tests;
