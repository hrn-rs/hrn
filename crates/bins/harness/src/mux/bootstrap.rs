//! Detached daemon auto-bootstrap, admin scope enforcement, and `hrn mux` CLI commands.

use crate::cli::{
    MuxCommand, MuxConfigArgs, MuxDirectorArgs, MuxNewArgs, MuxRestartArgs, MuxSubdirectorArgs,
    MuxWorkspaceCommand,
};
use crate::sub_cmd::{is_leaf_subagent_env, parse_loopback_url_addr};
use crate::term::out;
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use hrn_edge_ipc::{
    AgentDriverKind, CreateTabRequest, CreateWorkspaceRequest, IpcClient, MuxConfigDto,
    MuxStartupView, PromptDelivery, PromptMode, RestartTabRequest, RestartTabsRequest,
    RestartTabsResponse, SendPromptRequest, SendPromptResponse, StructuredProtocol, TabDto,
    TabRole, TabStatus, TabTransport, WaitTabsMode, WaitTabsRequest, WaitTabsResponse,
    WorkspaceDto,
};
use hrn_kernel::{HrnError, Result};
use std::io::IsTerminal as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;
const DAEMON_START_TIMEOUT: Duration = Duration::from_secs(20);
const DAEMON_STOP_TIMEOUT: Duration = Duration::from_secs(10);
const DAEMON_POLL_FAST: Duration = Duration::from_millis(25);
const DAEMON_POLL_SLOW: Duration = Duration::from_millis(100);
const DAEMON_FAST_POLL_WINDOW: Duration = Duration::from_secs(1);
const DAEMON_FAST_FAIL_GRACE: Duration = Duration::from_millis(1500);

fn daemon_poll_delay(elapsed: Duration) -> Duration {
    if elapsed < DAEMON_FAST_POLL_WINDOW {
        DAEMON_POLL_FAST
    } else {
        DAEMON_POLL_SLOW
    }
}

/// Connect to an already-running local `hrn daemon`, or spawn a detached one and wait for `/health`.
pub(crate) async fn connect_or_start_daemon(run_file_path: &Path) -> Result<IpcClient> {
    if let Ok(client) = IpcClient::from_run_file(run_file_path)
        && client.health().await.is_ok()
    {
        return Ok(client);
    }

    let log_path = daemon_startup_log_path(run_file_path);
    if let Some(parent) = log_path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let _ = std::fs::remove_file(&log_path);

    let spawn_log = log_path.clone();
    tokio::task::spawn_blocking(move || spawn_detached_daemon(&spawn_log))
        .await
        .map_err(|e| HrnError::Io(format!("detached `hrn daemon` launcher failed: {e}")))??;

    let started = Instant::now();
    let deadline = started + DAEMON_START_TIMEOUT;
    loop {
        if let Ok(client) = IpcClient::from_run_file(run_file_path)
            && client.health().await.is_ok()
        {
            return Ok(client);
        }
        if started.elapsed() >= DAEMON_FAST_FAIL_GRACE
            && let Some(err_detail) = read_fatal_daemon_log(&log_path)
        {
            return Err(HrnError::Io(format!(
                "detached `hrn daemon` failed to start: {err_detail}"
            )));
        }
        if Instant::now() >= deadline {
            let detail = read_non_empty_daemon_log(&log_path)
                .map(|msg| format!(" (daemon stderr: {msg})"))
                .unwrap_or_default();
            return Err(HrnError::Io(format!(
                "timed out waiting for detached `hrn daemon` to become healthy (`{}`){detail}",
                run_file_path.display()
            )));
        }
        tokio::time::sleep(daemon_poll_delay(started.elapsed())).await;
    }
}

fn daemon_startup_log_path(run_file_path: &Path) -> PathBuf {
    run_file_path
        .parent()
        .map_or_else(|| PathBuf::from("."), Path::to_path_buf)
        .join("daemon-startup.log")
}

fn read_non_empty_daemon_log(log_path: &Path) -> Option<String> {
    let raw = std::fs::read_to_string(log_path).ok()?;
    let trimmed = raw.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

fn read_fatal_daemon_log(log_path: &Path) -> Option<String> {
    let text = read_non_empty_daemon_log(log_path)?;
    text.lines()
        .any(|line| {
            let l = line.trim_start();
            l.starts_with("error:") || l.starts_with("Error:")
        })
        .then_some(text)
}

fn spawn_detached_daemon(log_path: &Path) -> Result<()> {
    let exe = std::env::current_exe()
        .map_err(|e| HrnError::Io(format!("locate current `hrn` executable: {e}")))?;
    let active_profile = crate::paths::active_profile();

    #[cfg(windows)]
    {
        spawn_detached_daemon_windows(&exe, active_profile.as_deref(), log_path)
    }

    #[cfg(not(windows))]
    {
        let stderr = std::fs::File::create(log_path).map_or_else(|_| Stdio::null(), Stdio::from);
        let mut cmd = Command::new(&exe);
        cmd.arg("daemon")
            .env("HRN_DAEMON_STARTUP_LOG", log_path)
            .env_remove("HRN_MUX_NATIVE_HOOKS")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(stderr);
        if let Some(profile) = active_profile {
            cmd.env("HRN_PROFILE", profile);
        }
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt as _;
            // Detach into its own process group so parent PTY/TUI teardown (SIGHUP or
            // ProcessJob group cleanup) never terminates the background daemon.
            cmd.process_group(0);
        }
        cmd.spawn()
            .map_err(|e| HrnError::Io(format!("spawn detached `hrn daemon`: {e}")))?;
        Ok(())
    }
}

#[cfg(windows)]
fn spawn_detached_daemon_windows(
    exe: &Path,
    active_profile: Option<&str>,
    log_path: &Path,
) -> Result<()> {
    use std::os::windows::process::CommandExt as _;

    // `CREATE_BREAKAWAY_FROM_JOB` detaches from `guard_process_tree()`; `CREATE_NO_WINDOW`
    // ensures the daemon never attaches to the parent's console / ConPTY.
    let flags_breakaway = hrn_edge_proc::CREATE_BREAKAWAY_FROM_JOB | CREATE_NO_WINDOW;
    let all_tty = std::io::stdin().is_terminal()
        && std::io::stdout().is_terminal()
        && std::io::stderr().is_terminal();

    // When all three standard streams are terminals (interactive `hrn` / ConPTY launch), there
    // are no parent stdout/stderr pipes whose EOF could block on `bInheritHandles = TRUE`. Spawn
    // directly to avoid PowerShell's ~850ms cold-start penalty.
    if all_tty && try_spawn_direct_windows(exe, active_profile, log_path, flags_breakaway) {
        return Ok(());
    }

    // When any stdio stream is piped/redirected (e.g. `hrn mux ls` captured by a caller),
    // `std::process::Command::spawn` passes `bInheritHandles = TRUE` on Windows, which duplicates
    // parent pipe handles into the detached daemon and blocks callers waiting for EOF. PowerShell
    // `Start-Process` without `-RedirectStandardError` uses `ShellExecuteExW` (`UseShellExecute`),
    // inheriting zero handles while forwarding the environment block (`HRN_DAEMON_STARTUP_LOG`).
    let ps_cmd =
        "Start-Process -FilePath $env:HRN_DAEMON_EXE -ArgumentList 'daemon' -WindowStyle Hidden";
    for flags in [flags_breakaway, CREATE_NO_WINDOW] {
        let mut ps = Command::new("powershell.exe");
        ps.args([
            "-NoProfile",
            "-NonInteractive",
            "-WindowStyle",
            "Hidden",
            "-Command",
            ps_cmd,
        ])
        .env("HRN_DAEMON_EXE", exe)
        .env("HRN_DAEMON_STARTUP_LOG", log_path)
        .env_remove("HRN_MUX_NATIVE_HOOKS")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .creation_flags(flags);
        if let Some(profile) = active_profile {
            ps.env("HRN_PROFILE", profile);
        }
        if let Ok(status) = ps.status()
            && status.success()
        {
            return Ok(());
        }
    }

    // Defensive fallback if `powershell.exe` is unavailable in the environment.
    if !all_tty && try_spawn_direct_windows(exe, active_profile, log_path, flags_breakaway) {
        return Ok(());
    }
    Err(HrnError::Io(
        "spawn detached `hrn daemon` failed".to_owned(),
    ))
}

#[cfg(windows)]
fn try_spawn_direct_windows(
    exe: &Path,
    active_profile: Option<&str>,
    log_path: &Path,
    flags_breakaway: u32,
) -> bool {
    use std::os::windows::process::CommandExt as _;

    for flags in [flags_breakaway, CREATE_NO_WINDOW] {
        let mut cmd = Command::new(exe);
        cmd.arg("daemon")
            .env("HRN_DAEMON_STARTUP_LOG", log_path)
            .env_remove("HRN_MUX_NATIVE_HOOKS")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(flags);
        if let Some(profile) = active_profile {
            cmd.env("HRN_PROFILE", profile);
        }
        if cmd.spawn().is_ok() {
            return true;
        }
    }
    false
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum MuxScopeKind {
    Admin,
    Workspace { workspace_id: String },
}

enum MuxCliScope {
    Admin(IpcClient),
    Workspace {
        client: IpcClient,
        workspace_id: String,
    },
}

/// Enforce 4-tier `hrn mux` authority boundaries:
/// - L0 Leaf subagents (`HRN_SUB_LEAF=1`) are always refused.
/// - L1 Main Agent sessions (`HRN_TAB_ID` without `HRN_HUB_ADMIN=1` or `HRN_WS_TOKEN`) are refused
///   and directed to `hrn sub`.
/// - L2 Workspace Sub-directors (`HRN_WS_TOKEN` + `HRN_WORKSPACE_ID`) get strictly workspace-scoped
///   access to `/v1/ws/{ws_id}/*`.
/// - L3 Global Director (`HRN_HUB_ADMIN=1`) and host terminals get full daemon admin access.
fn check_mux_scope(
    in_leaf: bool,
    tab_id: Option<&str>,
    hub_admin: Option<&str>,
    ws_id: Option<&str>,
    ws_token: Option<&str>,
) -> Result<MuxScopeKind> {
    if in_leaf {
        return Err(HrnError::Auth(
            "`hrn mux` is forbidden inside a flat Task subagent (`HRN_SUB_LEAF=1`)".to_owned(),
        ));
    }
    let is_admin = hub_admin.is_some_and(|v| v.trim() == "1");
    if is_admin {
        return Ok(MuxScopeKind::Admin);
    }
    let has_ws_token = ws_token.is_some_and(|s| !s.trim().is_empty());
    let ws_id_trimmed = ws_id.map(str::trim).filter(|s| !s.is_empty());
    if has_ws_token {
        let Some(workspace_id) = ws_id_trimmed else {
            return Err(HrnError::Auth(
                "`HRN_WS_TOKEN` is set without `HRN_WORKSPACE_ID`".to_owned(),
            ));
        };
        return Ok(MuxScopeKind::Workspace {
            workspace_id: workspace_id.to_owned(),
        });
    }
    let has_tab = tab_id.is_some_and(|s| !s.trim().is_empty());
    if has_tab {
        return Err(HrnError::Auth(
            "`hrn mux` control is restricted to the user, Global Director (`HRN_HUB_ADMIN=1`), \
             or Workspace Sub-directors (`HRN_WS_TOKEN`); L1 sessions must use `hrn sub` for flat tasks"
                .to_owned(),
        ));
    }
    Ok(MuxScopeKind::Admin)
}

async fn resolve_mux_scope(run_file_path: &Path) -> Result<MuxCliScope> {
    let tab_id = std::env::var("HRN_TAB_ID").ok();
    let hub_admin = std::env::var("HRN_HUB_ADMIN").ok();
    let ws_id = std::env::var("HRN_WORKSPACE_ID").ok();
    let ws_token = std::env::var("HRN_WS_TOKEN").ok();
    match check_mux_scope(
        is_leaf_subagent_env(),
        tab_id.as_deref(),
        hub_admin.as_deref(),
        ws_id.as_deref(),
        ws_token.as_deref(),
    )? {
        MuxScopeKind::Admin => {
            if hub_admin.as_deref().map(str::trim) == Some("1")
                && let (Ok(url), Ok(token)) = (
                    std::env::var("HRN_MUX_URL"),
                    std::env::var("HRN_MUX_ADMIN_TOKEN"),
                )
                && !url.trim().is_empty()
                && !token.trim().is_empty()
            {
                let addr = parse_loopback_url_addr(&url)?;
                return Ok(MuxCliScope::Admin(IpcClient::new(
                    addr,
                    token.trim().to_owned(),
                    None,
                )?));
            }
            Ok(MuxCliScope::Admin(
                connect_or_start_daemon(run_file_path).await?,
            ))
        }
        MuxScopeKind::Workspace { workspace_id } => {
            let url = std::env::var("HRN_MUX_URL").map_err(|_| {
                HrnError::Auth("workspace Sub-director is missing `HRN_MUX_URL`".to_owned())
            })?;
            let token = ws_token
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    HrnError::Auth("workspace Sub-director is missing `HRN_WS_TOKEN`".to_owned())
                })?;
            let addr = parse_loopback_url_addr(&url)?;
            let client = IpcClient::new(addr, token.to_owned(), None)?;
            Ok(MuxCliScope::Workspace {
                client,
                workspace_id,
            })
        }
    }
}

/// Dispatch `hrn` (bare) or `hrn mux <subcommand>`.
pub(crate) async fn run_mux_command(
    command: Option<MuxCommand>,
    run_file_path: &Path,
) -> Result<()> {
    if matches!(command, Some(MuxCommand::Stop)) {
        return run_stop(run_file_path).await;
    }
    match resolve_mux_scope(run_file_path).await? {
        MuxCliScope::Admin(client) => match command {
            None => {
                if std::io::stdin().is_terminal() && std::io::stdout().is_terminal() {
                    let cwd = std::env::current_dir()?;
                    crate::mux::tui_client::run_mux_tui_client(
                        client,
                        cwd,
                        Some(run_file_path.to_path_buf()),
                    )
                    .await
                } else {
                    let tabs = client.list_tabs().await?;
                    print_tabs(&tabs, false)?;
                    Ok(())
                }
            }
            Some(cmd) => Box::pin(run_admin_subcommand(&client, cmd)).await,
        },
        MuxCliScope::Workspace {
            client,
            workspace_id,
        } => match command {
            None => Err(HrnError::Auth(
                "interactive `hrn` monitor requires host or Global Director scope; \
                 Sub-directors use `hrn mux ls|new|send|wait|screen|rename|restart|close|prune`"
                    .to_owned(),
            )),
            Some(cmd) => {
                Box::pin(run_workspace_scoped_subcommand(&client, &workspace_id, cmd)).await
            }
        },
    }
}

async fn run_stop(run_file_path: &Path) -> Result<()> {
    let tab_id = std::env::var("HRN_TAB_ID").ok();
    let hub_admin = std::env::var("HRN_HUB_ADMIN").ok();
    let ws_id = std::env::var("HRN_WORKSPACE_ID").ok();
    let ws_token = std::env::var("HRN_WS_TOKEN").ok();
    let scope = check_mux_scope(
        is_leaf_subagent_env(),
        tab_id.as_deref(),
        hub_admin.as_deref(),
        ws_id.as_deref(),
        ws_token.as_deref(),
    )?;
    if !matches!(scope, MuxScopeKind::Admin) {
        return Err(HrnError::Auth(
            "workspace Sub-directors cannot stop the shared `hrn` daemon".to_owned(),
        ));
    }

    let Ok(client) = IpcClient::from_run_file(run_file_path) else {
        out("hrn daemon is not running\n");
        return Ok(());
    };
    if client.health().await.is_err() {
        out("hrn daemon is not running (stale run.json)\n");
        return Ok(());
    }
    client.shutdown().await?;
    // Wait until the daemon finishes `shutdown_all()` (restoring shared `.codex`/`.agents` hook
    // files and removing `run.json`) before returning to the caller.
    let started = Instant::now();
    let deadline = started + DAEMON_STOP_TIMEOUT;
    while Instant::now() < deadline {
        if !run_file_path.exists() && client.health().await.is_err() {
            out("hrn daemon stopped\n");
            return Ok(());
        }
        tokio::time::sleep(daemon_poll_delay(started.elapsed())).await;
    }
    out("hrn daemon shutdown requested\n");
    Ok(())
}

async fn run_admin_subcommand(client: &IpcClient, cmd: MuxCommand) -> Result<()> {
    match cmd {
        MuxCommand::Ws { command } => run_workspace_subcommand(client, command).await?,
        MuxCommand::Ls { json } => {
            let tabs = client.list_tabs().await?;
            print_tabs(&tabs, json)?;
        }
        MuxCommand::New(args) => run_new_session_subcommand(client, *args).await?,
        MuxCommand::Rename { tab, title } => run_admin_rename_tab(client, &tab, title).await?,
        MuxCommand::Director(args) => {
            Box::pin(spawn_orchestrator_tab(client, (*args).into())).await?;
        }
        MuxCommand::Subdirector(args) => {
            Box::pin(spawn_orchestrator_tab(client, (*args).into())).await?;
        }
        MuxCommand::Config(args) => Box::pin(run_config_subcommand(client, *args)).await?,
        MuxCommand::Send {
            tab,
            prompt,
            notify,
            no_notify,
            steer,
        } => {
            run_send_subcommand(client, None, &tab, prompt, (notify, no_notify), steer).await?;
        }
        MuxCommand::Wait {
            tabs,
            any,
            on,
            timeout,
            json,
        } => run_wait_subcommand(client, None, tabs, any, on.as_deref(), timeout, json).await?,
        MuxCommand::Screen { tab, ansi } => print_tab_screen(client, None, &tab, ansi).await?,
        MuxCommand::Close { tab } => run_admin_close_tab(client, &tab).await?,
        MuxCommand::Restart(args) => {
            Box::pin(run_restart_subcommand(client, None, *args)).await?;
        }
        MuxCommand::Prune { json } => {
            let res = client.prune_tabs().await?;
            print_pruned_tabs(&res.pruned_tab_ids, json)?;
        }
        MuxCommand::Stop => unreachable!("handled before connecting"),
    }
    Ok(())
}

async fn run_admin_rename_tab(client: &IpcClient, tab: &str, title: String) -> Result<()> {
    let resolved = resolve_admin_tab(client, tab).await?;
    let updated = client.rename_tab(&resolved.id, title).await?;
    out(&format!(
        "renamed #{} ({}) -> {}\n",
        updated.index, updated.id, updated.title
    ));
    Ok(())
}

async fn run_admin_close_tab(client: &IpcClient, tab: &str) -> Result<()> {
    let resolved = resolve_admin_tab(client, tab).await?;
    client.close_tab(&resolved.id).await?;
    out(&format!("closed #{} ({})\n", resolved.index, resolved.id));
    Ok(())
}

async fn resolve_admin_tab(client: &IpcClient, selector: &str) -> Result<TabDto> {
    let tabs = client.list_tabs().await?;
    resolve_tab_target(&tabs, selector).cloned()
}

async fn run_new_session_subcommand(client: &IpcClient, args: MuxNewArgs) -> Result<()> {
    let observer = resolve_cli_notify_tab_id(args.notify, args.no_notify, true);
    let resolved_driver = match args.driver.or(args.driver_pos) {
        Some(d) => d,
        None => client.get_mux_config().await.map_or_else(
            |_| "hrn".to_owned(),
            |c| c.default_session_driver.as_str().to_owned(),
        ),
    };
    let inherited_workspace = args.workspace.or_else(|| {
        let is_director = std::env::var("HRN_HUB_ADMIN").is_ok_and(|v| v.trim() == "1");
        if is_director {
            return None;
        }
        std::env::var("HRN_WORKSPACE_ID")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
    });
    let tab = spawn_tab(
        client,
        SpawnTabArgs {
            driver_raw: &resolved_driver,
            cwd: args.cwd,
            workspace: inherited_workspace,
            title: args.title,
            model: args.model,
            resume_session_id: args.resume,
            fresh: false,
            initial_prompt: args.prompt,
            notify_tab_id: observer,
            role: TabRole::Session,
            transport: args.transport,
        },
    )
    .await?;
    print_tab_created(&tab, args.json)
}

async fn run_send_subcommand(
    client: &IpcClient,
    workspace_id: Option<&str>,
    tab: &str,
    prompt: String,
    (notify, no_notify): (bool, bool),
    steer: bool,
) -> Result<()> {
    let resolved = match workspace_id {
        Some(ws) => {
            let tabs = client.ws_list_tabs(ws).await?;
            resolve_tab_target(&tabs, tab)?.clone()
        }
        None => resolve_admin_tab(client, tab).await?,
    };
    let notify_tab_id = resolve_cli_notify_tab_id(notify, no_notify, workspace_id.is_none());
    let req = SendPromptRequest {
        prompt,
        notify_tab_id,
        client_msg_id: None,
        mode: if steer {
            PromptMode::Steer
        } else {
            PromptMode::Queue
        },
        attachments: Vec::new(),
    };
    let res = match workspace_id {
        Some(ws) => {
            client
                .ws_send_tab_prompt_req(ws, &resolved.id, &req)
                .await?
        }
        None => client.send_tab_prompt_req(&resolved.id, &req).await?,
    };
    out(&send_outcome_line(&resolved, &res));
    Ok(())
}

fn send_outcome_line(tab: &TabDto, res: &SendPromptResponse) -> String {
    match (&res.queued, res.position) {
        (Some(item), Some(pos)) if res.delivery == PromptDelivery::Queued => {
            let how = if item.steer {
                "steering: the running turn is interrupted and this prompt goes next"
            } else {
                "it goes out when the running turn ends"
            };
            format!(
                "queued prompt {} for #{} ({}) at position {pos}; {how}\n",
                item.id, tab.index, tab.id
            )
        }
        _ => format!("sent prompt to #{} ({})\n", tab.index, tab.id),
    }
}

async fn run_ws_new_session_subcommand(
    client: &IpcClient,
    workspace_id: &str,
    args: MuxNewArgs,
) -> Result<()> {
    if let Some(target_ws) = args.workspace.as_deref().filter(|s| !s.trim().is_empty())
        && target_ws != workspace_id
    {
        return Err(HrnError::Auth(format!(
            "Sub-director for `{workspace_id}` cannot spawn sessions in `{target_ws}`"
        )));
    }
    let driver_raw = args
        .driver
        .or(args.driver_pos)
        .unwrap_or_else(|| "hrn".to_owned());
    let driver: AgentDriverKind = driver_raw.parse().map_err(HrnError::Config)?;
    let dir = args
        .cwd
        .map_or_else(String::new, |path| path.to_string_lossy().into_owned());
    let notify_tab_id = resolve_cli_notify_tab_id(args.notify, args.no_notify, false);
    let transport = parse_cli_transport(args.transport.as_deref(), driver)?;
    let tab = client
        .ws_create_tab(
            workspace_id,
            &CreateTabRequest {
                driver,
                cwd: dir,
                workspace_id: Some(workspace_id.to_owned()),
                title: args.title,
                model: args.model,
                initial_prompt: args.prompt,
                is_conductor: false,
                role: TabRole::Session,
                cols: None,
                rows: None,
                notify_tab_id,
                resume_session_id: args.resume,
                fresh: false,
                transport,
            },
        )
        .await?;
    print_tab_created(&tab, args.json)
}

async fn run_workspace_scoped_subcommand(
    client: &IpcClient,
    workspace_id: &str,
    cmd: MuxCommand,
) -> Result<()> {
    match cmd {
        MuxCommand::Ls { json } => {
            let tabs = client.ws_list_tabs(workspace_id).await?;
            print_tabs(&tabs, json)?;
        }
        MuxCommand::New(args) => run_ws_new_session_subcommand(client, workspace_id, *args).await?,
        MuxCommand::Rename { tab, title } => {
            let tabs = client.ws_list_tabs(workspace_id).await?;
            let resolved = resolve_tab_target(&tabs, &tab)?;
            let updated = client
                .ws_rename_tab(workspace_id, &resolved.id, title)
                .await?;
            out(&format!(
                "renamed #{} ({}) -> {}\n",
                updated.index, updated.id, updated.title
            ));
        }
        MuxCommand::Send {
            tab,
            prompt,
            notify,
            no_notify,
            steer,
        } => {
            run_send_subcommand(
                client,
                Some(workspace_id),
                &tab,
                prompt,
                (notify, no_notify),
                steer,
            )
            .await?;
        }
        MuxCommand::Wait {
            tabs,
            any,
            on,
            timeout,
            json,
        } => {
            run_wait_subcommand(
                client,
                Some(workspace_id),
                tabs,
                any,
                on.as_deref(),
                timeout,
                json,
            )
            .await?;
        }
        MuxCommand::Screen { tab, ansi } => {
            print_tab_screen(client, Some(workspace_id), &tab, ansi).await?;
        }
        MuxCommand::Close { tab } => {
            let tabs = client.ws_list_tabs(workspace_id).await?;
            let resolved = resolve_tab_target(&tabs, &tab)?;
            client.ws_close_tab(workspace_id, &resolved.id).await?;
            out(&format!("closed #{} ({})\n", resolved.index, resolved.id));
        }
        MuxCommand::Restart(args) => {
            Box::pin(run_restart_subcommand(client, Some(workspace_id), *args)).await?;
        }
        MuxCommand::Prune { json } => {
            let res = client.ws_prune_tabs(workspace_id).await?;
            print_pruned_tabs(&res.pruned_tab_ids, json)?;
        }
        MuxCommand::Ws { .. }
        | MuxCommand::Director(_)
        | MuxCommand::Subdirector(_)
        | MuxCommand::Config(_)
        | MuxCommand::Stop => {
            return Err(HrnError::Auth(format!(
                "Sub-director for `{workspace_id}` is restricted to sessions inside its workspace \
                 (`ls`, `new`, `send`, `wait`, `screen`, `rename`, `restart`, `close`, `prune`)"
            )));
        }
    }
    Ok(())
}

async fn run_config_subcommand(client: &IpcClient, args: MuxConfigArgs) -> Result<()> {
    let mut cfg = client.get_mux_config().await?;
    let mut mutated = false;
    if let Some(startup) = args.startup.as_deref() {
        cfg.startup = parse_startup_view(startup)?;
        mutated = true;
    }
    if let Some(drv) = args.director_driver.as_deref() {
        cfg.director.driver = drv.parse().map_err(HrnError::Config)?;
        mutated = true;
    }
    if let Some(model) = args.director_model.as_deref() {
        cfg.director.model = normalize_optional_model(model);
        mutated = true;
    }
    if let Some(flag) = args.director_auto_start {
        cfg.director.auto_start = flag;
        mutated = true;
    }
    if let Some(drv) = args.subdirector_driver.as_deref() {
        cfg.subdirector.driver = drv.parse().map_err(HrnError::Config)?;
        mutated = true;
    }
    if let Some(model) = args.subdirector_model.as_deref() {
        cfg.subdirector.model = normalize_optional_model(model);
        mutated = true;
    }
    if let Some(flag) = args.subdirector_auto_start {
        cfg.subdirector.auto_start = flag;
        mutated = true;
    }
    if let Some(drv) = args.default_driver.as_deref() {
        cfg.default_session_driver = drv.parse().map_err(HrnError::Config)?;
        mutated = true;
    }
    if let Some(flag) = args.persist_workspaces {
        cfg.persist_workspaces = flag;
        mutated = true;
    }
    if let Some(flag) = args.persist_sessions {
        cfg.persist_sessions = flag;
        mutated = true;
    }
    if let Some(cap) = args.max_tabs_per_workspace {
        cfg.max_tabs_per_workspace = cap;
        mutated = true;
    }
    if let Some(cap) = args.max_total_tabs {
        cfg.max_total_tabs = cap;
        mutated = true;
    }
    if let Some(flag) = args.orchestrator_notify {
        cfg.orchestrator_notify = flag;
        mutated = true;
    }
    if let Some(cap) = args.notify_max_per_hour {
        cfg.notify_max_per_hour = cap;
        mutated = true;
    }
    if let Some(mode) = args.notify_sound {
        cfg.notify_sound = mode;
        mutated = true;
    }
    if mutated {
        cfg.configured = true;
        cfg = client.update_mux_config(&cfg).await?;
    }
    print_mux_config(&cfg, args.json)
}

fn resolve_cli_notify_tab_id(notify: bool, no_notify: bool, admin_scope: bool) -> Option<String> {
    if no_notify {
        return None;
    }
    let is_orchestrator = std::env::var("HRN_ROLE").is_ok_and(|r| {
        let r = r.trim();
        r.eq_ignore_ascii_case("director") || r.eq_ignore_ascii_case("subdirector")
    });
    if !notify && !is_orchestrator {
        return None;
    }
    std::env::var("HRN_TAB_ID")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .or_else(|| (notify && admin_scope).then(|| "tab_0".to_owned()))
}

async fn run_wait_subcommand(
    client: &IpcClient,
    workspace_id: Option<&str>,
    selectors: Vec<String>,
    any: bool,
    on: Option<&str>,
    timeout: Option<u64>,
    json: bool,
) -> Result<()> {
    let mode = match on {
        Some(raw) => raw.parse::<WaitTabsMode>().map_err(HrnError::Config)?,
        None => WaitTabsMode::Idle,
    };
    let tab_ids = if selectors.is_empty() {
        Vec::new()
    } else {
        let live_tabs = match workspace_id {
            Some(ws) => client.ws_list_tabs(ws).await?,
            None => client.list_tabs().await?,
        };
        let mut resolved = Vec::with_capacity(selectors.len());
        for sel in &selectors {
            let target = resolve_tab_target(&live_tabs, sel)?;
            if !resolved.contains(&target.id) {
                resolved.push(target.id.clone());
            }
        }
        resolved
    };
    let req = WaitTabsRequest {
        tab_ids,
        any,
        mode,
        timeout_secs: timeout,
    };
    let resp = match workspace_id {
        Some(ws) => client.ws_wait_tabs(ws, &req).await?,
        None => client.wait_tabs(&req).await?,
    };
    print_wait_response(&resp, json)
}

fn print_wait_response(resp: &WaitTabsResponse, json: bool) -> Result<()> {
    if json {
        out(&format!("{}\n", serde_json::to_string_pretty(resp)?));
        return Ok(());
    }
    if resp.tabs.is_empty() && resp.matched_tab_ids.is_empty() {
        out("(no sessions in scope to wait on)\n");
        return Ok(());
    }
    if resp.timed_out {
        out(&format!(
            "wait timed out (matched: {})\n",
            if resp.matched_tab_ids.is_empty() {
                "none".to_owned()
            } else {
                resp.matched_tab_ids.join(", ")
            }
        ));
    } else {
        out(&format!(
            "wait matched: {}\n",
            resp.matched_tab_ids.join(", ")
        ));
    }
    for tab in &resp.tabs {
        let note = tab
            .last_message
            .as_deref()
            .map(|m| m.split_whitespace().collect::<Vec<_>>().join(" "))
            .unwrap_or_default();
        if note.is_empty() {
            out(&format!(
                "  #{}\t{}\t{}\t{:?}\t{}\n",
                tab.index,
                tab.id,
                tab.driver.badge(),
                tab.status,
                tab.title
            ));
        } else {
            out(&format!(
                "  #{}\t{}\t{}\t{:?}\t{}\t{}\n",
                tab.index,
                tab.id,
                tab.driver.badge(),
                tab.status,
                tab.title,
                note
            ));
        }
    }
    Ok(())
}

fn parse_startup_view(raw: &str) -> Result<MuxStartupView> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "monitor" | "dashboard" => Ok(MuxStartupView::Monitor),
        "director" | "conductor" => Ok(MuxStartupView::Director),
        "last_session" | "last-session" | "last" => Ok(MuxStartupView::LastSession),
        other => Err(HrnError::Config(format!(
            "unknown startup view `{other}` (expected monitor, director, or last_session)"
        ))),
    }
}

fn normalize_optional_model(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

fn print_mux_config(cfg: &MuxConfigDto, json: bool) -> Result<()> {
    if json {
        out(&format!("{}\n", serde_json::to_string_pretty(cfg)?));
        return Ok(());
    }
    let detected: Vec<String> = cfg
        .detected_drivers
        .iter()
        .map(|d| {
            format!(
                "{} {}",
                if d.available { "ok" } else { "missing" },
                d.driver.as_str()
            )
        })
        .collect();
    let fmt_cap = |cap: usize| {
        if cap == 0 {
            "unlimited (0)".to_owned()
        } else {
            cap.to_string()
        }
    };
    out(&format!(
        "hrn daemon config (configured={})\n  startup:              {}\n  director.driver:      {}\n  director.model:       {}\n  director.auto_start:  {}\n  subdirector.driver:   {}\n  subdirector.model:    {}\n  subdirector.auto:     {}\n  default_session_drv:  {}\n  persist_workspaces:   {}\n  persist_sessions:     {}\n  max_tabs_per_ws:      {}\n  max_total_tabs:       {}\n  orchestrator_notify:  {}\n  notify_max_per_hour:  {}\n  notify_sound:         {}\n  saved_workspaces:     {}\n  detected_drivers:     {}\n",
        cfg.configured,
        cfg.startup.as_str(),
        cfg.director.driver.as_str(),
        cfg.director.model.as_deref().unwrap_or("(default)"),
        cfg.director.auto_start,
        cfg.subdirector.driver.as_str(),
        cfg.subdirector.model.as_deref().unwrap_or("(default)"),
        cfg.subdirector.auto_start,
        cfg.default_session_driver.as_str(),
        cfg.persist_workspaces,
        cfg.persist_sessions,
        fmt_cap(cfg.max_tabs_per_workspace),
        fmt_cap(cfg.max_total_tabs),
        cfg.orchestrator_notify,
        fmt_cap(cfg.notify_max_per_hour),
        cfg.notify_sound,
        cfg.workspaces.len(),
        if detected.is_empty() {
            "-".to_owned()
        } else {
            detected.join(", ")
        }
    ));
    Ok(())
}

fn print_pruned_tabs(pruned_tab_ids: &[String], json: bool) -> Result<()> {
    if json {
        let payload = hrn_edge_ipc::PruneTabsResponse {
            pruned_tab_ids: pruned_tab_ids.to_vec(),
        };
        out(&format!("{}\n", serde_json::to_string_pretty(&payload)?));
        return Ok(());
    }
    if pruned_tab_ids.is_empty() {
        out("no exited or errored sessions to prune\n");
    } else {
        out(&format!(
            "pruned {} session(s): {}\n",
            pruned_tab_ids.len(),
            pruned_tab_ids.join(", ")
        ));
    }
    Ok(())
}

async fn print_tab_screen(
    client: &IpcClient,
    workspace_id: Option<&str>,
    tab: &str,
    ansi: bool,
) -> Result<()> {
    let tabs = match workspace_id {
        Some(ws) => client.ws_list_tabs(ws).await?,
        None => client.list_tabs().await?,
    };
    let resolved = resolve_tab_target(&tabs, tab)?;
    let snap = match workspace_id {
        Some(ws) => client.ws_pane_snapshot(ws, &resolved.pane_id).await?,
        None => client.pane_snapshot(&resolved.pane_id).await?,
    };
    if ansi {
        let bytes = B64
            .decode(snap.state_ansi_base64.as_bytes())
            .map_err(|e| HrnError::Io(format!("decode pane ansi state: {e}")))?;
        let text = String::from_utf8_lossy(&bytes);
        out(&text);
        if !text.ends_with('\n') {
            out("\n");
        }
    } else {
        out(&snap.screen_text);
        if !snap.screen_text.ends_with('\n') {
            out("\n");
        }
    }
    Ok(())
}

async fn run_workspace_subcommand(client: &IpcClient, cmd: MuxWorkspaceCommand) -> Result<()> {
    match cmd {
        MuxWorkspaceCommand::Ls { json } => {
            let workspaces = client.list_workspaces().await?;
            let tabs = client.list_tabs().await?;
            print_workspaces(&workspaces, &tabs, json)?;
        }
        MuxWorkspaceCommand::New { cwd, name, json } => {
            let dir = match cwd {
                Some(path) => path,
                None => std::env::current_dir()?,
            };
            let ws = client
                .create_workspace(&CreateWorkspaceRequest {
                    cwd: dir.to_string_lossy().into_owned(),
                    name,
                })
                .await?;
            if json {
                out(&format!("{}\n", serde_json::to_string_pretty(&ws)?));
            } else {
                out(&format!(
                    "created workspace #{} ({}) `{}` in {}\n",
                    ws.index, ws.id, ws.name, ws.cwd
                ));
            }
        }
        MuxWorkspaceCommand::Rename { workspace, name } => {
            let workspaces = client.list_workspaces().await?;
            let target = resolve_workspace_target(&workspaces, &workspace)?;
            let updated = client.rename_workspace(&target.id, name).await?;
            out(&format!(
                "renamed workspace #{} ({}) -> {}\n",
                updated.index, updated.id, updated.name
            ));
        }
        MuxWorkspaceCommand::Close { workspace } => {
            let workspaces = client.list_workspaces().await?;
            let target = resolve_workspace_target(&workspaces, &workspace)?;
            client.close_workspace(&target.id).await?;
            out(&format!(
                "closed workspace #{} ({}) `{}`\n",
                target.index, target.id, target.name
            ));
        }
    }
    Ok(())
}

async fn run_restart_subcommand(
    client: &IpcClient,
    scope_workspace: Option<&str>,
    args: MuxRestartArgs,
) -> Result<()> {
    let parsed_driver = match args.driver.as_deref() {
        Some(raw) => Some(raw.parse::<AgentDriverKind>().map_err(HrnError::Config)?),
        None => None,
    };
    if let Some(selector) = args.tab.as_deref() {
        let resolved = match scope_workspace {
            Some(ws) => {
                let tabs = client.ws_list_tabs(ws).await?;
                resolve_tab_target(&tabs, selector)?.clone()
            }
            None => resolve_admin_tab(client, selector).await?,
        };
        let req = RestartTabRequest {
            fresh: args.fresh,
            resume_session_id: args.resume,
            driver: parsed_driver,
            model: args.model,
            cols: None,
            rows: None,
        };
        let restarted = match scope_workspace {
            Some(ws) => client.ws_restart_tab(ws, &resolved.id, &req).await?,
            None => client.restart_tab(&resolved.id, &req).await?,
        };
        return print_tab_restarted(&restarted, args.json);
    }

    if parsed_driver.is_none() && args.workspace.is_none() && !args.exited && !args.all {
        return Err(HrnError::Config(
            "specify a target tab or one of `--driver`, `--workspace`, `--exited`, `--all`"
                .to_owned(),
        ));
    }
    let workspace_id = match (scope_workspace, args.workspace.as_deref()) {
        (Some(scope_ws), Some(req_ws)) => {
            if req_ws.trim() != scope_ws {
                return Err(HrnError::Auth(format!(
                    "Sub-director for `{scope_ws}` cannot restart tabs in `{req_ws}`"
                )));
            }
            Some(scope_ws.to_owned())
        }
        (Some(scope_ws), None) => Some(scope_ws.to_owned()),
        (None, Some(selector)) => {
            let workspaces = client.list_workspaces().await?;
            Some(resolve_workspace_target(&workspaces, selector)?.id.clone())
        }
        (None, None) => None,
    };
    let req = RestartTabsRequest {
        tab_ids: Vec::new(),
        driver: parsed_driver,
        workspace_id,
        only_exited: args.exited,
        fresh: args.fresh,
    };
    let resp = match scope_workspace {
        Some(ws) => client.ws_restart_tabs(ws, &req).await?,
        None => client.restart_tabs(&req).await?,
    };
    print_restart_tabs_response(&resp, args.json)
}

fn print_tab_restarted(tab: &TabDto, json: bool) -> Result<()> {
    if json {
        out(&format!("{}\n", serde_json::to_string_pretty(tab)?));
        return Ok(());
    }
    let mode = if tab.cli_session_id.is_some() {
        "resumed"
    } else {
        "fresh"
    };
    out(&format!(
        "restarted #{} ({}) [{}] ({mode}) in {}\n",
        tab.index,
        tab.id,
        tab.driver.badge(),
        tab.cwd
    ));
    Ok(())
}

fn print_restart_tabs_response(resp: &RestartTabsResponse, json: bool) -> Result<()> {
    if json {
        out(&format!("{}\n", serde_json::to_string_pretty(resp)?));
        return Ok(());
    }
    if resp.restarted.is_empty() && resp.failed.is_empty() {
        out("(no matching tabs to restart)\n");
        return Ok(());
    }
    out(&format!(
        "restarted {} tab(s) (failed: {})\n",
        resp.restarted.len(),
        resp.failed.len()
    ));
    for tab in &resp.restarted {
        let mode = if tab.cli_session_id.is_some() {
            "resumed"
        } else {
            "fresh"
        };
        out(&format!(
            "  #{}\t{}\t{}\t{}\t({mode})\n",
            tab.index,
            tab.id,
            tab.driver.badge(),
            tab.title
        ));
    }
    for fail in &resp.failed {
        out(&format!("  FAILED\t{}\t{}\n", fail.tab_id, fail.error));
    }
    Ok(())
}

struct SpawnTabArgs<'a> {
    driver_raw: &'a str,
    cwd: Option<PathBuf>,
    workspace: Option<String>,
    title: Option<String>,
    model: Option<String>,
    resume_session_id: Option<String>,
    fresh: bool,
    initial_prompt: Option<String>,
    notify_tab_id: Option<String>,
    role: TabRole,
    transport: Option<String>,
}

struct OrchestratorLaunchArgs {
    role: TabRole,
    workspace: Option<String>,
    cwd: Option<PathBuf>,
    driver: Option<String>,
    model: Option<String>,
    resume: Option<String>,
    fresh: bool,
    restart: bool,
    prompt: Option<String>,
    json: bool,
}

fn normalize_path_key(path: &Path) -> String {
    let resolved = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let raw = resolved.to_string_lossy();
    let stripped = raw.strip_prefix(r"\\?\").unwrap_or(&raw);
    let normalized = stripped.replace('\\', "/");
    let trimmed = normalized.trim_end_matches('/');
    #[cfg(windows)]
    {
        trimmed.to_ascii_lowercase()
    }
    #[cfg(not(windows))]
    {
        trimmed.to_owned()
    }
}

async fn wait_for_restarted_tab_idle(client: &IpcClient, tab_id: &str) {
    let deadline = Instant::now() + Duration::from_secs(8);
    while Instant::now() < deadline {
        match client.get_tab(tab_id).await {
            Ok(tab)
                if matches!(
                    tab.status,
                    TabStatus::Idle | TabStatus::Exited | TabStatus::Error
                ) =>
            {
                tokio::time::sleep(Duration::from_millis(250)).await;
                return;
            }
            Err(_) => return,
            Ok(_) => tokio::time::sleep(Duration::from_millis(120)).await,
        }
    }
}

impl From<MuxDirectorArgs> for OrchestratorLaunchArgs {
    fn from(args: MuxDirectorArgs) -> Self {
        Self {
            role: TabRole::Director,
            workspace: None,
            cwd: args.cwd,
            driver: args.driver,
            model: args.model,
            resume: args.resume,
            fresh: args.fresh,
            restart: args.restart,
            prompt: args.prompt,
            json: args.json,
        }
    }
}

impl From<MuxSubdirectorArgs> for OrchestratorLaunchArgs {
    fn from(args: MuxSubdirectorArgs) -> Self {
        Self {
            role: TabRole::Subdirector,
            workspace: args.workspace,
            cwd: args.cwd,
            driver: args.driver,
            model: args.model,
            resume: args.resume,
            fresh: args.fresh,
            restart: args.restart,
            prompt: args.prompt,
            json: args.json,
        }
    }
}

async fn resolve_subdirector_workspace(
    client: &IpcClient,
    workspace_selector: Option<&str>,
    cwd: Option<&Path>,
) -> Result<Option<WorkspaceDto>> {
    let workspaces = client.list_workspaces().await.unwrap_or_default();
    if let Some(sel) = workspace_selector {
        return Ok(Some(resolve_workspace_target(&workspaces, sel)?.clone()));
    }
    let probe_dir = cwd
        .map(Path::to_path_buf)
        .or_else(|| std::env::current_dir().ok())
        .unwrap_or_else(|| PathBuf::from("."));
    let probe_key = normalize_path_key(&probe_dir);
    Ok(workspaces
        .iter()
        .find(|w| normalize_path_key(Path::new(&w.cwd)) == probe_key)
        .cloned())
}

async fn try_restart_existing_orchestrator(
    client: &IpcClient,
    args: &OrchestratorLaunchArgs,
    matched_ws: Option<&WorkspaceDto>,
    explicit_driver: Option<AgentDriverKind>,
) -> Result<Option<TabDto>> {
    if !(args.restart || args.resume.is_some() || args.fresh) {
        return Ok(None);
    }
    let tabs = client.list_tabs().await.unwrap_or_default();
    let existing = match args.role {
        TabRole::Director => tabs
            .iter()
            .find(|t| t.effective_role() == TabRole::Director),
        TabRole::Subdirector => matched_ws.and_then(|ws| {
            tabs.iter().find(|t| {
                t.effective_role() == TabRole::Subdirector
                    && t.workspace_id.as_deref() == Some(ws.id.as_str())
            })
        }),
        TabRole::Session => None,
    };
    let Some(tab) = existing else {
        return Ok(None);
    };
    let restarted = client
        .restart_tab(
            &tab.id,
            &RestartTabRequest {
                fresh: args.fresh,
                resume_session_id: args.resume.clone(),
                driver: explicit_driver,
                model: args.model.clone(),
                cols: None,
                rows: None,
            },
        )
        .await?;
    if let Some(prompt) = args
        .prompt
        .as_deref()
        .map(str::trim)
        .filter(|p| !p.is_empty())
    {
        wait_for_restarted_tab_idle(client, &restarted.id).await;
        let _ = client
            .send_tab_prompt(&restarted.id, prompt.to_owned())
            .await;
    }
    Ok(Some(restarted))
}

async fn spawn_orchestrator_tab(client: &IpcClient, args: OrchestratorLaunchArgs) -> Result<()> {
    let cfg = client.get_mux_config().await.unwrap_or_default();
    let matched_ws = if args.role == TabRole::Subdirector {
        resolve_subdirector_workspace(client, args.workspace.as_deref(), args.cwd.as_deref())
            .await?
    } else {
        None
    };
    let explicit_driver = match args.driver.as_deref() {
        Some(raw) => Some(raw.parse::<AgentDriverKind>().map_err(HrnError::Config)?),
        None => None,
    };
    if let Some(restarted) =
        try_restart_existing_orchestrator(client, &args, matched_ws.as_ref(), explicit_driver)
            .await?
    {
        return print_tab_restarted(&restarted, args.json);
    }

    let explicit_model = args.model;
    let (resolved_driver, resolved_model, title) = match args.role {
        TabRole::Director => (
            explicit_driver.unwrap_or(cfg.director.driver),
            explicit_model.or_else(|| cfg.director.model.clone()),
            "Director",
        ),
        TabRole::Subdirector => {
            let ws_cfg = matched_ws.as_ref().and_then(|ws| {
                let ws_key = normalize_path_key(Path::new(&ws.cwd));
                cfg.workspaces
                    .iter()
                    .find(|s| normalize_path_key(Path::new(&s.cwd)) == ws_key)
            });
            let drv = explicit_driver
                .or_else(|| ws_cfg.and_then(|s| s.subdirector_driver))
                .unwrap_or(cfg.subdirector.driver);
            let mdl = explicit_model
                .or_else(|| ws_cfg.and_then(|s| s.subdirector_model.clone()))
                .or_else(|| cfg.subdirector.model.clone());
            (drv, mdl, "Sub-director")
        }
        TabRole::Session => (
            explicit_driver.unwrap_or(cfg.default_session_driver),
            explicit_model,
            "Session",
        ),
    };
    let tab = spawn_tab(
        client,
        SpawnTabArgs {
            driver_raw: resolved_driver.as_str(),
            cwd: args.cwd,
            workspace: matched_ws.map(|w| w.id).or(args.workspace),
            title: Some(title.to_owned()),
            model: resolved_model,
            resume_session_id: args.resume,
            fresh: args.fresh,
            initial_prompt: args.prompt,
            notify_tab_id: None,
            role: args.role,
            transport: None,
        },
    )
    .await?;
    print_tab_created(&tab, args.json)
}

async fn spawn_tab(client: &IpcClient, args: SpawnTabArgs<'_>) -> Result<TabDto> {
    let driver: AgentDriverKind = args.driver_raw.parse().map_err(HrnError::Config)?;
    let (workspace_id, ws_cwd) = if let Some(selector) = args.workspace.as_deref() {
        let workspaces = client.list_workspaces().await?;
        let target = resolve_workspace_target(&workspaces, selector)?;
        (Some(target.id.clone()), Some(PathBuf::from(&target.cwd)))
    } else {
        (None, None)
    };
    let dir = match args.cwd.or(ws_cwd) {
        Some(path) => path,
        None => std::env::current_dir()?,
    };
    let transport = parse_cli_transport(args.transport.as_deref(), driver)?;
    client
        .create_tab(&CreateTabRequest {
            driver,
            cwd: dir.to_string_lossy().into_owned(),
            workspace_id,
            title: args.title,
            model: args.model,
            initial_prompt: args.initial_prompt,
            is_conductor: args.role == TabRole::Director,
            role: args.role,
            cols: None,
            rows: None,
            notify_tab_id: args.notify_tab_id,
            resume_session_id: args.resume_session_id,
            fresh: args.fresh,
            transport,
        })
        .await
}

fn parse_cli_transport(raw: Option<&str>, driver: AgentDriverKind) -> Result<Option<TabTransport>> {
    let Some(val) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    match val.to_ascii_lowercase().as_str() {
        "auto" => Ok(None),
        "pty" | "conpty" => Ok(Some(TabTransport::Pty)),
        "structured" => {
            let protocol = match driver {
                AgentDriverKind::Hrn => StructuredProtocol::HrnAcp,
                AgentDriverKind::Codex => StructuredProtocol::CodexAppServer,
                AgentDriverKind::Claude => StructuredProtocol::ClaudeStreamJson,
                AgentDriverKind::Agy => StructuredProtocol::AgyAcp,
                AgentDriverKind::Shell => {
                    return Err(HrnError::Config(
                        "shell tabs only support `pty` transport".to_owned(),
                    ));
                }
            };
            Ok(Some(TabTransport::Structured { protocol }))
        }
        other => Err(HrnError::Config(format!(
            "unknown --transport `{other}` (expected `auto`, `pty`, or `structured`)"
        ))),
    }
}

fn print_workspaces(workspaces: &[WorkspaceDto], tabs: &[TabDto], json: bool) -> Result<()> {
    if json {
        out(&format!("{}\n", serde_json::to_string_pretty(workspaces)?));
        return Ok(());
    }
    if workspaces.is_empty() {
        out("(no workspaces — use `hrn mux ws new [dir]`)\n");
        return Ok(());
    }
    for ws in workspaces {
        let tab_count = tabs
            .iter()
            .filter(|t| t.workspace_id.as_deref() == Some(ws.id.as_str()))
            .count();
        let branch = ws.git_branch.as_deref().unwrap_or("-");
        out(&format!(
            "#{}\t{}\t{}\tbranch={}\ttabs={}\t{}\n",
            ws.index, ws.id, ws.name, branch, tab_count, ws.cwd
        ));
    }
    Ok(())
}

/// Resolve a user-supplied workspace selector (`"1"`, `"#1"`, `"ws_1"`, or unique id/name prefix).
pub(crate) fn resolve_workspace_target<'a>(
    workspaces: &'a [WorkspaceDto],
    selector: &str,
) -> Result<&'a WorkspaceDto> {
    let trimmed = selector.trim();
    if trimmed.is_empty() {
        return Err(HrnError::Config(
            "workspace selector must not be empty".to_owned(),
        ));
    }
    if let Some(exact) = workspaces.iter().find(|w| w.id == trimmed) {
        return Ok(exact);
    }
    let idx_str = trimmed.strip_prefix('#').unwrap_or(trimmed);
    if let Ok(index) = idx_str.parse::<usize>()
        && let Some(by_idx) = workspaces.iter().find(|w| w.index == index)
    {
        return Ok(by_idx);
    }
    let matches: Vec<&WorkspaceDto> = workspaces
        .iter()
        .filter(|w| w.id.starts_with(trimmed) || w.name.eq_ignore_ascii_case(trimmed))
        .collect();
    match matches.as_slice() {
        [only] => Ok(only),
        [] => Err(HrnError::Store(format!(
            "no workspace matching `{trimmed}`"
        ))),
        _ => Err(HrnError::Config(format!(
            "ambiguous workspace selector `{trimmed}` ({} matches)",
            matches.len()
        ))),
    }
}

fn print_tabs(tabs: &[TabDto], json: bool) -> Result<()> {
    if json {
        out(&format!("{}\n", serde_json::to_string_pretty(tabs)?));
        return Ok(());
    }
    if tabs.is_empty() {
        out("(no active mux tabs — use `hrn mux new --driver <claude|codex|agy|hrn|shell>`)\n");
        return Ok(());
    }
    for tab in tabs {
        let role = match tab.effective_role() {
            TabRole::Director => " [director]",
            TabRole::Subdirector => " [subdirector]",
            TabRole::Session => "",
        };
        out(&format!(
            "#{}\t{}\t{}\t{:?}\tsubs={}\t{}{}\t{}\n",
            tab.index,
            tab.id,
            tab.display_badge(),
            tab.status,
            tab.subagents.len(),
            tab.title,
            role,
            tab.cwd
        ));
    }
    Ok(())
}

fn print_tab_created(tab: &TabDto, json: bool) -> Result<()> {
    if json {
        out(&format!("{}\n", serde_json::to_string_pretty(tab)?));
    } else {
        out(&format!(
            "created #{} ({}) [{}] in {}\n",
            tab.index,
            tab.id,
            tab.driver.badge(),
            tab.cwd
        ));
    }
    Ok(())
}

/// Resolve a user-supplied tab selector (`"0"`, `"#0"`, `"director"`, `"conductor"`,
/// `"subdirector"`, `"1"`, `"tab_1"`, or unique id/title prefix) against `tabs`.
pub(crate) fn resolve_tab_target<'a>(tabs: &'a [TabDto], selector: &str) -> Result<&'a TabDto> {
    let trimmed = selector.trim();
    if trimmed.is_empty() {
        return Err(HrnError::Config(
            "tab selector must not be empty".to_owned(),
        ));
    }
    if trimmed.eq_ignore_ascii_case("director") || trimmed.eq_ignore_ascii_case("conductor") {
        return tabs
            .iter()
            .find(|t| t.effective_role() == TabRole::Director)
            .ok_or_else(|| HrnError::Store("Global Director (#0) is not running".to_owned()));
    }
    if trimmed.eq_ignore_ascii_case("subdirector") || trimmed.eq_ignore_ascii_case("sub-director") {
        let matches: Vec<&TabDto> = tabs
            .iter()
            .filter(|t| t.effective_role() == TabRole::Subdirector)
            .collect();
        return match matches.as_slice() {
            [only] => Ok(only),
            [] => Err(HrnError::Store("no Sub-director is running".to_owned())),
            _ => Err(HrnError::Config(format!(
                "multiple Sub-directors running ({}); target by tab id or index",
                matches.len()
            ))),
        };
    }
    if let Some(exact) = tabs.iter().find(|t| t.id == trimmed) {
        return Ok(exact);
    }
    let idx_str = trimmed.strip_prefix('#').unwrap_or(trimmed);
    if let Ok(index) = idx_str.parse::<usize>()
        && let Some(by_idx) = tabs.iter().find(|t| t.index == index)
    {
        return Ok(by_idx);
    }
    let matches: Vec<&TabDto> = tabs
        .iter()
        .filter(|t| t.id.starts_with(trimmed) || t.title.eq_ignore_ascii_case(trimmed))
        .collect();
    match matches.as_slice() {
        [only] => Ok(only),
        [] => Err(HrnError::Store(format!(
            "no active mux tab matching `{trimmed}`"
        ))),
        _ => Err(HrnError::Config(format!(
            "ambiguous tab selector `{trimmed}` ({} matches)",
            matches.len()
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hrn_edge_ipc::TabStatus;

    fn sample_tab(id: &str, index: usize, role: TabRole, title: &str) -> TabDto {
        TabDto {
            id: id.to_owned(),
            index,
            workspace_id: None,
            pane_id: format!("pane_{id}"),
            driver: AgentDriverKind::Hrn,
            transport: hrn_edge_ipc::TabTransport::Pty,
            title: title.to_owned(),
            cwd: ".".to_owned(),
            model: None,
            status: TabStatus::Idle,
            is_conductor: role == TabRole::Director,
            role,
            cols: 120,
            rows: 36,
            created_at_ms: 0,
            updated_at_ms: 0,
            cli_session_id: None,
            transcript_path: None,
            last_message: None,
            exit_code: None,
            turn_done_at_ms: None,
            chat_history: Vec::new(),
            capabilities: None,
            last_seq: 0,
            pending_approvals: 0,
            attention: hrn_edge_ipc::TabAttention::None,
            subagents: Vec::new(),
            queued_prompts: Vec::new(),
        }
    }

    #[test]
    fn send_reports_a_queued_prompt_with_its_place_in_line() {
        let tab = sample_tab("tab_2", 2, TabRole::Session, "review");
        assert_eq!(
            send_outcome_line(&tab, &SendPromptResponse::sent()),
            format!("sent prompt to #{} ({})\n", tab.index, tab.id)
        );
        let mut queued = SendPromptResponse {
            ok: true,
            delivery: PromptDelivery::Queued,
            queued: Some(hrn_edge_ipc::QueuedPromptDto {
                id: "qp_4".to_owned(),
                prompt: "next".to_owned(),
                client_msg_id: None,
                queued_at_ms: 1,
                steer: false,
                attachments: Vec::new(),
            }),
            position: Some(2),
        };
        let line = send_outcome_line(&tab, &queued);
        assert!(line.starts_with("queued prompt qp_4 for #"), "{line}");
        assert!(
            line.contains("position 2; it goes out when the running turn ends"),
            "{line}"
        );
        if let Some(item) = queued.queued.as_mut() {
            item.steer = true;
        }
        assert!(send_outcome_line(&tab, &queued).contains("steering"));
    }

    #[test]
    fn mux_scope_guard_enforces_four_tier_boundaries() {
        assert_eq!(
            check_mux_scope(false, None, None, None, None).expect("host"),
            MuxScopeKind::Admin
        );
        assert_eq!(
            check_mux_scope(false, Some("tab_0"), Some("1"), None, None).expect("director"),
            MuxScopeKind::Admin
        );
        assert_eq!(
            check_mux_scope(false, Some("tab_1"), None, Some("ws_1"), Some("ws_tok"))
                .expect("subdirector"),
            MuxScopeKind::Workspace {
                workspace_id: "ws_1".to_owned()
            }
        );
        assert!(check_mux_scope(false, Some("tab_1"), None, None, Some("ws_tok")).is_err());
        assert!(check_mux_scope(false, Some("tab_2"), None, Some("ws_1"), None).is_err());
        assert!(check_mux_scope(false, Some("tab_2"), Some("0"), None, None).is_err());
        assert!(check_mux_scope(true, None, Some("1"), None, None).is_err());
    }

    #[test]
    fn resolve_tab_target_matches_director_subdirector_index_and_id() {
        let tabs = vec![
            sample_tab("tab_0", 0, TabRole::Director, "Director"),
            sample_tab("tab_1", 1, TabRole::Subdirector, "Sub-director"),
            sample_tab("tab_2", 2, TabRole::Session, "backend"),
            sample_tab("tab_3", 3, TabRole::Session, "frontend"),
        ];
        assert_eq!(
            resolve_tab_target(&tabs, "director").expect("dir").id,
            "tab_0"
        );
        assert_eq!(
            resolve_tab_target(&tabs, "conductor").expect("alias").id,
            "tab_0"
        );
        assert_eq!(
            resolve_tab_target(&tabs, "subdirector").expect("sd").id,
            "tab_1"
        );
        assert_eq!(resolve_tab_target(&tabs, "#0").expect("#0").id, "tab_0");
        assert_eq!(resolve_tab_target(&tabs, "2").expect("2").id, "tab_2");
        assert_eq!(resolve_tab_target(&tabs, "tab_3").expect("id").id, "tab_3");
        assert_eq!(
            resolve_tab_target(&tabs, "backend").expect("title").id,
            "tab_2"
        );
        assert!(resolve_tab_target(&tabs, "99").is_err());
    }
}
