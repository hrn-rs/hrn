//! End-to-end `ConPTY` integration tests for bare `hrn` fullscreen `hrn-mux`, CLI guards,
//! daemon startup/shutdown lifecycle, and live external agent drivers (`claude`, `codex`, `agy`).

use hrn_edge_ipc::{
    AgentDriverKind, CreateTabRequest, IpcClient, MuxConfigDto, MuxStartupView, PruneTabsResponse,
    PtyInputRequest, RestartTabsResponse, SendPromptRequest, TabDto, TabRole, TabStatus,
    WaitTabsMode, WaitTabsRequest, WaitTabsResponse, WorkspaceDto, read_run_file,
};
use hrn_edge_proc::{PtyPane, PtyPaneConfig};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

static TEST_SEQ: AtomicU64 = AtomicU64::new(1);

#[expect(
    clippy::print_stderr,
    reason = "emit live ConPTY screen diagnostics during E2E runs under --nocapture"
)]
fn diag(msg: &str) {
    eprintln!("[mux-e2e] {msg}");
}

fn hrn_bin() -> PathBuf {
    std::env::var_os("HRN_E2E_BIN")
        .filter(|v| !v.is_empty())
        .map_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_hrn")), PathBuf::from)
}

fn next_unique_id(tag: &str) -> String {
    let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    format!("e2e-{tag}-{pid}-{seq}")
}

fn resolve_real_data_dir() -> Result<PathBuf, String> {
    let nonempty = |key: &str| {
        std::env::var(key)
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(PathBuf::from)
    };
    if let Some(base) = nonempty("LOCALAPPDATA").or_else(|| nonempty("XDG_DATA_HOME")) {
        return Ok(base.join("harness"));
    }
    let home = nonempty("USERPROFILE")
        .or_else(|| nonempty("HOME"))
        .ok_or_else(|| "cannot resolve user home directory for live E2E profile".to_owned())?;
    Ok(home.join(".local").join("share").join("harness"))
}

struct E2eEnv {
    work_dir: PathBuf,
    run_file: PathBuf,
    config_path: Option<PathBuf>,
    cleanup_dirs: Vec<PathBuf>,
    env_vars: BTreeMap<String, String>,
    remove_vars: Vec<String>,
}

impl E2eEnv {
    fn hermetic(tag: &str) -> Result<Self, String> {
        let id = next_unique_id(tag);
        let root = std::env::temp_dir().join(format!("hrn-mux-{id}"));
        let localappdata = root.join("localappdata");
        let work_dir = root.join("work");
        std::fs::create_dir_all(&localappdata)
            .map_err(|e| format!("create temp localappdata: {e}"))?;
        std::fs::create_dir_all(&work_dir).map_err(|e| format!("create temp work_dir: {e}"))?;

        let token_path = root.join("dummy.token");
        std::fs::write(&token_path, "test-dummy-token\n")
            .map_err(|e| format!("write dummy token: {e}"))?;

        let token_toml = token_path.to_string_lossy().replace('\\', "/");
        let config_path = root.join("config.toml");
        let config_toml = format!(
            "[[providers]]\n\
             name = \"gateway\"\n\
             kind = \"openai_chat\"\n\
             base_url = \"http://127.0.0.1:1/v1\"\n\
             api_key_file = \"{token_toml}\"\n\n\
             [models.test]\n\
             provider = \"gateway\"\n\
             id = \"test-model\"\n\
             context_window = 128000\n\n\
             [roles]\n\
             default = \"test\"\n"
        );
        std::fs::write(&config_path, config_toml)
            .map_err(|e| format!("write hermetic config.toml: {e}"))?;

        let run_file = localappdata
            .join("harness")
            .join("profiles")
            .join(&id)
            .join("run.json");

        let mut env_vars = BTreeMap::new();
        env_vars.insert(
            "LOCALAPPDATA".to_owned(),
            localappdata.to_string_lossy().into_owned(),
        );
        env_vars.insert(
            "XDG_DATA_HOME".to_owned(),
            localappdata.to_string_lossy().into_owned(),
        );
        env_vars.insert(
            "HRN_CONFIG".to_owned(),
            config_path.to_string_lossy().into_owned(),
        );
        env_vars.insert("HRN_PROFILE".to_owned(), id);
        for clear in [
            "HRN_ROLE",
            "HRN_WORKSPACE_ID",
            "HRN_WS_TOKEN",
            "HRN_TAB_ID",
            "HRN_TAB_TOKEN",
            "HRN_SUB_LEAF",
            "HRN_HUB_ADMIN",
            "HRN_MUX_URL",
            "HRN_MUX_ADMIN_TOKEN",
            "HRN_MUX_SKIP_WIZARD",
        ] {
            env_vars.insert(clear.to_owned(), String::new());
        }

        Ok(Self {
            work_dir,
            run_file,
            config_path: Some(config_path),
            cleanup_dirs: vec![root],
            env_vars,
            remove_vars: Vec::new(),
        })
    }

    fn live_profile(tag: &str) -> Result<Self, String> {
        let id = next_unique_id(tag);
        let work_dir = std::env::temp_dir().join(format!("hrn-live-{id}"));
        std::fs::create_dir_all(&work_dir).map_err(|e| format!("create live work_dir: {e}"))?;

        let profile_dir = resolve_real_data_dir()?.join("profiles").join(&id);
        let run_file = profile_dir.join("run.json");

        let mut env_vars = BTreeMap::new();
        env_vars.insert("HRN_PROFILE".to_owned(), id);
        for clear in [
            "HRN_ROLE",
            "HRN_WORKSPACE_ID",
            "HRN_WS_TOKEN",
            "HRN_TAB_ID",
            "HRN_TAB_TOKEN",
            "HRN_SUB_LEAF",
            "HRN_HUB_ADMIN",
            "HRN_MUX_URL",
            "HRN_MUX_ADMIN_TOKEN",
            "HRN_MUX_SKIP_WIZARD",
        ] {
            env_vars.insert(clear.to_owned(), String::new());
        }

        let cleanup_dirs = vec![work_dir.clone(), profile_dir];
        Ok(Self {
            work_dir,
            run_file,
            config_path: None,
            cleanup_dirs,
            env_vars,
            remove_vars: vec![
                "HRN_CODEX_BIN".to_owned(),
                "HRN_CLAUDE_BIN".to_owned(),
                "HRN_AGY_BIN".to_owned(),
            ],
        })
    }

    fn hrn_cmd(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(hrn_bin());
        cmd.args(args).current_dir(&self.work_dir);
        for key in &self.remove_vars {
            cmd.env_remove(key);
        }
        for (k, v) in &self.env_vars {
            if v.is_empty() {
                cmd.env_remove(k);
            } else {
                cmd.env(k, v);
            }
        }
        cmd
    }

    fn run_hrn(&self, args: &[&str]) -> Result<Output, String> {
        self.hrn_cmd(args)
            .output()
            .map_err(|e| format!("execute `hrn {}`: {e}", args.join(" ")))
    }

    fn run_hrn_ok(&self, args: &[&str]) -> Result<String, String> {
        let out = self.run_hrn(args)?;
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
        if !out.status.success() {
            return Err(format!(
                "`hrn {}` failed (status={:?})\nstdout:\n{stdout}\nstderr:\n{stderr}",
                args.join(" "),
                out.status.code()
            ));
        }
        Ok(stdout)
    }

    fn spawn_bare_tui(&self, cols: u16, rows: u16) -> Result<PtyPane, String> {
        let mut cfg = PtyPaneConfig::new(hrn_bin().to_string_lossy().into_owned(), &self.work_dir);
        cfg.cols = cols;
        cfg.rows = rows;
        cfg.reply_queries = true;
        cfg.env.clone_from(&self.env_vars);
        PtyPane::spawn(cfg).map_err(|e| format!("spawn bare `hrn` in PtyPane: {e}"))
    }

    fn ipc_client(&self) -> Result<IpcClient, String> {
        IpcClient::from_run_file(&self.run_file)
            .map_err(|e| format!("connect IPC from `{}`: {e}", self.run_file.display()))
    }
}

impl Drop for E2eEnv {
    fn drop(&mut self) {
        let _ = self.hrn_cmd(&["mux", "stop"]).output();
        for dir in &self.cleanup_dirs {
            for _ in 0..5 {
                if !dir.exists() || std::fs::remove_dir_all(dir).is_ok() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(120));
            }
        }
    }
}

async fn wait_for_screen<F>(
    pane: &PtyPane,
    timeout: Duration,
    label: &str,
    mut pred: F,
) -> Result<String, String>
where
    F: FnMut(&str) -> bool,
{
    let deadline = Instant::now() + timeout;
    loop {
        let text = pane.screen_text();
        if pred(&text) {
            return Ok(text);
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "timed out after {timeout:?} waiting for `{label}`.\n--- screen ---\n{text}\n--- end ---"
            ));
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
}

async fn wait_for_tab_status(
    client: &IpcClient,
    tab_id: &str,
    timeout: Duration,
    label: &str,
    pred: impl Fn(&TabDto) -> bool,
) -> Result<TabDto, String> {
    let deadline = Instant::now() + timeout;
    loop {
        let tab = client
            .get_tab(tab_id)
            .await
            .map_err(|e| format!("get_tab `{tab_id}`: {e}"))?;
        if pred(&tab) {
            return Ok(tab);
        }
        if matches!(tab.status, TabStatus::Exited | TabStatus::Error) {
            let screen = client
                .pane_snapshot(&tab.pane_id)
                .await
                .map_or_else(|_| String::new(), |s| s.screen_text);
            return Err(format!(
                "tab `{tab_id}` ({}) died early with status={:?}, exit_code={:?} while waiting for `{label}`.\n--- pane screen ---\n{screen}\n--- end ---",
                tab.driver, tab.status, tab.exit_code
            ));
        }
        if Instant::now() >= deadline {
            let screen = client
                .pane_snapshot(&tab.pane_id)
                .await
                .map_or_else(|_| String::new(), |s| s.screen_text);
            return Err(format!(
                "timed out after {timeout:?} waiting for tab `{tab_id}` `{label}` (status={:?}).\n--- pane screen ---\n{screen}\n--- end ---",
                tab.status
            ));
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
}

async fn wait_for_file_gone(path: &Path, timeout: Duration) -> Result<(), String> {
    let deadline = Instant::now() + timeout;
    while path.exists() {
        if Instant::now() >= deadline {
            return Err(format!(
                "expected `{}` to be removed within {timeout:?}",
                path.display()
            ));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Ok(())
}

#[tokio::test]
async fn bare_hrn_tui_conpty_full_lifecycle() -> Result<(), String> {
    let env = E2eEnv::hermetic("tui")?;

    // 1. Bare `hrn` on an unconfigured profile opens the OMP-style First-Run Setup Wizard,
    //    then pressing Enter saves `[mux]` to `config.toml` and lands on Daemon Monitor Dashboard.
    let tui = env.spawn_bare_tui(120, 36)?;
    let (client, ws_id) = verify_wizard_and_monitor_dashboard(&env, &tui).await?;

    // 2. Launch an `hrn` Session (`a`), drive `/help`, quick-open Shell (`Ctrl+b t`), cycle back
    //    (`Ctrl+b [`), and return to Daemon Monitor Dashboard (`Ctrl+b m`).
    verify_session_launch_and_prefix_switch(&client, &ws_id, &tui).await?;

    // 3. Launch L3 Global Director (`d`), L2 Workspace Sub-director (`s`), inspect live Daemon
    //    Config modal (`c`), and cycle sidebar Full -> Compact -> Hidden -> Full (`b`).
    verify_director_subdirector_config_and_sidebar(&client, &ws_id, &tui).await?;

    // 4. Detach (`q`), reattach (skips wizard now that `[mux].configured = true` and opens Monitor
    //    Dashboard directly), then stop daemon (`Q` + `y`).
    verify_detach_reattach_and_stop(&env, &client, &tui).await?;
    diag("bare_hrn_tui_conpty_full_lifecycle PASSED");
    Ok(())
}

async fn verify_wizard_and_monitor_dashboard(
    env: &E2eEnv,
    tui: &PtyPane,
) -> Result<(IpcClient, String), String> {
    wait_for_screen(
        tui,
        Duration::from_secs(25),
        "first-run Setup Wizard",
        |s| s.contains("hrn Daemon Setup Wizard") && s.contains("Director driver"),
    )
    .await?;

    tui.write_input(b"\r")
        .map_err(|e| format!("press Enter to save Setup Wizard: {e}"))?;
    wait_for_screen(
        tui,
        Duration::from_secs(10),
        "Daemon Monitor Dashboard after wizard save",
        |s| {
            !s.contains("hrn Daemon Setup Wizard")
                && s.contains("WORKSPACES")
                && s.contains("MONITOR")
                && s.contains("Director")
        },
    )
    .await?;

    let client = env.ipc_client()?;
    let cfg = client
        .get_mux_config()
        .await
        .map_err(|e| format!("get_mux_config after wizard: {e}"))?;
    assert!(
        cfg.configured,
        "wizard save must persist `[mux] configured = true`"
    );
    let cfg_path = env
        .config_path
        .as_ref()
        .ok_or_else(|| "missing hermetic config_path".to_owned())?;
    let on_disk =
        std::fs::read_to_string(cfg_path).map_err(|e| format!("read saved config.toml: {e}"))?;
    assert!(
        on_disk.contains("[mux]") && on_disk.contains("configured = true"),
        "expected `[mux]` block persisted to config.toml, got:\n{on_disk}"
    );

    let workspaces = client
        .list_workspaces()
        .await
        .map_err(|e| format!("list_workspaces after startup: {e}"))?;
    assert_eq!(workspaces.len(), 1, "expected 1 auto-created workspace");
    let ws_id = workspaces
        .first()
        .ok_or_else(|| "missing auto-created workspace".to_owned())?
        .id
        .clone();
    let initial_tabs = client
        .list_tabs()
        .await
        .map_err(|e| format!("list_tabs after startup: {e}"))?;
    assert!(
        initial_tabs.is_empty(),
        "default on-demand startup should not auto-spawn Director/Sub-director/Session tabs"
    );
    Ok((client, ws_id))
}

async fn verify_session_launch_and_prefix_switch(
    client: &IpcClient,
    ws_id: &str,
    tui: &PtyPane,
) -> Result<(), String> {
    // Press `a` in Monitor Dashboard -> spawns default `hrn` Session and attaches PTY.
    tui.write_input(b"a")
        .map_err(|e| format!("press `a` to spawn hrn session: {e}"))?;
    wait_for_screen(tui, Duration::from_secs(20), "attached hrn session", |s| {
        s.contains("PTY") && s.contains("[HRN]") && s.contains("[IDLE]") && s.contains('❯')
    })
    .await?;

    // Drive the attached `hrn` PTY directly (`/help\r`).
    tui.write_input(b"/help\r")
        .map_err(|e| format!("write `/help` into attached hrn PTY: {e}"))?;
    wait_for_screen(tui, Duration::from_secs(10), "hrn /help output", |s| {
        s.contains("/clear") || s.contains("/model") || s.contains("/exit")
    })
    .await?;

    // `Ctrl+b t` from Attached PTY quick-opens a companion Shell tab (#2) in the same workspace.
    tui.write_input(b"\x02")
        .map_err(|e| format!("write Ctrl+b prefix: {e}"))?;
    wait_for_screen(tui, Duration::from_secs(5), "Ctrl+b PREFIX pill", |s| {
        s.contains("PREFIX")
    })
    .await?;
    tui.write_input(b"t")
        .map_err(|e| format!("write `t` for quick shell: {e}"))?;
    wait_for_screen(tui, Duration::from_secs(15), "attached shell tab", |s| {
        s.contains("PTY") && !s.contains("PREFIX") && s.contains("[SH]")
    })
    .await?;

    let tabs = client
        .list_tabs()
        .await
        .map_err(|e| format!("list_tabs after Ctrl+b t: {e}"))?;
    assert_eq!(tabs.len(), 2, "expected 2 session tabs in active workspace");
    let shell_tab = tabs
        .iter()
        .find(|t| t.driver == AgentDriverKind::Shell)
        .ok_or_else(|| "missing shell tab #2".to_owned())?
        .clone();
    assert_eq!(shell_tab.workspace_id.as_deref(), Some(ws_id));
    wait_for_tab_status(
        client,
        &shell_tab.id,
        Duration::from_secs(20),
        "shell tab Idle",
        |t| t.status == TabStatus::Idle,
    )
    .await?;

    // Cycle back to `hrn` via `Ctrl+b [`, then return to Monitor Dashboard via `Ctrl+b m`.
    tui.write_input(b"\x02[")
        .map_err(|e| format!("write Ctrl+b [ to cycle back to hrn: {e}"))?;
    wait_for_screen(
        tui,
        Duration::from_secs(5),
        "switched back to hrn in PTY",
        |s| s.contains("PTY") && !s.contains("PREFIX") && s.contains("[HRN]"),
    )
    .await?;

    tui.write_input(b"\x02m")
        .map_err(|e| format!("write Ctrl+b m to return to Monitor: {e}"))?;
    wait_for_screen(
        tui,
        Duration::from_secs(5),
        "return to Monitor via Ctrl+b m",
        |s| s.contains("MONITOR") && s.contains("q detach"),
    )
    .await?;
    Ok(())
}

async fn verify_director_subdirector_config_and_sidebar(
    client: &IpcClient,
    ws_id: &str,
    tui: &PtyPane,
) -> Result<(), String> {
    // 1. Launch L3 Global Director via `d` from Monitor.
    tui.write_input(b"d")
        .map_err(|e| format!("write `d` to launch Director: {e}"))?;
    wait_for_screen(tui, Duration::from_secs(15), "L3 Director active", |s| {
        s.contains("PTY ·") && !s.contains("NAV") && s.contains("★ Director")
    })
    .await?;
    let tabs_after_dir = client
        .list_tabs()
        .await
        .map_err(|e| format!("list_tabs after `d`: {e}"))?;
    let director = tabs_after_dir
        .iter()
        .find(|t| t.effective_role() == TabRole::Director)
        .ok_or_else(|| "missing L3 Director tab".to_owned())?;
    assert_eq!(director.index, 0);
    assert!(director.is_conductor);
    wait_for_tab_status(
        client,
        &director.id,
        Duration::from_secs(20),
        "Director Idle",
        |t| t.status == TabStatus::Idle,
    )
    .await?;

    // Return to NAV (`F12`), then launch L2 Sub-director via `s`.
    tui.write_input(b"\x1b[24~")
        .map_err(|e| format!("write F12 from Director: {e}"))?;
    wait_for_screen(tui, Duration::from_secs(5), "NAV from Director", |s| {
        s.contains("NAV ·") && s.contains("q detach")
    })
    .await?;

    tui.write_input(b"s")
        .map_err(|e| format!("write `s` to launch Sub-director: {e}"))?;
    wait_for_screen(
        tui,
        Duration::from_secs(15),
        "L2 Sub-director active",
        |s| {
            s.contains("PTY ·")
                && !s.contains("NAV")
                && s.contains("◆ Sub-dir")
                && !s.contains("○ ◆ Sub-dir")
        },
    )
    .await?;
    let tabs_after_sub = client
        .list_tabs()
        .await
        .map_err(|e| format!("list_tabs after `s`: {e}"))?;
    let subdir = tabs_after_sub
        .iter()
        .find(|t| t.effective_role() == TabRole::Subdirector)
        .ok_or_else(|| "missing L2 Sub-director tab".to_owned())?;
    assert_eq!(subdir.workspace_id.as_deref(), Some(ws_id));
    wait_for_tab_status(
        client,
        &subdir.id,
        Duration::from_secs(20),
        "Sub-director Idle",
        |t| t.status == TabStatus::Idle,
    )
    .await?;

    // Return to Monitor via `Ctrl+b m`, open live Config modal (`c`), dismiss (`Esc`), cycle sidebar.
    tui.write_input(b"\x02m")
        .map_err(|e| format!("write Ctrl+b m from Sub-director: {e}"))?;
    wait_for_screen(tui, Duration::from_secs(5), "back to Monitor", |s| {
        s.contains("MONITOR")
    })
    .await?;

    tui.write_input(b"c")
        .map_err(|e| format!("write `c` to open Daemon Config modal: {e}"))?;
    wait_for_screen(tui, Duration::from_secs(5), "Daemon Config modal", |s| {
        s.contains("hrn Daemon Config") && s.contains("Sub-dir driver")
    })
    .await?;
    tui.write_input(b"\x1b")
        .map_err(|e| format!("write Esc to close Config modal: {e}"))?;
    wait_for_screen(tui, Duration::from_secs(5), "Config modal closed", |s| {
        !s.contains("hrn Daemon Config") && s.contains("MONITOR")
    })
    .await?;

    tui.write_input(b"b")
        .map_err(|e| format!("cycle sidebar to compact: {e}"))?;
    wait_for_screen(tui, Duration::from_secs(5), "sidebar compact", |s| {
        !s.contains("SESSIONS") && s.contains('│')
    })
    .await?;
    tui.write_input(b"b")
        .map_err(|e| format!("cycle sidebar to hidden: {e}"))?;
    wait_for_screen(tui, Duration::from_secs(5), "sidebar hidden", |s| {
        !s.contains("SESSIONS") && !s.contains('│')
    })
    .await?;
    tui.write_input(b"b")
        .map_err(|e| format!("cycle sidebar back to full: {e}"))?;
    wait_for_screen(tui, Duration::from_secs(5), "sidebar restored", |s| {
        s.contains("SESSIONS") && s.contains("[c]Cfg")
    })
    .await?;
    Ok(())
}

async fn verify_detach_reattach_and_stop(
    env: &E2eEnv,
    client: &IpcClient,
    tui: &PtyPane,
) -> Result<(), String> {
    tui.write_input(b"q")
        .map_err(|e| format!("write `q` detach: {e}"))?;
    let first_exit = tokio::time::timeout(Duration::from_secs(15), tui.wait())
        .await
        .map_err(|_| {
            format!(
                "timed out waiting for first `hrn` TUI to detach on `q` (alive={}).\n--- screen ---\n{}\n--- end ---",
                tui.is_alive(),
                tui.screen_text(),
            )
        })?;
    assert_eq!(
        first_exit.exit_code,
        Some(0),
        "detaching TUI via `q` should exit cleanly with code 0"
    );
    let kept = client
        .list_tabs()
        .await
        .map_err(|e| format!("daemon should stay alive after `q`: {e}"))?;
    assert_eq!(
        kept.len(),
        4,
        "daemon should retain Director, Sub-director, hrn, and shell after `q`"
    );

    // Reattach does NOT show the Setup Wizard again (`configured = true`) and lands directly
    // on the Daemon Monitor Dashboard showing all live tiers!
    let tui2 = env.spawn_bare_tui(120, 36)?;
    wait_for_screen(
        &tui2,
        Duration::from_secs(10),
        "reattach lands on Daemon Monitor Dashboard without wizard",
        |s| {
            !s.contains("hrn Daemon Setup Wizard")
                && s.contains("WORKSPACES")
                && s.contains("MONITOR")
                && s.contains("Director")
                && s.contains("Sub-dir")
        },
    )
    .await?;

    // Stop daemon via `Q` + `y` directly from Monitor Dashboard (Nav mode).
    tui2.write_input(b"Q")
        .map_err(|e| format!("write `Q` stop modal: {e}"))?;
    wait_for_screen(
        &tui2,
        Duration::from_secs(5),
        "stop confirmation modal",
        |s| s.contains("Stop hrn daemon"),
    )
    .await?;
    tui2.write_input(b"y")
        .map_err(|e| format!("confirm daemon stop `y`: {e}"))?;
    let second_exit = tokio::time::timeout(Duration::from_secs(15), tui2.wait())
        .await
        .map_err(|_| {
            format!(
                "timed out waiting for second `hrn` TUI to exit after `Q`+`y` (alive={}).\n--- screen ---\n{}\n--- end ---",
                tui2.is_alive(),
                tui2.screen_text(),
            )
        })?;
    assert_eq!(
        second_exit.exit_code,
        Some(0),
        "stopping daemon via `Q`+`y` should exit cleanly with code 0"
    );
    wait_for_file_gone(&env.run_file, Duration::from_secs(8)).await
}

#[tokio::test]
async fn mux_cli_guards_sub_isolation_and_rollback_on_spawn_error() -> Result<(), String> {
    let env = E2eEnv::hermetic("cli")?;

    // 1. Positional driver syntax (`hrn mux new hrn`) works and creates tab #1.
    let out1 = env.run_hrn_ok(&["mux", "new", "hrn", "--title", "first", "--json"])?;
    let tab1: TabDto =
        serde_json::from_str(&out1).map_err(|e| format!("parse tab1 JSON `{out1}`: {e}"))?;
    assert_eq!(tab1.index, 1);
    assert_eq!(tab1.driver, AgentDriverKind::Hrn);
    assert_eq!(tab1.title, "first");

    // 2. Failed spawn (nonexistent cwd) rolls back `next_tab_index` so next valid tab is #2 (not #3).
    let missing_dir = env.work_dir.join("definitely-missing-dir-xyz");
    let missing_str = missing_dir.to_string_lossy().into_owned();
    let bad = env.run_hrn(&["mux", "new", "--driver", "hrn", "--cwd", &missing_str])?;
    assert!(
        !bad.status.success(),
        "spawning a tab with a nonexistent cwd must fail"
    );

    let out2 = env.run_hrn_ok(&[
        "mux", "new", "--driver", "hrn", "--title", "second", "--json",
    ])?;
    let tab2: TabDto =
        serde_json::from_str(&out2).map_err(|e| format!("parse tab2 JSON `{out2}`: {e}"))?;
    assert_eq!(
        tab2.index, 2,
        "failed spawn must roll back tab numbering so next tab gets #2"
    );

    // 3. Regular tab env (`HRN_TAB_ID` without `HRN_HUB_ADMIN=1`) cannot invoke `hrn mux`.
    let regular_tab_guard = env
        .hrn_cmd(&["mux", "ls"])
        .env("HRN_TAB_ID", &tab1.id)
        .output()
        .map_err(|e| format!("run guarded `hrn mux ls`: {e}"))?;
    assert!(
        !regular_tab_guard.status.success(),
        "regular tab without HRN_HUB_ADMIN=1 must be refused `hrn mux`"
    );
    let regular_err = String::from_utf8_lossy(&regular_tab_guard.stderr);
    assert!(
        regular_err.contains("hrn sub"),
        "regular tab refusal should direct caller to `hrn sub`, got: {regular_err}"
    );

    // 4. Flat leaf subagent (`HRN_SUB_LEAF=1`) is refused both `hrn mux` and `hrn sub`.
    let leaf_mux = env
        .hrn_cmd(&["mux", "ls"])
        .env("HRN_SUB_LEAF", "1")
        .output()
        .map_err(|e| format!("run leaf `hrn mux ls`: {e}"))?;
    assert!(
        !leaf_mux.status.success(),
        "leaf subagent must be refused `hrn mux`"
    );
    let leaf_sub = env
        .hrn_cmd(&["sub", "list"])
        .env("HRN_SUB_LEAF", "1")
        .output()
        .map_err(|e| format!("run leaf `hrn sub list`: {e}"))?;
    assert!(
        !leaf_sub.status.success(),
        "leaf subagent must be refused `hrn sub`"
    );

    // 5. Horizontal HTTP isolation: wrong bearer token targeting `/v1/tabs/{tab1.id}/sub` fails auth.
    let rf = read_run_file(&env.run_file)
        .map_err(|e| format!("read run.json `{}`: {e}", env.run_file.display()))?;
    let addr = rf
        .loopback_addr()
        .map_err(|e| format!("parse loopback addr: {e}"))?;
    let bad_client = IpcClient::new(addr, "wrong-tab-bearer-token".to_owned(), None)
        .map_err(|e| format!("construct wrong-token client: {e}"))?;
    let forbidden = bad_client.sub_list(&tab1.id).await;
    assert!(
        forbidden.is_err(),
        "foreign/invalid token must be rejected from `/v1/tabs/{{id}}/sub`"
    );

    let admin_client = env.ipc_client()?;
    wait_for_tab_status(
        &admin_client,
        &tab1.id,
        Duration::from_secs(20),
        "tab1 Idle",
        |t| t.status == TabStatus::Idle,
    )
    .await?;
    let subs = admin_client
        .sub_list(&tab1.id)
        .await
        .map_err(|e| format!("admin sub_list: {e}"))?;
    assert!(subs.is_empty(), "{subs:?}");

    // 6. Workspace CRUD + Shell tab + rename CLI roundtrip.
    verify_workspace_and_rename_cli(&env, &admin_client).await?;

    // 7. `hrn mux stop` synchronously waits until `run.json` is gone before returning.
    let stop_out = env.run_hrn_ok(&["mux", "stop"])?;
    assert!(
        stop_out.contains("stopped"),
        "expected `hrn mux stop` confirmation, got: {stop_out}"
    );
    assert!(
        !env.run_file.exists(),
        "`run.json` must already be removed when `hrn mux stop` returns"
    );

    diag("mux_cli_guards_sub_isolation_and_rollback_on_spawn_error PASSED");
    Ok(())
}

async fn verify_workspace_and_rename_cli(
    env: &E2eEnv,
    admin_client: &IpcClient,
) -> Result<(), String> {
    let sub_ws_dir = env.work_dir.join("space-alpha");
    std::fs::create_dir_all(&sub_ws_dir).map_err(|e| format!("create space-alpha dir: {e}"))?;
    let sub_ws_str = sub_ws_dir.to_string_lossy().into_owned();
    let ws_out = env.run_hrn_ok(&["mux", "ws", "new", &sub_ws_str, "--name", "alpha", "--json"])?;
    let ws: WorkspaceDto =
        serde_json::from_str(&ws_out).map_err(|e| format!("parse ws JSON `{ws_out}`: {e}"))?;
    assert_eq!(ws.name, "alpha");

    env.run_hrn_ok(&["mux", "ws", "rename", "alpha", "beta"])?;
    let sh_out = env.run_hrn_ok(&[
        "mux",
        "new",
        "shell",
        "--workspace",
        "beta",
        "--title",
        "devsh",
        "--json",
    ])?;
    let sh_tab: TabDto =
        serde_json::from_str(&sh_out).map_err(|e| format!("parse shell tab `{sh_out}`: {e}"))?;
    assert_eq!(sh_tab.driver, AgentDriverKind::Shell);
    assert_eq!(sh_tab.workspace_id.as_deref(), Some(ws.id.as_str()));

    env.run_hrn_ok(&["mux", "rename", "devsh", "devsh-v2"])?;
    let updated_sh = admin_client
        .get_tab(&sh_tab.id)
        .await
        .map_err(|e| format!("get_tab renamed shell: {e}"))?;
    assert_eq!(updated_sh.title, "devsh-v2");

    env.run_hrn_ok(&["mux", "ws", "close", "beta"])?;
    let ws_after = admin_client
        .list_workspaces()
        .await
        .map_err(|e| format!("list_workspaces after close: {e}"))?;
    assert!(
        ws_after.iter().all(|w| w.id != ws.id),
        "closed workspace `beta` must be removed"
    );
    let tabs_after = admin_client
        .list_tabs()
        .await
        .map_err(|e| format!("list_tabs after ws close: {e}"))?;
    assert!(
        tabs_after.iter().all(|t| t.id != sh_tab.id),
        "closing workspace `beta` must close its child shell tab"
    );
    Ok(())
}

#[tokio::test]
async fn daemon_startup_error_fails_fast_with_log_detail() -> Result<(), String> {
    let env = E2eEnv::hermetic("fastfail")?;
    let cfg_path = env
        .config_path
        .as_ref()
        .ok_or_else(|| "missing hermetic config_path".to_owned())?;
    std::fs::write(cfg_path, "[[providers]\nbroken = ")
        .map_err(|e| format!("corrupt config.toml: {e}"))?;

    let started = Instant::now();
    let out = env.run_hrn(&["mux", "ls"])?;
    let elapsed = started.elapsed();

    assert!(
        !out.status.success(),
        "invalid config must fail `hrn mux ls`"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        elapsed < Duration::from_secs(12),
        "daemon startup failure should fast-fail instead of waiting full 20s timeout (took {elapsed:?})\nstderr:\n{stderr}"
    );
    assert!(
        stderr.contains("failed to start") || stderr.contains("daemon stderr"),
        "expected fast-fail diagnostic from daemon-startup.log, got:\n{stderr}"
    );

    diag(&format!(
        "daemon_startup_error_fails_fast_with_log_detail PASSED in {elapsed:?}"
    ));
    Ok(())
}

#[tokio::test]
async fn subdirector_workspace_isolation_and_config_cli_e2e() -> Result<(), String> {
    let env = E2eEnv::hermetic("ws-iso")?;

    // 1. Live `hrn mux config` CLI roundtrip + persistence to `config.toml`.
    verify_mux_config_cli_roundtrip(&env)?;

    // 2. Create two isolated workspaces (`alpha`, `beta`), one shell Session in each, and an L2
    //    Sub-director strictly bound to `alpha`.
    let dir_a = env.work_dir.join("alpha");
    let dir_b = env.work_dir.join("beta");
    std::fs::create_dir_all(&dir_a).map_err(|e| format!("mkdir alpha: {e}"))?;
    std::fs::create_dir_all(&dir_b).map_err(|e| format!("mkdir beta: {e}"))?;
    let ws_a: WorkspaceDto = serde_json::from_str(&env.run_hrn_ok(&[
        "mux",
        "ws",
        "new",
        &dir_a.to_string_lossy(),
        "--name",
        "alpha",
        "--json",
    ])?)
    .map_err(|e| format!("parse ws alpha: {e}"))?;
    let ws_b: WorkspaceDto = serde_json::from_str(&env.run_hrn_ok(&[
        "mux",
        "ws",
        "new",
        &dir_b.to_string_lossy(),
        "--name",
        "beta",
        "--json",
    ])?)
    .map_err(|e| format!("parse ws beta: {e}"))?;

    let tab_a: TabDto = serde_json::from_str(&env.run_hrn_ok(&[
        "mux",
        "new",
        "shell",
        "--workspace",
        "alpha",
        "--title",
        "a-sess",
        "--json",
    ])?)
    .map_err(|e| format!("parse tab_a: {e}"))?;
    let tab_b: TabDto = serde_json::from_str(&env.run_hrn_ok(&[
        "mux",
        "new",
        "shell",
        "--workspace",
        "beta",
        "--title",
        "b-sess",
        "--json",
    ])?)
    .map_err(|e| format!("parse tab_b: {e}"))?;
    let subdir_a: TabDto = serde_json::from_str(&env.run_hrn_ok(&[
        "mux",
        "subdirector",
        "--workspace",
        "alpha",
        "--driver",
        "shell",
        "--json",
    ])?)
    .map_err(|e| format!("parse subdir_a: {e}"))?;
    assert_eq!(subdir_a.effective_role(), TabRole::Subdirector);
    assert_eq!(subdir_a.workspace_id.as_deref(), Some(ws_a.id.as_str()));

    let admin_client = env.ipc_client()?;
    wait_for_tab_status(
        &admin_client,
        &subdir_a.id,
        Duration::from_secs(20),
        "subdir_a Idle",
        |t| t.status == TabStatus::Idle,
    )
    .await?;

    // 3. Inspect the REAL environment injected into the live Sub-director process and exercise
    //    `hrn mux` CLI & direct HTTP with those exact credentials.
    let sub_env = capture_live_subdirector_env(&admin_client, &subdir_a.pane_id, &dir_a).await?;
    assert_subdirector_env(&sub_env, &ws_a.id);

    verify_subdirector_reprompt_forwarding(&env, &admin_client, &subdir_a).await?;
    verify_subdirector_cli_and_http_isolation(&env, &sub_env, &ws_a, &ws_b, &tab_a, &tab_b).await?;

    env.run_hrn_ok(&["mux", "stop"])?;
    diag("subdirector_workspace_isolation_and_config_cli_e2e PASSED");
    Ok(())
}

fn assert_subdirector_env(sub_env: &BTreeMap<String, String>, expected_ws_id: &str) {
    assert_eq!(
        sub_env.get("HRN_ROLE").map(String::as_str),
        Some("subdirector")
    );
    assert_eq!(
        sub_env.get("HRN_WORKSPACE_ID").map(String::as_str),
        Some(expected_ws_id)
    );
    assert!(
        sub_env
            .get("HRN_WS_TOKEN")
            .is_some_and(|t| !t.trim().is_empty()),
        "Sub-director must receive a non-empty HRN_WS_TOKEN"
    );
    assert!(
        sub_env
            .get("HRN_HUB_ADMIN")
            .is_none_or(|v| v.trim().is_empty()),
        "Sub-director must NEVER receive HRN_HUB_ADMIN"
    );
    assert!(
        sub_env
            .get("HRN_MUX_ADMIN_TOKEN")
            .is_none_or(|v| v.trim().is_empty()),
        "Sub-director must NEVER receive HRN_MUX_ADMIN_TOKEN"
    );
}

async fn verify_subdirector_reprompt_forwarding(
    env: &E2eEnv,
    admin_client: &IpcClient,
    subdir_a: &TabDto,
) -> Result<(), String> {
    let reused: TabDto = serde_json::from_str(&env.run_hrn_ok(&[
        "mux",
        "subdirector",
        "--workspace",
        "alpha",
        "--prompt",
        "echo hrn-reprompt-ok",
        "--json",
    ])?)
    .map_err(|e| format!("parse reused subdir_a: {e}"))?;
    assert_eq!(
        reused.id, subdir_a.id,
        "re-invoking `hrn mux subdirector` must reuse the alive Sub-director"
    );
    wait_for_tab_status(
        admin_client,
        &subdir_a.id,
        Duration::from_secs(10),
        "reused Sub-director receives forwarded --prompt",
        |t| {
            t.chat_history
                .iter()
                .any(|m| m.role == "user" && m.text == "echo hrn-reprompt-ok")
        },
    )
    .await?;
    Ok(())
}

fn verify_mux_config_cli_roundtrip(env: &E2eEnv) -> Result<(), String> {
    let raw = env.run_hrn_ok(&[
        "mux",
        "config",
        "--startup",
        "director",
        "--director-driver",
        "claude",
        "--subdirector-driver",
        "codex",
        "--default-driver",
        "shell",
        "--json",
    ])?;
    let cfg: MuxConfigDto =
        serde_json::from_str(&raw).map_err(|e| format!("parse mux config JSON `{raw}`: {e}"))?;
    assert!(cfg.configured);
    assert_eq!(cfg.startup, MuxStartupView::Director);
    assert_eq!(cfg.director.driver, AgentDriverKind::Claude);
    assert_eq!(cfg.subdirector.driver, AgentDriverKind::Codex);
    assert_eq!(cfg.default_session_driver, AgentDriverKind::Shell);

    let cfg_path = env
        .config_path
        .as_ref()
        .ok_or_else(|| "missing hermetic config_path".to_owned())?;
    let on_disk =
        std::fs::read_to_string(cfg_path).map_err(|e| format!("read config.toml: {e}"))?;
    assert!(
        on_disk.contains("[mux.director]")
            && on_disk.contains("claude")
            && on_disk.contains("codex"),
        "expected `[mux]` updates persisted to config.toml, got:\n{on_disk}"
    );
    Ok(())
}

async fn capture_live_subdirector_env(
    client: &IpcClient,
    pane_id: &str,
    dir: &Path,
) -> Result<BTreeMap<String, String>, String> {
    let dump_path = dir.join("subdir_env.txt");
    let done_path = dir.join("subdir_env.done");
    let dump_s = dump_path.to_string_lossy();
    let done_s = done_path.to_string_lossy();
    #[cfg(windows)]
    let cmd = format!(
        "@(\"HRN_ROLE=$($env:HRN_ROLE)\",\"HRN_WORKSPACE_ID=$($env:HRN_WORKSPACE_ID)\",\
         \"HRN_WS_TOKEN=$($env:HRN_WS_TOKEN)\",\"HRN_MUX_URL=$($env:HRN_MUX_URL)\",\
         \"HRN_HUB_ADMIN=$($env:HRN_HUB_ADMIN)\",\"HRN_MUX_ADMIN_TOKEN=$($env:HRN_MUX_ADMIN_TOKEN)\",\
         \"HRN_TAB_ID=$($env:HRN_TAB_ID)\",\"HRN_TAB_TOKEN=$($env:HRN_TAB_TOKEN)\",\
         \"HRN_HOOK_URL=$($env:HRN_HOOK_URL)\",\"HRN_HOOK_TOKEN=$($env:HRN_HOOK_TOKEN)\") \
         | Set-Content -LiteralPath '{dump_s}'; Set-Content -LiteralPath '{done_s}' -Value 'ok'\r"
    );
    #[cfg(not(windows))]
    let cmd = format!(
        "printf 'HRN_ROLE=%s\\nHRN_WORKSPACE_ID=%s\\nHRN_WS_TOKEN=%s\\nHRN_MUX_URL=%s\\n\
         HRN_HUB_ADMIN=%s\\nHRN_MUX_ADMIN_TOKEN=%s\\nHRN_TAB_ID=%s\\nHRN_TAB_TOKEN=%s\\n\
         HRN_HOOK_URL=%s\\nHRN_HOOK_TOKEN=%s\\n' \
         \"$HRN_ROLE\" \"$HRN_WORKSPACE_ID\" \"$HRN_WS_TOKEN\" \"$HRN_MUX_URL\" \
         \"$HRN_HUB_ADMIN\" \"$HRN_MUX_ADMIN_TOKEN\" \"$HRN_TAB_ID\" \"$HRN_TAB_TOKEN\" \
         \"$HRN_HOOK_URL\" \"$HRN_HOOK_TOKEN\" \
         > '{dump_s}' && printf ok > '{done_s}'\r"
    );

    client
        .pane_input(
            pane_id,
            &PtyInputRequest {
                data_base64: None,
                text: Some(cmd),
                bracketed_paste: false,
                submit_enter: false,
            },
        )
        .await
        .map_err(|e| format!("inject env dump into Sub-director PTY: {e}"))?;

    let deadline = Instant::now() + Duration::from_secs(15);
    while !done_path.is_file() {
        if Instant::now() >= deadline {
            let screen = client
                .pane_snapshot(pane_id)
                .await
                .map_or_else(|_| String::new(), |s| s.screen_text);
            return Err(format!(
                "timed out waiting for Sub-director env dump.\n--- screen ---\n{screen}\n--- end ---"
            ));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let raw = std::fs::read_to_string(&dump_path).map_err(|e| format!("read env dump: {e}"))?;
    let mut map = BTreeMap::new();
    for line in raw.lines() {
        if let Some((k, v)) = line.split_once('=') {
            map.insert(k.trim().to_owned(), v.trim().to_owned());
        }
    }
    Ok(map)
}

async fn verify_subdirector_cli_and_http_isolation(
    env: &E2eEnv,
    sub_env: &BTreeMap<String, String>,
    ws_a: &WorkspaceDto,
    ws_b: &WorkspaceDto,
    tab_a: &TabDto,
    tab_b: &TabDto,
) -> Result<(), String> {
    let run_as_sub = |args: &[&str]| -> Result<Output, String> {
        let mut cmd = env.hrn_cmd(args);
        for (k, v) in sub_env {
            if v.is_empty() {
                cmd.env_remove(k);
            } else {
                cmd.env(k, v);
            }
        }
        cmd.output()
            .map_err(|e| format!("run Sub-director `hrn {}`: {e}", args.join(" ")))
    };

    // Allowed: list ONLY workspace alpha tabs (must NOT leak beta's tab_b).
    let ls_out = run_as_sub(&["mux", "ls", "--json"])?;
    assert!(
        ls_out.status.success(),
        "Sub-director `hrn mux ls` failed: {}",
        String::from_utf8_lossy(&ls_out.stderr)
    );
    let visible: Vec<TabDto> = serde_json::from_slice(&ls_out.stdout)
        .map_err(|e| format!("parse Sub-director ls JSON: {e}"))?;
    assert!(visible.iter().any(|t| t.id == tab_a.id));
    assert!(
        visible.iter().all(|t| t.id != tab_b.id),
        "Sub-director must NEVER see another workspace's tabs"
    );

    // Allowed: spawn, rename, snapshot, and close a Session inside own workspace `alpha`.
    let new_out = run_as_sub(&["mux", "new", "shell", "--title", "from-sd", "--json"])?;
    assert!(
        new_out.status.success(),
        "Sub-director `hrn mux new` failed: {}",
        String::from_utf8_lossy(&new_out.stderr)
    );
    let spawned: TabDto =
        serde_json::from_slice(&new_out.stdout).map_err(|e| format!("parse spawned tab: {e}"))?;
    assert_eq!(spawned.workspace_id.as_deref(), Some(ws_a.id.as_str()));
    assert_eq!(spawned.effective_role(), TabRole::Session);
    assert!(
        run_as_sub(&["mux", "rename", "from-sd", "from-sd-v2"])?
            .status
            .success()
    );
    assert!(run_as_sub(&["mux", "screen", &tab_a.id])?.status.success());
    assert!(run_as_sub(&["mux", "prune", "--json"])?.status.success());
    assert!(
        run_as_sub(&["mux", "close", "from-sd-v2"])?
            .status
            .success()
    );

    // Denied via CLI: cross-workspace tab access, workspace mgmt, Director, Config, Stop.
    for denied in [
        vec!["mux", "screen", tab_b.id.as_str()],
        vec!["mux", "close", tab_b.id.as_str()],
        vec!["mux", "ws", "ls"],
        vec!["mux", "director"],
        vec!["mux", "config"],
        vec!["mux", "stop"],
    ] {
        let out = run_as_sub(&denied)?;
        assert!(
            !out.status.success(),
            "Sub-director MUST be refused `hrn {}`",
            denied.join(" ")
        );
    }

    // Denied directly at HTTP layer even if caller bypasses CLI guards.
    let rf = read_run_file(&env.run_file).map_err(|e| format!("read run.json: {e}"))?;
    let addr = rf
        .loopback_addr()
        .map_err(|e| format!("parse loopback addr: {e}"))?;
    let ws_token = sub_env
        .get("HRN_WS_TOKEN")
        .cloned()
        .ok_or_else(|| "missing HRN_WS_TOKEN".to_owned())?;
    let ws_client =
        IpcClient::new(addr, ws_token, None).map_err(|e| format!("create ws IpcClient: {e}"))?;
    assert!(ws_client.ws_list_tabs(&ws_b.id).await.is_err());
    assert!(ws_client.ws_prune_tabs(&ws_b.id).await.is_err());
    assert!(ws_client.list_tabs().await.is_err());
    assert!(ws_client.get_mux_config().await.is_err());
    Ok(())
}

#[tokio::test]
async fn tab_limits_auto_prune_and_manual_prune_e2e() -> Result<(), String> {
    let env = E2eEnv::hermetic("caps")?;
    let cfg_raw = env.run_hrn_ok(&[
        "mux",
        "config",
        "--max-tabs-per-workspace",
        "2",
        "--max-total-tabs",
        "3",
        "--json",
    ])?;
    let cfg: MuxConfigDto = serde_json::from_str(&cfg_raw)
        .map_err(|e| format!("parse caps config `{cfg_raw}`: {e}"))?;
    assert_eq!(cfg.max_tabs_per_workspace, 2);
    assert_eq!(cfg.max_total_tabs, 3);

    let dir_a = env.work_dir.join("alpha");
    let dir_b = env.work_dir.join("beta");
    std::fs::create_dir_all(&dir_a).map_err(|e| format!("mkdir alpha: {e}"))?;
    std::fs::create_dir_all(&dir_b).map_err(|e| format!("mkdir beta: {e}"))?;
    env.run_hrn_ok(&[
        "mux",
        "ws",
        "new",
        &dir_a.to_string_lossy(),
        "--name",
        "alpha",
    ])?;
    env.run_hrn_ok(&[
        "mux",
        "ws",
        "new",
        &dir_b.to_string_lossy(),
        "--name",
        "beta",
    ])?;

    let tab1 = spawn_shell_tab(&env, "alpha", "sh-1")?;
    let tab2 = spawn_shell_tab(&env, "alpha", "sh-2")?;
    let client = env.ipc_client()?;
    wait_for_tab_status(
        &client,
        &tab1.id,
        Duration::from_secs(15),
        "sh-1 Idle",
        |t| t.status == TabStatus::Idle,
    )
    .await?;

    // Per-workspace cap (2 live sessions): 3rd live session in alpha must be rejected.
    let cap_err = env.run_hrn(&[
        "mux",
        "new",
        "shell",
        "--workspace",
        "alpha",
        "--title",
        "sh-3",
    ])?;
    assert!(
        !cap_err.status.success(),
        "3rd live session in workspace alpha must be rejected by max_tabs_per_workspace=2"
    );
    let err_txt = String::from_utf8_lossy(&cap_err.stderr);
    assert!(
        err_txt.contains("session limit") && err_txt.contains("max-tabs-per-workspace"),
        "expected helpful cap message, got: {err_txt}"
    );

    // Exit sh-1 cleanly -> spawning sh-3 auto-prunes sh-1 and succeeds.
    exit_shell_tab(&client, &tab1).await?;
    let tab3 = spawn_shell_tab(&env, "alpha", "sh-3")?;
    let live_list = client
        .list_tabs()
        .await
        .map_err(|e| format!("list_tabs after auto-prune: {e}"))?;
    assert!(
        live_list.iter().all(|t| t.id != tab1.id),
        "exited tab1 should have been auto-pruned when spawning tab3"
    );
    assert!(live_list.iter().any(|t| t.id == tab2.id));
    assert!(live_list.iter().any(|t| t.id == tab3.id));

    verify_daemon_cap_and_manual_prune(&env, &client).await?;

    env.run_hrn_ok(&["mux", "stop"])?;
    diag("tab_limits_auto_prune_and_manual_prune_e2e PASSED");
    Ok(())
}

async fn verify_daemon_cap_and_manual_prune(
    env: &E2eEnv,
    client: &IpcClient,
) -> Result<(), String> {
    // Daemon-wide cap (3 total tabs): beta gets 1 session (total=3), 4th fails.
    let beta_tab = spawn_shell_tab(env, "beta", "b-1")?;
    wait_for_tab_status(
        client,
        &beta_tab.id,
        Duration::from_secs(15),
        "b-1 Idle",
        |t| t.status == TabStatus::Idle,
    )
    .await?;
    let total_err = env.run_hrn(&[
        "mux",
        "new",
        "shell",
        "--workspace",
        "beta",
        "--title",
        "b-2",
    ])?;
    assert!(
        !total_err.status.success(),
        "4th live session across daemon must be rejected by max_total_tabs=3"
    );
    let total_txt = String::from_utf8_lossy(&total_err.stderr);
    assert!(
        total_txt.contains("total tab limit") && total_txt.contains("max-total-tabs"),
        "expected helpful daemon cap message, got: {total_txt}"
    );

    // Manual `hrn mux prune --json` removes exited beta tab while keeping live alpha tabs.
    exit_shell_tab(client, &beta_tab).await?;
    let prune_raw = env.run_hrn_ok(&["mux", "prune", "--json"])?;
    let pruned: PruneTabsResponse = serde_json::from_str(&prune_raw)
        .map_err(|e| format!("parse prune JSON `{prune_raw}`: {e}"))?;
    assert_eq!(pruned.pruned_tab_ids, vec![beta_tab.id]);
    Ok(())
}

fn spawn_shell_tab(env: &E2eEnv, workspace: &str, title: &str) -> Result<TabDto, String> {
    let raw = env.run_hrn_ok(&[
        "mux",
        "new",
        "shell",
        "--workspace",
        workspace,
        "--title",
        title,
        "--json",
    ])?;
    serde_json::from_str(&raw).map_err(|e| format!("parse shell tab `{title}`: {e}"))
}

async fn send_shell_exit(client: &IpcClient, tab: &TabDto) -> Result<(), String> {
    client
        .pane_input(
            &tab.pane_id,
            &PtyInputRequest {
                data_base64: None,
                text: Some("exit\r".to_owned()),
                bracketed_paste: false,
                submit_enter: false,
            },
        )
        .await
        .map_err(|e| format!("send exit to `{}`: {e}", tab.id))
}

async fn exit_shell_tab(client: &IpcClient, tab: &TabDto) -> Result<(), String> {
    send_shell_exit(client, tab).await?;
    wait_for_tab_status(
        client,
        &tab.id,
        Duration::from_secs(15),
        "shell tab Exited",
        |t| matches!(t.status, TabStatus::Exited | TabStatus::Error),
    )
    .await?;
    Ok(())
}

#[tokio::test]
async fn director_wakeup_notifications_and_wait_tabs_e2e() -> Result<(), String> {
    let env = E2eEnv::hermetic("notify-wait")?;
    let cfg_raw = env.run_hrn_ok(&[
        "mux",
        "config",
        "--director-driver",
        "shell",
        "--subdirector-driver",
        "shell",
        "--default-driver",
        "shell",
        "--orchestrator-notify",
        "true",
        "--notify-max-per-hour",
        "25",
        "--json",
    ])?;
    let cfg: MuxConfigDto = serde_json::from_str(&cfg_raw)
        .map_err(|e| format!("parse notify config `{cfg_raw}`: {e}"))?;
    assert!(cfg.orchestrator_notify);
    assert_eq!(cfg.notify_max_per_hour, 25);

    let cfg_path = env
        .config_path
        .as_ref()
        .ok_or_else(|| "missing hermetic config_path".to_owned())?;
    let on_disk =
        std::fs::read_to_string(cfg_path).map_err(|e| format!("read config.toml: {e}"))?;
    assert!(
        on_disk.contains("orchestrator_notify = true")
            && on_disk.contains("notify_max_per_hour = 25"),
        "expected notify settings persisted to config.toml, got:\n{on_disk}"
    );

    let dir_a = env.work_dir.join("alpha");
    let dir_b = env.work_dir.join("beta");
    std::fs::create_dir_all(&dir_a).map_err(|e| format!("mkdir alpha: {e}"))?;
    std::fs::create_dir_all(&dir_b).map_err(|e| format!("mkdir beta: {e}"))?;
    let ws_a: WorkspaceDto = serde_json::from_str(&env.run_hrn_ok(&[
        "mux",
        "ws",
        "new",
        &dir_a.to_string_lossy(),
        "--name",
        "alpha",
        "--json",
    ])?)
    .map_err(|e| format!("parse ws alpha: {e}"))?;
    let ws_b: WorkspaceDto = serde_json::from_str(&env.run_hrn_ok(&[
        "mux",
        "ws",
        "new",
        &dir_b.to_string_lossy(),
        "--name",
        "beta",
        "--json",
    ])?)
    .map_err(|e| format!("parse ws beta: {e}"))?;

    let dir_raw = env.run_hrn_ok(&["mux", "director", "--driver", "shell", "--json"])?;
    let director: TabDto =
        serde_json::from_str(&dir_raw).map_err(|e| format!("parse director tab: {e}"))?;
    let client = env.ipc_client()?;
    wait_for_tab_status(
        &client,
        &director.id,
        Duration::from_secs(15),
        "director Idle",
        |t| t.status == TabStatus::Idle,
    )
    .await?;

    verify_director_coalesced_wakeup_and_toggle(&env, &client, &director.id).await?;
    verify_wait_tabs_and_subdirector_notify_isolation(&env, &client, &ws_a, &ws_b, &dir_a).await?;

    env.run_hrn_ok(&["mux", "stop"])?;
    diag("director_wakeup_notifications_and_wait_tabs_e2e PASSED");
    Ok(())
}

async fn verify_director_coalesced_wakeup_and_toggle(
    env: &E2eEnv,
    client: &IpcClient,
    director_id: &str,
) -> Result<(), String> {
    // Manual host-shell tab (no --notify) must NEVER wake the Director.
    let manual = spawn_shell_tab(env, "alpha", "manual-sh")?;
    wait_for_tab_status(
        client,
        &manual.id,
        Duration::from_secs(15),
        "manual-sh Idle",
        |t| t.status == TabStatus::Idle,
    )
    .await?;
    exit_shell_tab(client, &manual).await?;

    // Delegated tabs: del-1 uses Director env auto-notify; del-2 uses explicit `--notify`.
    let mut del1_cmd = env.hrn_cmd(&[
        "mux",
        "new",
        "shell",
        "--workspace",
        "alpha",
        "--title",
        "del-1",
        "--json",
    ]);
    del1_cmd.env("HRN_ROLE", "director");
    del1_cmd.env("HRN_HUB_ADMIN", "1");
    del1_cmd.env("HRN_TAB_ID", director_id);
    let del1_out = del1_cmd
        .output()
        .map_err(|e| format!("spawn del-1 with director env: {e}"))?;
    assert!(
        del1_out.status.success(),
        "del-1 failed: {}",
        String::from_utf8_lossy(&del1_out.stderr)
    );
    let del1: TabDto =
        serde_json::from_slice(&del1_out.stdout).map_err(|e| format!("parse del-1: {e}"))?;

    let del2_raw = env.run_hrn_ok(&[
        "mux",
        "new",
        "shell",
        "--workspace",
        "alpha",
        "--title",
        "del-2",
        "--notify",
        "--json",
    ])?;
    let del2: TabDto = serde_json::from_str(&del2_raw).map_err(|e| format!("parse del-2: {e}"))?;

    for (id, label) in [(&del1.id, "del-1 Idle"), (&del2.id, "del-2 Idle")] {
        wait_for_tab_status(client, id, Duration::from_secs(15), label, |t| {
            t.status == TabStatus::Idle
        })
        .await?;
    }

    // Startup `Starting -> Idle` + manual tab exit must NOT have produced any wakeup.
    let before = client
        .get_tab(director_id)
        .await
        .map_err(|e| format!("get director before exit: {e}"))?;
    assert!(
        before.chat_history.is_empty(),
        "manual exit / startup Idle must not wake Director, got: {:?}",
        before.chat_history
    );

    // Exit both delegated tabs back-to-back so the 1200ms debounce coalesces them into one digest.
    for tab in [&del1, &del2] {
        send_shell_exit(client, tab).await?;
    }

    let woken = wait_for_chat_predicate(
        client,
        director_id,
        Duration::from_secs(12),
        "director coalesced [hrn-event #",
        |tab| {
            tab.chat_history
                .iter()
                .any(|m| m.text.contains("[hrn-event #") && m.text.contains("del-1"))
                && tab
                    .chat_history
                    .iter()
                    .any(|m| m.text.contains("[hrn-event #") && m.text.contains("del-2"))
        },
    )
    .await?;
    assert!(
        woken
            .chat_history
            .iter()
            .all(|m| !m.text.contains("manual-sh")),
        "manual tab must never appear in Director wakeup history: {:?}",
        woken.chat_history
    );

    verify_director_notify_disable_toggle(env, client, director_id, woken.chat_history.len()).await
}

async fn verify_director_notify_disable_toggle(
    env: &E2eEnv,
    client: &IpcClient,
    director_id: &str,
    count_before_disable: usize,
) -> Result<(), String> {
    // Disabling `orchestrator_notify` must suppress further wakeups cleanly.
    let off_raw = env.run_hrn_ok(&["mux", "config", "--orchestrator-notify", "false", "--json"])?;
    let off_cfg: MuxConfigDto =
        serde_json::from_str(&off_raw).map_err(|e| format!("parse off config: {e}"))?;
    assert!(!off_cfg.orchestrator_notify);

    let silent_raw = env.run_hrn_ok(&[
        "mux",
        "new",
        "shell",
        "--workspace",
        "alpha",
        "--title",
        "del-silent",
        "--notify",
        "--json",
    ])?;
    let silent: TabDto =
        serde_json::from_str(&silent_raw).map_err(|e| format!("parse del-silent: {e}"))?;
    wait_for_tab_status(
        client,
        &silent.id,
        Duration::from_secs(15),
        "del-silent Idle",
        |t| t.status == TabStatus::Idle,
    )
    .await?;
    exit_shell_tab(client, &silent).await?;
    tokio::time::sleep(Duration::from_millis(1800)).await;
    let after_off = client
        .get_tab(director_id)
        .await
        .map_err(|e| format!("get director after disable: {e}"))?;
    assert_eq!(
        after_off.chat_history.len(),
        count_before_disable,
        "wakeup should be suppressed when orchestrator_notify=false"
    );

    // Re-enable for the Sub-director check.
    env.run_hrn_ok(&["mux", "config", "--orchestrator-notify", "true", "--json"])?;
    Ok(())
}

async fn verify_wait_tabs_and_subdirector_notify_isolation(
    env: &E2eEnv,
    client: &IpcClient,
    ws_a: &WorkspaceDto,
    ws_b: &WorkspaceDto,
    dir_a: &Path,
) -> Result<(), String> {
    let sub_raw = env.run_hrn_ok(&[
        "mux",
        "subdirector",
        "--workspace",
        "alpha",
        "--driver",
        "shell",
        "--json",
    ])?;
    let subdir: TabDto =
        serde_json::from_str(&sub_raw).map_err(|e| format!("parse subdirector: {e}"))?;
    wait_for_tab_status(
        client,
        &subdir.id,
        Duration::from_secs(15),
        "subdirector Idle",
        |t| t.status == TabStatus::Idle,
    )
    .await?;
    let sub_env = capture_live_subdirector_env(client, &subdir.pane_id, dir_a).await?;

    let wait_a = spawn_shell_tab(env, "alpha", "wait-a")?;
    let wait_b = spawn_shell_tab(env, "beta", "wait-b")?;
    for (id, label) in [(&wait_a.id, "wait-a Idle"), (&wait_b.id, "wait-b Idle")] {
        wait_for_tab_status(client, id, Duration::from_secs(15), label, |t| {
            t.status == TabStatus::Idle
        })
        .await?;
    }

    // Mode B (Global Director): `hrn mux wait wait-a --on exit` wakes immediately upon shell exit.
    let wait_a_pane = wait_a.pane_id.clone();
    let exit_client = env.ipc_client()?;
    let exit_task = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(350)).await;
        let _ = exit_client
            .pane_input(
                &wait_a_pane,
                &PtyInputRequest {
                    data_base64: None,
                    text: Some("exit\r".to_owned()),
                    bracketed_paste: false,
                    submit_enter: false,
                },
            )
            .await;
    });
    let wait_res = client
        .wait_tabs(&WaitTabsRequest {
            tab_ids: vec![wait_a.id.clone()],
            any: false,
            mode: WaitTabsMode::Exit,
            timeout_secs: Some(15),
        })
        .await
        .map_err(|e| format!("wait_tabs(wait-a): {e}"))?;
    let _ = exit_task.await;
    assert!(!wait_res.timed_out, "wait_tabs should match wait-a exit");
    assert_eq!(wait_res.matched_tab_ids, vec![wait_a.id.clone()]);

    verify_subdirector_wait_wakeup_and_spoof_rejection(
        env, client, &sub_env, ws_a, ws_b, &subdir, &wait_b,
    )
    .await
}

async fn verify_subdirector_wait_wakeup_and_spoof_rejection(
    env: &E2eEnv,
    client: &IpcClient,
    sub_env: &BTreeMap<String, String>,
    ws_a: &WorkspaceDto,
    ws_b: &WorkspaceDto,
    subdir: &TabDto,
    wait_b: &TabDto,
) -> Result<(), String> {
    let run_as_sub = |args: &[&str]| -> Result<Output, String> {
        let mut cmd = env.hrn_cmd(args);
        for (k, v) in sub_env {
            if v.is_empty() {
                cmd.env_remove(k);
            } else {
                cmd.env(k, v);
            }
        }
        cmd.output()
            .map_err(|e| format!("run Sub-director `hrn {}`: {e}", args.join(" ")))
    };

    // Sub-director spawns its own session -> auto-subscribes itself for wakeup notifications.
    let sub_new = run_as_sub(&["mux", "new", "shell", "--title", "sub-w", "--json"])?;
    assert!(
        sub_new.status.success(),
        "Sub-director `hrn mux new` failed: {}",
        String::from_utf8_lossy(&sub_new.stderr)
    );
    let sub_w: TabDto =
        serde_json::from_slice(&sub_new.stdout).map_err(|e| format!("parse sub-w: {e}"))?;
    wait_for_tab_status(
        client,
        &sub_w.id,
        Duration::from_secs(15),
        "sub-w Idle",
        |t| t.status == TabStatus::Idle,
    )
    .await?;

    // Sub-director calls `hrn mux wait` via CLI on its own session while background task exits it.
    let sub_w_pane = sub_w.pane_id.clone();
    let exit_client = env.ipc_client()?;
    let exit_task = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(350)).await;
        let _ = exit_client
            .pane_input(
                &sub_w_pane,
                &PtyInputRequest {
                    data_base64: None,
                    text: Some("exit\r".to_owned()),
                    bracketed_paste: false,
                    submit_enter: false,
                },
            )
            .await;
    });
    let sub_w_id = sub_w.id.clone();
    let mut wait_cmd = env.hrn_cmd(&[
        "mux",
        "wait",
        &sub_w_id,
        "--on",
        "exit",
        "--timeout",
        "15",
        "--json",
    ]);
    for (k, v) in sub_env {
        if v.is_empty() {
            wait_cmd.env_remove(k);
        } else {
            wait_cmd.env(k, v);
        }
    }
    let sub_wait_out = tokio::task::spawn_blocking(move || wait_cmd.output())
        .await
        .map_err(|e| format!("join sub-director wait task: {e}"))?
        .map_err(|e| format!("run Sub-director `hrn mux wait`: {e}"))?;
    let _ = exit_task.await;
    assert!(
        sub_wait_out.status.success(),
        "Sub-director `hrn mux wait` failed: {}",
        String::from_utf8_lossy(&sub_wait_out.stderr)
    );
    let sub_wait: WaitTabsResponse = serde_json::from_slice(&sub_wait_out.stdout)
        .map_err(|e| format!("parse sub-w wait JSON: {e}"))?;
    assert!(!sub_wait.timed_out);
    assert_eq!(sub_wait.matched_tab_ids, vec![sub_w.id.clone()]);

    // Sub-director itself receives `[hrn-event #` for `sub-w` once HUMAN_QUIET_GAP + debounce settle.
    let _ = wait_for_chat_predicate(
        client,
        &subdir.id,
        Duration::from_secs(12),
        "subdirector [hrn-event # for sub-w",
        |tab| {
            tab.chat_history
                .iter()
                .any(|m| m.text.contains("[hrn-event #") && m.text.contains("sub-w"))
        },
    )
    .await?;

    verify_subdirector_http_isolation_notify_wait(env, sub_env, ws_a, ws_b, &sub_w, wait_b).await
}

async fn verify_subdirector_http_isolation_notify_wait(
    env: &E2eEnv,
    sub_env: &BTreeMap<String, String>,
    ws_a: &WorkspaceDto,
    ws_b: &WorkspaceDto,
    sub_w: &TabDto,
    wait_b: &TabDto,
) -> Result<(), String> {
    // Workspace isolation at HTTP layer: reject cross-workspace wait & Director notify spoofing.
    let rf = read_run_file(&env.run_file).map_err(|e| format!("read run.json: {e}"))?;
    let addr = rf
        .loopback_addr()
        .map_err(|e| format!("parse loopback addr: {e}"))?;
    let ws_token = sub_env
        .get("HRN_WS_TOKEN")
        .cloned()
        .ok_or_else(|| "missing HRN_WS_TOKEN".to_owned())?;
    let ws_client =
        IpcClient::new(addr, ws_token, None).map_err(|e| format!("create ws IpcClient: {e}"))?;

    assert!(
        ws_client
            .ws_wait_tabs(
                &ws_a.id,
                &WaitTabsRequest {
                    tab_ids: vec![wait_b.id.clone()],
                    any: false,
                    mode: WaitTabsMode::Exit,
                    timeout_secs: Some(5),
                }
            )
            .await
            .is_err(),
        "Sub-director MUST be refused waiting on another workspace's tab"
    );
    assert!(
        ws_client
            .ws_wait_tabs(
                &ws_b.id,
                &WaitTabsRequest {
                    tab_ids: vec![wait_b.id.clone()],
                    any: false,
                    mode: WaitTabsMode::Exit,
                    timeout_secs: Some(5),
                }
            )
            .await
            .is_err(),
        "Sub-director MUST be refused querying another workspace's wait endpoint"
    );
    assert!(
        ws_client
            .ws_create_tab(
                &ws_a.id,
                &CreateTabRequest {
                    driver: AgentDriverKind::Shell,
                    cwd: String::new(),
                    workspace_id: Some(ws_a.id.clone()),
                    title: Some("spoof".to_owned()),
                    model: None,
                    initial_prompt: None,
                    role: TabRole::Session,
                    is_conductor: false,
                    cols: None,
                    rows: None,
                    notify_tab_id: Some("tab_0".to_owned()),
                    resume_session_id: None,
                    fresh: false,
                    transport: None,
                    auto_approve: None,
                }
            )
            .await
            .is_err(),
        "Sub-director MUST be refused spoofing notify_tab_id=tab_0 on ws_create_tab"
    );
    assert!(
        ws_client
            .ws_send_tab_prompt_req(
                &ws_a.id,
                &sub_w.id,
                &SendPromptRequest {
                    prompt: "spoof".to_owned(),
                    notify_tab_id: Some("tab_0".to_owned()),
                    client_msg_id: None,
                    mode: hrn_edge_ipc::PromptMode::Queue,
                    attachments: Vec::new(),
                }
            )
            .await
            .is_err(),
        "Sub-director MUST be refused spoofing notify_tab_id=tab_0 on ws_send_tab_prompt"
    );
    Ok(())
}

async fn wait_for_chat_predicate<F>(
    client: &IpcClient,
    tab_id: &str,
    timeout: Duration,
    label: &str,
    predicate: F,
) -> Result<TabDto, String>
where
    F: Fn(&TabDto) -> bool,
{
    let deadline = Instant::now() + timeout;
    loop {
        let tab = client
            .get_tab(tab_id)
            .await
            .map_err(|e| format!("get_tab `{tab_id}` ({label}): {e}"))?;
        if predicate(&tab) {
            return Ok(tab);
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "timed out waiting for `{label}` on `{tab_id}`; chat_history={:?}",
                tab.chat_history
            ));
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
}

fn post_hook_via_sink(
    env: &E2eEnv,
    hook_env: &BTreeMap<String, String>,
    driver: &str,
    event: &str,
    payload: &serde_json::Value,
) -> Result<(), String> {
    use std::io::Write as _;
    use std::process::Stdio;
    let mut cmd = env.hrn_cmd(&["hook-sink", "--driver", driver, "--event", event]);
    for (k, v) in hook_env {
        if !v.is_empty() {
            cmd.env(k, v);
        }
    }
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("spawn `hrn hook-sink`: {e}"))?;
    if let Some(mut stdin) = child.stdin.take() {
        let raw = serde_json::to_vec(payload).map_err(|e| format!("encode hook payload: {e}"))?;
        stdin
            .write_all(&raw)
            .map_err(|e| format!("write hook payload: {e}"))?;
    }
    let out = child
        .wait_with_output()
        .map_err(|e| format!("wait `hrn hook-sink`: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "`hrn hook-sink` failed ({}): {}",
            out.status,
            String::from_utf8_lossy(&out.stderr)
        ));
    }
    Ok(())
}

#[tokio::test]
async fn mux_session_persistence_and_claude_idle_prompt_e2e() -> Result<(), String> {
    let env = E2eEnv::hermetic("persist-idle")?;
    let cfg_raw = env.run_hrn_ok(&[
        "mux",
        "config",
        "--director-driver",
        "shell",
        "--subdirector-driver",
        "shell",
        "--default-driver",
        "shell",
        "--director-auto-start",
        "true",
        "--subdirector-auto-start",
        "true",
        "--persist-sessions",
        "true",
        "--orchestrator-notify",
        "true",
        "--json",
    ])?;
    let cfg: MuxConfigDto =
        serde_json::from_str(&cfg_raw).map_err(|e| format!("parse config `{cfg_raw}`: {e}"))?;
    assert!(
        cfg.persist_sessions,
        "persist_sessions should default/stay true"
    );

    let dir_a = env.work_dir.join("alpha");
    std::fs::create_dir_all(&dir_a).map_err(|e| format!("mkdir alpha: {e}"))?;
    let ws_a: WorkspaceDto = serde_json::from_str(&env.run_hrn_ok(&[
        "mux",
        "ws",
        "new",
        &dir_a.to_string_lossy(),
        "--name",
        "alpha",
        "--json",
    ])?)
    .map_err(|e| format!("parse ws alpha: {e}"))?;

    let subdir: TabDto = serde_json::from_str(&env.run_hrn_ok(&[
        "mux",
        "subdirector",
        "--workspace",
        "alpha",
        "--driver",
        "shell",
        "--json",
    ])?)
    .map_err(|e| format!("parse subdirector: {e}"))?;
    let client = env.ipc_client()?;
    wait_for_tab_status(
        &client,
        &subdir.id,
        Duration::from_secs(15),
        "subdirector Idle",
        |t| t.status == TabStatus::Idle,
    )
    .await?;
    let sub_env = capture_live_subdirector_env(&client, &subdir.pane_id, &dir_a).await?;

    verify_claude_idle_prompt_keeps_subdirector_wakeable(&env, &client, &sub_env, &subdir.id)
        .await?;
    verify_persisted_sessions_restore_on_restart(&env, &client, &ws_a).await?;

    let off_cfg: MuxConfigDto = serde_json::from_str(&env.run_hrn_ok(&[
        "mux",
        "config",
        "--persist-sessions",
        "false",
        "--json",
    ])?)
    .map_err(|e| format!("parse persist_sessions=false config: {e}"))?;
    assert!(!off_cfg.persist_sessions);

    env.run_hrn_ok(&["mux", "stop"])?;
    diag("mux_session_persistence_and_claude_idle_prompt_e2e PASSED");
    Ok(())
}

async fn verify_claude_idle_prompt_keeps_subdirector_wakeable(
    env: &E2eEnv,
    client: &IpcClient,
    sub_env: &BTreeMap<String, String>,
    subdir_id: &str,
) -> Result<(), String> {
    let transcript_file = env.work_dir.join("subdir-transcript.jsonl");
    std::fs::write(
        &transcript_file,
        "{\"type\":\"assistant\",\"text\":\"ready\"}\n",
    )
    .map_err(|e| format!("write transcript: {e}"))?;
    post_hook_via_sink(
        env,
        sub_env,
        "claude",
        "Notification",
        &serde_json::json!({
            "session_id": "sess-subdir-idle-1",
            "transcript_path": transcript_file.to_string_lossy(),
            "notification_type": "idle_prompt",
            "message": "Claude is waiting for your input"
        }),
    )?;
    let subdir_after_idle = wait_for_tab_status(
        client,
        subdir_id,
        Duration::from_secs(10),
        "subdirector cli_session_id populated",
        |t| t.cli_session_id.as_deref() == Some("sess-subdir-idle-1"),
    )
    .await?;
    assert_eq!(
        subdir_after_idle.status,
        TabStatus::Idle,
        "Claude idle_prompt notification must keep Sub-director Idle"
    );
    assert_ne!(
        subdir_after_idle.last_message.as_deref(),
        Some("Claude is waiting for your input"),
        "Claude idle_prompt must not overwrite last_message"
    );
    verify_idle_prompt_subdirector_still_wakes(env, client, sub_env, subdir_id).await
}

async fn verify_persisted_sessions_restore_on_restart(
    env: &E2eEnv,
    client: &IpcClient,
    ws_a: &WorkspaceDto,
) -> Result<(), String> {
    let keep_tab = spawn_shell_tab(env, "alpha", "keep-me")?;
    let resume_tab: TabDto = serde_json::from_str(&env.run_hrn_ok(&[
        "mux",
        "new",
        "shell",
        "--workspace",
        "alpha",
        "--title",
        "with-resume",
        "--resume",
        "sess-explicit-9",
        "--json",
    ])?)
    .map_err(|e| format!("parse with-resume tab: {e}"))?;
    assert_eq!(
        resume_tab.cli_session_id, None,
        "shell driver must ignore --resume"
    );
    for (id, label) in [
        (&keep_tab.id, "keep-me Idle"),
        (&resume_tab.id, "with-resume Idle"),
    ] {
        wait_for_tab_status(client, id, Duration::from_secs(15), label, |t| {
            t.status == TabStatus::Idle
        })
        .await?;
    }

    env.run_hrn_ok(&["mux", "stop"])?;

    let sessions_file = env
        .run_file
        .parent()
        .ok_or_else(|| "missing run_file parent".to_owned())?
        .join("mux-sessions.json");
    assert!(
        sessions_file.is_file(),
        "expected persisted session store at `{}`",
        sessions_file.display()
    );
    let saved_raw = std::fs::read_to_string(&sessions_file)
        .map_err(|e| format!("read mux-sessions.json: {e}"))?;
    let saved_json: serde_json::Value =
        serde_json::from_str(&saved_raw).map_err(|e| format!("parse mux-sessions.json: {e}"))?;
    let saved_tabs = saved_json
        .get("tabs")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| format!("mux-sessions.json missing tabs array: {saved_raw}"))?;
    assert!(
        saved_tabs
            .iter()
            .any(|t| t.get("title").and_then(serde_json::Value::as_str) == Some("keep-me")),
        "expected keep-me in mux-sessions.json: {saved_raw}"
    );
    assert!(
        saved_tabs.iter().any(|t| {
            t.get("cli_session_id").and_then(serde_json::Value::as_str)
                == Some("sess-subdir-idle-1")
        }),
        "expected subdirector session_id in mux-sessions.json: {saved_raw}"
    );

    // Boot a fresh daemon against the same profile and verify sessions restore automatically.
    env.run_hrn_ok(&["mux", "ws", "ls", "--json"])?;
    let client2 = env.ipc_client()?;
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let tabs = client2
            .list_tabs()
            .await
            .map_err(|e| format!("list_tabs after restart: {e}"))?;
        let has_sd = tabs.iter().any(|t| {
            t.effective_role() == TabRole::Subdirector
                && t.workspace_id.as_deref() == Some(ws_a.id.as_str())
                && t.status == TabStatus::Idle
        });
        let has_keep = tabs
            .iter()
            .any(|t| t.title == "keep-me" && t.status == TabStatus::Idle);
        let has_resume = tabs
            .iter()
            .any(|t| t.title == "with-resume" && t.status == TabStatus::Idle);
        if has_sd && has_keep && has_resume {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "timed out waiting for restored tabs after daemon restart; got: {tabs:?}"
            ));
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
}

async fn verify_idle_prompt_subdirector_still_wakes(
    env: &E2eEnv,
    client: &IpcClient,
    sub_env: &BTreeMap<String, String>,
    subdir_id: &str,
) -> Result<(), String> {
    let mut cmd = env.hrn_cmd(&["mux", "new", "shell", "--title", "idle-w", "--json"]);
    for (k, v) in sub_env {
        if v.is_empty() {
            cmd.env_remove(k);
        } else {
            cmd.env(k, v);
        }
    }
    let out = cmd
        .output()
        .map_err(|e| format!("run Sub-director `hrn mux new`: {e}"))?;
    assert!(
        out.status.success(),
        "Sub-director `hrn mux new` failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let worker: TabDto =
        serde_json::from_slice(&out.stdout).map_err(|e| format!("parse idle-w: {e}"))?;
    wait_for_tab_status(
        client,
        &worker.id,
        Duration::from_secs(15),
        "idle-w Idle",
        |t| t.status == TabStatus::Idle,
    )
    .await?;
    send_shell_exit(client, &worker).await?;
    wait_for_chat_predicate(
        client,
        subdir_id,
        Duration::from_secs(12),
        "Sub-director wakeup after Claude idle_prompt",
        |tab| {
            tab.chat_history
                .iter()
                .any(|m| m.text.contains("[hrn-event #") && m.text.contains("idle-w"))
        },
    )
    .await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires locally installed claude.exe CLI"]
async fn live_claude_untrusted_folder_auto_trust_and_hooks() -> Result<(), String> {
    let env = E2eEnv::live_profile("claude")?;
    let cwd_str = env.work_dir.to_string_lossy().into_owned();

    let raw = env.run_hrn_ok(&[
        "mux", "new", "--driver", "claude", "--cwd", &cwd_str, "--json",
    ])?;
    let tab: TabDto =
        serde_json::from_str(&raw).map_err(|e| format!("parse claude tab JSON `{raw}`: {e}"))?;
    assert_eq!(tab.driver, AgentDriverKind::Claude);

    let client = env.ipc_client()?;
    let deadline = Instant::now() + Duration::from_secs(40);
    let mut last_screen = String::new();
    let last_status;
    loop {
        let cur = client
            .get_tab(&tab.id)
            .await
            .map_err(|e| format!("get_tab claude: {e}"))?;
        if let Ok(snap) = client.pane_snapshot(&cur.pane_id).await {
            last_screen = snap.screen_text;
        }
        if matches!(cur.status, TabStatus::Exited | TabStatus::Error) {
            return Err(format!(
                "claude exited early (status={:?}, exit_code={:?}) — trust prompt failed?\n--- screen ---\n{last_screen}\n--- end ---",
                cur.status, cur.exit_code
            ));
        }
        let lower = last_screen.to_ascii_lowercase();
        let still_in_trust = lower.contains("no, exit") || lower.contains("trust this folder");
        if cur.status == TabStatus::Idle && !still_in_trust && !last_screen.trim().is_empty() {
            last_status = cur.status;
            break;
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "timed out waiting for claude to pass trust dialog and become Idle (status={:?}).\n--- screen ---\n{last_screen}\n--- end ---",
                cur.status
            ));
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    diag(&format!(
        "live_claude screen (status={last_status:?}):\n{last_screen}"
    ));

    env.run_hrn_ok(&["mux", "stop"])?;
    assert!(
        !env.run_file.exists(),
        "`run.json` must be removed after `hrn mux stop`"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires locally installed codex CLI"]
async fn live_codex_windows_auto_discovery_launch_and_restore() -> Result<(), String> {
    let env = E2eEnv::live_profile("codex")?;
    let cwd_str = env.work_dir.to_string_lossy().into_owned();

    // Explicitly no `HRN_CODEX_BIN` - proves Windows native `vendor/<triple>/bin/codex.exe` discovery
    // in PTY mode (where `.codex/hooks.json` is materialized).
    let raw = env.run_hrn_ok(&[
        "mux",
        "new",
        "--driver",
        "codex",
        "--transport",
        "pty",
        "--cwd",
        &cwd_str,
        "--json",
    ])?;
    let tab: TabDto =
        serde_json::from_str(&raw).map_err(|e| format!("parse codex tab JSON `{raw}`: {e}"))?;
    assert_eq!(tab.driver, AgentDriverKind::Codex);

    let codex_dir = env.work_dir.join(".codex");
    let hooks_path = codex_dir.join("hooks.json");
    assert!(
        hooks_path.exists(),
        "expected `{}` to be created for codex tab",
        hooks_path.display()
    );
    let hooks_raw =
        std::fs::read_to_string(&hooks_path).map_err(|e| format!("read codex hooks.json: {e}"))?;
    assert!(
        hooks_raw.contains("hook-sink"),
        "codex hooks.json should wire `hook-sink`, got: {hooks_raw}"
    );

    let client = env.ipc_client()?;
    let deadline = Instant::now() + Duration::from_secs(40);
    let mut last_screen = String::new();
    let last_status;
    loop {
        let cur = client
            .get_tab(&tab.id)
            .await
            .map_err(|e| format!("get_tab codex: {e}"))?;
        if let Ok(snap) = client.pane_snapshot(&cur.pane_id).await {
            last_screen = snap.screen_text;
        }
        if matches!(cur.status, TabStatus::Exited | TabStatus::Error) {
            return Err(format!(
                "codex exited early (status={:?}, exit_code={:?}).\n--- screen ---\n{last_screen}\n--- end ---",
                cur.status, cur.exit_code
            ));
        }
        let lower = last_screen.to_ascii_lowercase();
        let has_codex_ui =
            lower.contains("codex") || lower.contains("/model") || last_screen.contains('›');
        if cur.status == TabStatus::Idle && has_codex_ui {
            last_status = cur.status;
            break;
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "timed out waiting for codex interactive TUI + Idle (status={:?}).\n--- screen ---\n{last_screen}\n--- end ---",
                cur.status
            ));
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    diag(&format!(
        "live_codex screen (status={last_status:?}):\n{last_screen}"
    ));

    env.run_hrn_ok(&["mux", "stop"])?;
    assert!(
        !hooks_path.exists(),
        "codex `.codex/hooks.json` must be restored/removed before `hrn mux stop` returns"
    );
    assert!(
        !codex_dir.exists(),
        "empty `.codex/` dir created by hrn-mux must be cleaned up on `hrn mux stop`"
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires locally installed agy.exe CLI"]
async fn live_agy_named_hooks_launch_and_restore() -> Result<(), String> {
    let env = E2eEnv::live_profile("agy")?;
    let cwd_str = env.work_dir.to_string_lossy().into_owned();

    let raw = env.run_hrn_ok(&["mux", "new", "--driver", "agy", "--cwd", &cwd_str, "--json"])?;
    let tab: TabDto =
        serde_json::from_str(&raw).map_err(|e| format!("parse agy tab JSON `{raw}`: {e}"))?;
    assert_eq!(tab.driver, AgentDriverKind::Agy);

    let agents_dir = env.work_dir.join(".agents");
    let hooks_path = agents_dir.join("hooks.json");
    assert!(
        hooks_path.exists(),
        "expected `{}` to be created for agy tab",
        hooks_path.display()
    );
    let hooks_raw =
        std::fs::read_to_string(&hooks_path).map_err(|e| format!("read agy hooks.json: {e}"))?;
    let hooks_val: serde_json::Value =
        serde_json::from_str(&hooks_raw).map_err(|e| format!("parse agy hooks.json: {e}"))?;
    let named = hooks_val
        .get("hrn-mux")
        .and_then(serde_json::Value::as_object)
        .ok_or_else(|| format!("agy hooks.json must use top-level `hrn-mux` key: {hooks_raw}"))?;
    for ev in ["SessionStart", "PreInvocation", "PostInvocation", "Stop"] {
        assert!(
            named
                .get(ev)
                .and_then(serde_json::Value::as_array)
                .is_some(),
            "agy hooks.json missing flat array for `{ev}`: {hooks_raw}"
        );
    }

    let client = env.ipc_client()?;
    let deadline = Instant::now() + Duration::from_secs(40);
    let mut last_screen = String::new();
    let last_status;
    loop {
        let cur = client
            .get_tab(&tab.id)
            .await
            .map_err(|e| format!("get_tab agy: {e}"))?;
        if let Ok(snap) = client.pane_snapshot(&cur.pane_id).await {
            last_screen = snap.screen_text;
        }
        if matches!(cur.status, TabStatus::Exited | TabStatus::Error) {
            return Err(format!(
                "agy exited early (status={:?}, exit_code={:?}).\n--- screen ---\n{last_screen}\n--- end ---",
                cur.status, cur.exit_code
            ));
        }
        let lower = last_screen.to_ascii_lowercase();
        let has_agy_ui = lower.contains("antigravity")
            || lower.contains("auto mode")
            || lower.contains("planning")
            || last_screen.contains('>')
            || last_screen.contains('❯');
        if cur.status == TabStatus::Idle && has_agy_ui {
            last_status = cur.status;
            break;
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "timed out waiting for agy interactive TUI + Idle (status={:?}).\n--- screen ---\n{last_screen}\n--- end ---",
                cur.status
            ));
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    diag(&format!(
        "live_agy screen (status={last_status:?}):\n{last_screen}"
    ));

    env.run_hrn_ok(&["mux", "stop"])?;
    assert!(
        !hooks_path.exists(),
        "agy `.agents/hooks.json` must be restored/removed before `hrn mux stop` returns"
    );
    assert!(
        !agents_dir.exists(),
        "empty `.agents/` dir created by hrn-mux must be cleaned up on `hrn mux stop`"
    );
    Ok(())
}

#[tokio::test]
async fn restart_single_bulk_and_exited_orchestrator_recovery() -> Result<(), String> {
    let env = E2eEnv::hermetic("restart-lifecycle")?;
    let cwd_str = env.work_dir.to_string_lossy().into_owned();

    // 1. Create workspace, Director, Sub-director, and an L1 Shell session.
    let ws_raw = env.run_hrn_ok(&["mux", "ws", "new", &cwd_str, "--name", "demo", "--json"])?;
    let ws: WorkspaceDto =
        serde_json::from_str(&ws_raw).map_err(|e| format!("parse ws JSON: {e}"))?;

    let dir_raw = env.run_hrn_ok(&[
        "mux", "director", "--driver", "shell", "--cwd", &cwd_str, "--json",
    ])?;
    let dir: TabDto = serde_json::from_str(&dir_raw).map_err(|e| format!("parse dir: {e}"))?;
    assert_eq!(dir.id, "tab_0");
    assert_eq!(dir.pane_id, "pane_tab_0");

    let sd_raw = env.run_hrn_ok(&[
        "mux",
        "subdirector",
        "--workspace",
        &ws.id,
        "--driver",
        "shell",
        "--json",
    ])?;
    let sd: TabDto = serde_json::from_str(&sd_raw).map_err(|e| format!("parse sd: {e}"))?;
    assert_eq!(sd.effective_role(), TabRole::Subdirector);
    let sd_id = sd.id.clone();
    let sd_pane_initial = sd.pane_id.clone();

    let sess_raw = env.run_hrn_ok(&[
        "mux",
        "new",
        "--driver",
        "shell",
        "--workspace",
        &ws.id,
        "--title",
        "worker",
        "--json",
    ])?;
    let sess: TabDto = serde_json::from_str(&sess_raw).map_err(|e| format!("parse sess: {e}"))?;
    let sess_pane_initial = sess.pane_id.clone();

    // 2. Single-tab `hrn mux restart <tab>` keeps id/index/title and allocates a fresh pane_id.
    let restarted_sess_raw = env.run_hrn_ok(&["mux", "restart", &sess.id, "--json"])?;
    let restarted_sess: TabDto = serde_json::from_str(&restarted_sess_raw)
        .map_err(|e| format!("parse restarted sess JSON: {e}"))?;
    assert_eq!(restarted_sess.id, sess.id);
    assert_eq!(restarted_sess.index, sess.index);
    assert_eq!(restarted_sess.title, "worker");
    assert_ne!(restarted_sess.pane_id, sess_pane_initial);

    // 3. `hrn mux director --restart --json` restarts live Director in place with a fresh pane_id.
    let restarted_dir_raw = env.run_hrn_ok(&["mux", "director", "--restart", "--json"])?;
    let restarted_dir: TabDto = serde_json::from_str(&restarted_dir_raw)
        .map_err(|e| format!("parse restarted dir JSON: {e}"))?;
    assert_eq!(restarted_dir.id, "tab_0");
    assert_ne!(restarted_dir.pane_id, dir.pane_id);

    // 4. Exit the Sub-director process, then verify `hrn mux subdirector` recovers it IN PLACE.
    let client = env.ipc_client()?;
    wait_for_shell_tab_exit(&client, &sd_id).await?;

    let recovered_sd_raw = env.run_hrn_ok(&[
        "mux",
        "subdirector",
        "--workspace",
        &ws.id,
        "--driver",
        "shell",
        "--json",
    ])?;
    let recovered_sd: TabDto = serde_json::from_str(&recovered_sd_raw)
        .map_err(|e| format!("parse recovered sd JSON: {e}"))?;
    assert_eq!(
        recovered_sd.id, sd_id,
        "dead Sub-director must recover in place preserving its tab_id"
    );
    assert_ne!(recovered_sd.pane_id, sd_pane_initial);
    assert!(!matches!(
        recovered_sd.status,
        TabStatus::Exited | TabStatus::Error
    ));

    // 5. Bulk restart by driver restarts all 3 shell tabs concurrently and updates every pane_id.
    let bulk_raw = env.run_hrn_ok(&["mux", "restart", "--driver", "shell", "--json"])?;
    let bulk: RestartTabsResponse =
        serde_json::from_str(&bulk_raw).map_err(|e| format!("parse bulk restart JSON: {e}"))?;
    assert!(bulk.failed.is_empty(), "bulk failures: {:?}", bulk.failed);
    assert_eq!(bulk.restarted.len(), 3);
    assert!(
        bulk.restarted
            .iter()
            .any(|t| t.id == "tab_0" && t.pane_id != restarted_dir.pane_id)
    );
    assert!(
        bulk.restarted
            .iter()
            .any(|t| t.id == sd_id && t.pane_id != recovered_sd.pane_id)
    );
    assert!(
        bulk.restarted
            .iter()
            .any(|t| t.id == sess.id && t.pane_id != restarted_sess.pane_id)
    );

    env.run_hrn_ok(&["mux", "stop"])?;
    Ok(())
}

async fn wait_for_shell_tab_exit(client: &IpcClient, tab_id: &str) -> Result<(), String> {
    client
        .send_tab_prompt(tab_id, "exit".to_owned())
        .await
        .map_err(|e| format!("send exit to {tab_id}: {e}"))?;
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let cur = client
            .get_tab(tab_id)
            .await
            .map_err(|e| format!("get_tab {tab_id}: {e}"))?;
        if matches!(cur.status, TabStatus::Exited | TabStatus::Error) {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!("timed out waiting for {tab_id} exit: {cur:?}"));
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
}
