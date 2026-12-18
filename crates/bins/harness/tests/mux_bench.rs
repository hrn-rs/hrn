//! End-to-end release-mode performance benchmarks for `hrn-mux`:
//! - Daemon loopback HTTP RPC latency (`health`, `list_workspaces`, `list_tabs`, `pane_resize`,
//!   `pane_snapshot`)
//! - Loopback WebSocket PTY keystroke echo roundtrip latency & bulk throughput
//! - Tab-switch attach latency (`pane_resize` + WS upgrade + initial state)
//! - Cold bare `hrn` startup breakdown in real `ConPTY` (`T_daemon_ready`, `T_first_frame`,
//!   `T_hrn_prompt_idle`)
//! - Interactive keystroke-to-screen echo latency inside attached `hrn-mux` shell tab in `ConPTY`
//!
//! Run with:
//! `cargo test -p hrn --release --test mux_bench -- --ignored --nocapture --test-threads=1`

use hrn_edge_http::WsEvent;
use hrn_edge_ipc::{
    AgentDriverKind, CreateTabRequest, CreateWorkspaceRequest, IpcClient, TabRole, TabStatus,
};
use hrn_edge_proc::{PtyPane, PtyPaneConfig};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

static BENCH_SEQ: AtomicU64 = AtomicU64::new(1);

fn hrn_bin() -> PathBuf {
    std::env::var_os("HRN_BENCH_BIN")
        .filter(|v| !v.is_empty())
        .map_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_hrn")), PathBuf::from)
}

#[expect(
    clippy::print_stderr,
    reason = "benchmark harness prints tabular metrics under --nocapture"
)]
fn report_latency_us(name: &str, samples_ns: &mut [u128]) {
    samples_ns.sort_unstable();
    let n = samples_ns.len().max(1);
    let sum: u128 = samples_ns.iter().copied().sum();
    #[expect(clippy::cast_precision_loss, reason = "benchmark summary statistics")]
    let mean_us = (sum as f64) / (n as f64) / 1000.0;
    #[expect(clippy::cast_precision_loss, reason = "benchmark summary statistics")]
    let p50_us = (samples_ns.get(n / 2).copied().unwrap_or(0) as f64) / 1000.0;
    #[expect(clippy::cast_precision_loss, reason = "benchmark summary statistics")]
    let p95_us = (samples_ns.get((n * 95) / 100).copied().unwrap_or(0) as f64) / 1000.0;
    #[expect(clippy::cast_precision_loss, reason = "benchmark summary statistics")]
    let max_us = (samples_ns.last().copied().unwrap_or(0) as f64) / 1000.0;
    eprintln!(
        "[bench] {name:<44} mean={mean_us:8.1}us  p50={p50_us:8.1}us  p95={p95_us:8.1}us  max={max_us:8.1}us"
    );
}

#[expect(
    clippy::print_stderr,
    reason = "benchmark harness prints tabular metrics under --nocapture"
)]
fn report_latency_ms(name: &str, samples_ns: &mut [u128]) {
    samples_ns.sort_unstable();
    let n = samples_ns.len().max(1);
    let sum: u128 = samples_ns.iter().copied().sum();
    #[expect(clippy::cast_precision_loss, reason = "benchmark summary statistics")]
    let mean_ms = (sum as f64) / (n as f64) / 1_000_000.0;
    #[expect(clippy::cast_precision_loss, reason = "benchmark summary statistics")]
    let p50_ms = (samples_ns.get(n / 2).copied().unwrap_or(0) as f64) / 1_000_000.0;
    #[expect(clippy::cast_precision_loss, reason = "benchmark summary statistics")]
    let p95_ms = (samples_ns.get((n * 95) / 100).copied().unwrap_or(0) as f64) / 1_000_000.0;
    #[expect(clippy::cast_precision_loss, reason = "benchmark summary statistics")]
    let max_ms = (samples_ns.last().copied().unwrap_or(0) as f64) / 1_000_000.0;
    eprintln!(
        "[bench] {name:<44} mean={mean_ms:7.2}ms  p50={p50_ms:7.2}ms  p95={p95_ms:7.2}ms  max={max_ms:7.2}ms"
    );
}

#[expect(
    clippy::print_stderr,
    reason = "benchmark harness prints tabular metrics under --nocapture"
)]
fn report_info(msg: &str) {
    eprintln!("[bench] {msg}");
}

struct BenchEnv {
    root: PathBuf,
    work_dir: PathBuf,
    run_file: PathBuf,
    env_vars: BTreeMap<String, String>,
}

impl BenchEnv {
    fn hermetic(tag: &str) -> Result<Self, String> {
        let seq = BENCH_SEQ.fetch_add(1, Ordering::Relaxed);
        let id = format!("bench-{tag}-{}-{seq}", std::process::id());
        let root = std::env::temp_dir().join(format!("hrn-mux-{id}"));
        let localappdata = root.join("localappdata");
        let work_dir = root.join("work");
        std::fs::create_dir_all(&localappdata).map_err(|e| format!("mkdir localappdata: {e}"))?;
        std::fs::create_dir_all(&work_dir).map_err(|e| format!("mkdir work: {e}"))?;

        let token_path = root.join("dummy.token");
        std::fs::write(&token_path, "bench-dummy-token\n").map_err(|e| format!("token: {e}"))?;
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
        std::fs::write(&config_path, config_toml).map_err(|e| format!("config: {e}"))?;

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
        env_vars.insert("HRN_MUX_SKIP_WIZARD".to_owned(), "1".to_owned());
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
        ] {
            env_vars.insert(clear.to_owned(), String::new());
        }

        Ok(Self {
            root,
            work_dir,
            run_file,
            env_vars,
        })
    }

    fn hrn_cmd(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new(hrn_bin());
        cmd.args(args).current_dir(&self.work_dir);
        for (k, v) in &self.env_vars {
            if v.is_empty() {
                cmd.env_remove(k);
            } else {
                cmd.env(k, v);
            }
        }
        cmd
    }

    fn spawn_bare_tui(&self, cols: u16, rows: u16) -> Result<PtyPane, String> {
        let mut cfg = PtyPaneConfig::new(hrn_bin().to_string_lossy().into_owned(), &self.work_dir);
        cfg.cols = cols;
        cfg.rows = rows;
        cfg.reply_queries = true;
        cfg.env.clone_from(&self.env_vars);
        PtyPane::spawn(cfg).map_err(|e| format!("spawn bare hrn: {e}"))
    }

    fn ipc_client(&self) -> Result<IpcClient, String> {
        IpcClient::from_run_file(&self.run_file).map_err(|e| format!("from_run_file: {e}"))
    }
}

impl Drop for BenchEnv {
    fn drop(&mut self) {
        let _ = self.hrn_cmd(&["mux", "stop"]).output();
        for _ in 0..5 {
            if !self.root.exists() || std::fs::remove_dir_all(&self.root).is_ok() {
                break;
            }
            std::thread::sleep(Duration::from_millis(120));
        }
    }
}

async fn start_daemon_and_connect(env: &BenchEnv) -> Result<IpcClient, String> {
    let out = env
        .hrn_cmd(&["mux", "ls"])
        .output()
        .map_err(|e| format!("run hrn mux ls: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "hrn mux ls failed: {}",
            String::from_utf8_lossy(&out.stderr)
        ));
    }
    let client = env.ipc_client()?;
    client.health().await.map_err(|e| format!("health: {e}"))?;
    Ok(client)
}

#[tokio::test]
#[ignore = "performance benchmark; run explicitly in --release with --ignored --nocapture"]
async fn bench_ipc_rpc_and_ws_attach_latency() -> Result<(), String> {
    let env = BenchEnv::hermetic("ipc")?;
    let client = start_daemon_and_connect(&env).await?;

    // Seed 5 workspaces (with nested git dirs) + 2 shell tabs so list/attach metrics are realistic.
    for i in 1..=5 {
        let dir = env.root.join(format!("ws_{i}"));
        std::fs::create_dir_all(dir.join(".git")).map_err(|e| format!("mkdir .git: {e}"))?;
        std::fs::write(dir.join(".git").join("HEAD"), "ref: refs/heads/main\n")
            .map_err(|e| format!("write HEAD: {e}"))?;
        client
            .create_workspace(&CreateWorkspaceRequest {
                cwd: dir.to_string_lossy().into_owned(),
                name: Some(format!("proj-{i}")),
            })
            .await
            .map_err(|e| format!("create_workspace: {e}"))?;
    }

    let tab1 = client
        .create_tab(&CreateTabRequest {
            driver: AgentDriverKind::Shell,
            cwd: env.work_dir.to_string_lossy().into_owned(),
            workspace_id: None,
            title: Some("sh1".to_owned()),
            model: None,
            initial_prompt: None,
            role: TabRole::Session,
            is_conductor: false,
            cols: Some(120),
            rows: Some(36),
            notify_tab_id: None,
            resume_session_id: None,
            fresh: false,
            transport: None,
            auto_approve: None,
        })
        .await
        .map_err(|e| format!("create_tab 1: {e}"))?;
    let tab2 = client
        .create_tab(&CreateTabRequest {
            driver: AgentDriverKind::Shell,
            cwd: env.work_dir.to_string_lossy().into_owned(),
            workspace_id: tab1.workspace_id.clone(),
            title: Some("sh2".to_owned()),
            model: None,
            initial_prompt: None,
            role: TabRole::Session,
            is_conductor: false,
            cols: Some(120),
            rows: Some(36),
            notify_tab_id: None,
            resume_session_id: None,
            fresh: false,
            transport: None,
            auto_approve: None,
        })
        .await
        .map_err(|e| format!("create_tab 2: {e}"))?;
    tokio::time::sleep(Duration::from_millis(400)).await;

    measure_ipc_rpcs(&client, &tab1.pane_id).await?;
    measure_tab_switch_attach(&client, &tab1.pane_id, &tab2.pane_id).await?;
    measure_ws_keystroke_echo(&client, &tab1.pane_id).await?;
    Ok(())
}

async fn measure_ipc_rpcs(client: &IpcClient, pane_id: &str) -> Result<(), String> {
    let iters = 150usize;
    let mut s_health = Vec::with_capacity(iters);
    let mut s_ws = Vec::with_capacity(iters);
    let mut s_tabs = Vec::with_capacity(iters);
    let mut s_resize = Vec::with_capacity(iters);
    let mut s_snap = Vec::with_capacity(iters);

    for _ in 0..iters {
        let t = Instant::now();
        client.health().await.map_err(|e| format!("health: {e}"))?;
        s_health.push(t.elapsed().as_nanos());

        let t = Instant::now();
        client
            .list_workspaces()
            .await
            .map_err(|e| format!("list_workspaces: {e}"))?;
        s_ws.push(t.elapsed().as_nanos());

        let t = Instant::now();
        client
            .list_tabs()
            .await
            .map_err(|e| format!("list_tabs: {e}"))?;
        s_tabs.push(t.elapsed().as_nanos());

        let t = Instant::now();
        client
            .pane_resize(pane_id, 120, 36)
            .await
            .map_err(|e| format!("pane_resize: {e}"))?;
        s_resize.push(t.elapsed().as_nanos());

        let t = Instant::now();
        client
            .pane_snapshot(pane_id)
            .await
            .map_err(|e| format!("pane_snapshot: {e}"))?;
        s_snap.push(t.elapsed().as_nanos());
    }

    report_latency_us("IPC GET /v1/health", &mut s_health);
    report_latency_us("IPC GET /v1/mux/workspaces (5 git dirs)", &mut s_ws);
    report_latency_us("IPC GET /v1/mux/tabs (2 tabs)", &mut s_tabs);
    report_latency_us("IPC POST /panes/{id}/resize (same size)", &mut s_resize);
    report_latency_us("IPC GET /panes/{id}/snapshot", &mut s_snap);
    Ok(())
}

async fn measure_tab_switch_attach(
    client: &IpcClient,
    pane1: &str,
    pane2: &str,
) -> Result<(), String> {
    let iters = 60usize;
    let mut samples = Vec::with_capacity(iters);
    for i in 0..iters {
        let pane = if i % 2 == 0 { pane1 } else { pane2 };
        let t0 = Instant::now();
        client
            .pane_resize(pane, 120, 36)
            .await
            .map_err(|e| format!("attach resize: {e}"))?;
        let mut ws = client
            .connect_pane_ws(pane)
            .await
            .map_err(|e| format!("connect_pane_ws: {e}"))?;
        let _ = tokio::time::timeout(Duration::from_secs(3), ws.next_event())
            .await
            .map_err(|_| "initial ws frame timed out".to_owned())?
            .map_err(|e| format!("ws next_event: {e}"))?;
        samples.push(t0.elapsed().as_nanos());
        let _ = ws.send_close().await;
    }
    report_latency_us("Tab switch (resize + WS upgrade + 1st frame)", &mut samples);

    let mut samples_1rtt = Vec::with_capacity(iters);
    for i in 0..iters {
        let pane = if i % 2 == 0 { pane1 } else { pane2 };
        let t0 = Instant::now();
        let mut ws = client
            .connect_pane_ws_sized(pane, Some((120, 36)))
            .await
            .map_err(|e| format!("connect_pane_ws_sized: {e}"))?;
        let _ = tokio::time::timeout(Duration::from_secs(3), ws.next_event())
            .await
            .map_err(|_| "initial 1-RTT ws frame timed out".to_owned())?
            .map_err(|e| format!("ws next_event: {e}"))?;
        samples_1rtt.push(t0.elapsed().as_nanos());
        let _ = ws.send_close().await;
    }
    report_latency_us(
        "Tab switch 1-RTT (sized WS upgrade + 1st frame)",
        &mut samples_1rtt,
    );
    Ok(())
}

async fn measure_ws_keystroke_echo(client: &IpcClient, pane_id: &str) -> Result<(), String> {
    let mut ws = client
        .connect_pane_ws(pane_id)
        .await
        .map_err(|e| format!("connect echo ws: {e}"))?;
    // Drain initial formatted screen state.
    let _ = tokio::time::timeout(Duration::from_secs(3), ws.next_event())
        .await
        .map_err(|_| "initial state timeout".to_owned())?;
    tokio::time::sleep(Duration::from_millis(150)).await;
    while tokio::time::timeout(Duration::from_millis(20), ws.next_event())
        .await
        .is_ok()
    {}

    let mut samples = Vec::with_capacity(30);
    let chars = b"abcdefghijklmnopqrstuvwxyz0123";
    for &ch in chars {
        let t0 = Instant::now();
        ws.send_input(&[ch])
            .await
            .map_err(|e| format!("ws send_input: {e}"))?;
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return Err(format!("timed out waiting for WS echo of `{}`", ch as char));
            }
            match tokio::time::timeout(rem, ws.next_event()).await {
                Ok(Ok(WsEvent::Binary(bytes))) if bytes.contains(&ch) => {
                    samples.push(t0.elapsed().as_nanos());
                    break;
                }
                Ok(Ok(WsEvent::Binary(_) | WsEvent::Text(_) | WsEvent::Ping(_))) => {}
                Ok(Ok(WsEvent::Closed)) => return Err("ws closed during echo bench".to_owned()),
                Ok(Err(e)) => return Err(format!("ws echo err: {e}")),
                Err(_) => return Err("ws echo timeout".to_owned()),
            }
        }
    }
    let _ = ws.send_close().await;
    report_latency_ms("WS binary keystroke echo (daemon+ConPTY)", &mut samples);
    Ok(())
}

#[tokio::test]
#[ignore = "performance benchmark; run explicitly in --release with --ignored --nocapture"]
async fn bench_loopback_ws_codec_throughput() -> Result<(), String> {
    use hrn_edge_http::{WsCodec, WsConfig};
    use tokio::net::{TcpListener, TcpStream};

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|e| format!("bind ws bench listener: {e}"))?;
    let addr = listener
        .local_addr()
        .map_err(|e| format!("local_addr: {e}"))?;

    let chunk = vec![b'A'; 4096];
    let total_bytes = 16 * 1024 * 1024usize;
    let frames = total_bytes / chunk.len();

    let server = tokio::spawn(async move {
        let (stream, _) = listener
            .accept()
            .await
            .map_err(|e| format!("accept: {e}"))?;
        let mut ws = WsCodec::server(stream, 32 * 1024 * 1024);
        let mut received = 0usize;
        while let Ok(ev) = ws.next_event().await {
            match ev {
                WsEvent::Binary(b) => {
                    received += b.len();
                    if received >= total_bytes {
                        break;
                    }
                }
                WsEvent::Closed => break,
                _ => {}
            }
        }
        Ok::<usize, String>(received)
    });

    let client_stream = TcpStream::connect(addr)
        .await
        .map_err(|e| format!("connect: {e}"))?;
    let mut client_ws = WsCodec::from_io(client_stream, Vec::new(), WsConfig::client());
    let t0 = Instant::now();
    for _ in 0..frames {
        client_ws
            .send_binary(&chunk)
            .await
            .map_err(|e| format!("send_binary: {e}"))?;
    }
    let received = server.await.map_err(|e| format!("join server: {e}"))??;
    let elapsed = t0.elapsed();
    let secs = elapsed.as_secs_f64().max(1e-9);
    #[expect(clippy::cast_precision_loss, reason = "benchmark summary statistics")]
    let mib = (received as f64) / (1024.0 * 1024.0);
    let mib_s = mib / secs;
    let ms = elapsed.as_secs_f64() * 1000.0;
    report_info(&format!(
        "{:<44} {mib:5.2} MiB in {ms:7.2} ms  ({mib_s:7.1} MiB/s)",
        "WS codec masked 4 KiB frames (16 MiB)",
    ));
    Ok(())
}

#[tokio::test]
#[ignore = "performance benchmark; run explicitly in --release with --ignored --nocapture"]
async fn bench_live_conpty_cold_startup_and_typing() -> Result<(), String> {
    let runs = 3usize;
    let mut t_daemon = Vec::with_capacity(runs);
    let mut t_frame = Vec::with_capacity(runs);
    let mut t_prompt = Vec::with_capacity(runs);

    for r in 0..runs {
        let env = BenchEnv::hermetic(&format!("cold{r}"))?;
        let t0 = Instant::now();
        let pane = env.spawn_bare_tui(120, 36)?;

        let daemon_dur = wait_until(Duration::from_secs(20), || {
            env.run_file.is_file().then(|| t0.elapsed())
        })
        .await
        .ok_or_else(|| "timed out waiting for run.json".to_owned())?;
        t_daemon.push(daemon_dur.as_nanos());

        let frame_dur = wait_until(Duration::from_secs(20), || {
            let s = pane.screen_text();
            (s.contains("WORKSPACES") && s.contains("MONITOR")).then(|| t0.elapsed())
        })
        .await
        .ok_or_else(|| "timed out waiting for first TUI Monitor frame".to_owned())?;
        t_frame.push(frame_dur.as_nanos());

        // Launch an `hrn` session from the Monitor Dashboard via `a`.
        pane.write_input(b"a")
            .map_err(|e| format!("send `a` to launch hrn session: {e}"))?;

        let prompt_dur = wait_until(Duration::from_secs(25), || {
            let s = pane.screen_text();
            (s.contains("[IDLE]") && (s.contains('\u{276f}') || s.contains("new session")))
                .then(|| t0.elapsed())
        })
        .await
        .ok_or_else(|| "timed out waiting for hrn prompt [IDLE]".to_owned())?;
        t_prompt.push(prompt_dur.as_nanos());

        if r == runs - 1 {
            // Measure interactive typing latency inside the live ConPTY `hrn-mux` TUI!
            measure_live_tui_typing(&env, &pane).await?;
        }

        // Detach cleanly via Ctrl+b q so Drop's `mux stop` is fast.
        let _ = pane.write_input(b"\x02q");
        let _ = tokio::time::timeout(Duration::from_secs(5), pane.wait()).await;
    }

    report_latency_ms("Cold bare `hrn` -> run.json (daemon boot)", &mut t_daemon);
    report_latency_ms("Cold bare `hrn` -> 1st TUI frame (MONITOR)", &mut t_frame);
    report_latency_ms("Cold bare `hrn` -> hrn prompt + [IDLE]", &mut t_prompt);
    Ok(())
}

async fn measure_live_tui_typing(env: &BenchEnv, pane: &PtyPane) -> Result<(), String> {
    // Open a shell tab via Ctrl+b t so we get deterministic echo of typed characters.
    pane.write_input(b"\x02t")
        .map_err(|e| format!("send Ctrl+b t: {e}"))?;
    let client = env.ipc_client()?;
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let tabs = client
            .list_tabs()
            .await
            .map_err(|e| format!("list_tabs: {e}"))?;
        if tabs
            .iter()
            .any(|t| t.driver == AgentDriverKind::Shell && t.status == TabStatus::Idle)
        {
            break;
        }
        if Instant::now() >= deadline {
            return Err("timed out waiting for shell tab [IDLE]".to_owned());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Wait until the TUI shows the active shell tab in PTY mode and settles.
    wait_until(Duration::from_secs(5), || {
        let s = pane.screen_text();
        ((s.contains("[SH]") || s.contains("shell")) && s.contains("PTY")).then_some(())
    })
    .await
    .ok_or_else(|| {
        format!(
            "timed out waiting for shell tab in TUI; screen:\n{}",
            pane.screen_text()
        )
    })?;
    tokio::time::sleep(Duration::from_millis(250)).await;

    // Type 25 distinct marker characters spaced slightly apart (37ms) so they hit random phases
    // of the TUI event loop (specifically exposing `event::poll(16ms)` sleep penalties!).
    let mut rx = pane.subscribe();
    while rx.try_recv().is_ok() {}
    let mut samples = Vec::with_capacity(25);
    let markers = b"ABCDEFGHJKLMNPQRSTUVWXYZ9";
    for (idx, &ch) in markers.iter().enumerate() {
        // Space keystrokes by 23ms + (idx % 7) ms to hit varied poll phases.
        tokio::time::sleep(Duration::from_millis(23 + (idx as u64 % 7))).await;
        while rx.try_recv().is_ok() {}
        let target = ch as char;
        let before = pane.screen_text().matches(target).count();
        let t0 = Instant::now();
        pane.write_input(&[ch])
            .map_err(|e| format!("write key `{target}`: {e}"))?;
        let key_deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let rem = key_deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return Err(format!("timed out waiting for TUI echo of `{target}`"));
            }
            // Wait for ConPTY output bytes from the outer `hrn-mux` TUI and check visible screen.
            match tokio::time::timeout(rem, rx.recv()).await {
                Ok(Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_))) => {
                    if pane.screen_text().matches(target).count() > before {
                        samples.push(t0.elapsed().as_nanos());
                        break;
                    }
                }
                Ok(Err(tokio::sync::broadcast::error::RecvError::Closed)) => {
                    return Err("outer pane closed during typing bench".to_owned());
                }
                Err(_) => {
                    return Err(format!("timeout waiting for TUI echo `{target}`"));
                }
            }
        }
    }
    report_info(&format!(
        "Live ConPTY `hrn-mux` typing measured across {} keystrokes",
        samples.len()
    ));
    report_latency_ms("Live TUI keystroke-to-screen echo latency", &mut samples);
    Ok(())
}

async fn wait_until<T>(timeout: Duration, mut pred: impl FnMut() -> Option<T>) -> Option<T> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(val) = pred() {
            return Some(val);
        }
        if Instant::now() >= deadline {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}
