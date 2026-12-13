//! Reproducible release-mode microbenchmarks for `hrn-mux` TUI rendering, `vt100` screen
//! blitting, and high-throughput PTY chunk ingestion.
//!
//! Run with:
//! `cargo test -p hrn-tui --release mux_perf_bench -- --ignored --nocapture`

use crate::mux::{MuxUiBackend, MuxUiUpdate};
use crate::mux_draw::{draw, render_vt100_screen};
use crate::mux_state::MuxAppState;
use hrn_edge_ipc::{
    AgentDriverKind, ChatTurnEntry, CreateTabRequest, CreateWorkspaceRequest, MuxConfigDto,
    RestartTabRequest, RestartTabsRequest, RestartTabsResponse, SubResultDto, SubagentPaneDto,
    SubagentStatus, SubagentTier, TabDto, TabRole, TabStatus, WorkspaceDto,
};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use std::hint::black_box;
use std::path::PathBuf;
use std::time::{Duration, Instant};

struct NoopBackend;

impl MuxUiBackend for NoopBackend {
    fn get_config(&self) -> Result<MuxConfigDto, String> {
        Ok(MuxConfigDto::default())
    }
    fn update_config(&self, config: MuxConfigDto) -> Result<MuxConfigDto, String> {
        Ok(config)
    }
    fn list_workspaces(&self) -> Result<Vec<WorkspaceDto>, String> {
        Ok(Vec::new())
    }
    fn create_workspace(&self, _: CreateWorkspaceRequest) -> Result<WorkspaceDto, String> {
        Err("noop".to_owned())
    }
    fn rename_workspace(&self, _: &str, _: String) -> Result<WorkspaceDto, String> {
        Err("noop".to_owned())
    }
    fn close_workspace(&self, _: &str) -> Result<(), String> {
        Ok(())
    }
    fn list_tabs(&self) -> Result<Vec<TabDto>, String> {
        Ok(Vec::new())
    }
    fn create_tab(&self, _: CreateTabRequest) -> Result<TabDto, String> {
        Err("noop".to_owned())
    }
    fn rename_tab(&self, _: &str, _: String) -> Result<TabDto, String> {
        Err("noop".to_owned())
    }
    fn send_prompt(&self, _: &str, _: String) -> Result<(), String> {
        Ok(())
    }
    fn close_tab(&self, _: &str) -> Result<(), String> {
        Ok(())
    }
    fn restart_tab(&self, _: &str, _: RestartTabRequest) -> Result<TabDto, String> {
        Err("noop".to_owned())
    }
    fn restart_tabs(&self, _: RestartTabsRequest) -> Result<RestartTabsResponse, String> {
        Ok(RestartTabsResponse::default())
    }
    fn attach_pane(&self, _: &str, _: u16, _: u16) -> Result<(), String> {
        Ok(())
    }
    fn detach_pane(&self) {}
    fn send_pty_bytes(&self, _: &str, _: Vec<u8>) -> Result<(), String> {
        Ok(())
    }
    fn resize_pty(&self, _: &str, _: u16, _: u16) -> Result<(), String> {
        Ok(())
    }
    fn sub_result(&self, _: &str, _: &str) -> Result<SubResultDto, String> {
        Err("noop".to_owned())
    }
    fn shutdown_daemon(&self) -> Result<(), String> {
        Ok(())
    }
}

fn report_latency(name: &str, samples_ns: &mut [u128]) {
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
    let fps = if mean_us > 0.0 {
        1_000_000.0 / mean_us
    } else {
        0.0
    };
    eprintln!(
        "[bench] {name:<44} mean={mean_us:7.1}us  p50={p50_us:7.1}us  p95={p95_us:7.1}us  max={max_us:7.1}us  ({fps:7.0} fps)"
    );
}

fn report_throughput(name: &str, bytes: usize, elapsed: Duration) {
    let secs = elapsed.as_secs_f64().max(1e-9);
    #[expect(clippy::cast_precision_loss, reason = "benchmark summary statistics")]
    let mib = (bytes as f64) / (1024.0 * 1024.0);
    let mib_s = mib / secs;
    let ms = elapsed.as_secs_f64() * 1000.0;
    eprintln!("[bench] {name:<44} {mib:5.2} MiB in {ms:7.2} ms  ({mib_s:7.1} MiB/s)");
}

#[expect(
    clippy::too_many_lines,
    reason = "benchmark fixture builder populating multi-workspace realistic TUI state"
)]
fn build_realistic_state(cols: u16, rows: u16, dense_screen: bool) -> MuxAppState {
    let backend = NoopBackend;
    let mut state = MuxAppState::new(PathBuf::from("C:/work/harness"), cols, rows);
    let workspaces: Vec<WorkspaceDto> = (1..=4)
        .map(|i| WorkspaceDto {
            id: format!("ws_{i}"),
            index: i,
            name: format!("project-{i}"),
            cwd: format!("C:/work/project-{i}"),
            git_branch: Some(format!("feat/branch-{i}")),
            created_at_ms: 1_700_000_000_000,
            updated_at_ms: 1_700_000_000_000,
        })
        .collect();
    let chat_history: Vec<ChatTurnEntry> = (0..100)
        .map(|k| ChatTurnEntry {
            role: if k % 2 == 0 { "user" } else { "assistant" }.to_owned(),
            text: format!("Turn {k}: realistic benchmark message payload with context details."),
            timestamp_ms: 1_700_000_000_000 + u64::try_from(k).unwrap_or(0),
        })
        .collect();
    let subagents: Vec<SubagentPaneDto> = (1..=2)
        .map(|s| SubagentPaneDto {
            id: format!("sub_{s:02}"),
            tab_id: "tab_1".to_owned(),
            pane_id: None,
            role: format!("reviewer-{s}"),
            runtime: "hrn".to_owned(),
            model: Some("default".to_owned()),
            tier: SubagentTier::TierA,
            status: SubagentStatus::Running,
            prompt_preview: "Audit hot paths and summarize findings".to_owned(),
            summary: None,
            artifact_path: None,
            worktree_path: None,
            patch_path: None,
            branch: None,
            error: None,
            started_at_ms: 1_700_000_000_000,
            finished_at_ms: None,
        })
        .collect();
    let tabs: Vec<TabDto> = (1..=8)
        .map(|i| TabDto {
            id: format!("tab_{i}"),
            index: i,
            workspace_id: Some(format!("ws_{}", ((i - 1) % 4) + 1)),
            title: format!("session-{i}"),
            driver: match i % 4 {
                0 => AgentDriverKind::Shell,
                1 => AgentDriverKind::Hrn,
                2 => AgentDriverKind::Claude,
                _ => AgentDriverKind::Codex,
            },
            transport: hrn_edge_ipc::TabTransport::Pty,
            cwd: format!("C:/work/project-{}", ((i - 1) % 4) + 1),
            pane_id: format!("pane_tab_{i}"),
            role: TabRole::Session,
            is_conductor: false,
            status: if i == 1 {
                TabStatus::Working
            } else {
                TabStatus::Idle
            },
            model: Some("default".to_owned()),
            cli_session_id: None,
            transcript_path: None,
            last_message: Some("Ready for input".to_owned()),
            chat_history: chat_history.clone(),
            capabilities: None,
            last_seq: 0,
            pending_approvals: 0,
            attention: hrn_edge_ipc::TabAttention::None,
            cols: state.pane_cols,
            rows: state.pane_rows,
            created_at_ms: 1_700_000_000_000,
            updated_at_ms: 1_700_000_000_000,
            exit_code: None,
            turn_done_at_ms: None,
            subagents: if i == 1 {
                subagents.clone()
            } else {
                Vec::new()
            },
            queued_prompts: Vec::new(),
        })
        .collect();

    state.apply_update(MuxUiUpdate::WorkspacesSnapshot(workspaces), &backend);
    state.apply_update(MuxUiUpdate::TabsSnapshot(tabs), &backend);
    state.attach_most_recent_session(&backend);

    let payload = if dense_screen {
        make_dense_ansi_screen(state.pane_cols, state.pane_rows)
    } else {
        b"\x1b[2J\x1b[H\x1b[1;37mhrn\x1b[0m \x1b[90mv0.1.0\x1b[0m\r\n\r\n\x1b[32m\xe2\x9d\xaf\x1b[0m "
            .to_vec()
    };
    state.apply_update(
        MuxUiUpdate::PtyBytes {
            pane_id: "pane_tab_1".to_owned(),
            bytes: payload,
        },
        &backend,
    );
    state
}

fn make_dense_ansi_screen(cols: u16, rows: u16) -> Vec<u8> {
    let mut out = Vec::with_capacity(usize::from(cols) * usize::from(rows) * 16);
    out.extend_from_slice(b"\x1b[2J\x1b[H");
    for r in 0..rows {
        let fg = 31 + (r % 6);
        let style = if r % 3 == 0 { "1;" } else { "" };
        out.extend_from_slice(format!("\x1b[{style}{fg}m").as_bytes());
        for c in 0..cols {
            let ch = b'a' + u8::try_from((r + c) % 26).unwrap_or(0);
            out.push(ch);
        }
        if r + 1 < rows {
            out.extend_from_slice(b"\r\n");
        }
    }
    out.extend_from_slice(b"\x1b[0m");
    out
}

fn make_ansi_stream(total_bytes: usize) -> Vec<u8> {
    let line = b"\x1b[38;5;244m17:28:01.123\x1b[0m \x1b[1;32mINFO\x1b[0m \x1b[36mharness::mux\x1b[0m processed frame chunk seq=00042 bytes=4096 status=ok\r\n";
    let mut buf = Vec::with_capacity(total_bytes + line.len());
    while buf.len() < total_bytes {
        buf.extend_from_slice(line);
    }
    buf.truncate(total_bytes);
    buf
}

#[test]
#[ignore = "performance benchmark; run explicitly in --release with --ignored --nocapture"]
fn bench_mux_tui_suite() -> Result<(), String> {
    run_draw_bench(
        "draw sparse 120x36 (8 tabs x 100 chat)",
        120,
        36,
        false,
        2000,
    )?;
    run_draw_bench(
        "draw dense  200x55 (8 tabs x 100 chat)",
        200,
        55,
        true,
        1000,
    )?;
    run_vt100_blit_bench("render_vt100_screen sparse 200x55", 200, 55, false, 2000)?;
    run_vt100_blit_bench("render_vt100_screen dense  200x55", 200, 55, true, 2000)?;
    run_pty_stream_bench(4 * 1024 * 1024)?;
    Ok(())
}

fn run_draw_bench(
    name: &str,
    cols: u16,
    rows: u16,
    dense: bool,
    iters: usize,
) -> Result<(), String> {
    let mut state = build_realistic_state(cols, rows, dense);
    let mut term = Terminal::new(TestBackend::new(cols, rows))
        .map_err(|e| format!("create TestBackend terminal: {e}"))?;
    for _ in 0..20 {
        term.draw(|f| draw(f, &mut state))
            .map_err(|e| format!("warmup draw: {e}"))?;
    }
    let mut samples = Vec::with_capacity(iters);
    for _ in 0..iters {
        let t0 = Instant::now();
        term.draw(|f| draw(f, &mut state))
            .map_err(|e| format!("bench draw: {e}"))?;
        samples.push(t0.elapsed().as_nanos());
        black_box(term.backend().buffer().content.len());
    }
    report_latency(name, &mut samples);
    Ok(())
}

fn run_vt100_blit_bench(
    name: &str,
    cols: u16,
    rows: u16,
    dense: bool,
    iters: usize,
) -> Result<(), String> {
    let mut parser = crate::vt::parser(rows, cols, 0);
    if dense {
        parser.process(&make_dense_ansi_screen(cols, rows));
    } else {
        parser.process(b"\x1b[2J\x1b[H\x1b[32m\xe2\x9d\xaf\x1b[0m ready");
    }
    let mut term = Terminal::new(TestBackend::new(cols, rows))
        .map_err(|e| format!("create TestBackend terminal: {e}"))?;
    let mut samples = Vec::with_capacity(iters);
    for _ in 0..iters {
        let t0 = Instant::now();
        term.draw(|f| {
            let area = f.area();
            render_vt100_screen(f, area, parser.screen(), true);
        })
        .map_err(|e| format!("bench blit: {e}"))?;
        samples.push(t0.elapsed().as_nanos());
    }
    report_latency(name, &mut samples);
    Ok(())
}

fn run_pty_stream_bench(total_bytes: usize) -> Result<(), String> {
    let backend = NoopBackend;
    let mut state = build_realistic_state(160, 48, false);
    let mut term = Terminal::new(TestBackend::new(160, 48))
        .map_err(|e| format!("create TestBackend terminal: {e}"))?;
    let stream = make_ansi_stream(total_bytes);

    let t0 = Instant::now();
    let mut since_draw = 0usize;
    for chunk in stream.chunks(4096) {
        state.apply_update(
            MuxUiUpdate::PtyBytes {
                pane_id: "pane_tab_1".to_owned(),
                bytes: chunk.to_vec(),
            },
            &backend,
        );
        since_draw += chunk.len();
        if since_draw >= 65_536 {
            term.draw(|f| draw(f, &mut state))
                .map_err(|e| format!("stream draw: {e}"))?;
            since_draw = 0;
        }
    }
    term.draw(|f| draw(f, &mut state))
        .map_err(|e| format!("final stream draw: {e}"))?;
    report_throughput(
        "pty ingest + periodic draw (4 MiB ANSI)",
        total_bytes,
        t0.elapsed(),
    );
    Ok(())
}
