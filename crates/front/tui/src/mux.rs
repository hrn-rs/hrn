//! Fullscreen interactive `hrn-mux` TUI entry point, backend port, and alternate-screen guard.

use crate::mux_draw::draw;
use crate::mux_state::{MuxAppState, MuxMode, SidebarView};
use crossterm::event::{
    self, DisableBracketedPaste, DisableMouseCapture, EnableBracketedPaste, EnableMouseCapture,
    Event, KeyEventKind, MouseButton, MouseEventKind,
};
use crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};
use crossterm::{cursor, execute};
use hrn_edge_ipc::{
    CreateTabRequest, CreateWorkspaceRequest, MuxConfigDto, MuxEventEnvelope, MuxStartupView,
    RestartTabRequest, RestartTabsRequest, RestartTabsResponse, SubResultDto, TabDto, WorkspaceDto,
};
use ratatui::Terminal;
use ratatui::backend::CrosstermBackend;
use std::io::{self, Stdout, Write as _};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::Duration;

const INPUT_POLL_SLICE: Duration = Duration::from_millis(15);
const MAX_DRAIN_PER_FRAME: usize = 512;
/// Redraw cadence for the activity spinner while any session is mid-turn.
const SPINNER_TICK: Duration = Duration::from_millis(120);

enum MuxLoopEvent {
    Update(MuxUiUpdate),
    Terminal(Event),
}

/// Cloneable sender pushing daemon SSE and PTY WebSocket updates into [`run_mux_tui`].
#[derive(Clone, Debug)]
pub struct MuxUiSender {
    tx: mpsc::Sender<MuxLoopEvent>,
}

impl MuxUiSender {
    /// Push a UI update to the fullscreen `hrn-mux` event loop, waking it immediately.
    ///
    /// # Errors
    /// Returns the undelivered update if the TUI loop has already exited.
    pub fn send(&self, update: MuxUiUpdate) -> Result<(), mpsc::SendError<MuxUiUpdate>> {
        self.tx
            .send(MuxLoopEvent::Update(update))
            .map_err(|err| match err.0 {
                MuxLoopEvent::Update(u) => mpsc::SendError(u),
                MuxLoopEvent::Terminal(_) => {
                    mpsc::SendError(MuxUiUpdate::Error("mux channel closed".to_owned()))
                }
            })
    }
}

/// Receiver end of [`mux_channel`], passed to [`run_mux_tui`].
pub struct MuxUiReceiver {
    tx: mpsc::Sender<MuxLoopEvent>,
    rx: mpsc::Receiver<MuxLoopEvent>,
}

/// Create a unified channel pair feeding daemon updates and terminal input into [`run_mux_tui`].
#[must_use]
pub fn mux_channel() -> (MuxUiSender, MuxUiReceiver) {
    let (tx, rx) = mpsc::channel();
    (MuxUiSender { tx: tx.clone() }, MuxUiReceiver { tx, rx })
}

/// Exit reason returned by [`run_mux_tui`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MuxExitAction {
    /// User detached (`q` / `Ctrl+C` / `Ctrl+b d`), leaving the background daemon and tabs alive.
    Detached,
    /// User confirmed `Q` to stop the detached daemon and close all running tabs.
    DaemonStopped,
}

/// Asynchronous updates pushed from the daemon SSE + active PTY WebSocket bridge into the UI.
#[derive(Clone, Debug)]
pub enum MuxUiUpdate {
    /// Initial or refreshed live daemon `[mux]` configuration.
    ConfigSnapshot(Box<MuxConfigDto>),
    /// Initial or refreshed full workspace list.
    WorkspacesSnapshot(Vec<WorkspaceDto>),
    /// Initial or refreshed full tab list.
    TabsSnapshot(Vec<TabDto>),
    /// Live multiplexer SSE event envelope.
    MuxEvent(Box<MuxEventEnvelope>),
    /// Initial formatted screen state received right after attaching to `pane_id`.
    PtyReset {
        /// Attached pane identifier.
        pane_id: String,
        /// Remote pane column count at attachment time.
        cols: u16,
        /// Remote pane row count at attachment time.
        rows: u16,
        /// Formatted VT100 state bytes (`vt100::Screen::state_formatted`).
        initial_state: Vec<u8>,
    },
    /// Incremental raw PTY output bytes for `pane_id`.
    PtyBytes {
        /// Attached pane identifier.
        pane_id: String,
        /// Raw terminal output chunk.
        bytes: Vec<u8>,
    },
    /// Active PTY WebSocket closed cleanly or dropped.
    PtyClosed {
        /// Pane identifier whose stream closed.
        pane_id: String,
    },
    /// Daemon SSE bridge reconnected to a restarted daemon; reset any stale PTY attachment so the
    /// following workspace/tab snapshots cleanly re-attach the selected pane.
    DaemonReconnected {
        /// Human-readable status notice displayed in the footer.
        notice: String,
    },
    /// Non-fatal error banner displayed in the status footer.
    Error(String),
    /// Newer `hrn` release the daemon found, shown as a footer badge; `None` clears it.
    UpdateAvailable(Option<String>),
}

/// Synchronous backend bridge invoked by the `hrn-mux` TUI loop to issue daemon API calls.
pub trait MuxUiBackend: Send {
    /// Fetch the live daemon `[mux]` configuration and detected local CLI drivers.
    fn get_config(&self) -> Result<MuxConfigDto, String>;
    /// Persist and broadcast an updated daemon `[mux]` configuration.
    fn update_config(&self, cfg: MuxConfigDto) -> Result<MuxConfigDto, String>;
    /// Fetch the current list of multiplexer workspaces.
    fn list_workspaces(&self) -> Result<Vec<WorkspaceDto>, String>;
    /// Create a new project workspace bound to a directory.
    fn create_workspace(&self, req: CreateWorkspaceRequest) -> Result<WorkspaceDto, String>;
    /// Rename an existing workspace.
    fn rename_workspace(&self, workspace_id: &str, name: String) -> Result<WorkspaceDto, String>;
    /// Close a workspace and terminate all of its tabs.
    fn close_workspace(&self, workspace_id: &str) -> Result<(), String>;
    /// Fetch the current list of active multiplexer tabs.
    fn list_tabs(&self) -> Result<Vec<TabDto>, String>;
    /// Spawn a new agent/shell tab (or Tab `#0` Conductor).
    fn create_tab(&self, req: CreateTabRequest) -> Result<TabDto, String>;
    /// Rename an existing tab.
    fn rename_tab(&self, tab_id: &str, title: String) -> Result<TabDto, String>;
    /// Submit a prompt to `tab_id` via its driver's verified submit protocol.
    fn send_prompt(&self, tab_id: &str, prompt: String) -> Result<(), String>;
    /// Close `tab_id` and tear down its `ProcessJob`.
    fn close_tab(&self, tab_id: &str) -> Result<(), String>;
    /// Restart `tab_id` in place (resuming its saved CLI session unless `req.fresh` is set).
    fn restart_tab(&self, tab_id: &str, req: RestartTabRequest) -> Result<TabDto, String>;
    /// Restart multiple tabs matching `req` in place.
    fn restart_tabs(&self, req: RestartTabsRequest) -> Result<RestartTabsResponse, String>;
    /// Attach the live binary PTY WebSocket to `pane_id` and resize it to `(cols, rows)`.
    fn attach_pane(&self, pane_id: &str, cols: u16, rows: u16) -> Result<(), String>;
    /// Detach any currently active PTY WebSocket stream.
    fn detach_pane(&self);
    /// Write raw keyboard/paste bytes to the attached `pane_id`.
    fn send_pty_bytes(&self, pane_id: &str, data: Vec<u8>) -> Result<(), String>;
    /// Resize `pane_id` to `(cols, rows)`.
    fn resize_pty(&self, pane_id: &str, cols: u16, rows: u16) -> Result<(), String>;
    /// Load full result and markdown artifact for a Tier A/B leaf subagent.
    fn sub_result(&self, tab_id: &str, sub_id: &str) -> Result<SubResultDto, String>;
    /// Request graceful shutdown of the local detached `hrn daemon`.
    fn shutdown_daemon(&self) -> Result<(), String>;
}

/// Launch options for [`run_mux_tui`].
#[derive(Clone, Debug)]
pub struct MuxTuiOptions {
    /// Default working directory pre-filled in New Workspace / New Tab modals and Conductor launch.
    pub default_cwd: PathBuf,
}

struct AltScreenGuard;

impl AltScreenGuard {
    fn enter() -> io::Result<Self> {
        enable_raw_mode()?;
        let mut out = io::stdout();
        if let Err(err) = execute!(
            out,
            EnterAlternateScreen,
            EnableBracketedPaste,
            EnableMouseCapture,
            cursor::Hide
        ) {
            let _ = disable_raw_mode();
            return Err(err);
        }
        Ok(Self)
    }
}

impl Drop for AltScreenGuard {
    fn drop(&mut self) {
        let mut out = io::stdout();
        let _ = execute!(
            out,
            DisableMouseCapture,
            DisableBracketedPaste,
            cursor::Show,
            LeaveAlternateScreen
        );
        let _ = disable_raw_mode();
    }
}

struct InputThreadGuard {
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl InputThreadGuard {
    fn spawn(tx: mpsc::Sender<MuxLoopEvent>) -> io::Result<Self> {
        let stop = Arc::new(AtomicBool::new(false));
        let stop_flag = Arc::clone(&stop);
        let handle = thread::Builder::new()
            .name("hrn-mux-input".to_owned())
            .spawn(move || input_reader_loop(&stop_flag, &tx))?;
        Ok(Self {
            stop,
            handle: Some(handle),
        })
    }
}

impl Drop for InputThreadGuard {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn should_forward_terminal_event(ev: &Event) -> bool {
    match ev {
        Event::Key(k) => k.kind != KeyEventKind::Release,
        Event::Mouse(m) => matches!(
            m.kind,
            MouseEventKind::Down(MouseButton::Left)
                | MouseEventKind::ScrollUp
                | MouseEventKind::ScrollDown
        ),
        Event::Resize(_, _) | Event::Paste(_) => true,
        Event::FocusGained | Event::FocusLost => false,
    }
}

fn input_reader_loop(stop: &AtomicBool, tx: &mpsc::Sender<MuxLoopEvent>) {
    while !stop.load(Ordering::Acquire) {
        match event::poll(INPUT_POLL_SLICE) {
            Ok(true) => loop {
                if stop.load(Ordering::Acquire) {
                    return;
                }
                match event::read() {
                    Ok(ev) => {
                        if should_forward_terminal_event(&ev)
                            && tx.send(MuxLoopEvent::Terminal(ev)).is_err()
                        {
                            return;
                        }
                    }
                    Err(_) => return,
                }
                if !matches!(event::poll(Duration::ZERO), Ok(true)) {
                    break;
                }
            },
            Ok(false) => {}
            Err(_) => return,
        }
    }
}

/// Run the fullscreen `hrn-mux` TUI on the alternate screen until the user detaches (`q`) or stops
/// the daemon (`Q`). Always restores the user's normal terminal screen on exit.
///
/// # Errors
/// Returns an I/O error if raw mode, alternate screen, or terminal drawing fails.
pub fn run_mux_tui(
    backend: &dyn MuxUiBackend,
    rx: &MuxUiReceiver,
    opts: MuxTuiOptions,
) -> io::Result<MuxExitAction> {
    let _guard = AltScreenGuard::enter()?;
    let mut terminal = Terminal::new(CrosstermBackend::new(io::stdout()))?;
    terminal.clear()?;

    let size = terminal.size()?;
    let mut state = MuxAppState::new(opts.default_cwd, size.width, size.height);
    let mux_config = match backend.get_config() {
        Ok(cfg) => cfg,
        Err(err) => {
            state.status_notice = Some(err);
            MuxConfigDto::default()
        }
    };
    let mut workspaces = match backend.list_workspaces() {
        Ok(list) => list,
        Err(err) => {
            state.status_notice = Some(err);
            Vec::new()
        }
    };
    let tabs = match backend.list_tabs() {
        Ok(list) => list,
        Err(err) => {
            state.status_notice = Some(err);
            Vec::new()
        }
    };
    ensure_initial_workspace(&mut state, &mut workspaces, backend);
    state.apply_update(MuxUiUpdate::ConfigSnapshot(Box::new(mux_config)), backend);
    state.apply_update(MuxUiUpdate::WorkspacesSnapshot(workspaces), backend);
    state.apply_update(MuxUiUpdate::TabsSnapshot(tabs), backend);
    state.focus_workspace_for_cwd();
    apply_startup_view(&mut state, backend);

    let input_guard = InputThreadGuard::spawn(rx.tx.clone())?;
    let result = drive_loop(
        &mut terminal,
        &mut state,
        backend,
        &rx.rx,
        size.width,
        size.height,
    );
    drop(input_guard);
    backend.detach_pane();
    result
}

/// Ensure at least one workspace exists for `default_cwd` on a fresh daemon without auto-spawning
/// a session that would hijack the Daemon Monitor landing screen.
fn ensure_initial_workspace(
    state: &mut MuxAppState,
    workspaces: &mut Vec<WorkspaceDto>,
    backend: &dyn MuxUiBackend,
) {
    if !workspaces.is_empty() || !state.default_cwd.is_dir() {
        return;
    }
    let cwd_str = state.default_cwd.to_string_lossy().into_owned();
    match backend.create_workspace(CreateWorkspaceRequest {
        cwd: cwd_str,
        name: None,
    }) {
        Ok(ws) => workspaces.push(ws),
        Err(err) => state.status_notice = Some(err),
    }
}

/// Apply the configured startup landing behavior or open the first-run OMP-style Setup Wizard.
fn apply_startup_view(state: &mut MuxAppState, backend: &dyn MuxUiBackend) {
    let skip_wizard = std::env::var("HRN_MUX_SKIP_WIZARD").as_deref() == Ok("1");
    if !state.mux_config.configured && !skip_wizard {
        state.select_monitor(backend);
        state.open_daemon_config_modal(true);
        return;
    }
    match state.mux_config.startup {
        MuxStartupView::Monitor => state.select_monitor(backend),
        MuxStartupView::Director => state.jump_or_spawn_director(true, backend),
        MuxStartupView::LastSession => state.attach_most_recent_session(backend),
    }
}

fn drive_loop(
    terminal: &mut Terminal<CrosstermBackend<Stdout>>,
    state: &mut MuxAppState,
    backend: &dyn MuxUiBackend,
    rx: &mpsc::Receiver<MuxLoopEvent>,
    mut term_cols: u16,
    mut term_rows: u16,
) -> io::Result<MuxExitAction> {
    let mut dirty = true;
    loop {
        for _ in 0..MAX_DRAIN_PER_FRAME {
            if state.exit_action.is_some() {
                break;
            }
            match rx.try_recv() {
                Ok(ev) => {
                    dirty |= apply_loop_event(ev, state, backend, &mut term_cols, &mut term_rows);
                }
                Err(_) => break,
            }
        }
        if dirty {
            terminal.draw(|f| draw(f, state))?;
            if state.mode == MuxMode::Attached
                && !state.prefix_active
                && state.modal.is_none()
                && state.parser.screen().scrollback() == 0
                && !state.parser.screen().hide_cursor()
            {
                let _ = terminal.show_cursor();
            } else {
                let _ = terminal.hide_cursor();
            }
            dirty = false;
        }
        if state.activity.take_bell() {
            let mut out = io::stdout();
            let _ = out.write_all(b"\x07").and_then(|()| out.flush());
        }
        if let Some(action) = state.exit_action {
            return Ok(action);
        }
        let first = if state.sidebar_view == SidebarView::Full
            && crate::mux_activity::ActivityTracker::any_working(&state.tabs)
        {
            match rx.recv_timeout(SPINNER_TICK) {
                Ok(ev) => ev,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    dirty = true;
                    continue;
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => return Ok(MuxExitAction::Detached),
            }
        } else {
            let Ok(ev) = rx.recv() else {
                return Ok(MuxExitAction::Detached);
            };
            ev
        };
        dirty |= apply_loop_event(first, state, backend, &mut term_cols, &mut term_rows);
    }
}

fn apply_loop_event(
    ev: MuxLoopEvent,
    state: &mut MuxAppState,
    backend: &dyn MuxUiBackend,
    term_cols: &mut u16,
    term_rows: &mut u16,
) -> bool {
    match ev {
        MuxLoopEvent::Update(update) => state.apply_update(update, backend),
        MuxLoopEvent::Terminal(term_ev) => {
            if let Event::Resize(c, r) = term_ev {
                *term_cols = c;
                *term_rows = r;
            }
            state.handle_terminal_event(term_ev, *term_cols, *term_rows, backend)
        }
    }
}
