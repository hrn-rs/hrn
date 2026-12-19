//! Reusable interactive PTY / `ConPTY` pane ([`PtyPane`]) with live `vt100` screen emulation,
//! raw byte broadcast, dynamic resize, bracketed paste, synchronous [`TerminalQueryScanner`]
//! replies, and [`ProcessJob`] tree containment.

use crate::process_job::ProcessJob;
use crate::terminal_query::TerminalQueryScanner;
use crate::{lock, resolve_program};
use hrn_kernel::{HrnError, Result};
use portable_pty::{Child, ChildKiller, CommandBuilder, MasterPty, PtySize, native_pty_system};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{broadcast, watch};

/// Default terminal width in columns.
const DEFAULT_COLS: u16 = 120;
/// Default terminal height in rows.
const DEFAULT_ROWS: u16 = 40;
/// Default `vt100` scrollback depth in lines.
const DEFAULT_SCROLLBACK_LEN: usize = 1000;
/// Default broadcast channel capacity (raw output chunks).
const DEFAULT_BROADCAST_CAPACITY: usize = 256;
/// Grace period after process exit before closing the PTY master so trailing `ConPTY` bytes flush.
const FLUSH_GRACE: Duration = Duration::from_millis(80);
/// ANSI bracketed-paste start sequence.
const BRACKETED_PASTE_START: &[u8] = b"\x1b[200~";
/// ANSI bracketed-paste end sequence.
const BRACKETED_PASTE_END: &[u8] = b"\x1b[201~";
/// `HRN_*` environment variables preserved across inherited PTY sanitization (mirrors
/// `hrn_agents::env::PRESERVED_HRN_ENV_KEYS`, which `Layer::Edge` cannot depend on).
const PRESERVED_HRN_ENV_KEYS: &[&str] = &["HRN_CONFIG", "HRN_PROFILE"];

/// Configuration for spawning a direct-executable [`PtyPane`].
#[derive(Clone, Debug)]
pub struct PtyPaneConfig {
    /// Executable name or path (resolved via `PATHEXT` on Windows; spawned directly without a
    /// forced shell wrapper).
    pub program: String,
    /// Arguments passed directly to `program`.
    pub args: Vec<String>,
    /// Working directory for the child process.
    pub cwd: PathBuf,
    /// Extra environment variables (if `TERM` is unset, defaults to `xterm-256color`).
    pub env: BTreeMap<String, String>,
    /// Initial terminal width in columns (clamped to `>= 1`).
    pub cols: u16,
    /// Initial terminal height in rows (clamped to `>= 1`).
    pub rows: u16,
    /// Optional shared [`ProcessJob`] container. When `None`, the pane owns a dedicated
    /// [`ProcessJob`] terminated on [`PtyPane::kill`] / drop. When `Some`, the child is assigned
    /// to the shared job without terminating sibling processes when a single pane closes.
    pub job: Option<Arc<ProcessJob>>,
    /// Whether the reader thread synchronously answers terminal queries (`\x1b[6n`, `\x1b[c`,
    /// `\x1b[0c`, `\x1b[?2026$p`) using live `vt100` cursor state.
    pub reply_queries: bool,
    /// Scrollback buffer depth retained by the embedded `vt100::Parser`.
    pub scrollback_len: usize,
    /// Capacity of the raw-byte `tokio::sync::broadcast` channel.
    pub broadcast_capacity: usize,
}

impl PtyPaneConfig {
    /// Construct a default configuration running `program` directly in `cwd`.
    pub fn new(program: impl Into<String>, cwd: impl Into<PathBuf>) -> Self {
        Self {
            program: program.into(),
            args: Vec::new(),
            cwd: cwd.into(),
            env: BTreeMap::new(),
            cols: DEFAULT_COLS,
            rows: DEFAULT_ROWS,
            job: None,
            reply_queries: true,
            scrollback_len: DEFAULT_SCROLLBACK_LEN,
            broadcast_capacity: DEFAULT_BROADCAST_CAPACITY,
        }
    }
}

/// Terminal exit status reported by [`PtyPane::try_wait`] and [`PtyPane::wait`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PtyExitStatus {
    /// Process exit code, if reported by the OS.
    pub exit_code: Option<i32>,
    /// Whether termination was triggered by [`PtyPane::kill`] or pane drop.
    pub killed: bool,
}

/// Live pseudo-terminal pane backed by `portable-pty`, `vt100::Parser`, raw byte broadcast, and
/// [`ProcessJob`] containment.
pub struct PtyPane {
    pid: Option<u32>,
    master: Arc<Mutex<Option<Box<dyn MasterPty + Send>>>>,
    writer: Arc<Mutex<Option<Box<dyn Write + Send>>>>,
    parser: Arc<Mutex<vt100::Parser>>,
    output: Arc<PaneOutput>,
    killer: Mutex<Box<dyn ChildKiller + Send + Sync>>,
    owned_job: Mutex<Option<ProcessJob>>,
    /// Retains a reference to a caller-supplied shared job for the pane's lifetime without
    /// terminating sibling processes when this pane closes.
    _shared_job: Option<Arc<ProcessJob>>,
    killed: Arc<AtomicBool>,
    reply_queries: Arc<AtomicBool>,
    exit_rx: watch::Receiver<Option<PtyExitStatus>>,
}

impl PtyPane {
    /// Spawn a new interactive PTY pane directly executing `config.program` with `config.args`.
    ///
    /// # Errors
    ///
    /// Returns an error if the pseudo-terminal, process containment job, child process, or reader
    /// threads cannot be initialized.
    pub fn spawn(config: PtyPaneConfig) -> Result<Self> {
        let cols = config.cols.max(1);
        let rows = config.rows.max(1);
        let size = PtySize {
            rows,
            cols,
            pixel_width: 0,
            pixel_height: 0,
        };

        let cmd = build_pane_command(&config);

        let pair = native_pty_system()
            .openpty(size)
            .map_err(|e| pty_error("open pseudo-terminal", e))?;
        let mut child = pair
            .slave
            .spawn_command(cmd)
            .map_err(|e| pty_error(&format!("spawn `{}` on a pty", config.program), e))?;
        drop(pair.slave);

        let pid = child.process_id();
        let killer = child.clone_killer();
        let (owned_job, shared_job) = contain_child(child.as_mut(), config.job)?;

        let reader = pair
            .master
            .try_clone_reader()
            .map_err(|e| pty_error("clone pty reader", e))?;
        let raw_writer = pair
            .master
            .take_writer()
            .map_err(|e| pty_error("take pty writer", e))?;

        let master = Arc::new(Mutex::new(Some(pair.master)));
        let writer = Arc::new(Mutex::new(Some(raw_writer)));
        let parser = Arc::new(Mutex::new(crate::vt::parser(
            rows,
            cols,
            config.scrollback_len,
        )));
        let output = Arc::new(PaneOutput::new(config.broadcast_capacity));
        let (exit_tx, exit_rx) = watch::channel(None);
        let terminated = Arc::new(AtomicBool::new(false));
        let reply_queries = Arc::new(AtomicBool::new(config.reply_queries));

        let reader_thread = spawn_thread("hrn-pty-pane-read", {
            let parser = Arc::clone(&parser);
            let writer = Arc::clone(&writer);
            let output = Arc::clone(&output);
            let reply_queries = Arc::clone(&reply_queries);
            move || read_loop(reader, &parser, &writer, &output, &reply_queries)
        })?;

        spawn_thread("hrn-pty-pane-wait", {
            let master = Arc::clone(&master);
            let writer = Arc::clone(&writer);
            let terminated = Arc::clone(&terminated);
            move || {
                let exit_code = child
                    .wait()
                    .ok()
                    .and_then(|status| i32::try_from(status.exit_code()).ok());
                std::thread::sleep(FLUSH_GRACE);
                *lock(&writer) = None;
                *lock(&master) = None;
                let _ = reader_thread.join();
                let status = PtyExitStatus {
                    exit_code,
                    killed: terminated.load(Ordering::Acquire),
                };
                let _ = exit_tx.send(Some(status));
            }
        })?;

        Ok(Self {
            pid,
            master,
            writer,
            parser,
            output,
            killer: Mutex::new(killer),
            owned_job: Mutex::new(owned_job),
            _shared_job: shared_job,
            killed: terminated,
            reply_queries,
            exit_rx,
        })
    }

    /// Enable or disable synchronous `TerminalQueryScanner` replies (`\x1b[6n`, `\x1b[c`,
    /// `\x1b[?2026$p`) inside the PTY reader loop.
    pub fn set_reply_queries(&self, enabled: bool) {
        self.reply_queries.store(enabled, Ordering::Release);
    }

    /// Subscribe to the raw unmodified PTY output byte stream (ideal for `xterm.js` or relays).
    pub fn subscribe(&self) -> broadcast::Receiver<Vec<u8>> {
        self.output.bytes.subscribe()
    }

    /// Output counter, bumped once per PTY read. Unlike [`Self::subscribe`], holding it does not
    /// make the reader copy every chunk.
    pub fn output_activity(&self) -> watch::Receiver<u64> {
        self.output.activity.subscribe()
    }

    /// Write raw input bytes to the PTY and flush immediately.
    ///
    /// # Errors
    ///
    /// Returns an error if the PTY writer is already closed or writing fails.
    pub fn write_input(&self, data: &[u8]) -> Result<()> {
        let mut guard = lock(&self.writer);
        let Some(writer) = guard.as_mut() else {
            return Err(HrnError::Io("pty pane input is closed".to_owned()));
        };
        writer
            .write_all(data)
            .and_then(|()| writer.flush())
            .map_err(|e| pty_error("write pty input", e))
    }

    /// Write `text` wrapped in ANSI bracketed paste delimiters (`\x1b[200~` ... `\x1b[201~`).
    ///
    /// Raw ESC (`0x1b`) bytes inside `text` are stripped so embedded `\x1b[201~` (or nested
    /// sequences) cannot terminate bracketed paste early or inject terminal control sequences.
    ///
    /// # Errors
    ///
    /// Returns an error if the PTY writer is closed or writing fails.
    pub fn write_bracketed_paste(&self, text: &str) -> Result<()> {
        let payload = encode_bracketed_paste_bytes(text);
        self.write_input(&payload)
    }

    /// Dynamically resize both the underlying PTY and the embedded `vt100` terminal screen.
    ///
    /// # Errors
    ///
    /// Returns an error if resizing the underlying PTY fails.
    pub fn resize(&self, cols: u16, rows: u16) -> Result<()> {
        let cols = cols.max(1);
        let rows = rows.max(1);
        if self.size() == (cols, rows) {
            return Ok(());
        }
        if let Some(master) = lock(&self.master).as_ref() {
            master
                .resize(PtySize {
                    rows,
                    cols,
                    pixel_width: 0,
                    pixel_height: 0,
                })
                .map_err(|e| pty_error("resize pty", e))?;
        }
        lock(&self.parser)
            .screen_mut()
            .set_size(crate::vt::dim(rows), crate::vt::dim(cols));
        Ok(())
    }

    /// Render the current visible screen text from the embedded `vt100` emulator.
    pub fn screen_text(&self) -> String {
        self.with_screen(vt100::Screen::contents)
    }

    /// Emit ANSI escape sequences reconstructing the full visible `vt100` screen state (colors,
    /// attributes, cursor position, terminal modes, alternate-screen flag, and primary-screen
    /// scrollback history) for newly attached PTY clients.
    pub fn screen_state_formatted(&self) -> Vec<u8> {
        let mut guard = lock(&self.parser);
        serialize_screen_with_scrollback(&mut guard)
    }

    /// Current 0-based `(row, col)` cursor position tracked by the embedded `vt100` emulator.
    pub fn cursor_position(&self) -> (u16, u16) {
        self.with_screen(vt100::Screen::cursor_position)
    }

    /// Current terminal dimensions as `(cols, rows)`.
    pub fn size(&self) -> (u16, u16) {
        let (rows, cols) = self.with_screen(crate::vt::size);
        (cols, rows)
    }

    /// Inspect the embedded `vt100::Screen` under the parser lock.
    pub fn with_screen<R>(&self, f: impl FnOnce(&vt100::Screen) -> R) -> R {
        let guard = lock(&self.parser);
        f(guard.screen())
    }

    /// Child process ID reported by the PTY backend, if available.
    pub const fn pid(&self) -> Option<u32> {
        self.pid
    }

    /// Whether the child process has not yet exited and flushed.
    pub fn is_alive(&self) -> bool {
        self.try_wait().is_none()
    }

    /// Non-blocking check for child termination. Returns `None` while still running.
    pub fn try_wait(&self) -> Option<PtyExitStatus> {
        *self.exit_rx.borrow()
    }

    /// Wait asynchronously until the child process exits and all trailing PTY bytes have drained.
    pub async fn wait(&self) -> PtyExitStatus {
        let mut rx = self.exit_rx.clone();
        loop {
            if let Some(status) = *rx.borrow_and_update() {
                return status;
            }
            if rx.changed().await.is_err() {
                return PtyExitStatus {
                    exit_code: None,
                    killed: self.killed.load(Ordering::Acquire),
                };
            }
        }
    }

    /// Terminate this pane's child process (and its dedicated [`ProcessJob`], if owned).
    ///
    /// Safe to call multiple times or after the child has already exited.
    ///
    /// # Errors
    ///
    /// Returns an error only if the OS refuses to terminate a still-running child process.
    pub fn kill(&self) -> Result<()> {
        if !self.is_alive() {
            return Ok(());
        }
        self.killed.store(true, Ordering::Release);
        let had_owned_job = if let Some(job) = lock(&self.owned_job).take() {
            let _ = job.terminate();
            true
        } else {
            false
        };
        #[cfg(windows)]
        {
            if !had_owned_job && let Some(pid) = self.pid {
                crate::process_job::terminate_windows_pid_tree(pid);
            }
            // Note: `portable-pty` 0.9.0's `WinChildKiller::kill` has an inverted Win32
            // `TerminateProcess` check (`if res != 0 { Err(last_os_error()) } else { Ok(()) }`),
            // so a successful kill returns a stale thread-local error. Issue it as a fallback
            // without trusting its `Result`.
            let _ = lock(&self.killer).kill();
            Ok(())
        }
        #[cfg(not(windows))]
        {
            match lock(&self.killer).kill() {
                Ok(()) => Ok(()),
                Err(_) if had_owned_job || !self.is_alive() => Ok(()),
                Err(err)
                    if err.kind() == std::io::ErrorKind::NotFound
                        || err.raw_os_error() == Some(3) =>
                {
                    Ok(())
                }
                Err(err) => Err(pty_error("kill pty child", err)),
            }
        }
    }
}

impl Drop for PtyPane {
    fn drop(&mut self) {
        if self.is_alive() {
            let _ = self.kill();
        }
        *lock(&self.writer) = None;
        *lock(&self.master) = None;
    }
}

fn is_stripped_hrn_env_key(key: &str) -> bool {
    let upper = key.to_ascii_uppercase();
    upper.starts_with("HRN_") && !PRESERVED_HRN_ENV_KEYS.contains(&upper.as_str())
}

/// Remove inherited `HRN_*` environment variables (except [`PRESERVED_HRN_ENV_KEYS`]) from BOTH
/// `portable-pty`'s `CommandBuilder` base environment (which includes Windows Registry entries)
/// and `std::env::vars_os()`. Must run before applying explicit `config.env`.
fn sanitize_inherited_hrn_env(cmd: &mut CommandBuilder) {
    let mut to_remove: BTreeSet<OsString> = cmd
        .iter_full_env_as_str()
        .filter(|(k, _)| is_stripped_hrn_env_key(k))
        .map(|(k, _)| OsString::from(k))
        .collect();
    for (k, _) in std::env::vars_os() {
        if is_stripped_hrn_env_key(&k.to_string_lossy()) {
            to_remove.insert(k);
        }
    }
    for key in to_remove {
        cmd.env_remove(key);
    }
}

fn build_pane_command(config: &PtyPaneConfig) -> CommandBuilder {
    let resolved = resolve_program(&config.program, &config.cwd);
    let mut cmd = CommandBuilder::new(resolved);
    cmd.args(&config.args);
    cmd.cwd(&config.cwd);
    sanitize_inherited_hrn_env(&mut cmd);
    let mut has_term = false;
    for (k, v) in &config.env {
        if k.eq_ignore_ascii_case("TERM") {
            has_term = true;
        }
        cmd.env(k, v);
    }
    if !has_term {
        cmd.env("TERM", "xterm-256color");
    }
    cmd
}

fn pty_error(what: &str, err: impl std::fmt::Display) -> HrnError {
    HrnError::Io(format!("{what}: {err}"))
}

#[derive(Clone, Copy, PartialEq, Eq, Default)]
struct CellStyle {
    fg: vt100::Color,
    bg: vt100::Color,
    attrs: u8,
}

impl CellStyle {
    const BOLD: u8 = 1 << 0;
    const ITALIC: u8 = 1 << 1;
    const UNDERLINE: u8 = 1 << 2;
    const INVERSE: u8 = 1 << 3;

    fn from_cell(cell: &vt100::Cell) -> Self {
        let mut attrs = 0u8;
        if cell.bold() {
            attrs |= Self::BOLD;
        }
        if cell.italic() {
            attrs |= Self::ITALIC;
        }
        if cell.underline() {
            attrs |= Self::UNDERLINE;
        }
        if cell.inverse() {
            attrs |= Self::INVERSE;
        }
        Self {
            fg: cell.fgcolor(),
            bg: cell.bgcolor(),
            attrs,
        }
    }

    fn write_sgr(self, out: &mut Vec<u8>) {
        use std::fmt::Write as _;
        let mut seq = String::from("\x1b[0");
        if self.attrs & Self::BOLD != 0 {
            seq.push_str(";1");
        }
        if self.attrs & Self::ITALIC != 0 {
            seq.push_str(";3");
        }
        if self.attrs & Self::UNDERLINE != 0 {
            seq.push_str(";4");
        }
        if self.attrs & Self::INVERSE != 0 {
            seq.push_str(";7");
        }
        match self.fg {
            vt100::Color::Default => {}
            vt100::Color::Idx(i) => {
                let _ = write!(seq, ";38;5;{i}");
            }
            vt100::Color::Rgb(r, g, b) => {
                let _ = write!(seq, ";38;2;{r};{g};{b}");
            }
        }
        match self.bg {
            vt100::Color::Default => {}
            vt100::Color::Idx(i) => {
                let _ = write!(seq, ";48;5;{i}");
            }
            vt100::Color::Rgb(r, g, b) => {
                let _ = write!(seq, ";48;2;{r};{g};{b}");
            }
        }
        seq.push('m');
        out.extend_from_slice(seq.as_bytes());
    }
}

fn append_formatted_row(out: &mut Vec<u8>, screen: &vt100::Screen, row: u16, cols: u16) {
    let default_style = CellStyle::default();
    let mut last_used: Option<u16> = None;
    for col in 0..cols {
        if let Some(cell) = screen.cell(row, col)
            && (cell.has_contents() || CellStyle::from_cell(cell) != default_style)
        {
            last_used = Some(col);
        }
    }
    let Some(end_col) = last_used else {
        return;
    };
    let mut active = default_style;
    for col in 0..=end_col {
        let Some(cell) = screen.cell(row, col) else {
            continue;
        };
        if cell.is_wide_continuation() {
            continue;
        }
        let style = CellStyle::from_cell(cell);
        if style != active {
            style.write_sgr(out);
            active = style;
        }
        if cell.has_contents() {
            out.extend_from_slice(cell.contents().as_bytes());
        } else {
            out.push(b' ');
        }
    }
}

fn serialize_screen_with_scrollback(parser: &mut vt100::Parser) -> Vec<u8> {
    let mut out = Vec::new();
    if parser.screen().alternate_screen() {
        out.extend_from_slice(b"\x1b[?1049h");
        out.extend_from_slice(parser.screen().state_formatted().as_bytes());
        return out;
    }

    let (rows, cols) = crate::vt::size(parser.screen());
    let replay_count = parser.screen().scrollback_len().min(DEFAULT_SCROLLBACK_LEN);

    if replay_count > 0 && rows > 0 && cols > 0 {
        let mut remaining = replay_count;
        while remaining > 0 {
            parser.screen_mut().set_scrollback(remaining);
            let chunk_rows = remaining.min(usize::from(rows));
            let screen = parser.screen();
            for row_idx in 0..chunk_rows {
                let Ok(r) = u16::try_from(row_idx) else {
                    break;
                };
                append_formatted_row(&mut out, screen, r, cols);
                out.extend_from_slice(b"\x1b[0m\r\n");
            }
            remaining = remaining.saturating_sub(chunk_rows);
        }
        for _ in 0..usize::from(rows.saturating_sub(1)) {
            out.extend_from_slice(b"\r\n");
        }
    }

    parser.screen_mut().set_scrollback(0);
    out.extend_from_slice(parser.screen().state_formatted().as_bytes());
    out
}

fn spawn_thread(
    name: &str,
    body: impl FnOnce() + Send + 'static,
) -> Result<std::thread::JoinHandle<()>> {
    std::thread::Builder::new()
        .name(name.to_owned())
        .spawn(body)
        .map_err(|e| pty_error(&format!("start {name} thread"), e))
}

fn assign_child_to_job(child: &mut (dyn Child + Send + Sync), job: &ProcessJob) -> Result<bool> {
    #[cfg(windows)]
    {
        let handle: std::os::windows::io::RawHandle = child.as_raw_handle().ok_or_else(|| {
            let _ = child.kill();
            HrnError::Io("pty child exposes no process handle".to_owned())
        })?;
        match job.assign_raw_handle(handle) {
            Ok(()) => Ok(true),
            Err(err) => {
                if matches!(child.try_wait(), Ok(Some(_))) {
                    Ok(false)
                } else {
                    let _ = child.kill();
                    Err(pty_error("assign pty process to job", err))
                }
            }
        }
    }
    #[cfg(not(windows))]
    {
        if let Some(pid) = child.process_id()
            && let Err(err) = job.assign_pid(pid)
        {
            let _ = child.kill();
            return Err(pty_error("assign pty process to job", err));
        }
        Ok(true)
    }
}

fn contain_child(
    child: &mut (dyn Child + Send + Sync),
    shared: Option<Arc<ProcessJob>>,
) -> Result<(Option<ProcessJob>, Option<Arc<ProcessJob>>)> {
    if let Some(job) = shared {
        let assigned = assign_child_to_job(child, &job)?;
        // Best-effort nested per-pane job so killing one pane tears down its entire child tree
        // without terminating sibling panes in `shared`. On environments that disallow nested
        // jobs, fall back cleanly to `None` (handled by PID-tree teardown in `PtyPane::kill`).
        let nested = if assigned {
            ProcessJob::new().ok().and_then(|pane_job| {
                #[cfg(windows)]
                {
                    child
                        .as_raw_handle()
                        .and_then(|h| pane_job.assign_raw_handle(h).ok())
                        .map(|()| pane_job)
                }
                #[cfg(not(windows))]
                {
                    child
                        .process_id()
                        .and_then(|pid| pane_job.assign_pid(pid).ok())
                        .map(|()| pane_job)
                }
            })
        } else {
            None
        };
        return Ok((nested, Some(job)));
    }
    let job = ProcessJob::new().map_err(|e| {
        let _ = child.kill();
        pty_error("create pty process job", e)
    })?;
    let assigned = assign_child_to_job(child, &job)?;
    Ok((assigned.then_some(job), None))
}

/// Read buffer size for the PTY reader thread (32 KiB cuts syscall overhead on burst output).
const PTY_READ_BUF_BYTES: usize = 32 * 1024;

/// What the reader thread publishes to: raw bytes for viewers, a read counter for watchers.
pub(crate) struct PaneOutput {
    pub(crate) bytes: broadcast::Sender<Vec<u8>>,
    pub(crate) activity: watch::Sender<u64>,
}

impl PaneOutput {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            bytes: broadcast::channel(capacity.max(16)).0,
            activity: watch::Sender::new(0),
        }
    }
}

pub(crate) fn read_loop(
    mut reader: Box<dyn Read + Send>,
    parser: &Mutex<vt100::Parser>,
    writer: &Mutex<Option<Box<dyn Write + Send>>>,
    output: &PaneOutput,
    reply_queries: &AtomicBool,
) {
    let mut scanner = TerminalQueryScanner::new();
    let mut raw = vec![0u8; PTY_READ_BUF_BYTES];
    #[cfg(windows)]
    let mut clusters = crate::ClusterWidthFilter::new();
    #[cfg(windows)]
    let mut rewritten = Vec::with_capacity(PTY_READ_BUF_BYTES);
    let mut wrap_fix = crate::cursor_fix::CursorFix::new();
    let mut fed = Vec::with_capacity(PTY_READ_BUF_BYTES);
    loop {
        match reader.read(&mut raw) {
            Ok(0) => break,
            Ok(n) => {
                let chunk = raw.get(..n).unwrap_or_default();
                // conhost lays out emoji clusters as one wide glyph; vt100 and xterm.js do not.
                #[cfg(windows)]
                let chunk = {
                    rewritten.clear();
                    clusters.filter(chunk, &mut rewritten);
                    rewritten.as_slice()
                };
                let should_reply = reply_queries.load(Ordering::Acquire);
                fed.clear();
                let replies = {
                    let mut guard = lock(parser);
                    let mut ctx = (&mut *guard, &mut wrap_fix, &mut fed);
                    if should_reply && (scanner.in_escape() || chunk.contains(&0x1B)) {
                        scanner.scan_chunk_with_processor(
                            chunk,
                            &mut ctx,
                            |(parser, fix, fed), slice| fix.feed(parser, slice, fed),
                            |(parser, _, _)| {
                                let (rows_cols, (row, col)) =
                                    (parser.screen().size(), parser.screen().cursor_position());
                                // A cursor parked past the edge reports the last column, like xterm.
                                let col = col.min(rows_cols.1.get().saturating_sub(1));
                                (row.saturating_add(1), col.saturating_add(1))
                            },
                        )
                    } else {
                        let (parser, fix, fed) = &mut ctx;
                        fix.feed(parser, chunk, fed);
                        Vec::new()
                    }
                };
                if !replies.is_empty()
                    && let Some(input) = lock(writer).as_mut()
                {
                    let _ = input.write_all(&replies).and_then(|()| input.flush());
                }
                if output.bytes.receiver_count() > 0 {
                    let _ = output.bytes.send(fed.clone());
                }
                output.activity.send_modify(|n| *n = n.wrapping_add(1));
            }
            // The PTY closing mid-read surfaces as BrokenPipe on Windows and EIO (5) on Linux.
            Err(err) if err.kind() == std::io::ErrorKind::BrokenPipe => break,
            Err(err) if err.raw_os_error() == Some(5) => break,
            Err(_) => break,
        }
    }
}

fn encode_bracketed_paste_bytes(text: &str) -> Vec<u8> {
    let mut payload =
        Vec::with_capacity(BRACKETED_PASTE_START.len() + text.len() + BRACKETED_PASTE_END.len());
    payload.extend_from_slice(BRACKETED_PASTE_START);
    payload.extend(text.bytes().filter(|&b| b != 0x1b));
    payload.extend_from_slice(BRACKETED_PASTE_END);
    payload
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    fn echo_config(token: &str) -> PtyPaneConfig {
        #[cfg(windows)]
        let mut cfg = {
            let mut c = PtyPaneConfig::new("cmd", std::env::temp_dir());
            c.args = vec!["/C".to_owned(), format!("echo {token}")];
            c
        };
        #[cfg(not(windows))]
        let mut cfg = {
            let mut c = PtyPaneConfig::new("sh", std::env::temp_dir());
            c.args = vec!["-c".to_owned(), format!("printf '%s\\n' '{token}'")];
            c
        };
        cfg.cols = 100;
        cfg.rows = 30;
        cfg
    }

    fn sleeper_config(ready_token: &str) -> PtyPaneConfig {
        #[cfg(windows)]
        let cfg = {
            let mut c = PtyPaneConfig::new("cmd", std::env::temp_dir());
            c.args = vec![
                "/C".to_owned(),
                format!("echo {ready_token} & ping -n 30 127.0.0.1 >NUL"),
            ];
            c
        };
        #[cfg(not(windows))]
        let cfg = {
            let mut c = PtyPaneConfig::new("sh", std::env::temp_dir());
            c.args = vec![
                "-c".to_owned(),
                format!("printf '%s\\n' '{ready_token}'; sleep 30"),
            ];
            c
        };
        cfg
    }

    #[tokio::test]
    async fn output_activity_advances_without_byte_subscribers() {
        let pane = PtyPane::spawn(sleeper_config("PTY_ACTIVITY_OK")).expect("spawn pane");
        let mut activity = pane.output_activity();
        tokio::time::timeout(Duration::from_secs(15), async {
            while !pane.screen_text().contains("PTY_ACTIVITY_OK") {
                activity.changed().await.expect("activity sender alive");
            }
        })
        .await
        .expect("output should arrive");
        assert!(*activity.borrow() > 0);
        assert_eq!(pane.output.bytes.receiver_count(), 0);
        pane.kill().expect("kill sleeper");
    }

    #[tokio::test]
    async fn spawns_direct_command_captures_output_and_exits_cleanly() {
        let pane = PtyPane::spawn(echo_config("PTY_PANE_OK")).expect("spawn pane");
        assert_eq!(pane.size(), (100, 30));
        let mut rx = pane.subscribe();
        let mut raw_stream = Vec::new();
        let drain = tokio::spawn(async move {
            while let Ok(chunk) = rx.recv().await {
                raw_stream.extend_from_slice(&chunk);
            }
            raw_stream
        });

        let status = tokio::time::timeout(Duration::from_secs(15), pane.wait())
            .await
            .expect("pane should finish promptly");
        assert_eq!(status.exit_code, Some(0));
        assert!(!status.killed);
        assert!(!pane.is_alive());
        assert_eq!(pane.try_wait(), Some(status));

        let screen = pane.screen_text();
        assert!(
            screen.contains("PTY_PANE_OK"),
            "screen text should include echoed output: {screen:?}"
        );
        // Ensure raw broadcast captured bytes as well (if subscribed before flush completed).
        drop(pane);
        let raw = drain.await.expect("join drain");
        let raw_text = String::from_utf8_lossy(&raw);
        assert!(
            screen.contains("PTY_PANE_OK") || raw_text.contains("PTY_PANE_OK"),
            "expected output in screen or broadcast"
        );
    }

    #[tokio::test]
    async fn resize_updates_vt100_dimensions_and_kill_terminates_cleanly() {
        let shared_job = Arc::new(ProcessJob::new().expect("shared job"));
        let mut cfg = sleeper_config("PANE_READY");
        cfg.job = Some(Arc::clone(&shared_job));
        let pane = PtyPane::spawn(cfg).expect("spawn sleeper pane");
        assert!(pane.pid().is_some());

        // Wait until the pane outputs its readiness marker.
        let mut rx = pane.subscribe();
        let wait_ready = async {
            while !pane.screen_text().contains("PANE_READY") {
                if !pane.is_alive() {
                    break;
                }
                let _ = tokio::time::timeout(Duration::from_millis(100), rx.recv()).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(15), wait_ready)
            .await
            .expect("sleeper pane should become ready");
        assert!(pane.screen_text().contains("PANE_READY"));

        // Dynamic resize updates both PTY and vt100 screen.
        pane.resize(132, 43).expect("resize pane");
        assert_eq!(pane.size(), (132, 43));
        let _ = pane.cursor_position();

        // Bracketed paste helper succeeds while alive.
        pane.write_bracketed_paste("hello").expect("paste");

        // Kill terminates only this pane without closing the shared ProcessJob.
        let started = Instant::now();
        pane.kill().expect("kill pane");
        let status = tokio::time::timeout(Duration::from_secs(15), pane.wait())
            .await
            .expect("killed pane should exit promptly");
        assert!(status.killed);
        assert!(!pane.is_alive());
        assert!(started.elapsed() < Duration::from_secs(15));
        assert!(
            shared_job.is_active(),
            "killing one pane must not terminate a shared ProcessJob"
        );
    }

    #[test]
    fn bracketed_paste_strips_embedded_escape_and_end_markers() {
        assert_eq!(
            encode_bracketed_paste_bytes("hi\nthere"),
            b"\x1b[200~hi\nthere\x1b[201~"
        );
        assert_eq!(
            encode_bracketed_paste_bytes("a\x1b[201~b\x1b[200~c"),
            b"\x1b[200~a[201~b[200~c\x1b[201~"
        );
        assert_eq!(
            encode_bracketed_paste_bytes("x\x1b[\x1b[201~201~привет"),
            "\x1b[200~x[[201~201~привет\x1b[201~".as_bytes()
        );
    }

    #[test]
    fn screen_state_formatted_replays_colored_scrollback_and_visible_viewport() {
        let mut src = crate::vt::parser(5, 20, 200);
        for i in 1..=18 {
            let line = if i == 3 {
                // Exactly fill all 20 columns with ANSI color to test pending-wrap edge case.
                "\x1b[32m01234567890123456789\x1b[0m\r\n".to_owned()
            } else {
                format!("\x1b[33mline-{i:02}\x1b[0m\r\n")
            };
            src.process(line.as_bytes());
        }
        src.process(b"LIVE_PROMPT>");

        let bytes = serialize_screen_with_scrollback(&mut src);
        assert_eq!(
            src.screen().scrollback(),
            0,
            "source parser must be restored to live offset 0"
        );

        let mut dst = crate::vt::parser(5, 20, 200);
        dst.process(&bytes);
        assert_eq!(dst.screen().contents(), src.screen().contents());
        assert_eq!(
            dst.screen().cursor_position(),
            src.screen().cursor_position()
        );

        // Verify scrollback history was reconstructed with matching line count, text, and color.
        src.screen_mut().set_scrollback(usize::MAX);
        let expected_sb = src.screen().scrollback();
        src.screen_mut().set_scrollback(0);
        dst.screen_mut().set_scrollback(usize::MAX);
        assert_eq!(dst.screen().scrollback(), expected_sb);
        assert!(
            dst.screen().contents().contains("line-01"),
            "oldest scrollback line missing: {:?}",
            dst.screen().contents()
        );
        assert!(
            dst.screen().contents().contains("01234567890123456789"),
            "full-width colored scrollback line missing: {:?}",
            dst.screen().contents()
        );
        let colored = dst.screen().cell(2, 0).expect("row 2 col 0");
        assert_eq!(colored.fgcolor(), vt100::Color::Idx(2));
    }

    #[test]
    fn screen_state_formatted_replays_short_scrollback_less_than_viewport() {
        let mut src = crate::vt::parser(6, 20, 200);
        for i in 1..=8 {
            src.process(format!("short-{i}\r\n").as_bytes());
        }
        src.process(b"bottom");

        let bytes = serialize_screen_with_scrollback(&mut src);
        let mut dst = crate::vt::parser(6, 20, 200);
        dst.process(&bytes);
        assert_eq!(dst.screen().contents(), src.screen().contents());

        src.screen_mut().set_scrollback(usize::MAX);
        let expected_sb = src.screen().scrollback();
        src.screen_mut().set_scrollback(0);
        dst.screen_mut().set_scrollback(usize::MAX);
        assert_eq!(dst.screen().scrollback(), expected_sb);
        assert!(dst.screen().contents().contains("short-1"));
    }

    #[test]
    fn screen_state_formatted_preserves_alternate_screen_and_sgr_mouse_mode() {
        let mut src = crate::vt::parser(10, 40, 200);
        src.process(b"primary output\r\n");
        src.process(b"\x1b[?1049h\x1b[?1000h\x1b[?1006h\x1b[?1hALT_CONTENT");

        let bytes = serialize_screen_with_scrollback(&mut src);
        let mut dst = crate::vt::parser(10, 40, 200);
        dst.process(&bytes);

        assert!(dst.screen().alternate_screen());
        assert!(dst.screen().application_cursor());
        assert_eq!(
            dst.screen().mouse_protocol_mode(),
            vt100::MouseProtocolMode::PressRelease
        );
        assert_eq!(
            dst.screen().mouse_protocol_encoding(),
            vt100::MouseProtocolEncoding::Sgr
        );
        assert!(dst.screen().contents().contains("ALT_CONTENT"));
    }

    #[test]
    fn sanitize_inherited_hrn_env_strips_privileged_and_keeps_config_profile() {
        let mut cmd = CommandBuilder::new("echo");
        cmd.env("HRN_HUB_ADMIN", "1");
        cmd.env("HRN_MUX_ADMIN_TOKEN", "admin-secret");
        cmd.env("hrn_ws_token", "ws-secret");
        cmd.env("HRN_HOOK_TOKEN", "hook-secret");
        cmd.env("HRN_TAB_ID", "parent-tab");
        cmd.env("HRN_CONFIG", "/etc/hrn/config.toml");
        cmd.env("HRN_PROFILE", "work");
        cmd.env("UNRELATED_VAR", "keep");

        sanitize_inherited_hrn_env(&mut cmd);

        let get = |name: &str| {
            cmd.iter_full_env_as_str()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.to_owned())
        };
        assert_eq!(get("HRN_HUB_ADMIN"), None);
        assert_eq!(get("HRN_MUX_ADMIN_TOKEN"), None);
        assert_eq!(get("hrn_ws_token"), None);
        assert_eq!(get("HRN_HOOK_TOKEN"), None);
        assert_eq!(get("HRN_TAB_ID"), None);
        assert_eq!(get("HRN_CONFIG").as_deref(), Some("/etc/hrn/config.toml"));
        assert_eq!(get("HRN_PROFILE").as_deref(), Some("work"));
        assert_eq!(get("UNRELATED_VAR").as_deref(), Some("keep"));
    }

    #[test]
    fn explicit_config_env_reinjects_allowed_child_hrn_tokens() {
        let mut cfg = PtyPaneConfig::new("echo", std::env::temp_dir());
        cfg.env
            .insert("HRN_TAB_ID".to_owned(), "tab-child".to_owned());
        cfg.env
            .insert("HRN_HOOK_TOKEN".to_owned(), "child-hook-tok".to_owned());
        let cmd = build_pane_command(&cfg);
        let get = |name: &str| {
            cmd.iter_full_env_as_str()
                .find(|(k, _)| *k == name)
                .map(|(_, v)| v.to_owned())
        };
        assert_eq!(get("HRN_TAB_ID").as_deref(), Some("tab-child"));
        assert_eq!(get("HRN_HOOK_TOKEN").as_deref(), Some("child-hook-tok"));
    }
}
