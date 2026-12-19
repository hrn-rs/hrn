//! Structured protocol tab runtime and backend factory (`HrnAcp`, `CodexAppServer`, and
//! W4 backends `ClaudeStreamJson` / `AgyAcp`).

use crate::drivers::{resolve_agy_binary, resolve_claude_binary, resolve_native_codex_binary};
use crate::host::MuxHost;
use hrn_agents::{
    AgentSession, AgentSessionUpdate, AgyAcpLaunchConfig, AgyAcpSession,
    ClaudeStreamJsonLaunchConfig, ClaudeStreamJsonSession, CodexAppServerLaunchConfig,
    CodexAppServerSession, HrnAcpLaunchConfig, HrnAcpSession,
};
use hrn_edge_ipc::{
    AgentDriverKind, StructuredProtocol, TabAttention, TabEvent, TabEventEnvelope, TabStatus,
    TabTransport,
};
use hrn_edge_proc::{ProcessJob, resolve_on_path};
use hrn_edge_rt::lock_unpoisoned;
use hrn_kernel::{ApprovalDecision, ApprovalRequest, AskRequest, HrnError, Result};
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc};

/// Per-tab live broadcast capacity for typed [`TabEventEnvelope`] streams (isolated from the
/// global 512-slot `MuxEvent` bus so streaming deltas never cause global lag).
pub(crate) const TAB_EVENT_LIVE_CAPACITY: usize = 512;

/// Default auto-deny timeout for unanswered approvals when zero UI subscribers are attached to
/// a tab's event stream (15 minutes; override with `HRN_APPROVAL_TIMEOUT_SECS`).
const DEFAULT_UNATTACHED_APPROVAL_TIMEOUT_SECS: u64 = 15 * 60;

/// Maximum remembered `client_msg_id` entries per tab for optimistic-send idempotency.
const MAX_SEEN_CLIENT_MSG_IDS: usize = 64;

/// Resolved approval / ask ids remembered per tab so a retried answer is recognised.
const MAX_RESOLVED_PROMPT_IDS: usize = 64;

/// Maximum in-flight `ToolStart` timestamps remembered per tab for `ToolDone.duration_ms`.
const MAX_TRACKED_TOOL_TIMERS: usize = 256;

/// Whether an approval / ask answer is new, a repeat of the recorded one, or a different one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PromptClaim {
    New,
    Same,
    Different,
}

fn claim_resolved<T: PartialEq + Clone>(
    log: &Mutex<VecDeque<(String, T)>>,
    id: &str,
    answer: &T,
) -> PromptClaim {
    let mut log = lock_unpoisoned(log);
    if let Some((_, prev)) = log.iter().find(|(seen, _)| seen == id) {
        return if prev == answer {
            PromptClaim::Same
        } else {
            PromptClaim::Different
        };
    }
    if log.len() >= MAX_RESOLVED_PROMPT_IDS {
        log.pop_front();
    }
    log.push_back((id.to_owned(), answer.clone()));
    PromptClaim::New
}

/// Runtime state attached to a `TabBacking::Structured` tab.
pub(crate) struct StructuredTabRuntime {
    pub(crate) session: Arc<dyn AgentSession>,
    pub(crate) live_tx: broadcast::Sender<TabEventEnvelope>,
    pub(crate) generation: AtomicU64,
    pub(crate) text_buf: Mutex<String>,
    pub(crate) thinking_buf: Mutex<String>,
    pub(crate) pending_approvals: Mutex<HashMap<String, ApprovalRequest>>,
    pub(crate) pending_asks: Mutex<HashMap<String, AskRequest>>,
    pub(crate) seen_client_msg_ids: Mutex<VecDeque<String>>,
    resolved_approvals: Mutex<VecDeque<(String, ApprovalDecision)>>,
    resolved_asks: Mutex<VecDeque<(String, Option<serde_json::Value>)>>,
    running_turn: Mutex<Option<String>>,
    tool_started_at: Mutex<HashMap<String, Instant>>,
    last_context_window: Mutex<Option<(Option<String>, u64)>>,
    turn_context_used: Mutex<Option<u64>>,
}

impl StructuredTabRuntime {
    /// Construct runtime state for a newly spawned [`AgentSession`] at `generation`.
    pub(crate) fn new(session: Arc<dyn AgentSession>, generation: u64) -> Self {
        let (live_tx, _) = broadcast::channel(TAB_EVENT_LIVE_CAPACITY);
        Self {
            session,
            live_tx,
            generation: AtomicU64::new(generation),
            text_buf: Mutex::new(String::new()),
            thinking_buf: Mutex::new(String::new()),
            pending_approvals: Mutex::new(HashMap::new()),
            pending_asks: Mutex::new(HashMap::new()),
            seen_client_msg_ids: Mutex::new(VecDeque::new()),
            resolved_approvals: Mutex::new(VecDeque::new()),
            resolved_asks: Mutex::new(VecDeque::new()),
            running_turn: Mutex::new(None),
            tool_started_at: Mutex::new(HashMap::new()),
            last_context_window: Mutex::new(None),
            turn_context_used: Mutex::new(None),
        }
    }

    /// Current transport generation counter.
    pub(crate) fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Check & record a client-supplied idempotency key; returns `true` if already seen.
    pub(crate) fn record_client_msg_id(&self, id: &str) -> bool {
        let mut seen = lock_unpoisoned(&self.seen_client_msg_ids);
        if seen.iter().any(|existing| existing == id) {
            return true;
        }
        if seen.len() >= MAX_SEEN_CLIENT_MSG_IDS {
            seen.pop_front();
        }
        seen.push_back(id.to_owned());
        false
    }

    /// Number of currently unanswered approval prompts.
    pub(crate) fn pending_approval_count(&self) -> usize {
        lock_unpoisoned(&self.pending_approvals).len()
    }

    /// Record a newly arrived approval prompt.
    pub(crate) fn insert_pending_approval(&self, req: ApprovalRequest) {
        lock_unpoisoned(&self.pending_approvals).insert(req.id.clone(), req);
    }

    /// Remove an answered/cancelled approval prompt.
    pub(crate) fn remove_pending_approval(&self, id: &str) -> bool {
        lock_unpoisoned(&self.pending_approvals)
            .remove(id)
            .is_some()
    }

    /// Check whether an approval prompt `id` is still unanswered.
    pub(crate) fn is_approval_pending(&self, id: &str) -> bool {
        lock_unpoisoned(&self.pending_approvals).contains_key(id)
    }

    /// Record `decision` for approval `id` unless the id was already resolved.
    pub(crate) fn claim_approval(&self, id: &str, decision: &ApprovalDecision) -> PromptClaim {
        claim_resolved(&self.resolved_approvals, id, decision)
    }

    /// Undo [`Self::claim_approval`] after the backend refused the answer.
    pub(crate) fn forget_approval(&self, id: &str) {
        lock_unpoisoned(&self.resolved_approvals).retain(|(seen, _)| seen != id);
    }

    /// Record `answers` for ask `id` unless the id was already resolved.
    pub(crate) fn claim_ask(&self, id: &str, answers: Option<&serde_json::Value>) -> PromptClaim {
        claim_resolved(&self.resolved_asks, id, &answers.cloned())
    }

    /// Undo [`Self::claim_ask`] after the backend refused the answer.
    pub(crate) fn forget_ask(&self, id: &str) {
        lock_unpoisoned(&self.resolved_asks).retain(|(seen, _)| seen != id);
    }

    /// Whether `turn_id` is the turn currently running on this tab.
    pub(crate) fn is_turn_running(&self, turn_id: &str) -> bool {
        lock_unpoisoned(&self.running_turn).as_deref() == Some(turn_id)
    }

    /// Number of currently unanswered `ask` prompts.
    pub(crate) fn pending_ask_count(&self) -> usize {
        lock_unpoisoned(&self.pending_asks).len()
    }

    /// Record a newly arrived `ask` prompt.
    pub(crate) fn insert_pending_ask(&self, req: AskRequest) {
        lock_unpoisoned(&self.pending_asks).insert(req.id.clone(), req);
    }

    /// Remove an answered/cancelled `ask` prompt.
    pub(crate) fn remove_pending_ask(&self, id: &str) -> bool {
        lock_unpoisoned(&self.pending_asks).remove(id).is_some()
    }

    /// Derive the summary [`TabAttention`] indicator for `TabDto` / Inbox views.
    pub(crate) fn compute_attention(&self, status: TabStatus, stalled: bool) -> TabAttention {
        if self.pending_approval_count() > 0 {
            TabAttention::Approval
        } else if self.pending_ask_count() > 0 {
            TabAttention::Ask
        } else if status == TabStatus::Error {
            TabAttention::Error
        } else if stalled {
            TabAttention::Stalled
        } else {
            TabAttention::None
        }
    }

    /// Append a live text delta into the in-progress assistant prose buffer.
    pub(crate) fn push_text_delta(&self, delta: &str) {
        lock_unpoisoned(&self.text_buf).push_str(delta);
    }

    /// Append a live thinking delta into the in-progress reasoning buffer.
    pub(crate) fn push_thinking_delta(&self, delta: &str) {
        lock_unpoisoned(&self.thinking_buf).push_str(delta);
    }

    /// Whether any live UI client is currently subscribed to this tab's SSE event stream.
    pub(crate) fn has_live_subscribers(&self) -> bool {
        self.live_tx.receiver_count() > 0
    }

    /// Fill daemon-measured fields drivers left empty before an event is persisted:
    /// `ToolDone.duration_ms` from the matching `ToolStart`, and `FileDiff` line counts.
    pub(crate) fn enrich_event(&self, event: &mut TabEvent) {
        match event {
            TabEvent::ToolStart { call_id, .. } => {
                let mut timers = lock_unpoisoned(&self.tool_started_at);
                if timers.len() >= MAX_TRACKED_TOOL_TIMERS
                    && !timers.contains_key(call_id.as_str())
                    && let Some(oldest) = timers
                        .iter()
                        .min_by_key(|(_, at)| **at)
                        .map(|(id, _)| id.clone())
                {
                    timers.remove(&oldest);
                }
                timers.insert(call_id.clone(), Instant::now());
            }
            TabEvent::ToolDone {
                call_id,
                duration_ms,
                ..
            } => {
                let started = lock_unpoisoned(&self.tool_started_at).remove(call_id.as_str());
                if duration_ms.is_none() {
                    *duration_ms = started
                        .map(|at| u64::try_from(at.elapsed().as_millis()).unwrap_or(u64::MAX));
                }
            }
            TabEvent::TurnError { turn_id, .. } => {
                lock_unpoisoned(&self.tool_started_at).clear();
                self.end_turn(turn_id);
            }
            TabEvent::TurnStart { turn_id, .. } => {
                *lock_unpoisoned(&self.turn_context_used) = None;
                *lock_unpoisoned(&self.running_turn) = Some(turn_id.clone());
            }
            TabEvent::ApprovalResolved { id, decision, .. } => {
                let _ = self.claim_approval(id, decision);
            }
            TabEvent::LlmCall {
                model,
                context_window,
                context_used,
                ..
            } => {
                if context_used.is_some() {
                    *lock_unpoisoned(&self.turn_context_used) = *context_used;
                }
                self.fill_context_window(Some(model.as_str()), context_window);
            }
            TabEvent::TurnDone {
                turn_id,
                model,
                context_window,
                context_used,
                ..
            } => {
                lock_unpoisoned(&self.tool_started_at).clear();
                self.end_turn(turn_id);
                let last = lock_unpoisoned(&self.turn_context_used).take();
                if context_used.is_none() {
                    *context_used = last;
                }
                self.fill_context_window(model.as_deref(), context_window);
            }
            TabEvent::FileDiff {
                unified_diff,
                added,
                removed,
                ..
            } if added.is_none() && removed.is_none() => {
                let (a, r) = hrn_edge_ipc::diff_line_counts(unified_diff);
                *added = Some(a);
                *removed = Some(r);
            }
            _ => {}
        }
    }

    fn end_turn(&self, turn_id: &str) {
        let mut running = lock_unpoisoned(&self.running_turn);
        if running.as_deref() == Some(turn_id) {
            *running = None;
        }
    }

    /// Remember a backend-reported window, or fill a missing one from the last window reported
    /// for the same model in this tab, then from the model table.
    fn fill_context_window(&self, model: Option<&str>, context_window: &mut Option<u64>) {
        let model = model
            .map(str::trim)
            .filter(|m| !m.is_empty())
            .map(str::to_owned)
            .or_else(|| self.session.model());
        let mut last = lock_unpoisoned(&self.last_context_window);
        if let Some(window) = *context_window {
            *last = Some((model, window));
            return;
        }
        *context_window = last
            .as_ref()
            .filter(|(seen, _)| seen.is_none() || model.is_none() || *seen == model)
            .map(|(_, window)| *window)
            .or_else(|| {
                model
                    .as_deref()
                    .and_then(hrn_edge_ipc::model_context_window)
            });
    }

    #[cfg(test)]
    pub(crate) fn tracked_tool_timer_count(&self) -> usize {
        lock_unpoisoned(&self.tool_started_at).len()
    }

    /// Take any accumulated streaming assistant prose/thinking buffers for block persistence.
    pub(crate) fn take_accumulated_assistant_block(&self) -> Option<(String, Option<String>)> {
        let text = std::mem::take(&mut *lock_unpoisoned(&self.text_buf));
        let thinking = std::mem::take(&mut *lock_unpoisoned(&self.thinking_buf));
        if text.trim().is_empty() && thinking.trim().is_empty() {
            return None;
        }
        let thinking_opt = (!thinking.trim().is_empty()).then_some(thinking);
        Some((text, thinking_opt))
    }
}

/// Configured auto-deny deadline for unanswered approvals when no UI subscriber is attached.
pub(crate) fn unattached_approval_timeout() -> Duration {
    let secs = std::env::var("HRN_APPROVAL_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|&s| s > 0)
        .unwrap_or(DEFAULT_UNATTACHED_APPROVAL_TIMEOUT_SECS);
    Duration::from_secs(secs)
}

/// Default [`TabTransport`] when `CreateTabRequest.transport` is `None`.
///
/// - `Codex` defaults to `Structured { CodexAppServer }` (verified by P0-1; falls back cleanly to
///   `Pty` if schema probe or launch fails).
/// - `Hrn`, `Claude`, `Agy`, and `Shell` default to `Pty` unless explicitly requested with
///   `transport: Some(TabTransport::Structured { .. })` (preserving interactive `ConPTY` TUI
///   compatibility prior to W5's native structured UI composer).
#[must_use]
pub(crate) const fn default_transport_for_driver(driver: AgentDriverKind) -> TabTransport {
    match driver {
        AgentDriverKind::Codex => TabTransport::Structured {
            protocol: StructuredProtocol::CodexAppServer,
        },
        AgentDriverKind::Hrn
        | AgentDriverKind::Claude
        | AgentDriverKind::Agy
        | AgentDriverKind::Shell => TabTransport::Pty,
    }
}

/// Parameters required to spawn a structured agent backend inside a tab's [`ProcessJob`].
pub(crate) struct StructuredSpawnSpec<'a> {
    pub(crate) worker_id: u64,
    pub(crate) protocol: StructuredProtocol,
    pub(crate) cwd: &'a Path,
    pub(crate) data_dir: &'a Path,
    pub(crate) model: Option<&'a str>,
    pub(crate) system_prompt: Option<&'a str>,
    pub(crate) resume_session_id: Option<&'a str>,
    pub(crate) extra_env: Vec<(String, String)>,
    pub(crate) host: &'a dyn MuxHost,
}

/// Spawn the requested structured backend inside `job`.
pub(crate) async fn spawn_structured_session(
    spec: StructuredSpawnSpec<'_>,
    job: &ProcessJob,
) -> Result<(
    Arc<dyn AgentSession>,
    mpsc::UnboundedReceiver<AgentSessionUpdate>,
)> {
    match spec.protocol {
        StructuredProtocol::HrnAcp => {
            let hrn_exe = spec.host.resolve_self_exe()?;
            let (sess, rx) = HrnAcpSession::spawn(
                spec.worker_id,
                HrnAcpLaunchConfig {
                    hrn_exe,
                    cwd: spec.cwd.to_path_buf(),
                    profile: spec.host.active_profile(),
                    model: spec.model.map(str::to_owned),
                    append_system_prompt: spec.system_prompt.map(str::to_owned),
                    resume_session_id: spec.resume_session_id.map(str::to_owned),
                    extra_env: spec.extra_env,
                },
                job,
            )
            .await?;
            Ok((sess as Arc<dyn AgentSession>, rx))
        }
        StructuredProtocol::CodexAppServer => {
            let (codex_exe, leading_args) = resolve_codex_for_app_server()?;
            let (sess, rx) = CodexAppServerSession::spawn(
                spec.worker_id,
                CodexAppServerLaunchConfig {
                    codex_exe,
                    leading_args,
                    cwd: spec.cwd.to_path_buf(),
                    data_dir: spec.data_dir.to_path_buf(),
                    model: spec.model.map(str::to_owned),
                    developer_instructions: spec.system_prompt.map(str::to_owned),
                    resume_thread_id: spec.resume_session_id.map(str::to_owned),
                    extra_env: spec.extra_env,
                },
                job,
            )
            .await?;
            Ok((sess as Arc<dyn AgentSession>, rx))
        }
        StructuredProtocol::ClaudeStreamJson => {
            let (claude_exe, leading_args) = resolve_claude_for_stream_json();
            let (sess, rx) = ClaudeStreamJsonSession::spawn(
                spec.worker_id,
                ClaudeStreamJsonLaunchConfig {
                    claude_exe,
                    leading_args,
                    cwd: spec.cwd.to_path_buf(),
                    model: spec.model.map(str::to_owned),
                    append_system_prompt: spec.system_prompt.map(str::to_owned),
                    resume_session_id: spec.resume_session_id.map(str::to_owned),
                    launch_model: spec
                        .model
                        .map(str::to_owned)
                        .or_else(|| crate::drivers::claude_settings_model(spec.cwd)),
                    extra_env: spec.extra_env,
                },
                job,
            )
            .await?;
            Ok((sess as Arc<dyn AgentSession>, rx))
        }
        StructuredProtocol::AgyAcp => {
            let (agy_exe, leading_args) = resolve_agy_for_acp()?;
            let (sess, rx) = AgyAcpSession::spawn(
                spec.worker_id,
                AgyAcpLaunchConfig {
                    agy_exe,
                    leading_args,
                    cwd: spec.cwd.to_path_buf(),
                    system_prompt: spec.system_prompt.map(str::to_owned),
                    resume_session_id: spec.resume_session_id.map(str::to_owned),
                    extra_env: spec.extra_env,
                },
                job,
            )
            .await?;
            Ok((sess as Arc<dyn AgentSession>, rx))
        }
        StructuredProtocol::Unknown => Err(HrnError::Config(
            "unknown structured transport protocol".to_owned(),
        )),
    }
}

/// Expected [`StructuredProtocol`] for a given [`AgentDriverKind`], if structured mode is supported.
#[must_use]
pub(crate) const fn structured_protocol_for_driver(
    driver: AgentDriverKind,
) -> Option<StructuredProtocol> {
    match driver {
        AgentDriverKind::Hrn => Some(StructuredProtocol::HrnAcp),
        AgentDriverKind::Codex => Some(StructuredProtocol::CodexAppServer),
        AgentDriverKind::Claude => Some(StructuredProtocol::ClaudeStreamJson),
        AgentDriverKind::Agy => Some(StructuredProtocol::AgyAcp),
        AgentDriverKind::Shell => None,
    }
}

/// Strip the Windows extended-length path prefix (`\\?\`) without wrapping `.cmd`/`.bat` shims
/// in `cmd.exe /C` (Rust `std >= 1.77.2` safely escapes `.cmd`/`.bat` arguments itself; manual
/// `cmd.exe /C` bypasses `BatBadBut` CVE-2024-24576 protection).
fn normalize_windows_exe(path: &Path) -> (PathBuf, Vec<String>) {
    (strip_windows_extended_prefix(path), Vec::new())
}

/// Resolve native `codex.exe` first, falling back to the npm shim on `PATH` when the vendored
/// directory layout changes between upstream releases.
pub(crate) fn resolve_codex_for_app_server() -> Result<(PathBuf, Vec<String>)> {
    if let Ok(native) = resolve_native_codex_binary() {
        return Ok(normalize_windows_exe(Path::new(&native)));
    }
    if let Some(shim) = resolve_on_path("codex") {
        return Ok(normalize_windows_exe(&shim));
    }
    Err(HrnError::Config(
        "could not locate `codex` binary on PATH or npm vendor directory".to_owned(),
    ))
}

fn resolve_claude_for_stream_json() -> (PathBuf, Vec<String>) {
    normalize_windows_exe(Path::new(&resolve_claude_binary()))
}

fn resolve_agy_for_acp() -> Result<(PathBuf, Vec<String>)> {
    let raw = resolve_agy_binary()?;
    Ok(normalize_windows_exe(Path::new(&raw)))
}

pub(crate) fn strip_windows_extended_prefix(path: &Path) -> PathBuf {
    #[cfg(windows)]
    {
        if let Some(raw) = path.to_str()
            && let Some(stripped) = raw.strip_prefix(r"\\?\")
        {
            return PathBuf::from(stripped);
        }
    }
    path.to_path_buf()
}

/// Render a concise ANSI mirror chunk for a tab's read-only `VirtualPane` so `hrn mux screen`
/// and legacy PTY-oriented previews remain readable on `Structured` tabs.
#[must_use]
pub(crate) fn format_event_for_virtual_pane(event: &TabEvent) -> Option<String> {
    match event {
        TabEvent::TurnStart { user_text, .. } if !user_text.trim().is_empty() => {
            Some(format!("\n\x1b[1;32m❯\x1b[0m {user_text}\n"))
        }
        TabEvent::TextDelta { delta, .. } if !delta.is_empty() => Some(delta.clone()),
        TabEvent::ToolStart { name, .. } => Some(format!("\n\x1b[33m● {name}\x1b[0m\n")),
        TabEvent::ToolDone { name, is_error, .. } => {
            let color = if *is_error { "31" } else { "32" };
            let label = if *is_error { "failed" } else { "ok" };
            Some(format!("\x1b[{color}m  └ {name} ({label})\x1b[0m\n"))
        }
        TabEvent::ApprovalRequested { request } => Some(format!(
            "\n\x1b[1;33m? Approve {}: {}\x1b[0m\n",
            request.tool_name, request.summary
        )),
        TabEvent::TurnDone { .. } => Some("\n".to_owned()),
        TabEvent::TurnError { code, message, .. } => {
            Some(format!("\n\x1b[1;31m! [{code}] {message}\x1b[0m\n"))
        }
        TabEvent::Diagnostic { message, .. } => {
            Some(format!("\n\x1b[33m[diag] {message}\x1b[0m\n"))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_windows_exe_never_wraps_cmd_or_bat_in_cmd_exe() {
        for raw in [
            r"C:\npm\codex.cmd",
            r"C:\npm\CLAUDE.CMD",
            r"C:\tools\agy.bat",
            r"\\?\C:\npm\claude.cmd",
        ] {
            let (exe, leading) = normalize_windows_exe(Path::new(raw));
            assert_ne!(
                exe.file_name()
                    .and_then(|n| n.to_str())
                    .map(str::to_ascii_lowercase),
                Some("cmd.exe".to_owned()),
                "must never wrap `{raw}` in cmd.exe"
            );
            assert!(
                leading.is_empty(),
                "must not prepend /C wrapper args for `{raw}`: {leading:?}"
            );
        }
        #[cfg(windows)]
        {
            let (exe, _) = normalize_windows_exe(Path::new(r"\\?\C:\npm\claude.cmd"));
            assert_eq!(exe, PathBuf::from(r"C:\npm\claude.cmd"));
        }
    }

    #[cfg(windows)]
    #[test]
    fn cmd_shim_spawn_does_not_execute_injected_metacharacters() {
        let dir = std::env::temp_dir().join(format!("hrn-cmd-shim-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let shim = dir.join("echo_arg.cmd");
        let marker = dir.join("injected.txt");
        std::fs::write(&shim, "@echo off\r\necho %1\r\n").expect("write shim");

        let (exe, leading) = normalize_windows_exe(&shim);
        let payload = format!("safe & echo INJECTED > \"{}\"", marker.display());
        let output = std::process::Command::new(exe)
            .args(leading)
            .arg(payload)
            .output()
            .expect("spawn shim");
        assert!(
            !marker.exists(),
            "metacharacter injection executed! stdout={:?} stderr={:?}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
