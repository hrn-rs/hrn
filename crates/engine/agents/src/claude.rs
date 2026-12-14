//! Daemon-managed `claude -p --input-format stream-json --output-format stream-json` structured
//! session backend (`ClaudeStreamJson`), verified empirically against `claude 2.1.341`.
//!
//! Safety invariants enforced by construction:
//! - Single long-lived child process inside a `ProcessJob` (never spawns per-turn processes).
//! - Continuous non-blocking stdout/stderr reader tasks prevent Windows pipe deadlocks while
//!   awaiting user approval on `can_use_tool`.
//! - Strictly UTF-8 (no BOM) with `\n` line terminators (never `\r\n`).
//! - `cancel()` immediately replies `deny` (`interrupt: true`) to every open `can_use_tool`
//!   request BEFORE sending the `interrupt` control request, keeping the process alive.
//! - `cli_session_id` is refreshed from every `system/init` (and `result`) message, including
//!   after `--resume`.

use crate::diff::{render_structured_patch, synth_unified_diff};
use crate::env::apply_sanitized_worker_env;
use crate::rpc::read_ndjson_line;
use crate::session::{AgentSession, AgentSessionUpdate, claude_image_block, image_prompt_blocks};
use crate::supervise::StderrRing;
use hrn_edge_ipc::{
    BackendCaps, DiagnosticSeverity, DiffState, PromptImage, StructuredProtocol, TabEvent,
    TabSessionActionRequest, TabStatus, ToolStatus, launch_aware_context_window,
};
use hrn_edge_proc::{ProcessJob, query_child_rss_bytes};
use hrn_edge_rt::lock_unpoisoned;
use hrn_kernel::{
    ApprovalDecision, ApprovalGrantScope, ApprovalRequest, BoxFuture, DEFAULT_PHASE, HrnError,
    Result, TodoItem, TodoPhase, TodoStatus, Usage, turn_error_code,
};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::{mpsc, oneshot};

const INIT_TIMEOUT: Duration = Duration::from_secs(20);
/// Base64 of this many bytes stays under the API's 5 MB image limit.
const MAX_INLINE_IMAGE_BYTES: u64 = 3_750_000;
const INTERRUPT_TIMEOUT: Duration = Duration::from_secs(10);
const STDERR_RING_LINES: usize = 48;
const STDERR_LINE_CHARS: usize = 512;

/// Launch configuration for spawning a long-lived `claude` `stream-json` structured tab session.
#[derive(Clone, Debug)]
pub struct ClaudeStreamJsonLaunchConfig {
    /// Executable path (`claude.exe` or `cmd.exe` when wrapping a `.cmd` shim on Windows).
    pub claude_exe: PathBuf,
    /// Optional leading arguments before Claude CLI flags (e.g. `["/C", "claude.cmd"]`).
    pub leading_args: Vec<String>,
    /// Working directory for the tab.
    pub cwd: PathBuf,
    /// Optional model override (`--model`).
    pub model: Option<String>,
    /// Optional role system prompt appended via `--append-system-prompt`.
    pub append_system_prompt: Option<String>,
    /// Optional Claude session UUID to resume via `--resume`.
    pub resume_session_id: Option<String>,
    /// Model the tab was launched with (`model`, else the Claude settings `model`), used only
    /// to pick the context window before Claude reports one (e.g. `opus[1m]`).
    pub launch_model: Option<String>,
    /// Explicit per-tab environment variables (`HRN_TAB_ID`, `HRN_TAB_TOKEN`, `HRN_TOOL_SOCK`, ...).
    pub extra_env: Vec<(String, String)>,
}

/// Build the verified CLI argument list for `claude -p` bidirectional `stream-json` mode.
#[must_use]
pub fn build_claude_stream_json_args(cfg: &ClaudeStreamJsonLaunchConfig) -> Vec<String> {
    let mut args = cfg.leading_args.clone();
    args.extend([
        "-p".to_owned(),
        "--input-format".to_owned(),
        "stream-json".to_owned(),
        "--output-format".to_owned(),
        "stream-json".to_owned(),
        "--verbose".to_owned(),
        "--include-partial-messages".to_owned(),
        "--replay-user-messages".to_owned(),
        "--permission-prompts".to_owned(),
        "host".to_owned(),
        "--permission-prompt-tool".to_owned(),
        "stdio".to_owned(),
    ]);
    if let Some(model) = cfg
        .model
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        args.push("--model".to_owned());
        args.push(model.to_owned());
    }
    if let Some(sid) = cfg
        .resume_session_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        args.push("--resume".to_owned());
        args.push(sid.to_owned());
    }
    if let Some(sp) = cfg
        .append_system_prompt
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        args.push("--append-system-prompt".to_owned());
        args.push(sp.to_owned());
    }
    args
}

struct PendingClaudeApproval {
    original_input: Value,
}

struct ClaudeInner {
    stdin_tx: mpsc::UnboundedSender<String>,
    child: Arc<tokio::sync::Mutex<Option<tokio::process::Child>>>,
    session_id: Mutex<Option<String>>,
    model: Mutex<Option<String>>,
    launch_model: Option<String>,
    last_request_context: Mutex<Option<u64>>,
    active_turn_id: Mutex<Option<String>>,
    turn_seq: AtomicU64,
    ctrl_seq: AtomicU64,
    pending_controls: Mutex<HashMap<String, oneshot::Sender<Result<Value>>>>,
    pending_approvals: Mutex<HashMap<String, PendingClaudeApproval>>,
    seen_tool_use_ids: Mutex<HashSet<String>>,
    tool_names: Mutex<HashMap<String, String>>,
    edit_inputs: Mutex<HashMap<String, Value>>,
    stderr_ring: Mutex<StderrRing>,
    updates_tx: mpsc::UnboundedSender<AgentSessionUpdate>,
}

/// Structured [`AgentSession`] backed by a long-lived `claude -p --input-format stream-json`
/// worker process.
pub struct ClaudeStreamJsonSession {
    inner: Arc<ClaudeInner>,
}

impl ClaudeStreamJsonSession {
    /// Spawn a long-lived `claude` `stream-json` worker inside `job`, complete the `initialize`
    /// control handshake, and return the live session handle plus update stream.
    pub async fn spawn(
        _worker_id: u64,
        cfg: ClaudeStreamJsonLaunchConfig,
        job: &ProcessJob,
    ) -> Result<(Arc<Self>, mpsc::UnboundedReceiver<AgentSessionUpdate>)> {
        let args = build_claude_stream_json_args(&cfg);
        let mut cmd = Command::new(&cfg.claude_exe);
        cmd.args(&args)
            .current_dir(&cfg.cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(windows)]
        {
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            cmd.creation_flags(CREATE_NO_WINDOW);
        }
        apply_sanitized_worker_env(&mut cmd, &cfg.extra_env);

        let mut child = cmd.spawn().map_err(|e| {
            HrnError::Io(format!(
                "spawn claude stream-json worker `{}`: {e}",
                cfg.claude_exe.display()
            ))
        })?;
        if let Some(pid) = child.id()
            && let Err(err) = job.assign_pid(pid)
        {
            let _ = child.kill().await;
            return Err(err.into());
        }

        let Some(stdin) = child.stdin.take() else {
            return Err(HrnError::Io(
                "claude stream-json child stdin was not piped".to_owned(),
            ));
        };
        let Some(stdout) = child.stdout.take() else {
            return Err(HrnError::Io(
                "claude stream-json child stdout was not piped".to_owned(),
            ));
        };
        let stderr = child.stderr.take();

        let (stdin_tx, stdin_rx) = mpsc::unbounded_channel::<String>();
        spawn_lf_ndjson_writer(stdin, stdin_rx);

        let (updates_tx, updates_rx) = mpsc::unbounded_channel::<AgentSessionUpdate>();
        let inner = Arc::new(ClaudeInner {
            stdin_tx,
            child: Arc::new(tokio::sync::Mutex::new(Some(child))),
            session_id: Mutex::new(cfg.resume_session_id.clone()),
            model: Mutex::new(cfg.model.clone()),
            launch_model: cfg.launch_model.clone().or_else(|| cfg.model.clone()),
            last_request_context: Mutex::new(None),
            active_turn_id: Mutex::new(None),
            turn_seq: AtomicU64::new(1),
            ctrl_seq: AtomicU64::new(1),
            pending_controls: Mutex::new(HashMap::new()),
            pending_approvals: Mutex::new(HashMap::new()),
            seen_tool_use_ids: Mutex::new(HashSet::new()),
            tool_names: Mutex::new(HashMap::new()),
            edit_inputs: Mutex::new(HashMap::new()),
            stderr_ring: Mutex::new(StderrRing::new(STDERR_RING_LINES, STDERR_LINE_CHARS)),
            updates_tx,
        });

        if let Some(stderr_pipe) = stderr {
            let err_inner = Arc::clone(&inner);
            tokio::spawn(async move {
                let mut reader = BufReader::new(stderr_pipe);
                while let Ok(Some(line)) = read_ndjson_line(&mut reader).await {
                    lock_unpoisoned(&err_inner.stderr_ring).push(&line);
                }
            });
        }

        let read_inner = Arc::clone(&inner);
        tokio::spawn(run_claude_stdout_pump(read_inner, stdout));

        // Complete the mandatory `initialize` control handshake before exposing the session.
        if let Err(err) =
            send_control_request(&inner, json!({ "subtype": "initialize" }), INIT_TIMEOUT).await
        {
            let sess = Self { inner };
            let _ = sess.shutdown().await;
            return Err(err);
        }

        let _ = inner.updates_tx.send(AgentSessionUpdate::Metadata {
            title: None,
            model: cfg.model,
            cli_session_id: cfg.resume_session_id,
            capabilities: Some(claude_caps()),
        });
        let _ = inner
            .updates_tx
            .send(AgentSessionUpdate::Status(TabStatus::Idle));

        Ok((Arc::new(Self { inner }), updates_rx))
    }
}

/// Capabilities advertised by [`ClaudeStreamJsonSession`].
#[must_use]
pub fn claude_caps() -> BackendCaps {
    BackendCaps {
        structured: true,
        streaming_thinking: true,
        tool_approvals: true,
        images: true,
        switch_to_pty: true,
        ..BackendCaps::default()
    }
}

fn spawn_lf_ndjson_writer(
    mut stdin: tokio::process::ChildStdin,
    mut rx: mpsc::UnboundedReceiver<String>,
) {
    tokio::spawn(async move {
        while let Some(line) = rx.recv().await {
            // Strictly UTF-8 without BOM and single `\n` terminator (never `\r\n`).
            let clean = line.trim_end_matches(['\r', '\n']);
            if stdin.write_all(clean.as_bytes()).await.is_err() {
                break;
            }
            if stdin.write_all(b"\n").await.is_err() {
                break;
            }
            if stdin.flush().await.is_err() {
                break;
            }
        }
        let _ = stdin.shutdown().await;
    });
}

fn write_json_line(inner: &ClaudeInner, payload: &Value) -> Result<()> {
    let serialized = serde_json::to_string(payload)?;
    inner
        .stdin_tx
        .send(serialized)
        .map_err(|_| HrnError::Io("claude stream-json stdin channel closed".to_owned()))
}

async fn send_control_request(
    inner: &ClaudeInner,
    request: Value,
    timeout: Duration,
) -> Result<Value> {
    let seq = inner.ctrl_seq.fetch_add(1, Ordering::Relaxed);
    let req_id = format!("ctrl-{seq}");
    let (tx, rx) = oneshot::channel();
    lock_unpoisoned(&inner.pending_controls).insert(req_id.clone(), tx);
    let frame = json!({
        "type": "control_request",
        "request_id": req_id,
        "request": request,
    });
    if let Err(err) = write_json_line(inner, &frame) {
        lock_unpoisoned(&inner.pending_controls).remove(&req_id);
        return Err(err);
    }
    let result = tokio::time::timeout(timeout, rx).await;
    match result {
        Ok(Ok(Ok(val))) => Ok(val),
        Ok(Ok(Err(err))) => Err(err),
        Ok(Err(_)) => Err(HrnError::Io(format!(
            "claude stream-json closed while awaiting control response `{req_id}`"
        ))),
        Err(_) => {
            lock_unpoisoned(&inner.pending_controls).remove(&req_id);
            Err(HrnError::Io(format!(
                "claude stream-json timed out awaiting control response `{req_id}`"
            )))
        }
    }
}

async fn run_claude_stdout_pump(inner: Arc<ClaudeInner>, stdout: tokio::process::ChildStdout) {
    let mut reader = BufReader::new(stdout);
    while let Ok(Some(line)) = read_ndjson_line(&mut reader).await {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        match serde_json::from_str::<Value>(trimmed) {
            Ok(msg) => handle_claude_message(&inner, &msg),
            Err(err) => {
                lock_unpoisoned(&inner.stderr_ring).push(&format!("non-json stdout: {err}"));
            }
        }
    }

    // Flush any remaining control waiters and pending approvals on unexpected EOF.
    let waiters: Vec<_> = lock_unpoisoned(&inner.pending_controls).drain().collect();
    for (_, tx) in waiters {
        let _ = tx.send(Err(HrnError::Io(
            "claude stream-json worker exited".to_owned(),
        )));
    }
    let code = {
        let mut child_guard = inner.child.lock().await;
        match child_guard.as_mut() {
            Some(child) => child.wait().await.ok().and_then(|s| s.code()),
            None => None,
        }
    };
    if code.unwrap_or(0) != 0
        && let Some(stderr_tail) = lock_unpoisoned(&inner.stderr_ring).drain_joined()
    {
        emit_claude_event(
            &inner,
            None,
            TabEvent::Diagnostic {
                severity: DiagnosticSeverity::Warning,
                message: format!("claude stream-json stderr:\n{stderr_tail}"),
                artifact: None,
            },
        );
    }
    let _ = inner.updates_tx.send(AgentSessionUpdate::Exited { code });
}

fn emit_claude_event(inner: &ClaudeInner, turn_id: Option<String>, event: TabEvent) {
    let resolved_turn = turn_id.or_else(|| lock_unpoisoned(&inner.active_turn_id).clone());
    let _ = inner.updates_tx.send(AgentSessionUpdate::Event {
        turn_id: resolved_turn,
        step_id: None,
        sub_id: None,
        event,
        replaying: false,
    });
}

fn handle_claude_message(inner: &ClaudeInner, msg: &Value) {
    let msg_type = msg.get("type").and_then(Value::as_str).unwrap_or("");
    record_request_context(inner, msg_type, msg);
    match msg_type {
        "control_response" => handle_control_response(inner, msg),
        "control_request" => handle_control_request(inner, msg),
        "system" => handle_system_message(inner, msg),
        "stream_event" => handle_stream_event(inner, msg),
        "assistant" => handle_assistant_message(inner, msg),
        "user" => handle_user_message(inner, msg),
        "result" => handle_result_message(inner, msg),
        _ => {}
    }
}

/// Remember the prompt size of the latest top-level API request; subagent traffic carries a
/// `parent_tool_use_id` and runs in its own context.
fn record_request_context(inner: &ClaudeInner, msg_type: &str, msg: &Value) {
    if msg.get("parent_tool_use_id").is_some_and(|p| !p.is_null()) {
        return;
    }
    let usage = match msg_type {
        "assistant" => msg.get("message").and_then(|m| m.get("usage")),
        "stream_event" => msg
            .get("event")
            .filter(|ev| ev.get("type").and_then(Value::as_str) == Some("message_start"))
            .and_then(|ev| ev.get("message"))
            .and_then(|m| m.get("usage")),
        _ => None,
    };
    if let Some(used) = usage.and_then(request_context_tokens) {
        *lock_unpoisoned(&inner.last_request_context) = Some(used);
    }
}

fn request_context_tokens(usage: &Value) -> Option<u64> {
    let field = |k: &str| usage.get(k).and_then(Value::as_u64);
    Some(
        field("input_tokens")?
            .saturating_add(field("cache_read_input_tokens").unwrap_or(0))
            .saturating_add(field("cache_creation_input_tokens").unwrap_or(0)),
    )
}

fn handle_control_response(inner: &ClaudeInner, msg: &Value) {
    let Some(resp) = msg.get("response") else {
        return;
    };
    let Some(req_id) = resp.get("request_id").and_then(Value::as_str) else {
        return;
    };
    let Some(tx) = lock_unpoisoned(&inner.pending_controls).remove(req_id) else {
        return;
    };
    let subtype = resp.get("subtype").and_then(Value::as_str).unwrap_or("");
    if subtype == "error" {
        let err_msg = resp
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("claude control request failed")
            .to_owned();
        let _ = tx.send(Err(HrnError::Io(err_msg)));
    } else {
        let payload = resp.get("response").cloned().unwrap_or(Value::Null);
        let _ = tx.send(Ok(payload));
    }
}

fn handle_control_request(inner: &ClaudeInner, msg: &Value) {
    let Some(req_id) = msg.get("request_id").and_then(Value::as_str) else {
        return;
    };
    let Some(request) = msg.get("request") else {
        return;
    };
    let subtype = request.get("subtype").and_then(Value::as_str).unwrap_or("");
    if subtype != "can_use_tool" {
        let _ = write_json_line(
            inner,
            &json!({
                "type": "control_response",
                "response": {
                    "subtype": "error",
                    "request_id": req_id,
                    "error": format!("unsupported host control subtype `{subtype}`"),
                }
            }),
        );
        return;
    }

    let tool_name = request
        .get("tool_name")
        .and_then(Value::as_str)
        .unwrap_or("tool")
        .to_owned();
    let call_id = request
        .get("tool_use_id")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let input = request.get("input").cloned().unwrap_or_else(|| json!({}));
    let reason = request
        .get("decision_reason")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let summary = summarize_claude_tool_input(&tool_name, &input);
    let targets = extract_claude_tool_targets(&input);
    let session_id = lock_unpoisoned(&inner.session_id)
        .clone()
        .unwrap_or_default();

    lock_unpoisoned(&inner.pending_approvals).insert(
        req_id.to_owned(),
        PendingClaudeApproval {
            original_input: input,
        },
    );

    emit_claude_event(
        inner,
        None,
        TabEvent::ApprovalRequested {
            request: ApprovalRequest {
                id: req_id.to_owned(),
                session_id,
                call_id,
                tool_name,
                summary,
                diff: None,
                reason,
                targets,
                choices: vec![ApprovalGrantScope::Once],
                tier: None,
                expires_at_ms: None,
            },
        },
    );
}

fn handle_system_message(inner: &ClaudeInner, msg: &Value) {
    let subtype = msg.get("subtype").and_then(Value::as_str).unwrap_or("");
    if subtype != "init" {
        return;
    }
    // Refresh `cli_session_id` from EVERY `system/init` message (including after `--resume`).
    let sid = msg
        .get("session_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let model = msg
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    if let Some(ref s) = sid {
        *lock_unpoisoned(&inner.session_id) = Some(s.clone());
    }
    if let Some(ref m) = model {
        *lock_unpoisoned(&inner.model) = Some(m.clone());
    }
    if sid.is_some() || model.is_some() {
        let _ = inner.updates_tx.send(AgentSessionUpdate::Metadata {
            title: None,
            model,
            cli_session_id: sid,
            capabilities: Some(claude_caps()),
        });
    }
}

fn handle_stream_event(inner: &ClaudeInner, msg: &Value) {
    let Some(ev) = msg.get("event") else {
        return;
    };
    let ev_type = ev.get("type").and_then(Value::as_str).unwrap_or("");
    if ev_type != "content_block_delta" {
        return;
    }
    let block_id = ev
        .get("index")
        .and_then(Value::as_u64)
        .map(|i| format!("blk-{i}"));
    let Some(delta) = ev.get("delta") else {
        return;
    };
    match delta.get("type").and_then(Value::as_str).unwrap_or("") {
        "text_delta" => {
            if let Some(text) = delta.get("text").and_then(Value::as_str)
                && !text.is_empty()
            {
                emit_claude_event(
                    inner,
                    None,
                    TabEvent::TextDelta {
                        delta: text.to_owned(),
                        block_id,
                    },
                );
            }
        }
        "thinking_delta" => {
            if let Some(thinking) = delta.get("thinking").and_then(Value::as_str)
                && !thinking.is_empty()
            {
                emit_claude_event(
                    inner,
                    None,
                    TabEvent::ThinkingDelta {
                        delta: thinking.to_owned(),
                        block_id,
                    },
                );
            }
        }
        _ => {}
    }
}

fn handle_assistant_message(inner: &ClaudeInner, msg: &Value) {
    let Some(content) = msg
        .get("message")
        .and_then(|m| m.get("content"))
        .and_then(Value::as_array)
    else {
        return;
    };
    for block in content {
        if block.get("type").and_then(Value::as_str) != Some("tool_use") {
            continue;
        }
        let call_id = block
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        if call_id.is_empty() {
            continue;
        }
        let inserted = lock_unpoisoned(&inner.seen_tool_use_ids).insert(call_id.clone());
        if !inserted {
            continue;
        }
        let name = block
            .get("name")
            .and_then(Value::as_str)
            .unwrap_or("tool")
            .to_owned();
        let args = block.get("input").cloned().unwrap_or_else(|| json!({}));
        lock_unpoisoned(&inner.tool_names).insert(call_id.clone(), name.clone());
        if is_claude_edit_tool(&name) {
            lock_unpoisoned(&inner.edit_inputs).insert(call_id.clone(), args.clone());
        }
        if name == "TodoWrite"
            && let Some(phases) = parse_claude_todo_write(&args)
        {
            emit_claude_event(inner, None, TabEvent::TodosUpdated { phases });
        }
        emit_claude_event(
            inner,
            None,
            TabEvent::ToolStart {
                call_id: call_id.clone(),
                name,
                arguments: args.to_string(),
            },
        );
        emit_claude_event(
            inner,
            None,
            TabEvent::ToolUpdate {
                call_id,
                status: ToolStatus::Running,
                title: None,
                kind: None,
            },
        );
    }
}

fn handle_user_message(inner: &ClaudeInner, msg: &Value) {
    let Some(content) = msg
        .get("message")
        .and_then(|m| m.get("content"))
        .and_then(Value::as_array)
    else {
        return;
    };
    // `tool_use_result` is per message, so it is only attributable when one result is present.
    let tool_results = content
        .iter()
        .filter(|b| b.get("type").and_then(Value::as_str) == Some("tool_result"))
        .count();
    let tool_use_result = msg
        .get("tool_use_result")
        .or_else(|| msg.get("toolUseResult"))
        .filter(|r| r.is_object() && tool_results == 1);
    for block in content {
        if block.get("type").and_then(Value::as_str) != Some("tool_result") {
            continue;
        }
        let call_id = block
            .get("tool_use_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        if call_id.is_empty() {
            continue;
        }
        let name = lock_unpoisoned(&inner.tool_names)
            .remove(&call_id)
            .unwrap_or_else(|| "tool".to_owned());
        let is_error = block
            .get("is_error")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let output = extract_tool_result_text(block.get("content"));
        let edit_input = lock_unpoisoned(&inner.edit_inputs).remove(&call_id);
        if let Some(input) = edit_input
            && let Some(diff) = claude_file_diff(&call_id, &name, &input, tool_use_result, is_error)
        {
            emit_claude_event(inner, None, diff);
        }
        emit_claude_event(
            inner,
            None,
            TabEvent::ToolDone {
                call_id,
                name,
                output,
                is_error,
                duration_ms: None,
                exit_code: None,
                artifact: None,
            },
        );
    }
}

fn refresh_session_id_from_result(inner: &ClaudeInner, msg: &Value) {
    if let Some(sid) = msg
        .get("session_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let changed = {
            let mut slot = lock_unpoisoned(&inner.session_id);
            let diff = slot.as_deref() != Some(sid);
            if diff {
                *slot = Some(sid.to_owned());
            }
            diff
        };
        if changed {
            let _ = inner.updates_tx.send(AgentSessionUpdate::Metadata {
                title: None,
                model: None,
                cli_session_id: Some(sid.to_owned()),
                capabilities: None,
            });
        }
    }
}

fn handle_result_message(inner: &ClaudeInner, msg: &Value) {
    refresh_session_id_from_result(inner, msg);

    let turn_id = lock_unpoisoned(&inner.active_turn_id)
        .take()
        .unwrap_or_else(|| "turn".to_owned());
    lock_unpoisoned(&inner.seen_tool_use_ids).clear();
    lock_unpoisoned(&inner.tool_names).clear();
    lock_unpoisoned(&inner.edit_inputs).clear();

    let model = lock_unpoisoned(&inner.model).clone();
    let usage = parse_claude_usage(msg);
    let context_used = lock_unpoisoned(&inner.last_request_context).take();
    let context_window = extract_claude_context_window(msg, model.as_deref()).or_else(|| {
        launch_aware_context_window(
            model.as_deref(),
            inner.launch_model.as_deref(),
            context_used.unwrap_or(0),
        )
    });
    let duration_ms = msg.get("duration_ms").and_then(Value::as_u64).unwrap_or(0);
    let is_error = msg
        .get("is_error")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let result_text = msg
        .get("result")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();

    if usage.is_some() {
        emit_claude_event(
            inner,
            Some(turn_id.clone()),
            TabEvent::LlmCall {
                model: model.clone().unwrap_or_else(|| "claude".to_owned()),
                first_token_ms: None,
                duration_ms,
                finish_reason: if is_error {
                    hrn_kernel::FinishReason::Error
                } else {
                    hrn_kernel::FinishReason::Stop
                },
                usage,
                context_window,
                context_used,
            },
        );
    }

    if is_error {
        let subtype = msg.get("subtype").and_then(Value::as_str).unwrap_or("");
        let code = if subtype.contains("interrupt") || subtype.contains("cancel") {
            turn_error_code::CANCELLED
        } else {
            turn_error_code::BACKEND
        };
        let message = if result_text.trim().is_empty() {
            format!("claude turn failed ({subtype})")
        } else {
            result_text
        };
        emit_claude_event(
            inner,
            Some(turn_id.clone()),
            TabEvent::TurnError {
                turn_id,
                code: code.to_owned(),
                message,
            },
        );
    } else {
        emit_claude_event(
            inner,
            Some(turn_id.clone()),
            TabEvent::TurnDone {
                turn_id,
                model,
                text: result_text,
                usage,
                context_window,
                context_used,
            },
        );
    }
}

fn parse_claude_usage(msg: &Value) -> Option<Usage> {
    let u = msg.get("usage")?.as_object()?;
    let input_tokens = u.get("input_tokens").and_then(Value::as_u64).unwrap_or(0);
    let completion_tokens = u.get("output_tokens").and_then(Value::as_u64).unwrap_or(0);
    let cache_read = u
        .get("cache_read_input_tokens")
        .and_then(Value::as_u64)
        .filter(|&v| v > 0);
    let cache_write = u
        .get("cache_creation_input_tokens")
        .and_then(Value::as_u64)
        .filter(|&v| v > 0);
    let prompt_tokens = input_tokens
        .saturating_add(cache_read.unwrap_or(0))
        .saturating_add(cache_write.unwrap_or(0));
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "USD cost is non-negative and fits in u64 micro-dollars"
    )]
    let cost_micros = msg
        .get("total_cost_usd")
        .and_then(Value::as_f64)
        .filter(|&usd| usd.is_finite() && usd >= 0.0)
        .map(|usd| (usd * 1_000_000.0).round() as u64);
    Some(Usage {
        prompt_tokens,
        completion_tokens,
        total_tokens: prompt_tokens.saturating_add(completion_tokens),
        cache_read_tokens: cache_read,
        cache_write_tokens: cache_write,
        reasoning_tokens: None,
        cost_micros,
    })
}

/// `modelUsage` also lists subagent models (e.g. haiku), so prefer the active model's entry
/// (`claude-opus-4-6[1m]` matches key `claude-opus-4-6`) and fall back to the largest window.
fn extract_claude_context_window(msg: &Value, model: Option<&str>) -> Option<u64> {
    let map = msg.get("modelUsage")?.as_object()?;
    let window = |entry: &Value| entry.get("contextWindow").and_then(Value::as_u64);
    model
        .and_then(|m| {
            map.iter()
                .find(|(key, _)| m == key.as_str() || m.starts_with(key.as_str()))
                .and_then(|(_, entry)| window(entry))
        })
        .or_else(|| map.values().filter_map(window).max())
}

fn extract_tool_result_text(content: Option<&Value>) -> String {
    match content {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(|item| {
                item.get("text")
                    .and_then(Value::as_str)
                    .or_else(|| item.as_str())
            })
            .collect::<Vec<_>>()
            .join("\n"),
        Some(other) => other.to_string(),
        None => String::new(),
    }
}

fn is_claude_edit_tool(name: &str) -> bool {
    matches!(name, "Edit" | "MultiEdit" | "Write")
}

/// Build a [`TabEvent::FileDiff`] for a finished Claude `Edit` / `MultiEdit` / `Write` call,
/// preferring `tool_use_result.structuredPatch` and synthesizing from the tool input otherwise.
fn claude_file_diff(
    call_id: &str,
    name: &str,
    input: &Value,
    result: Option<&Value>,
    is_error: bool,
) -> Option<TabEvent> {
    let path = result
        .and_then(|r| r.get("filePath"))
        .or_else(|| input.get("file_path"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|p| !p.is_empty())?;
    let original = result
        .and_then(|r| {
            r.get("originalFile")
                .or_else(|| r.get("originalFileContents"))
        })
        .and_then(Value::as_str);
    let unified_diff = result
        .and_then(|r| r.get("structuredPatch"))
        .and_then(Value::as_array)
        .and_then(|hunks| render_structured_patch(path, hunks))
        .or_else(|| synthesize_claude_diff(name, path, input, original))
        .filter(|d| !d.trim().is_empty())?;
    Some(TabEvent::FileDiff {
        call_id: call_id.to_owned(),
        path: path.to_owned(),
        unified_diff,
        state: if is_error {
            DiffState::Rejected
        } else {
            DiffState::Applied
        },
        artifact: None,
        added: None,
        removed: None,
    })
}

fn synthesize_claude_diff(
    name: &str,
    path: &str,
    input: &Value,
    original: Option<&str>,
) -> Option<String> {
    let str_field = |v: &Value, key: &str| v.get(key).and_then(Value::as_str).map(str::to_owned);
    match name {
        "Write" => {
            let content = str_field(input, "content")?;
            Some(synth_unified_diff(path, original.unwrap_or(""), &content))
        }
        "Edit" | "MultiEdit" => {
            let edits: Vec<(String, String, bool)> = if name == "Edit" {
                vec![(
                    str_field(input, "old_string")?,
                    str_field(input, "new_string")?,
                    input
                        .get("replace_all")
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                )]
            } else {
                input
                    .get("edits")?
                    .as_array()?
                    .iter()
                    .filter_map(|e| {
                        Some((
                            str_field(e, "old_string")?,
                            str_field(e, "new_string")?,
                            e.get("replace_all")
                                .and_then(Value::as_bool)
                                .unwrap_or(false),
                        ))
                    })
                    .collect()
            };
            if let Some(original) = original {
                let mut updated = original.to_owned();
                for (old, new, all) in &edits {
                    updated = if *all {
                        updated.replace(old.as_str(), new)
                    } else {
                        updated.replacen(old.as_str(), new, 1)
                    };
                }
                return Some(synth_unified_diff(path, original, &updated));
            }
            // Without the original file, line numbers in these hunks are relative to each snippet.
            let mut out = String::new();
            let line_terminated = |t: &str| {
                if t.ends_with('\n') {
                    t.to_owned()
                } else {
                    format!("{t}\n")
                }
            };
            for (old, new, _) in &edits {
                let piece = synth_unified_diff(path, &line_terminated(old), &line_terminated(new));
                if out.is_empty() {
                    out = piece;
                } else {
                    out.extend(piece.lines().skip(2).map(|l| format!("{l}\n")));
                }
            }
            Some(out)
        }
        _ => None,
    }
}

fn summarize_claude_tool_input(tool_name: &str, input: &Value) -> String {
    if let Some(cmd) = input.get("command").and_then(Value::as_str) {
        return cmd.chars().take(200).collect();
    }
    if let Some(path) = input
        .get("file_path")
        .or_else(|| input.get("path"))
        .and_then(Value::as_str)
    {
        return format!("{tool_name}: {path}");
    }
    let raw = input.to_string();
    if raw.len() > 200 {
        format!("{}...", raw.chars().take(200).collect::<String>())
    } else {
        raw
    }
}

fn extract_claude_tool_targets(input: &Value) -> Vec<String> {
    let mut out = Vec::new();
    for key in ["file_path", "path", "url"] {
        if let Some(v) = input
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            out.push(v.to_owned());
        }
    }
    out
}

/// Map Claude `TodoWrite` tool input (`{"todos": [...]}`) to unified [`TodoPhase`]s.
#[must_use]
pub fn parse_claude_todo_write(args: &Value) -> Option<Vec<TodoPhase>> {
    let arr = args.get("todos")?.as_array()?;
    let mut tasks = Vec::with_capacity(arr.len());
    for item in arr {
        let content = item
            .get("content")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        if content.is_empty() {
            continue;
        }
        let status = item
            .get("status")
            .and_then(Value::as_str)
            .and_then(TodoStatus::parse)
            .unwrap_or(TodoStatus::Pending);
        tasks.push(TodoItem {
            content: content.to_owned(),
            status,
        });
    }
    (!tasks.is_empty()).then_some(vec![TodoPhase {
        name: DEFAULT_PHASE.to_owned(),
        tasks,
    }])
}

fn drain_pending_approvals_on_cancel(inner: &ClaudeInner) {
    let open: Vec<String> = {
        let mut map = lock_unpoisoned(&inner.pending_approvals);
        map.drain().map(|(id, _)| id).collect()
    };
    for id in open {
        let _ = write_json_line(
            inner,
            &json!({
                "type": "control_response",
                "response": {
                    "subtype": "success",
                    "request_id": id,
                    "response": {
                        "behavior": "deny",
                        "message": "Turn interrupted by user",
                        "interrupt": true,
                    }
                }
            }),
        );
        emit_claude_event(
            inner,
            None,
            TabEvent::ApprovalResolved {
                id,
                decision: ApprovalDecision::Deny,
                resolved_by: Some("cancel".to_owned()),
            },
        );
    }
}

impl ClaudeStreamJsonSession {
    fn start_turn(
        &self,
        prompt: String,
        content: Vec<Value>,
        client_msg_id: Option<String>,
    ) -> BoxFuture<Result<()>> {
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            let seq = inner.turn_seq.fetch_add(1, Ordering::Relaxed);

            let turn_id = format!("turn-{seq}");
            *lock_unpoisoned(&inner.active_turn_id) = Some(turn_id.clone());
            *lock_unpoisoned(&inner.last_request_context) = None;
            lock_unpoisoned(&inner.seen_tool_use_ids).clear();
            emit_claude_event(
                &inner,
                Some(turn_id),
                TabEvent::TurnStart {
                    turn_id: format!("turn-{seq}"),
                    user_text: prompt,
                    client_msg_id,
                },
            );
            write_json_line(
                &inner,
                &json!({
                    "type": "user",
                    "message": {
                        "role": "user",
                        "content": content,
                    }
                }),
            )
        })
    }
}

impl AgentSession for ClaudeStreamJsonSession {
    fn protocol(&self) -> StructuredProtocol {
        StructuredProtocol::ClaudeStreamJson
    }

    fn capabilities(&self) -> BackendCaps {
        claude_caps()
    }

    fn cli_session_id(&self) -> Option<String> {
        lock_unpoisoned(&self.inner.session_id).clone()
    }

    fn model(&self) -> Option<String> {
        lock_unpoisoned(&self.inner.model).clone()
    }

    fn send_prompt(&self, prompt: String, client_msg_id: Option<String>) -> BoxFuture<Result<()>> {
        let content = vec![json!({ "type": "text", "text": prompt })];
        self.start_turn(prompt, content, client_msg_id)
    }

    fn send_prompt_with_images(
        &self,
        prompt: String,
        client_msg_id: Option<String>,
        images: Vec<PromptImage>,
    ) -> BoxFuture<Result<()>> {
        let (user_text, content) = image_prompt_blocks(&prompt, &images, |img| {
            claude_image_block(img, MAX_INLINE_IMAGE_BYTES)
        });
        self.start_turn(user_text, content, client_msg_id)
    }

    fn cancel(&self) -> BoxFuture<Result<()>> {
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            // Mandatory anti-stall invariant: deny any open `can_use_tool` with `interrupt: true`
            // BEFORE sending the `interrupt` control request so Claude exits the tool prompt
            // cleanly while keeping the long-lived process alive.
            drain_pending_approvals_on_cancel(&inner);
            let _ =
                send_control_request(&inner, json!({ "subtype": "interrupt" }), INTERRUPT_TIMEOUT)
                    .await;
            Ok(())
        })
    }

    fn resolve_approval(&self, id: String, decision: ApprovalDecision) -> BoxFuture<Result<()>> {
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            let entry = lock_unpoisoned(&inner.pending_approvals)
                .remove(&id)
                .ok_or_else(|| HrnError::NotFound(format!("unknown pending approval `{id}`")))?;
            let response_body = match &decision {
                ApprovalDecision::Approve { .. } => json!({
                    "behavior": "allow",
                    "updatedInput": entry.original_input,
                }),
                ApprovalDecision::Deny => json!({
                    "behavior": "deny",
                    "message": "Denied by user",
                    "interrupt": false,
                }),
                ApprovalDecision::DenyAndSend { message } => json!({
                    "behavior": "deny",
                    "message": message,
                    "interrupt": false,
                }),
            };
            write_json_line(
                &inner,
                &json!({
                    "type": "control_response",
                    "response": {
                        "subtype": "success",
                        "request_id": id,
                        "response": response_body,
                    }
                }),
            )?;
            emit_claude_event(
                &inner,
                None,
                TabEvent::ApprovalResolved {
                    id,
                    decision,
                    resolved_by: Some("user".to_owned()),
                },
            );
            Ok(())
        })
    }

    fn resolve_ask(&self, _id: String, _answers: Option<Value>) -> BoxFuture<Result<()>> {
        Box::pin(async {
            Err(HrnError::Config(
                "claude stream-json backend does not use structured `_hrn/ask` forms".to_owned(),
            ))
        })
    }

    fn session_action(&self, req: TabSessionActionRequest) -> BoxFuture<Result<Value>> {
        Box::pin(async move {
            Err(HrnError::Config(format!(
                "claude stream-json does not support session action `{:?}`",
                req.kind
            )))
        })
    }

    fn rss_bytes(&self) -> Option<u64> {
        let guard = self.inner.child.try_lock().ok()?;
        let child = guard.as_ref()?;
        query_child_rss_bytes(child)
    }

    fn shutdown(&self) -> BoxFuture<Result<()>> {
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            drain_pending_approvals_on_cancel(&inner);
            let mut guard = inner.child.lock().await;
            if let Some(mut child) = guard.take() {
                let _ = child.kill().await;
                let _ = child.wait().await;
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_inner() -> (
        Arc<ClaudeInner>,
        mpsc::UnboundedReceiver<String>,
        mpsc::UnboundedReceiver<AgentSessionUpdate>,
    ) {
        let (stdin_tx, stdin_rx) = mpsc::unbounded_channel();
        let (updates_tx, updates_rx) = mpsc::unbounded_channel();
        let inner = Arc::new(ClaudeInner {
            stdin_tx,
            child: Arc::new(tokio::sync::Mutex::new(None)),
            session_id: Mutex::new(None),
            model: Mutex::new(None),
            launch_model: None,
            last_request_context: Mutex::new(None),
            active_turn_id: Mutex::new(Some("turn-1".to_owned())),
            turn_seq: AtomicU64::new(2),
            ctrl_seq: AtomicU64::new(1),
            pending_controls: Mutex::new(HashMap::new()),
            pending_approvals: Mutex::new(HashMap::new()),
            seen_tool_use_ids: Mutex::new(HashSet::new()),
            tool_names: Mutex::new(HashMap::new()),
            edit_inputs: Mutex::new(HashMap::new()),
            stderr_ring: Mutex::new(StderrRing::new(16, 256)),
            updates_tx,
        });
        (inner, stdin_rx, updates_rx)
    }

    #[test]
    fn args_include_verified_permission_host_stdio_and_resume_flags() {
        let args = build_claude_stream_json_args(&ClaudeStreamJsonLaunchConfig {
            claude_exe: PathBuf::from("claude"),
            leading_args: Vec::new(),
            cwd: PathBuf::from("."),
            model: Some("claude-sonnet-4-6".to_owned()),
            append_system_prompt: Some("Role prompt".to_owned()),
            resume_session_id: Some("uuid-123".to_owned()),
            launch_model: None,
            extra_env: Vec::new(),
        });
        assert!(
            args.windows(2)
                .any(|w| w == ["--permission-prompts", "host"])
        );
        assert!(
            args.windows(2)
                .any(|w| w == ["--permission-prompt-tool", "stdio"])
        );
        assert!(args.contains(&"--replay-user-messages".to_owned()));
        assert!(args.windows(2).any(|w| w == ["--resume", "uuid-123"]));
        assert!(
            args.windows(2)
                .any(|w| w == ["--model", "claude-sonnet-4-6"])
        );
        assert!(
            args.windows(2)
                .any(|w| w == ["--append-system-prompt", "Role prompt"])
        );
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "end-to-end Claude stream-json frame decoding test across all event types"
    )]
    fn parses_init_deltas_tools_can_use_tool_and_result() {
        let (inner, _stdin_rx, mut updates_rx) = test_inner();

        // 1. system/init updates session_id and model.
        handle_claude_message(
            &inner,
            &json!({
                "type": "system",
                "subtype": "init",
                "session_id": "sess-resumed-2",
                "model": "claude-opus-4-6"
            }),
        );
        assert_eq!(
            lock_unpoisoned(&inner.session_id).as_deref(),
            Some("sess-resumed-2")
        );

        // 2. stream_event emits thinking and text deltas.
        handle_claude_message(
            &inner,
            &json!({
                "type": "stream_event",
                "event": {
                    "type": "content_block_delta",
                    "index": 0,
                    "delta": { "type": "thinking_delta", "thinking": "hmm" }
                }
            }),
        );
        handle_claude_message(
            &inner,
            &json!({
                "type": "stream_event",
                "event": {
                    "type": "content_block_delta",
                    "index": 1,
                    "delta": { "type": "text_delta", "text": "hello" }
                }
            }),
        );

        // 3. assistant tool_use deduplicates duplicate frames and user tool_result completes it.
        let tool_msg = json!({
            "type": "assistant",
            "message": {
                "content": [{
                    "type": "tool_use",
                    "id": "toolu_1",
                    "name": "Write",
                    "input": { "file_path": "a.txt", "content": "hi" }
                }]
            }
        });
        handle_claude_message(&inner, &tool_msg);
        handle_claude_message(&inner, &tool_msg);
        handle_claude_message(
            &inner,
            &json!({
                "type": "control_request",
                "request_id": "perm-1",
                "request": {
                    "subtype": "can_use_tool",
                    "tool_name": "Write",
                    "tool_use_id": "toolu_1",
                    "input": { "file_path": "a.txt", "content": "hi" }
                }
            }),
        );
        handle_claude_message(
            &inner,
            &json!({
                "type": "user",
                "message": {
                    "content": [{
                        "type": "tool_result",
                        "tool_use_id": "toolu_1",
                        "content": "wrote a.txt",
                        "is_error": false
                    }]
                }
            }),
        );
        handle_claude_message(
            &inner,
            &json!({
                "type": "result",
                "subtype": "success",
                "is_error": false,
                "result": "Done!",
                "duration_ms": 420,
                "total_cost_usd": 0.0125,
                "usage": { "input_tokens": 100, "output_tokens": 50, "cache_read_input_tokens": 20 },
                "modelUsage": { "claude-opus-4-6": { "contextWindow": 200_000 } }
            }),
        );

        let mut kinds = Vec::new();
        while let Ok(upd) = updates_rx.try_recv() {
            if let AgentSessionUpdate::Event { event, .. } = upd {
                kinds.push(event.kind_tag());
            }
        }
        assert_eq!(
            kinds,
            vec![
                "thinking_delta",
                "text_delta",
                "tool_start",
                "tool_update",
                "approval_requested",
                "file_diff",
                "tool_done",
                "llm_call",
                "turn_done"
            ]
        );
    }

    fn result_window(
        model: Option<&str>,
        model_usage: Option<Value>,
    ) -> (Option<u64>, Option<u64>) {
        let (inner, _stdin_rx, mut updates_rx) = test_inner();
        *lock_unpoisoned(&inner.model) = model.map(str::to_owned);
        let mut msg = json!({
            "type": "result", "subtype": "success", "is_error": false, "result": "ok",
            "usage": { "input_tokens": 1, "output_tokens": 1 }
        });
        if let Some(mu) = model_usage {
            msg["modelUsage"] = mu;
        }
        handle_claude_message(&inner, &msg);
        let (mut llm, mut done) = (None, None);
        while let Ok(upd) = updates_rx.try_recv() {
            match upd {
                AgentSessionUpdate::Event {
                    event: TabEvent::LlmCall { context_window, .. },
                    ..
                } => llm = context_window,
                AgentSessionUpdate::Event {
                    event: TabEvent::TurnDone { context_window, .. },
                    ..
                } => done = context_window,
                _ => {}
            }
        }
        (llm, done)
    }

    #[test]
    fn result_context_window_prefers_reported_active_model_then_table() {
        let usage = json!({
            "claude-haiku-4-5": { "contextWindow": 200_000 },
            "claude-opus-4-6": { "contextWindow": 1_000_000 }
        });
        assert_eq!(
            result_window(Some("claude-opus-4-6[1m]"), Some(usage.clone())),
            (Some(1_000_000), Some(1_000_000))
        );
        assert_eq!(
            result_window(Some("claude-haiku-4-5"), Some(usage.clone())),
            (Some(200_000), Some(200_000))
        );
        assert_eq!(
            result_window(None, Some(usage)),
            (Some(1_000_000), Some(1_000_000))
        );
        assert_eq!(
            result_window(Some("claude-sonnet-4-5"), None),
            (Some(200_000), Some(200_000))
        );
        assert_eq!(
            result_window(Some("sonnet[1m]"), None),
            (Some(1_000_000), Some(1_000_000))
        );
        assert_eq!(result_window(None, None), (None, None));
    }

    #[test]
    fn usage_prompt_tokens_include_cache_reads_and_writes() {
        let usage = parse_claude_usage(&json!({ "usage": {
            "input_tokens": 5, "output_tokens": 7,
            "cache_read_input_tokens": 100, "cache_creation_input_tokens": 20
        }}))
        .expect("usage");
        assert_eq!(usage.prompt_tokens, 125);
        assert_eq!(usage.total_tokens, 132);
        assert_eq!(usage.cache_read_tokens, Some(100));
    }

    #[tokio::test]
    async fn cancel_denies_open_can_use_tool_before_interrupt() {
        let (inner, mut stdin_rx, mut updates_rx) = test_inner();
        handle_claude_message(
            &inner,
            &json!({
                "type": "control_request",
                "request_id": "perm-open",
                "request": {
                    "subtype": "can_use_tool",
                    "tool_name": "Write",
                    "tool_use_id": "toolu_9",
                    "input": { "file_path": "x.txt" }
                }
            }),
        );
        let _ = updates_rx.try_recv();

        let sess = ClaudeStreamJsonSession {
            inner: Arc::clone(&inner),
        };
        let cancel_task = tokio::spawn(async move { sess.cancel().await });

        let first = tokio::time::timeout(Duration::from_secs(2), stdin_rx.recv())
            .await
            .expect("first write timeout")
            .expect("first line");
        let second = tokio::time::timeout(Duration::from_secs(2), stdin_rx.recv())
            .await
            .expect("second write timeout")
            .expect("second line");
        assert!(!first.contains('\r') && !second.contains('\r'));

        let first_val: Value = serde_json::from_str(&first).expect("json 1");
        let second_val: Value = serde_json::from_str(&second).expect("json 2");
        assert_eq!(first_val["type"], "control_response");
        assert_eq!(first_val["response"]["request_id"], "perm-open");
        assert_eq!(first_val["response"]["response"]["behavior"], "deny");
        assert_eq!(first_val["response"]["response"]["interrupt"], true);

        assert_eq!(second_val["type"], "control_request");
        assert_eq!(second_val["request"]["subtype"], "interrupt");
        let ctrl_id = second_val["request_id"].as_str().expect("ctrl id");
        handle_claude_message(
            &inner,
            &json!({
                "type": "control_response",
                "response": { "subtype": "success", "request_id": ctrl_id, "response": {} }
            }),
        );
        cancel_task.await.expect("join").expect("cancel ok");
    }

    fn run_claude_tool(
        name: &str,
        input: &Value,
        tool_use_result: Option<Value>,
        is_error: bool,
    ) -> Vec<TabEvent> {
        let (inner, _stdin_rx, mut updates_rx) = test_inner();
        handle_claude_message(
            &inner,
            &json!({
                "type": "assistant",
                "message": { "content": [{
                    "type": "tool_use", "id": "toolu_e", "name": name, "input": input
                }]}
            }),
        );
        let mut user = json!({
            "type": "user",
            "message": { "content": [{
                "type": "tool_result", "tool_use_id": "toolu_e", "content": "ok", "is_error": is_error
            }]}
        });
        if let Some(r) = tool_use_result {
            user["tool_use_result"] = r;
        }
        handle_claude_message(&inner, &user);
        assert!(lock_unpoisoned(&inner.edit_inputs).is_empty());
        let mut out = Vec::new();
        while let Ok(upd) = updates_rx.try_recv() {
            if let AgentSessionUpdate::Event { event, .. } = upd {
                out.push(event);
            }
        }
        out
    }

    fn only_diff(events: &[TabEvent]) -> (&str, &str, DiffState) {
        let diffs: Vec<_> = events
            .iter()
            .filter_map(|e| match e {
                TabEvent::FileDiff {
                    path,
                    unified_diff,
                    state,
                    call_id,
                    ..
                } => {
                    assert_eq!(call_id, "toolu_e");
                    Some((path.as_str(), unified_diff.as_str(), *state))
                }
                _ => None,
            })
            .collect();
        assert_eq!(diffs.len(), 1, "{events:?}");
        diffs[0]
    }

    #[test]
    fn edit_prefers_structured_patch_and_real_file_path() {
        let events = run_claude_tool(
            "Edit",
            &json!({ "file_path": "C:/w/src/lib.rs", "old_string": "a", "new_string": "b" }),
            Some(json!({
                "filePath": "C:/w/src/lib.rs",
                "oldString": "a",
                "newString": "b",
                "originalFile": "x\na\n",
                "structuredPatch": [{
                    "oldStart": 1, "oldLines": 2, "newStart": 1, "newLines": 2,
                    "lines": [" x", "-a", "+b"]
                }]
            })),
            false,
        );
        let kinds: Vec<_> = events.iter().map(TabEvent::kind_tag).collect();
        assert_eq!(
            kinds,
            ["tool_start", "tool_update", "file_diff", "tool_done"]
        );
        assert!(matches!(
            &events[1],
            TabEvent::ToolUpdate { status: ToolStatus::Running, call_id, .. } if call_id == "toolu_e"
        ));
        let (path, diff, state) = only_diff(&events);
        assert_eq!(path, "C:/w/src/lib.rs");
        assert_eq!(state, DiffState::Applied);
        assert_eq!(
            diff,
            "--- a/C:/w/src/lib.rs\n+++ b/C:/w/src/lib.rs\n@@ -1,2 +1,2 @@\n x\n-a\n+b\n"
        );
    }

    #[test]
    fn edit_without_tool_use_result_synthesizes_from_strings() {
        let events = run_claude_tool(
            "Edit",
            &json!({ "file_path": "src/a.rs", "old_string": "let x = 1;", "new_string": "let x = 2;" }),
            None,
            false,
        );
        let (path, diff, _) = only_diff(&events);
        assert_eq!(path, "src/a.rs");
        assert!(diff.starts_with("--- a/src/a.rs\n+++ b/src/a.rs\n@@"));
        assert!(diff.contains("-let x = 1;\n+let x = 2;\n"));
        assert!(!diff.contains("No newline"));
    }

    #[test]
    fn edit_replace_all_applies_to_original_file() {
        let events = run_claude_tool(
            "Edit",
            &json!({
                "file_path": "f.txt", "old_string": "foo", "new_string": "bar", "replace_all": true
            }),
            Some(json!({ "filePath": "f.txt", "originalFile": "foo\nmid\nfoo\n" })),
            false,
        );
        let (_, diff, _) = only_diff(&events);
        assert_eq!(hrn_edge_ipc::diff_line_counts(diff), (2, 2));
        assert!(diff.contains("@@ -1,3 +1,3 @@"));
    }

    #[test]
    fn multi_edit_synthesizes_every_edit_and_marks_errors_rejected() {
        let events = run_claude_tool(
            "MultiEdit",
            &json!({
                "file_path": "m.rs",
                "edits": [
                    { "old_string": "one", "new_string": "uno" },
                    { "old_string": "two", "new_string": "dos" }
                ]
            }),
            Some(json!("Error: String to replace not found")),
            true,
        );
        let (path, diff, state) = only_diff(&events);
        assert_eq!(path, "m.rs");
        assert_eq!(state, DiffState::Rejected);
        assert_eq!(diff.matches("+++ ").count(), 1);
        assert!(diff.contains("-one\n+uno\n") && diff.contains("-two\n+dos\n"));
        assert_eq!(hrn_edge_ipc::diff_line_counts(diff), (2, 2));
    }

    #[test]
    fn multi_edit_uses_original_file_contents_when_present() {
        let events = run_claude_tool(
            "MultiEdit",
            &json!({
                "file_path": "m.rs",
                "edits": [
                    { "old_string": "a", "new_string": "b" },
                    { "old_string": "b\nc", "new_string": "B\nC" }
                ]
            }),
            Some(json!({ "filePath": "/abs/m.rs", "originalFileContents": "a\nc\n" })),
            false,
        );
        let (path, diff, _) = only_diff(&events);
        assert_eq!(path, "/abs/m.rs");
        assert!(diff.contains("-a\n-c\n+B\n+C\n"), "{diff}");
    }

    #[test]
    fn write_create_and_update_diffs() {
        let created = run_claude_tool(
            "Write",
            &json!({ "file_path": "new.md", "content": "# hi\nbody\n" }),
            Some(
                json!({ "type": "create", "filePath": "/w/new.md", "content": "# hi\nbody\n", "structuredPatch": [] }),
            ),
            false,
        );
        let (path, diff, _) = only_diff(&created);
        assert_eq!(path, "/w/new.md");
        assert!(diff.starts_with("--- /dev/null\n+++ b//w/new.md\n"));
        assert_eq!(hrn_edge_ipc::diff_line_counts(diff), (2, 0));

        let updated = run_claude_tool(
            "Write",
            &json!({ "file_path": "old.md", "content": "new\n" }),
            Some(json!({
                "type": "update", "filePath": "old.md", "content": "new\n",
                "structuredPatch": [{
                    "oldStart": 1, "oldLines": 1, "newStart": 1, "newLines": 1,
                    "lines": ["-old", "+new"]
                }]
            })),
            false,
        );
        let (_, diff, _) = only_diff(&updated);
        assert!(diff.ends_with("@@ -1,1 +1,1 @@\n-old\n+new\n"));

        let read = run_claude_tool("Read", &json!({ "file_path": "x" }), None, false);
        assert!(!read.iter().any(|e| matches!(e, TabEvent::FileDiff { .. })));
    }

    #[test]
    fn context_used_is_last_top_level_request_not_turn_total() {
        let (inner, _stdin_rx, mut updates_rx) = test_inner();
        let usage = |input: u64, read: u64, write: u64| {
            json!({ "input_tokens": input, "cache_read_input_tokens": read,
                    "cache_creation_input_tokens": write, "output_tokens": 9 })
        };
        handle_claude_message(
            &inner,
            &json!({ "type": "stream_event", "parent_tool_use_id": null,
                     "event": { "type": "message_start", "message": { "usage": usage(3, 40_000, 500) } } }),
        );
        handle_claude_message(
            &inner,
            &json!({ "type": "assistant", "parent_tool_use_id": null,
                     "message": { "content": [], "usage": usage(2, 41_000, 800) } }),
        );
        // Subagent request in its own context must not count.
        handle_claude_message(
            &inner,
            &json!({ "type": "assistant", "parent_tool_use_id": "toolu_task",
                     "message": { "content": [], "usage": usage(1, 5, 0) } }),
        );
        handle_claude_message(
            &inner,
            &json!({ "type": "result", "subtype": "success", "is_error": false, "result": "ok",
                     "usage": usage(5, 81_000, 1_300) }),
        );
        let mut seen = Vec::new();
        while let Ok(upd) = updates_rx.try_recv() {
            match upd {
                AgentSessionUpdate::Event {
                    event:
                        TabEvent::LlmCall {
                            context_used,
                            usage,
                            ..
                        },
                    ..
                } => seen.push((context_used, usage.map(|u| u.prompt_tokens))),
                AgentSessionUpdate::Event {
                    event:
                        TabEvent::TurnDone {
                            context_used,
                            usage,
                            ..
                        },
                    ..
                } => seen.push((context_used, usage.map(|u| u.prompt_tokens))),
                _ => {}
            }
        }
        assert_eq!(
            seen,
            [(Some(41_802), Some(82_305)), (Some(41_802), Some(82_305))]
        );
        assert!(lock_unpoisoned(&inner.last_request_context).is_none());
    }

    #[test]
    fn launch_model_1m_alias_sets_window_from_first_turn() {
        let (inner, _stdin_rx, mut updates_rx) = test_inner();
        let mut inner = Arc::try_unwrap(inner).ok().expect("sole owner");
        inner.launch_model = Some("opus[1m]".to_owned());
        *lock_unpoisoned(&inner.model) = Some("claude-opus-4-6".to_owned());
        handle_claude_message(
            &inner,
            &json!({ "type": "assistant", "message": { "content": [],
                     "usage": { "input_tokens": 10, "output_tokens": 1 } } }),
        );
        handle_claude_message(
            &inner,
            &json!({ "type": "result", "subtype": "success", "is_error": false, "result": "ok",
                     "usage": { "input_tokens": 10, "output_tokens": 1 } }),
        );
        let mut windows = Vec::new();
        while let Ok(upd) = updates_rx.try_recv() {
            if let AgentSessionUpdate::Event {
                event:
                    TabEvent::LlmCall { context_window, .. } | TabEvent::TurnDone { context_window, .. },
                ..
            } = upd
            {
                windows.push(context_window);
            }
        }
        assert_eq!(windows, [Some(1_000_000), Some(1_000_000)]);
    }
}
