//! Daemon-managed OpenAI `codex app-server --stdio` structured session backend (`CodexAppServer`).
//!
//! Verified against `codex-cli 0.152.1` on Windows (Gate P0-1):
//! - Always spawns `codex ... app-server --stdio` (never unauthenticated `--listen ws://`).
//! - Passes explicit `-c shell_environment_policy.set.<HRN_KEY>=<toml_str>` for tab-scoped
//!   `HRN_*` tokens so `HRN_TAB_TOKEN` and `HRN_TOOL_SOCK` survive default `*TOKEN*` filtering
//!   without weakening Codex's `*KEY*`/`*SECRET*` exclusions for unrelated host secrets.
//! - Passes `-c sandbox_workspace_write.network_access=true` so loopback `HRN_TOOL_SOCK` calls
//!   succeed inside `workspace-write`.
//! - Caches `codex app-server generate-json-schema` verification keyed by `codex --version` so
//!   incompatible CLI releases fall back cleanly to `TabTransport::Pty`.

use crate::acp_client::{AcpClientEvent, AcpSessionClient, AcpSpawnSpec};
use crate::rpc::RPC_METHOD_NOT_FOUND;
use crate::session::{AgentSession, AgentSessionUpdate, codex_image_item, image_prompt_blocks};
use crate::supervise::StderrRing;
use hrn_edge_ipc::{
    BackendCaps, DiagnosticSeverity, DiffState, PromptImage, StructuredProtocol, TabEvent,
    TabSessionActionKind, TabSessionActionRequest, TabStatus, ToolStatus, model_context_window,
};
use hrn_edge_proc::ProcessJob;
use hrn_edge_rt::lock_unpoisoned;
use hrn_kernel::{
    ApprovalDecision, ApprovalGrantScope, ApprovalRequest, AskRequest, BoxFuture, Choice, Field,
    FinishReason, Form, HrnError, Item, Kind, Result, TodoItem, TodoPhase, TodoStatus, Usage,
    turn_error_code,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;

const INIT_TIMEOUT: Duration = Duration::from_secs(20);
const THREAD_OPEN_TIMEOUT: Duration = Duration::from_secs(30);
const ACTION_TIMEOUT: Duration = Duration::from_secs(30);
const SCHEMA_PROBE_TIMEOUT: Duration = Duration::from_secs(15);

const REQUIRED_CLIENT_METHODS: &[&str] = &[
    "initialize",
    "thread/start",
    "thread/resume",
    "turn/start",
    "turn/interrupt",
];

const REQUIRED_SERVER_METHODS: &[&str] = &[
    "item/commandExecution/requestApproval",
    "item/fileChange/requestApproval",
];

/// Launch configuration for spawning a `codex app-server --stdio` structured tab session.
#[derive(Clone, Debug)]
pub struct CodexAppServerLaunchConfig {
    /// Resolved `codex` binary path (direct native `codex.exe` or npm `.cmd` shim path; Rust
    /// `std` escapes shim args).
    pub codex_exe: PathBuf,
    /// Optional extra leading arguments before `-c` flags.
    pub leading_args: Vec<String>,
    /// Tab working directory.
    pub cwd: PathBuf,
    /// Daemon data directory used for caching `generate-json-schema` compatibility checks.
    pub data_dir: PathBuf,
    /// Optional model override.
    pub model: Option<String>,
    /// Optional developer instructions appended to the thread (`hrn sub` / role contract).
    pub developer_instructions: Option<String>,
    /// Optional saved Codex thread UUID to resume via `thread/resume`.
    pub resume_thread_id: Option<String>,
    /// Explicit per-tab environment variables (`HRN_TAB_ID`, `HRN_TAB_TOKEN`, `HRN_TOOL_SOCK`, ...).
    pub extra_env: Vec<(String, String)>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CodexSchemaCache {
    version: String,
    compatible: bool,
    detail: String,
}

/// Verify that `codex_exe` supports the required `app-server` v2 JSON-RPC protocol, caching the
/// result under `<data_dir>/codex-schema-cache.json` keyed by `codex --version`.
pub async fn verify_codex_app_server_schema(
    codex_exe: &Path,
    leading_args: &[String],
    data_dir: &Path,
) -> Result<String> {
    let version = probe_codex_version(codex_exe, leading_args).await?;
    let cache_path = data_dir.join("codex-schema-cache.json");
    if let Ok(raw) = std::fs::read_to_string(&cache_path)
        && let Ok(cached) = serde_json::from_str::<CodexSchemaCache>(&raw)
        && cached.version == version
    {
        if cached.compatible {
            return Ok(version);
        }
        return Err(HrnError::Config(format!(
            "codex app-server schema incompatible ({version}): {}",
            cached.detail
        )));
    }

    let tmp_dir = std::env::temp_dir().join(format!(
        "hrn-codex-schema-{}-{}",
        std::process::id(),
        hrn_edge_ipc::auth::now_unix_ms()
    ));
    let _ = std::fs::create_dir_all(&tmp_dir);
    let mut cmd = tokio::process::Command::new(codex_exe);
    cmd.args(leading_args)
        .args(["app-server", "generate-json-schema", "--out"])
        .arg(&tmp_dir)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(windows)]
    {
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
    let output = tokio::time::timeout(SCHEMA_PROBE_TIMEOUT, cmd.output())
        .await
        .map_err(|_| HrnError::Config("codex generate-json-schema timed out".to_owned()))?
        .map_err(|e| HrnError::Io(format!("spawn codex generate-json-schema: {e}")))?;

    let check = if output.status.success() {
        validate_generated_schema_dir(&tmp_dir)
    } else {
        Err(format!(
            "exit {:?}: {}",
            output.status.code(),
            String::from_utf8_lossy(&output.stderr).trim()
        ))
    };
    let _ = std::fs::remove_dir_all(&tmp_dir);

    let (compatible, detail) = match check {
        Ok(()) => (true, "ok".to_owned()),
        Err(msg) => (false, msg),
    };
    let cache_rec = CodexSchemaCache {
        version: version.clone(),
        compatible,
        detail: detail.clone(),
    };
    if let Ok(encoded) = serde_json::to_string_pretty(&cache_rec) {
        let _ = std::fs::create_dir_all(data_dir);
        let _ = std::fs::write(&cache_path, encoded);
    }
    if compatible {
        Ok(version)
    } else {
        Err(HrnError::Config(format!(
            "codex app-server schema incompatible ({version}): {detail}"
        )))
    }
}

async fn probe_codex_version(codex_exe: &Path, leading_args: &[String]) -> Result<String> {
    let mut cmd = tokio::process::Command::new(codex_exe);
    cmd.args(leading_args)
        .arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(windows)]
    {
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
    let out = tokio::time::timeout(Duration::from_secs(10), cmd.output())
        .await
        .map_err(|_| HrnError::Config("`codex --version` timed out".to_owned()))?
        .map_err(|e| HrnError::Io(format!("spawn `codex --version`: {e}")))?;
    if !out.status.success() {
        return Err(HrnError::Config(format!(
            "`codex --version` failed with {:?}",
            out.status.code()
        )));
    }
    let version = String::from_utf8_lossy(&out.stdout).trim().to_owned();
    if version.is_empty() {
        return Err(HrnError::Config(
            "`codex --version` produced empty output".to_owned(),
        ));
    }
    Ok(version)
}

fn validate_generated_schema_dir(dir: &Path) -> std::result::Result<(), String> {
    let client_raw = std::fs::read_to_string(dir.join("ClientRequest.json"))
        .map_err(|e| format!("missing ClientRequest.json: {e}"))?;
    for req in REQUIRED_CLIENT_METHODS {
        if !client_raw.contains(&format!("\"{req}\"")) {
            return Err(format!("missing required client method `{req}`"));
        }
    }
    let server_raw = std::fs::read_to_string(dir.join("ServerRequest.json"))
        .map_err(|e| format!("missing ServerRequest.json: {e}"))?;
    for req in REQUIRED_SERVER_METHODS {
        if !server_raw.contains(&format!("\"{req}\"")) {
            return Err(format!("missing required server method `{req}`"));
        }
    }
    Ok(())
}

/// Build the P0-1 verified CLI arguments for `codex app-server --stdio`.
#[must_use]
pub fn build_codex_app_server_args(
    leading_args: &[String],
    extra_env: &[(String, String)],
) -> Vec<String> {
    let mut args = leading_args.to_vec();
    for (k, v) in extra_env {
        if k.to_ascii_uppercase().starts_with("HRN_") && is_safe_toml_key(k) {
            let quoted = serde_json::to_string(v).unwrap_or_else(|_| "\"\"".to_owned());
            args.push("-c".to_owned());
            args.push(format!("shell_environment_policy.set.{k}={quoted}"));
        }
    }
    args.push("-c".to_owned());
    args.push("sandbox_workspace_write.network_access=true".to_owned());
    args.push("app-server".to_owned());
    args.push("--stdio".to_owned());
    args
}

fn is_safe_toml_key(k: &str) -> bool {
    !k.is_empty()
        && k.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

#[derive(Clone, Copy, Debug)]
enum CodexApprovalKind {
    CommandExecution,
    FileChange,
}

struct PendingCodexApproval {
    rpc_id: Value,
    kind: CodexApprovalKind,
}

struct PendingCodexUserInput {
    rpc_id: Value,
    question_ids: Vec<String>,
}

struct CodexInner {
    client: Arc<AcpSessionClient>,
    thread_id: Mutex<String>,
    model: Mutex<Option<String>>,
    context_window: Mutex<Option<u64>>,
    context_used: Mutex<Option<u64>>,
    active_turn_id: Mutex<Option<String>>,
    pending_approvals: Mutex<HashMap<String, PendingCodexApproval>>,
    pending_inputs: Mutex<HashMap<String, PendingCodexUserInput>>,
    updates_tx: mpsc::UnboundedSender<AgentSessionUpdate>,
}

/// Structured [`AgentSession`] backed by OpenAI `codex app-server --stdio` (JSON-RPC 2.0 v2).
pub struct CodexAppServerSession {
    inner: Arc<CodexInner>,
}

impl CodexAppServerSession {
    /// Verify schema compatibility, spawn `codex app-server --stdio` inside `job`, initialize and
    /// open/resume a Codex thread, and return the session handle plus update stream.
    pub async fn spawn(
        worker_id: u64,
        cfg: CodexAppServerLaunchConfig,
        job: &ProcessJob,
    ) -> Result<(Arc<Self>, mpsc::UnboundedReceiver<AgentSessionUpdate>)> {
        let _version =
            verify_codex_app_server_schema(&cfg.codex_exe, &cfg.leading_args, &cfg.data_dir)
                .await?;
        let args = build_codex_app_server_args(&cfg.leading_args, &cfg.extra_env);
        let spec = AcpSpawnSpec {
            program: cfg.codex_exe.clone(),
            args,
            cwd: cfg.cwd.clone(),
            extra_env: cfg.extra_env.clone(),
            log_stderr_prefix: None,
        };
        let (client, raw_ev_rx) = AcpSessionClient::spawn(worker_id, &spec, job)?;
        let client = Arc::new(client);

        let _ = client
            .call(
                "initialize",
                json!({
                    "clientInfo": {
                        "name": "hrn-mux",
                        "title": "hrn-mux",
                        "version": env!("CARGO_PKG_VERSION"),
                    },
                    "capabilities": {
                        "experimentalApi": true,
                    }
                }),
                INIT_TIMEOUT,
            )
            .await?;
        client.notify("initialized", json!({}))?;

        let (updates_tx, updates_rx) = mpsc::unbounded_channel::<AgentSessionUpdate>();
        let inner = Arc::new(CodexInner {
            client: Arc::clone(&client),
            thread_id: Mutex::new(String::new()),
            model: Mutex::new(cfg.model.clone()),
            context_window: Mutex::new(None),
            context_used: Mutex::new(None),
            active_turn_id: Mutex::new(None),
            pending_approvals: Mutex::new(HashMap::new()),
            pending_inputs: Mutex::new(HashMap::new()),
            updates_tx,
        });

        let pump_inner = Arc::clone(&inner);
        tokio::spawn(run_codex_event_pump(pump_inner, raw_ev_rx));

        let (thread_id, actual_model) = open_or_resume_codex_thread(&inner, &cfg).await?;
        lock_unpoisoned(&inner.thread_id).clone_from(&thread_id);
        if let Some(ref m) = actual_model {
            *lock_unpoisoned(&inner.model) = Some(m.clone());
        }
        let _ = inner.updates_tx.send(AgentSessionUpdate::Metadata {
            title: None,
            model: actual_model,
            cli_session_id: Some(thread_id),
            capabilities: Some(codex_caps()),
        });
        let _ = inner
            .updates_tx
            .send(AgentSessionUpdate::Status(TabStatus::Idle));

        Ok((Arc::new(Self { inner }), updates_rx))
    }
}

const fn codex_caps() -> BackendCaps {
    BackendCaps {
        structured: true,
        streaming_thinking: true,
        tool_approvals: true,
        fork: true,
        rewind: true,
        compact: true,
        ask_form: true,
        images: true,
        switch_to_pty: true,
    }
}

async fn open_or_resume_codex_thread(
    inner: &CodexInner,
    cfg: &CodexAppServerLaunchConfig,
) -> Result<(String, Option<String>)> {
    let cwd = cfg.cwd.to_string_lossy().into_owned();
    if let Some(tid) = cfg
        .resume_thread_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let mut params = json!({
            "threadId": tid,
            "cwd": cwd,
            "sandbox": "workspace-write",
            "approvalPolicy": "on-request",
        });
        if let Some(obj) = params.as_object_mut() {
            if let Some(ref m) = cfg.model {
                obj.insert("model".to_owned(), json!(m));
            }
            if let Some(ref inst) = cfg.developer_instructions {
                obj.insert("developerInstructions".to_owned(), json!(inst));
            }
        }
        if let Ok(val) = inner
            .client
            .call("thread/resume", params, THREAD_OPEN_TIMEOUT)
            .await
            && let Some(id) = val
                .get("thread")
                .and_then(|t| t.get("id"))
                .and_then(Value::as_str)
        {
            let model = val
                .get("model")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .or_else(|| cfg.model.clone());
            return Ok((id.to_owned(), model));
        }
    }

    let mut params = json!({
        "cwd": cwd,
        "sandbox": "workspace-write",
        "approvalPolicy": "on-request",
    });
    if let Some(obj) = params.as_object_mut() {
        if let Some(ref m) = cfg.model {
            obj.insert("model".to_owned(), json!(m));
        }
        if let Some(ref inst) = cfg.developer_instructions {
            obj.insert("developerInstructions".to_owned(), json!(inst));
        }
    }
    let val = inner
        .client
        .call("thread/start", params, THREAD_OPEN_TIMEOUT)
        .await?;
    let id = val
        .get("thread")
        .and_then(|t| t.get("id"))
        .and_then(Value::as_str)
        .ok_or_else(|| {
            HrnError::Io("codex `thread/start` response missing `thread.id`".to_owned())
        })?
        .to_owned();
    let model = val
        .get("model")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| cfg.model.clone());
    Ok((id, model))
}

async fn run_codex_event_pump(
    inner: Arc<CodexInner>,
    mut rx: mpsc::UnboundedReceiver<AcpClientEvent>,
) {
    let mut stderr_ring = StderrRing::new(40, 240);
    let mut prompt_seq: u64 = 1;
    while let Some(ev) = rx.recv().await {
        match ev {
            AcpClientEvent::Notification { method, params } => {
                handle_codex_notification(&inner, &method, params.as_ref());
            }
            AcpClientEvent::ReverseRequest { id, method, params } => {
                handle_codex_reverse_request(&inner, id, &method, params.as_ref(), &mut prompt_seq);
            }
            AcpClientEvent::StderrLine(line) => {
                stderr_ring.push(&line);
            }
            AcpClientEvent::Exited { code } => {
                if let Some(batch) = stderr_ring.drain_joined()
                    && code.unwrap_or(0) != 0
                {
                    let _ = inner.updates_tx.send(AgentSessionUpdate::Event {
                        turn_id: lock_unpoisoned(&inner.active_turn_id).clone(),
                        step_id: None,
                        sub_id: None,
                        event: TabEvent::Diagnostic {
                            severity: DiagnosticSeverity::Warning,
                            message: format!("codex app-server stderr:\n{batch}"),
                            artifact: None,
                        },
                        replaying: false,
                    });
                }
                lock_unpoisoned(&inner.pending_approvals).clear();
                lock_unpoisoned(&inner.pending_inputs).clear();
                let _ = inner.updates_tx.send(AgentSessionUpdate::Exited { code });
                break;
            }
        }
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "centralized notification dispatch table for Codex app-server v2 protocol methods"
)]
fn handle_codex_notification(inner: &CodexInner, method: &str, params: Option<&Value>) {
    let Some(p) = params else {
        return;
    };
    let turn_id = p
        .get("turnId")
        .or_else(|| p.get("turn").and_then(|t| t.get("id")))
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| lock_unpoisoned(&inner.active_turn_id).clone());

    match method {
        "turn/started" => {
            if let Some(ref tid) = turn_id {
                *lock_unpoisoned(&inner.active_turn_id) = Some(tid.clone());
            }
            let _ = inner
                .updates_tx
                .send(AgentSessionUpdate::Status(TabStatus::Working));
        }
        "item/agentMessage/delta" => {
            if let Some(delta) = p.get("delta").and_then(Value::as_str)
                && !delta.is_empty()
            {
                emit_ev(
                    inner,
                    turn_id,
                    TabEvent::TextDelta {
                        delta: delta.to_owned(),
                        block_id: p.get("itemId").and_then(Value::as_str).map(str::to_owned),
                    },
                );
            }
        }
        "item/reasoning/textDelta" | "item/reasoning/summaryTextDelta" => {
            if let Some(delta) = p.get("delta").and_then(Value::as_str)
                && !delta.is_empty()
            {
                emit_ev(
                    inner,
                    turn_id,
                    TabEvent::ThinkingDelta {
                        delta: delta.to_owned(),
                        block_id: p.get("itemId").and_then(Value::as_str).map(str::to_owned),
                    },
                );
            }
        }
        "item/started" => {
            if let Some(ev) = map_codex_item_started(p.get("item")) {
                let running = running_update_for(&ev);
                emit_ev(inner, turn_id.clone(), ev);
                if let Some(upd) = running {
                    emit_ev(inner, turn_id, upd);
                }
            }
        }
        "item/commandExecution/outputDelta" | "item/fileChange/outputDelta" => {
            if let Some(delta) = p.get("delta").and_then(Value::as_str)
                && !delta.is_empty()
            {
                let call_id = p
                    .get("itemId")
                    .and_then(Value::as_str)
                    .unwrap_or("cmd")
                    .to_owned();
                emit_ev(
                    inner,
                    turn_id,
                    TabEvent::ToolDelta {
                        call_id,
                        delta: delta.to_owned(),
                        block_id: None,
                    },
                );
            }
        }
        "item/completed" => {
            for ev in map_codex_item_completed(p.get("item")) {
                emit_ev(inner, turn_id.clone(), ev);
            }
        }
        "turn/diff/updated" => {
            if let Some(diff) = p
                .get("diff")
                .and_then(Value::as_str)
                .filter(|d| !d.trim().is_empty())
            {
                let call_id = turn_id.clone().unwrap_or_else(|| "turn".to_owned());
                emit_ev(
                    inner,
                    turn_id,
                    TabEvent::FileDiff {
                        call_id,
                        path: "workspace".to_owned(),
                        unified_diff: diff.to_owned(),
                        state: DiffState::Applied,
                        artifact: None,
                        added: None,
                        removed: None,
                    },
                );
            }
        }
        "turn/plan/updated" => {
            if let Some(phases) = map_codex_plan_to_todos(p) {
                emit_ev(inner, turn_id, TabEvent::TodosUpdated { phases });
            }
        }
        "thread/tokenUsage/updated" => {
            let model = lock_unpoisoned(&inner.model).clone();
            if let Some(ev) = map_codex_token_usage(model, p) {
                if let TabEvent::LlmCall {
                    context_window,
                    context_used,
                    ..
                } = &ev
                {
                    if context_window.is_some() {
                        *lock_unpoisoned(&inner.context_window) = *context_window;
                    }
                    if context_used.is_some() {
                        *lock_unpoisoned(&inner.context_used) = *context_used;
                    }
                }
                emit_ev(inner, turn_id, ev);
            }
        }
        "turn/completed" => handle_codex_turn_completed(inner, p, turn_id),
        "thread/name/updated" => {
            if let Some(title) = p
                .get("name")
                .or_else(|| p.get("title"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                let _ = inner.updates_tx.send(AgentSessionUpdate::Metadata {
                    title: Some(title.to_owned()),
                    model: None,
                    cli_session_id: None,
                    capabilities: None,
                });
            }
        }
        "error" => {
            let msg = p
                .get("error")
                .and_then(|e| e.get("message"))
                .or_else(|| p.get("message"))
                .and_then(Value::as_str)
                .unwrap_or("codex error")
                .to_owned();
            emit_ev(
                inner,
                turn_id,
                TabEvent::Diagnostic {
                    severity: DiagnosticSeverity::Error,
                    message: msg,
                    artifact: None,
                },
            );
        }
        _ => {}
    }
}

fn emit_ev(inner: &CodexInner, turn_id: Option<String>, event: TabEvent) {
    let _ = inner.updates_tx.send(AgentSessionUpdate::Event {
        turn_id,
        step_id: None,
        sub_id: None,
        event,
        replaying: false,
    });
}

fn running_update_for(ev: &TabEvent) -> Option<TabEvent> {
    match ev {
        TabEvent::ToolStart { call_id, .. } => Some(TabEvent::ToolUpdate {
            call_id: call_id.clone(),
            status: ToolStatus::Running,
            title: None,
            kind: None,
        }),
        _ => None,
    }
}

fn map_codex_item_started(item: Option<&Value>) -> Option<TabEvent> {
    let obj = item?.as_object()?;
    let item_type = obj.get("type").and_then(Value::as_str)?;
    let call_id = obj.get("id").and_then(Value::as_str)?.to_owned();
    match item_type {
        "commandExecution" => Some(TabEvent::ToolStart {
            call_id,
            name: "shell".to_owned(),
            arguments: obj
                .get("command")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
        }),
        "fileChange" => Some(TabEvent::ToolStart {
            call_id,
            name: "file_change".to_owned(),
            arguments: obj
                .get("changes")
                .map(|c| serde_json::to_string(c).unwrap_or_default())
                .unwrap_or_default(),
        }),
        "mcpToolCall" => Some(TabEvent::ToolStart {
            call_id,
            name: obj
                .get("tool")
                .and_then(Value::as_str)
                .unwrap_or("mcp")
                .to_owned(),
            arguments: obj
                .get("arguments")
                .map(|a| serde_json::to_string(a).unwrap_or_default())
                .unwrap_or_default(),
        }),
        _ => None,
    }
}

fn map_codex_item_completed(item: Option<&Value>) -> Vec<TabEvent> {
    let mut out = Vec::new();
    let Some(obj) = item.and_then(Value::as_object) else {
        return out;
    };
    let Some(item_type) = obj.get("type").and_then(Value::as_str) else {
        return out;
    };
    let Some(call_id) = obj.get("id").and_then(Value::as_str).map(str::to_owned) else {
        return out;
    };
    match item_type {
        "commandExecution" => {
            let status = obj.get("status").and_then(Value::as_str).unwrap_or("");
            let exit_code = obj
                .get("exitCode")
                .and_then(Value::as_i64)
                .and_then(|v| i32::try_from(v).ok());
            let duration_ms = obj.get("durationMs").and_then(Value::as_u64);
            let output = obj
                .get("aggregatedOutput")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            let is_error =
                status == "failed" || status == "declined" || exit_code.is_some_and(|c| c != 0);
            out.push(TabEvent::ToolDone {
                call_id,
                name: "shell".to_owned(),
                output,
                is_error,
                duration_ms,
                exit_code,
                artifact: None,
            });
        }
        "fileChange" => {
            let status = obj.get("status").and_then(Value::as_str).unwrap_or("");
            let state = if matches!(status, "failed" | "declined") {
                DiffState::Rejected
            } else {
                DiffState::Applied
            };
            if let Some(changes) = obj.get("changes").and_then(Value::as_array) {
                for ch in changes {
                    let path = ch
                        .get("path")
                        .and_then(Value::as_str)
                        .unwrap_or("file")
                        .to_owned();
                    let diff = ch
                        .get("diff")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned();
                    out.push(TabEvent::FileDiff {
                        call_id: call_id.clone(),
                        path,
                        unified_diff: diff,
                        state,
                        artifact: None,
                        added: None,
                        removed: None,
                    });
                }
            }
            out.push(TabEvent::ToolDone {
                call_id,
                name: "file_change".to_owned(),
                output: status.to_owned(),
                is_error: matches!(state, DiffState::Rejected),
                duration_ms: None,
                exit_code: None,
                artifact: None,
            });
        }
        "mcpToolCall" => {
            let status = obj.get("status").and_then(Value::as_str).unwrap_or("");
            let name = obj
                .get("tool")
                .and_then(Value::as_str)
                .unwrap_or("mcp")
                .to_owned();
            let output = obj
                .get("result")
                .or_else(|| obj.get("error"))
                .map(|v| serde_json::to_string(v).unwrap_or_default())
                .unwrap_or_default();
            out.push(TabEvent::ToolDone {
                call_id,
                name,
                output,
                is_error: status == "failed",
                duration_ms: obj.get("durationMs").and_then(Value::as_u64),
                exit_code: None,
                artifact: None,
            });
        }
        _ => {}
    }
    out
}

fn map_codex_plan_to_todos(params: &Value) -> Option<Vec<TodoPhase>> {
    let plan = params.get("plan")?.as_array()?;
    let mut tasks = Vec::with_capacity(plan.len());
    for step in plan {
        let content = step.get("step").and_then(Value::as_str)?.trim();
        if content.is_empty() {
            continue;
        }
        let status = match step.get("status").and_then(Value::as_str).unwrap_or("") {
            "inProgress" | "in_progress" => TodoStatus::InProgress,
            "completed" => TodoStatus::Completed,
            _ => TodoStatus::Pending,
        };
        tasks.push(TodoItem {
            content: content.to_owned(),
            status,
        });
    }
    Some(vec![TodoPhase {
        name: hrn_kernel::DEFAULT_PHASE.to_owned(),
        tasks,
    }])
}

fn map_codex_token_usage(model: Option<String>, params: &Value) -> Option<TabEvent> {
    let usage_obj = params.get("tokenUsage").or_else(|| params.get("usage"))?;
    let per_request = usage_obj.get("last");
    let last = per_request.or_else(|| usage_obj.get("total"))?;
    let prompt_tokens = last.get("inputTokens").and_then(Value::as_u64).unwrap_or(0);
    let completion_tokens = last
        .get("outputTokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let cache_read_tokens = last
        .get("cachedInputTokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let cache_write_tokens = last
        .get("cacheWriteInputTokens")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let reasoning_tokens = last.get("reasoningOutputTokens").and_then(Value::as_u64);
    let model = model.unwrap_or_else(|| "codex".to_owned());
    let context_window = usage_obj
        .get("modelContextWindow")
        .and_then(Value::as_u64)
        .or_else(|| model_context_window(&model));
    Some(TabEvent::LlmCall {
        model,
        first_token_ms: None,
        duration_ms: 0,
        finish_reason: FinishReason::Stop,
        usage: Some(Usage {
            prompt_tokens,
            completion_tokens,
            total_tokens: prompt_tokens.saturating_add(completion_tokens),
            cache_read_tokens: (cache_read_tokens > 0).then_some(cache_read_tokens),
            cache_write_tokens: (cache_write_tokens > 0).then_some(cache_write_tokens),
            reasoning_tokens,
            cost_micros: None,
        }),
        context_window,
        // Codex `inputTokens` already counts cached input.
        context_used: per_request.map(|_| prompt_tokens),
    })
}

fn codex_turn_done(
    turn_id: String,
    model: Option<String>,
    reported: Option<u64>,
    context_used: Option<u64>,
) -> TabEvent {
    let context_window = reported.or_else(|| model.as_deref().and_then(model_context_window));
    TabEvent::TurnDone {
        turn_id,
        model,
        text: String::new(),
        usage: None,
        context_window,
        context_used,
    }
}

fn handle_codex_turn_completed(inner: &CodexInner, params: &Value, turn_id: Option<String>) {
    *lock_unpoisoned(&inner.active_turn_id) = None;
    let turn = params.get("turn");
    let status = turn
        .and_then(|t| t.get("status"))
        .and_then(Value::as_str)
        .unwrap_or("completed");
    let tid = turn_id.unwrap_or_else(|| "turn".to_owned());
    let model = lock_unpoisoned(&inner.model).clone();
    match status {
        "failed" => {
            let msg = turn
                .and_then(|t| t.get("error"))
                .and_then(|e| e.get("message"))
                .and_then(Value::as_str)
                .unwrap_or("codex turn failed")
                .to_owned();
            emit_ev(
                inner,
                Some(tid.clone()),
                TabEvent::TurnError {
                    turn_id: tid,
                    code: turn_error_code::BACKEND.to_owned(),
                    message: msg,
                },
            );
        }
        "interrupted" => {
            emit_ev(
                inner,
                Some(tid.clone()),
                TabEvent::TurnError {
                    turn_id: tid,
                    code: turn_error_code::CANCELLED.to_owned(),
                    message: "turn interrupted".to_owned(),
                },
            );
        }
        _ => {
            let reported = *lock_unpoisoned(&inner.context_window);
            let used = *lock_unpoisoned(&inner.context_used);
            emit_ev(
                inner,
                Some(tid.clone()),
                codex_turn_done(tid, model, reported, used),
            );
        }
    }
    let _ = inner
        .updates_tx
        .send(AgentSessionUpdate::Status(TabStatus::Idle));
}

fn handle_codex_reverse_request(
    inner: &CodexInner,
    rpc_id: Value,
    method: &str,
    params: Option<&Value>,
    prompt_seq: &mut u64,
) {
    let thread_id = lock_unpoisoned(&inner.thread_id).clone();
    let turn_id = lock_unpoisoned(&inner.active_turn_id).clone();
    match method {
        "item/commandExecution/requestApproval" | "item/fileChange/requestApproval" => {
            let kind = if method.contains("commandExecution") {
                CodexApprovalKind::CommandExecution
            } else {
                CodexApprovalKind::FileChange
            };
            let prompt_id = format!("codex_apr_{}", *prompt_seq);
            *prompt_seq = prompt_seq.saturating_add(1);
            let call_id = params
                .and_then(|p| p.get("itemId"))
                .and_then(Value::as_str)
                .map(str::to_owned);
            let summary = params
                .and_then(|p| {
                    p.get("command")
                        .and_then(Value::as_str)
                        .or_else(|| p.get("reason").and_then(Value::as_str))
                })
                .unwrap_or(match kind {
                    CodexApprovalKind::CommandExecution => "Run command",
                    CodexApprovalKind::FileChange => "Apply file changes",
                })
                .to_owned();
            let request = ApprovalRequest {
                id: prompt_id.clone(),
                session_id: thread_id,
                call_id,
                tool_name: match kind {
                    CodexApprovalKind::CommandExecution => "shell".to_owned(),
                    CodexApprovalKind::FileChange => "file_change".to_owned(),
                },
                summary,
                diff: None,
                reason: params
                    .and_then(|p| p.get("reason"))
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                targets: Vec::new(),
                choices: vec![ApprovalGrantScope::Once, ApprovalGrantScope::ToolSession],
                tier: None,
                expires_at_ms: None,
            };
            lock_unpoisoned(&inner.pending_approvals)
                .insert(prompt_id, PendingCodexApproval { rpc_id, kind });
            let _ = inner
                .updates_tx
                .send(AgentSessionUpdate::Status(TabStatus::WaitingInput));
            emit_ev(inner, turn_id, TabEvent::ApprovalRequested { request });
        }
        "item/tool/requestUserInput" => {
            let prompt_id = format!("codex_ask_{}", *prompt_seq);
            *prompt_seq = prompt_seq.saturating_add(1);
            let (form, qids) = parse_codex_user_input_form(params);
            let request = AskRequest {
                id: prompt_id.clone(),
                session_id: thread_id,
                form,
            };
            lock_unpoisoned(&inner.pending_inputs).insert(
                prompt_id,
                PendingCodexUserInput {
                    rpc_id,
                    question_ids: qids,
                },
            );
            let _ = inner
                .updates_tx
                .send(AgentSessionUpdate::Status(TabStatus::WaitingInput));
            emit_ev(inner, turn_id, TabEvent::AskRequested { request });
        }
        other => {
            let _ = inner.client.respond_err(
                rpc_id,
                RPC_METHOD_NOT_FOUND,
                format!("unsupported codex server request `{other}`"),
            );
        }
    }
}

fn parse_codex_user_input_form(params: Option<&Value>) -> (Form, Vec<String>) {
    let mut items = Vec::new();
    let mut qids = Vec::new();
    if let Some(questions) = params
        .and_then(|p| p.get("questions"))
        .and_then(Value::as_array)
    {
        for (idx, q) in questions.iter().enumerate() {
            let id = q
                .get("id")
                .and_then(Value::as_str)
                .map_or_else(|| format!("q_{idx}"), str::to_owned);
            let question = q
                .get("question")
                .and_then(Value::as_str)
                .unwrap_or("Input required")
                .to_owned();
            let options: Vec<Choice> = q
                .get("options")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(|opt| {
                    let label = opt.get("label")?.as_str()?.to_owned();
                    Some(Choice {
                        value: label.clone(),
                        label,
                        checked: false,
                    })
                })
                .collect();
            let kind = if options.is_empty() {
                Kind::Text(Box::default())
            } else {
                Kind::One
            };
            qids.push(id.clone());
            items.push(Item::Field(Field {
                name: id,
                question,
                required: true,
                kind,
                options,
                other: q.get("isOther").and_then(Value::as_bool).unwrap_or(false),
            }));
        }
    }
    (Form { items }, qids)
}

fn codex_approval_response(_kind: CodexApprovalKind, decision: &ApprovalDecision) -> Value {
    let wire = match decision {
        ApprovalDecision::Approve {
            scope: ApprovalGrantScope::Once,
        } => "accept",
        ApprovalDecision::Approve { .. } => "acceptForSession",
        ApprovalDecision::Deny | ApprovalDecision::DenyAndSend { .. } => "decline",
    };
    json!({ "decision": wire })
}

impl CodexAppServerSession {
    fn start_turn(
        &self,
        prompt: String,
        input: Vec<Value>,
        client_msg_id: Option<String>,
    ) -> BoxFuture<Result<()>> {
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            let thread_id = lock_unpoisoned(&inner.thread_id).clone();
            if thread_id.is_empty() {
                return Err(HrnError::Internal(
                    "codex thread has not finished initializing".to_owned(),
                ));
            }
            let mut params = json!({
                "threadId": thread_id,
                "input": input,
            });
            if let Some(ref cid) = client_msg_id
                && let Some(obj) = params.as_object_mut()
            {
                obj.insert("clientUserMessageId".to_owned(), json!(cid));
            }
            let res = inner
                .client
                .call("turn/start", params, ACTION_TIMEOUT)
                .await?;
            let turn_id = res
                .get("turn")
                .and_then(|t| t.get("id"))
                .and_then(Value::as_str)
                .map_or_else(|| "turn".to_owned(), str::to_owned);
            *lock_unpoisoned(&inner.active_turn_id) = Some(turn_id.clone());
            let _ = inner
                .updates_tx
                .send(AgentSessionUpdate::Status(TabStatus::Working));
            emit_ev(
                &inner,
                Some(turn_id.clone()),
                TabEvent::TurnStart {
                    turn_id,
                    user_text: prompt,
                    client_msg_id,
                },
            );
            Ok(())
        })
    }
}

impl AgentSession for CodexAppServerSession {
    fn protocol(&self) -> StructuredProtocol {
        StructuredProtocol::CodexAppServer
    }

    fn capabilities(&self) -> BackendCaps {
        codex_caps()
    }

    fn cli_session_id(&self) -> Option<String> {
        let tid = lock_unpoisoned(&self.inner.thread_id).clone();
        (!tid.is_empty()).then_some(tid)
    }

    fn model(&self) -> Option<String> {
        lock_unpoisoned(&self.inner.model).clone()
    }

    fn send_prompt(&self, prompt: String, client_msg_id: Option<String>) -> BoxFuture<Result<()>> {
        let input = vec![json!({ "type": "text", "text": prompt })];
        self.start_turn(prompt, input, client_msg_id)
    }

    fn send_prompt_with_images(
        &self,
        prompt: String,
        client_msg_id: Option<String>,
        images: Vec<PromptImage>,
    ) -> BoxFuture<Result<()>> {
        let (user_text, input) =
            image_prompt_blocks(&prompt, &images, |img| Some(codex_image_item(img)));
        self.start_turn(user_text, input, client_msg_id)
    }

    fn cancel(&self) -> BoxFuture<Result<()>> {
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            let pending_aprs: Vec<(String, PendingCodexApproval)> =
                lock_unpoisoned(&inner.pending_approvals).drain().collect();
            for (id, pend) in pending_aprs {
                let _ = inner.client.respond_ok(
                    pend.rpc_id,
                    codex_approval_response(pend.kind, &ApprovalDecision::Deny),
                );
                emit_ev(
                    &inner,
                    lock_unpoisoned(&inner.active_turn_id).clone(),
                    TabEvent::ApprovalResolved {
                        id,
                        decision: ApprovalDecision::Deny,
                        resolved_by: Some("cancel".to_owned()),
                    },
                );
            }
            let pending_in: Vec<(String, PendingCodexUserInput)> =
                lock_unpoisoned(&inner.pending_inputs).drain().collect();
            for (id, pend) in pending_in {
                let _ = inner
                    .client
                    .respond_ok(pend.rpc_id, json!({ "answers": {} }));
                emit_ev(
                    &inner,
                    lock_unpoisoned(&inner.active_turn_id).clone(),
                    TabEvent::AskResolved {
                        id,
                        answered: false,
                        resolved_by: Some("cancel".to_owned()),
                    },
                );
            }
            let thread_id = lock_unpoisoned(&inner.thread_id).clone();
            let turn_id = lock_unpoisoned(&inner.active_turn_id).clone();
            if !thread_id.is_empty()
                && let Some(tid) = turn_id
            {
                let _ = inner
                    .client
                    .call(
                        "turn/interrupt",
                        json!({ "threadId": thread_id, "turnId": tid }),
                        Duration::from_secs(5),
                    )
                    .await;
            }
            Ok(())
        })
    }

    fn resolve_approval(&self, id: String, decision: ApprovalDecision) -> BoxFuture<Result<()>> {
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            let pend = lock_unpoisoned(&inner.pending_approvals)
                .remove(&id)
                .ok_or_else(|| HrnError::NotFound(format!("no pending codex approval `{id}`")))?;
            inner
                .client
                .respond_ok(pend.rpc_id, codex_approval_response(pend.kind, &decision))?;
            emit_ev(
                &inner,
                lock_unpoisoned(&inner.active_turn_id).clone(),
                TabEvent::ApprovalResolved {
                    id,
                    decision,
                    resolved_by: Some("user".to_owned()),
                },
            );
            let _ = inner
                .updates_tx
                .send(AgentSessionUpdate::Status(TabStatus::Working));
            Ok(())
        })
    }

    fn resolve_ask(&self, id: String, answers: Option<Value>) -> BoxFuture<Result<()>> {
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            let pend = lock_unpoisoned(&inner.pending_inputs)
                .remove(&id)
                .ok_or_else(|| HrnError::NotFound(format!("no pending codex ask `{id}`")))?;
            let answered = answers.is_some();
            let mut answer_map = Map::new();
            if let Some(val) = answers {
                if let Some(obj) = val.as_object() {
                    for (k, v) in obj {
                        let list = match v {
                            Value::Array(arr) => arr
                                .iter()
                                .filter_map(|x| x.as_str().map(str::to_owned))
                                .collect::<Vec<_>>(),
                            Value::String(s) => vec![s.clone()],
                            other => vec![other.to_string()],
                        };
                        answer_map.insert(k.clone(), json!({ "answers": list }));
                    }
                } else if let Some(first_qid) = pend.question_ids.first() {
                    let text = val.as_str().map_or_else(|| val.to_string(), str::to_owned);
                    answer_map.insert(first_qid.clone(), json!({ "answers": [text] }));
                }
            }
            inner
                .client
                .respond_ok(pend.rpc_id, json!({ "answers": answer_map }))?;
            emit_ev(
                &inner,
                lock_unpoisoned(&inner.active_turn_id).clone(),
                TabEvent::AskResolved {
                    id,
                    answered,
                    resolved_by: Some("user".to_owned()),
                },
            );
            let _ = inner
                .updates_tx
                .send(AgentSessionUpdate::Status(TabStatus::Working));
            Ok(())
        })
    }

    fn session_action(&self, req: TabSessionActionRequest) -> BoxFuture<Result<Value>> {
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            let thread_id = lock_unpoisoned(&inner.thread_id).clone();
            match req.kind {
                TabSessionActionKind::Fork { .. } => {
                    inner
                        .client
                        .call(
                            "thread/fork",
                            json!({ "threadId": thread_id }),
                            ACTION_TIMEOUT,
                        )
                        .await
                }
                TabSessionActionKind::Rewind { turns, .. } => {
                    inner
                        .client
                        .call(
                            "thread/rollback",
                            json!({ "threadId": thread_id, "numTurns": turns.unwrap_or(1).max(1) }),
                            ACTION_TIMEOUT,
                        )
                        .await
                }
                TabSessionActionKind::Compact => {
                    inner
                        .client
                        .call(
                            "thread/compact/start",
                            json!({ "threadId": thread_id }),
                            ACTION_TIMEOUT,
                        )
                        .await
                }
                TabSessionActionKind::SetModel { model } => {
                    *lock_unpoisoned(&inner.model) = Some(model.clone());
                    let _ = inner.updates_tx.send(AgentSessionUpdate::Metadata {
                        title: None,
                        model: Some(model),
                        cli_session_id: None,
                        capabilities: None,
                    });
                    Ok(json!({ "ok": true }))
                }
                TabSessionActionKind::SetMode { .. } => Err(HrnError::Config(
                    "codex app-server does not support live mode switching via set_mode".to_owned(),
                )),
            }
        })
    }

    fn rss_bytes(&self) -> Option<u64> {
        self.inner.client.rss_bytes()
    }

    fn shutdown(&self) -> BoxFuture<Result<()>> {
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            let thread_id = lock_unpoisoned(&inner.thread_id).clone();
            if !thread_id.is_empty() {
                let _ = inner
                    .client
                    .call(
                        "thread/unsubscribe",
                        json!({ "threadId": thread_id }),
                        Duration::from_secs(2),
                    )
                    .await;
            }
            inner.client.kill();
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codex_app_server_args_preserve_hrn_tokens_and_enable_loopback_network() {
        let env = vec![
            ("HRN_TAB_TOKEN".to_owned(), "tok-secret".to_owned()),
            (
                "HRN_TOOL_SOCK".to_owned(),
                "41234:tok-secret:tab_1".to_owned(),
            ),
            ("OTHER_KEY".to_owned(), "ignored".to_owned()),
        ];
        let args = build_codex_app_server_args(&[], &env);
        assert!(
            args.iter()
                .any(|a| a == r#"shell_environment_policy.set.HRN_TAB_TOKEN="tok-secret""#)
        );
        assert!(
            args.iter()
                .any(|a| a
                    == r#"shell_environment_policy.set.HRN_TOOL_SOCK="41234:tok-secret:tab_1""#)
        );
        assert!(!args.iter().any(|a| a.contains("OTHER_KEY")));
        assert!(
            args.iter()
                .any(|a| a == "sandbox_workspace_write.network_access=true")
        );
        assert!(args.ends_with(&["app-server".to_owned(), "--stdio".to_owned()]));
    }

    #[test]
    fn codex_plan_maps_to_canonical_todos_updated() {
        let phases = map_codex_plan_to_todos(&json!({
            "plan": [
                { "step": "Inspect files", "status": "completed" },
                { "step": "Implement fix", "status": "inProgress" },
                { "step": "Run checks", "status": "pending" }
            ]
        }))
        .expect("phases");
        assert_eq!(phases.len(), 1);
        assert_eq!(phases[0].tasks.len(), 3);
        assert_eq!(phases[0].tasks[0].status, TodoStatus::Completed);
        assert_eq!(phases[0].tasks[1].status, TodoStatus::InProgress);
        assert_eq!(phases[0].tasks[2].status, TodoStatus::Pending);
    }

    #[test]
    fn codex_context_window_comes_from_reported_value() {
        let params = json!({
            "tokenUsage": {
                "last": { "inputTokens": 1000, "outputTokens": 10 },
                "modelContextWindow": 272_000
            }
        });
        let ev = map_codex_token_usage(Some("gpt-5-codex".to_owned()), &params).expect("llm");
        assert!(matches!(
            ev,
            TabEvent::LlmCall {
                context_window: Some(272_000),
                context_used: Some(1000),
                ..
            }
        ));
        let total_only = json!({ "tokenUsage": { "total": { "inputTokens": 9000 } } });
        assert!(matches!(
            map_codex_token_usage(None, &total_only),
            Some(TabEvent::LlmCall {
                context_used: None,
                ..
            })
        ));
        let unreported = json!({ "tokenUsage": { "last": { "inputTokens": 1 } } });
        assert!(matches!(
            map_codex_token_usage(Some("gpt-5-codex".to_owned()), &unreported),
            Some(TabEvent::LlmCall {
                context_window: None,
                ..
            })
        ));

        assert!(matches!(
            codex_turn_done(
                "t1".to_owned(),
                Some("gpt-5-codex".to_owned()),
                Some(272_000),
                Some(1000)
            ),
            TabEvent::TurnDone {
                context_window: Some(272_000),
                context_used: Some(1000),
                ..
            }
        ));
        assert!(matches!(
            codex_turn_done("t1".to_owned(), Some("gpt-5-codex".to_owned()), None, None),
            TabEvent::TurnDone {
                context_window: None,
                ..
            }
        ));
    }
}
