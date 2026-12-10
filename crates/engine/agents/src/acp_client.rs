//! Reusable ACP (Agent Client Protocol) child-process and JSON-RPC client.
//!
//! Powers both:
//! - the Zed IDE multi-session supervisor (`crates/bins/harness/src/acp/supervisor.rs`), via
//!   [`AcpWorkerProcess`] and shared ACP wire helpers, and
//! - `hrn-mux` structured tabs (`HrnAcp`, `AgyAcp`), via [`AcpSessionClient`] and
//!   [`AcpCapabilities`].

use crate::env::apply_sanitized_worker_env;
use crate::rpc::{RpcMessage, acp_stderr_log, read_ndjson_line, rpc_id_key, spawn_ndjson_writer};
use hrn_edge_proc::{ProcessJob, query_child_rss_bytes};
use hrn_edge_rt::lock_unpoisoned;
use hrn_kernel::{HrnError, Result};
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::BufReader;
use tokio::process::{Child, Command};
use tokio::sync::{mpsc, oneshot};

const RSS_SAMPLE_INTERVAL: Duration = Duration::from_secs(5);

/// Process launch specification for spawning an ACP stdio child inside a [`ProcessJob`].
#[derive(Clone, Debug)]
pub struct AcpSpawnSpec {
    /// Executable path (`hrn`, `agy`, etc.).
    pub program: PathBuf,
    /// CLI arguments passed to `program`.
    pub args: Vec<String>,
    /// Working directory for the worker process.
    pub cwd: PathBuf,
    /// Explicit per-session/tab environment variables applied after `HRN_*` sanitization.
    pub extra_env: Vec<(String, String)>,
    /// Optional prefix for forwarding stderr lines to `[hrn-acp]` stderr logs (used by Zed bridge).
    pub log_stderr_prefix: Option<String>,
}

/// Low-level event emitted by an [`AcpWorkerProcess`] reader task.
#[derive(Clone, Debug)]
pub enum AcpWorkerEvent {
    /// Valid JSON-RPC 2.0 frame parsed from worker stdout.
    Message(RpcMessage),
    /// Non-empty diagnostic line read from worker stderr.
    StderrLine(String),
    /// Worker stdout closed and process exited.
    Exited {
        /// Exit code reported by the OS, if any.
        code: Option<i32>,
    },
}

/// Handle to a running ACP stdio worker child assigned to a [`ProcessJob`].
pub struct AcpWorkerProcess {
    worker_id: u64,
    pid: Option<u32>,
    rss_bytes: Arc<AtomicU64>,
    tx: mpsc::UnboundedSender<RpcMessage>,
    kill_tx: Option<oneshot::Sender<()>>,
}

impl AcpWorkerProcess {
    /// Spawn a child process from `spec`, assign it to `job`, and stream [`AcpWorkerEvent`]s to
    /// `ev_tx`.
    pub fn spawn_into_job(
        worker_id: u64,
        spec: &AcpSpawnSpec,
        job: &ProcessJob,
        ev_tx: mpsc::UnboundedSender<AcpWorkerEvent>,
    ) -> Result<Self> {
        let mut cmd = Command::new(&spec.program);
        cmd.args(&spec.args)
            .current_dir(&spec.cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(windows)]
        {
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            cmd.creation_flags(CREATE_NO_WINDOW);
        }
        apply_sanitized_worker_env(&mut cmd, &spec.extra_env);

        let mut child = cmd.spawn().map_err(|e| {
            HrnError::Io(format!(
                "failed to spawn ACP worker `{}`: {e}",
                spec.program.display()
            ))
        })?;

        #[cfg(windows)]
        if let Some(handle) = child.raw_handle() {
            let _ = job.assign_raw_handle(handle);
        }
        let pid = child.id();
        if let Some(pid) = pid {
            let _ = job.assign_pid(pid);
        }

        let stdin = child.stdin.take().ok_or_else(|| {
            HrnError::Internal("spawned ACP worker missing piped stdin".to_owned())
        })?;
        let stdout = child.stdout.take().ok_or_else(|| {
            HrnError::Internal("spawned ACP worker missing piped stdout".to_owned())
        })?;
        let stderr = child.stderr.take();

        let (tx, _writer_task) = spawn_ndjson_writer(stdin);
        let (kill_tx, kill_rx) = oneshot::channel();
        let rss_bytes = Arc::new(AtomicU64::new(query_child_rss_bytes(&child).unwrap_or(0)));

        if let Some(stderr_pipe) = stderr {
            let prefix = spec.log_stderr_prefix.clone();
            let stderr_tx = ev_tx.clone();
            tokio::spawn(drain_worker_stderr(stderr_pipe, prefix, stderr_tx));
        }

        tokio::spawn(run_worker_io(
            worker_id,
            child,
            stdout,
            kill_rx,
            ev_tx,
            Arc::clone(&rss_bytes),
        ));

        Ok(Self {
            worker_id,
            pid,
            rss_bytes,
            tx,
            kill_tx: Some(kill_tx),
        })
    }

    /// Unique supervisor-assigned worker identifier.
    #[must_use]
    pub const fn worker_id(&self) -> u64 {
        self.worker_id
    }

    /// OS process identifier, if available.
    #[must_use]
    pub const fn pid(&self) -> Option<u32> {
        self.pid
    }

    /// Latest sampled working-set / private RSS bytes of the child process (`None` if unavailable).
    #[must_use]
    pub fn rss_bytes(&self) -> Option<u64> {
        let v = self.rss_bytes.load(Ordering::Relaxed);
        (v > 0).then_some(v)
    }

    /// Enqueue a JSON-RPC message on the worker's stdin writer task.
    pub fn send(&self, msg: RpcMessage) -> bool {
        self.tx.send(msg).is_ok()
    }

    /// Signal the worker I/O task to terminate the child process promptly.
    pub fn kill(&mut self) {
        if let Some(tx) = self.kill_tx.take() {
            let _ = tx.send(());
        }
    }
}

async fn run_worker_io(
    worker_id: u64,
    mut child: Child,
    stdout: tokio::process::ChildStdout,
    mut kill_rx: oneshot::Receiver<()>,
    ev_tx: mpsc::UnboundedSender<AcpWorkerEvent>,
    rss_bytes: Arc<AtomicU64>,
) {
    let mut reader = BufReader::new(stdout);
    let mut rss_tick = tokio::time::interval(RSS_SAMPLE_INTERVAL);
    rss_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = &mut kill_rx => {
                let _ = child.start_kill();
                let _ = child.wait().await;
                break;
            }
            _ = rss_tick.tick() => {
                if let Some(bytes) = query_child_rss_bytes(&child) {
                    rss_bytes.store(bytes, Ordering::Relaxed);
                }
            }
            line_res = read_ndjson_line(&mut reader) => {
                if let Ok(Some(line)) = line_res {
                    match RpcMessage::parse_line(&line) {
                        Ok(msg) => {
                            if ev_tx.send(AcpWorkerEvent::Message(msg)).is_err() {
                                let _ = child.start_kill();
                                break;
                            }
                        }
                        Err(err) => {
                            acp_stderr_log(&format!(
                                "worker {worker_id} emitted non-JSON-RPC stdout line ({err}): {line}"
                            ));
                        }
                    }
                } else {
                    let code = child.wait().await.ok().and_then(|s| s.code());
                    let _ = ev_tx.send(AcpWorkerEvent::Exited { code });
                    break;
                }
            }
        }
    }
}

async fn drain_worker_stderr(
    stderr: tokio::process::ChildStderr,
    log_prefix: Option<String>,
    ev_tx: mpsc::UnboundedSender<AcpWorkerEvent>,
) {
    let mut reader = BufReader::new(stderr);
    while let Ok(Some(line)) = read_ndjson_line(&mut reader).await {
        if let Some(ref prefix) = log_prefix {
            acp_stderr_log(&format!("{prefix}: {line}"));
        }
        let _ = ev_tx.send(AcpWorkerEvent::StderrLine(line));
    }
}

/// Capabilities negotiated dynamically from an ACP server's `initialize` response.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "mirrors ACP initialize agentCapabilities boolean flags directly"
)]
pub struct AcpCapabilities {
    /// Negotiated ACP protocol version (`result.protocolVersion`).
    pub protocol_version: Option<u64>,
    /// Server supports `session/load` (`agentCapabilities.loadSession`).
    pub load_session: bool,
    /// Server supports `session/fork` (`agentCapabilities.sessionCapabilities.fork` or `forkSession`).
    pub fork_session: bool,
    /// Server supports `session/list` (`agentCapabilities.sessionCapabilities.list`).
    pub list_sessions: bool,
    /// Server supports `session/resume` (`agentCapabilities.sessionCapabilities.resume`).
    pub resume_session: bool,
    /// Server accepts image prompt blocks (`agentCapabilities.promptCapabilities.image`).
    pub supports_images: bool,
    /// Server supports `_hrn/{fork,rewind,compact,ask}` extension methods.
    pub hrn_extensions: bool,
}

/// Parse [`AcpCapabilities`] dynamically from an ACP `initialize` JSON-RPC result object.
#[must_use]
pub fn parse_initialize_caps(result: &Value) -> AcpCapabilities {
    let protocol_version = result.get("protocolVersion").and_then(Value::as_u64);
    let agent_caps = result.get("agentCapabilities");
    let session_caps = agent_caps.and_then(|c| c.get("sessionCapabilities"));
    let prompt_caps = agent_caps.and_then(|c| c.get("promptCapabilities"));

    let load_session = agent_caps
        .and_then(|c| c.get("loadSession"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let fork_session = session_caps
        .and_then(|c| c.get("fork"))
        .is_some_and(|v| !v.is_null() && v.as_bool() != Some(false))
        || agent_caps
            .and_then(|c| c.get("forkSession"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
    let list_sessions = session_caps
        .and_then(|c| c.get("list"))
        .is_some_and(|v| !v.is_null() && v.as_bool() != Some(false));
    let resume_session = session_caps
        .and_then(|c| c.get("resume"))
        .is_some_and(|v| !v.is_null() && v.as_bool() != Some(false));
    let supports_images = prompt_caps
        .and_then(|c| c.get("image"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let hrn_extensions = result
        .get("_meta")
        .or_else(|| agent_caps.and_then(|c| c.get("_meta")))
        .and_then(|m| m.get("hrnExtensions"))
        .and_then(Value::as_bool)
        .unwrap_or(false);

    AcpCapabilities {
        protocol_version,
        load_session,
        fork_session,
        list_sessions,
        resume_session,
        supports_images,
        hrn_extensions,
    }
}

/// Inbound event produced by [`AcpSessionClient`] for server notifications, reverse RPC calls
/// (e.g. `session/request_permission`), stderr diagnostics, and child exit.
#[derive(Clone, Debug)]
pub enum AcpClientEvent {
    /// One-way notification from the ACP agent (`session/update`, etc.).
    Notification {
        /// JSON-RPC method name.
        method: String,
        /// Optional raw parameters payload.
        params: Option<Value>,
    },
    /// Reverse request from the ACP agent expecting a response (`session/request_permission`, etc.).
    ReverseRequest {
        /// Request identifier that must be echoed in [`AcpSessionClient::respond_ok`] / `respond_err`.
        id: Value,
        /// JSON-RPC method name.
        method: String,
        /// Optional raw parameters payload.
        params: Option<Value>,
    },
    /// Non-empty diagnostic line from worker stderr.
    StderrLine(String),
    /// Worker process exited.
    Exited {
        /// Exit code reported by the OS, if any.
        code: Option<i32>,
    },
}

type PendingMap = Arc<Mutex<HashMap<String, oneshot::Sender<Result<Value>>>>>;

/// High-level request/response ACP client driving a single [`AcpWorkerProcess`].
///
/// Correlates outbound RPC calls by request ID while streaming notifications, reverse permission
/// requests, stderr lines, and exit events to the caller's receiver channel.
pub struct AcpSessionClient {
    proc: Mutex<AcpWorkerProcess>,
    next_id: AtomicI64,
    pending: PendingMap,
}

impl AcpSessionClient {
    /// Spawn a new ACP worker inside `job` and return the client handle plus inbound event stream.
    pub fn spawn(
        worker_id: u64,
        spec: &AcpSpawnSpec,
        job: &ProcessJob,
    ) -> Result<(Self, mpsc::UnboundedReceiver<AcpClientEvent>)> {
        let (raw_tx, raw_rx) = mpsc::unbounded_channel::<AcpWorkerEvent>();
        let proc = AcpWorkerProcess::spawn_into_job(worker_id, spec, job, raw_tx)?;
        Ok(Self::from_parts(proc, raw_rx))
    }

    fn from_parts(
        proc: AcpWorkerProcess,
        mut raw_rx: mpsc::UnboundedReceiver<AcpWorkerEvent>,
    ) -> (Self, mpsc::UnboundedReceiver<AcpClientEvent>) {
        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let (ev_tx, ev_rx) = mpsc::unbounded_channel::<AcpClientEvent>();

        let dispatch_pending = Arc::clone(&pending);
        tokio::spawn(async move {
            while let Some(ev) = raw_rx.recv().await {
                match ev {
                    AcpWorkerEvent::Message(RpcMessage::Response { id, result, error }) => {
                        let key = rpc_id_key(&id);
                        if let Some(tx) = lock_unpoisoned(&dispatch_pending).remove(&key) {
                            let outcome = if let Some(err) = error {
                                let msg = err
                                    .get("message")
                                    .and_then(Value::as_str)
                                    .map_or_else(|| err.to_string(), str::to_owned);
                                Err(HrnError::Tool(format!("ACP RPC error: {msg}")))
                            } else {
                                Ok(result.unwrap_or(Value::Null))
                            };
                            let _ = tx.send(outcome);
                        }
                    }
                    AcpWorkerEvent::Message(RpcMessage::Notification { method, params }) => {
                        let _ = ev_tx.send(AcpClientEvent::Notification { method, params });
                    }
                    AcpWorkerEvent::Message(RpcMessage::Request { id, method, params }) => {
                        let _ = ev_tx.send(AcpClientEvent::ReverseRequest { id, method, params });
                    }
                    AcpWorkerEvent::StderrLine(line) => {
                        let _ = ev_tx.send(AcpClientEvent::StderrLine(line));
                    }
                    AcpWorkerEvent::Exited { code } => {
                        let waiters: Vec<_> = lock_unpoisoned(&dispatch_pending)
                            .drain()
                            .map(|(_, tx)| tx)
                            .collect();
                        for tx in waiters {
                            let _ = tx.send(Err(HrnError::Io(format!(
                                "ACP worker exited unexpectedly (code: {code:?})"
                            ))));
                        }
                        let _ = ev_tx.send(AcpClientEvent::Exited { code });
                        break;
                    }
                }
            }
        });

        (
            Self {
                proc: Mutex::new(proc),
                next_id: AtomicI64::new(1),
                pending,
            },
            ev_rx,
        )
    }

    /// Start an outbound JSON-RPC request and return `(request_id, response_receiver)` without
    /// blocking so the caller can drive concurrent event handling (e.g. during `session/prompt`).
    pub fn start_request(
        &self,
        method: &str,
        params: Value,
    ) -> Result<(i64, oneshot::Receiver<Result<Value>>)> {
        let req_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let id_val = json!(req_id);
        let key = rpc_id_key(&id_val);
        let (tx, rx) = oneshot::channel();
        lock_unpoisoned(&self.pending).insert(key.clone(), tx);
        let sent = lock_unpoisoned(&self.proc).send(RpcMessage::request(id_val, method, params));
        if !sent {
            lock_unpoisoned(&self.pending).remove(&key);
            return Err(HrnError::Io(format!(
                "ACP worker stdin closed while sending `{method}`"
            )));
        }
        Ok((req_id, rx))
    }

    /// Send an outbound JSON-RPC request and await its response up to `timeout`.
    pub async fn call(&self, method: &str, params: Value, timeout: Duration) -> Result<Value> {
        let (req_id, rx) = self.start_request(method, params)?;
        let key = rpc_id_key(&json!(req_id));
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(HrnError::Io(format!(
                "ACP worker closed response channel for `{method}`"
            ))),
            Err(_) => {
                lock_unpoisoned(&self.pending).remove(&key);
                Err(HrnError::Tool(format!(
                    "ACP request `{method}` timed out after {}s",
                    timeout.as_secs()
                )))
            }
        }
    }

    /// Run the standard ACP `initialize` handshake and parse [`AcpCapabilities`].
    pub async fn initialize(
        &self,
        client_capabilities: Value,
        timeout: Duration,
    ) -> Result<(Value, AcpCapabilities)> {
        let params = json!({
            "protocolVersion": 1,
            "clientCapabilities": client_capabilities,
        });
        let result = self.call("initialize", params, timeout).await?;
        let caps = parse_initialize_caps(&result);
        Ok((result, caps))
    }

    /// Send a one-way JSON-RPC notification (e.g. `session/cancel`).
    pub fn notify(&self, method: &str, params: Value) -> Result<()> {
        if lock_unpoisoned(&self.proc).send(RpcMessage::notification(method, params)) {
            Ok(())
        } else {
            Err(HrnError::Io(format!(
                "ACP worker stdin closed while sending notification `{method}`"
            )))
        }
    }

    /// Reply successfully to a reverse request from the worker.
    pub fn respond_ok(&self, id: Value, result: Value) -> Result<()> {
        if lock_unpoisoned(&self.proc).send(RpcMessage::ok_response(id, result)) {
            Ok(())
        } else {
            Err(HrnError::Io(
                "ACP worker stdin closed while replying to reverse request".to_owned(),
            ))
        }
    }

    /// Reply with a JSON-RPC error to a reverse request from the worker.
    pub fn respond_err(&self, id: Value, code: i64, message: impl Into<String>) -> Result<()> {
        if lock_unpoisoned(&self.proc).send(RpcMessage::err_response(id, code, message)) {
            Ok(())
        } else {
            Err(HrnError::Io(
                "ACP worker stdin closed while replying to reverse request".to_owned(),
            ))
        }
    }

    /// Latest sampled child RSS in bytes, if available.
    #[must_use]
    pub fn rss_bytes(&self) -> Option<u64> {
        lock_unpoisoned(&self.proc).rss_bytes()
    }

    /// Terminate the underlying worker process.
    pub fn kill(&self) {
        lock_unpoisoned(&self.proc).kill();
    }
}

/// Extract non-empty `sessionId` string from an ACP RPC parameter object.
#[must_use]
pub fn extract_session_id_param(params: &Value) -> Option<String> {
    params
        .get("sessionId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

/// Extract human-readable text summary from an ACP `session/prompt` params object.
#[must_use]
pub fn extract_prompt_text(params: &Value) -> String {
    let Some(blocks) = params.get("prompt").and_then(Value::as_array) else {
        return String::new();
    };
    let mut parts = Vec::new();
    for block in blocks {
        if block.get("type").and_then(Value::as_str) == Some("text")
            && let Some(text) = block.get("text").and_then(Value::as_str)
            && !text.trim().is_empty()
        {
            parts.push(text.trim().to_owned());
        } else if let Some(uri) = block
            .get("resource")
            .and_then(|r| r.get("uri"))
            .and_then(Value::as_str)
        {
            parts.push(format!("@{uri}"));
        }
    }
    parts.join("\n")
}

/// Extract the active model identifier from an ACP `session/new`, `session/load`, or
/// `config_option_update` payload.
#[must_use]
pub fn extract_model_from_session_result(val: &Value) -> Option<String> {
    if let Some(m) = val
        .get("models")
        .and_then(|m| m.get("currentModelId"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return Some(m.to_owned());
    }
    if let Some(opts) = val.get("configOptions").and_then(Value::as_array) {
        for opt in opts {
            let is_model = opt.get("category").and_then(Value::as_str) == Some("model")
                || opt.get("id").and_then(Value::as_str) == Some("model");
            if is_model
                && let Some(cur) = opt
                    .get("currentValue")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            {
                return Some(cur.to_owned());
            }
        }
    }
    None
}

/// Inject `prompt` into `params._meta.antigravity.systemPrompt.append` (verified against `agy acp`).
pub fn inject_agy_system_prompt(params: &mut Value, prompt: &str) {
    let trimmed = prompt.trim();
    if trimmed.is_empty() {
        return;
    }
    let Some(root) = params.as_object_mut() else {
        return;
    };
    let meta = root
        .entry("_meta".to_owned())
        .or_insert_with(|| Value::Object(Map::new()));
    if !meta.is_object() {
        *meta = Value::Object(Map::new());
    }
    let Some(meta_obj) = meta.as_object_mut() else {
        return;
    };
    let agy = meta_obj
        .entry("antigravity".to_owned())
        .or_insert_with(|| Value::Object(Map::new()));
    if !agy.is_object() {
        *agy = Value::Object(Map::new());
    }
    let Some(agy_obj) = agy.as_object_mut() else {
        return;
    };
    let sp = agy_obj
        .entry("systemPrompt".to_owned())
        .or_insert_with(|| Value::Object(Map::new()));
    if !sp.is_object() {
        *sp = Value::Object(Map::new());
    }
    let Some(sp_obj) = sp.as_object_mut() else {
        return;
    };
    let merged = match sp_obj
        .get("append")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(existing) if existing.contains(trimmed) => existing.to_owned(),
        Some(existing) => format!("{existing}\n\n{trimmed}"),
        None => trimmed.to_owned(),
    };
    sp_obj.insert("append".to_owned(), Value::String(merged));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_initialize_caps_reads_dynamic_acp_capabilities() {
        let agy_1527 = json!({
            "protocolVersion": 1,
            "agentCapabilities": {
                "loadSession": true,
                "promptCapabilities": { "image": true },
                "sessionCapabilities": { "list": {} }
            }
        });
        let caps_1527 = parse_initialize_caps(&agy_1527);
        assert_eq!(caps_1527.protocol_version, Some(1));
        assert!(caps_1527.load_session);
        assert!(!caps_1527.fork_session);
        assert!(caps_1527.list_sessions);
        assert!(caps_1527.supports_images);
        assert!(!caps_1527.hrn_extensions);

        let agy_1528 = json!({
            "protocolVersion": 1,
            "agentCapabilities": {
                "loadSession": true,
                "sessionCapabilities": { "list": {}, "fork": {}, "resume": {} }
            },
            "_meta": { "hrnExtensions": true }
        });
        let caps_1528 = parse_initialize_caps(&agy_1528);
        assert!(caps_1528.fork_session);
        assert!(caps_1528.resume_session);
        assert!(caps_1528.hrn_extensions);
    }

    #[test]
    fn inject_agy_system_prompt_creates_and_appends_cleanly() {
        let mut params = json!({ "cwd": "C:/repo", "mcpServers": [] });
        inject_agy_system_prompt(&mut params, "Use hrn sub.");
        assert_eq!(
            params["_meta"]["antigravity"]["systemPrompt"]["append"],
            json!("Use hrn sub.")
        );

        inject_agy_system_prompt(&mut params, "Stay isolated.");
        assert_eq!(
            params["_meta"]["antigravity"]["systemPrompt"]["append"],
            json!("Use hrn sub.\n\nStay isolated.")
        );

        inject_agy_system_prompt(&mut params, "Stay isolated.");
        assert_eq!(
            params["_meta"]["antigravity"]["systemPrompt"]["append"],
            json!("Use hrn sub.\n\nStay isolated.")
        );
    }

    #[test]
    fn extract_model_supports_models_object_and_config_options() {
        let with_models = json!({
            "sessionId": "s1",
            "models": { "currentModelId": "claude-opus-4-6" }
        });
        assert_eq!(
            extract_model_from_session_result(&with_models).as_deref(),
            Some("claude-opus-4-6")
        );

        let with_cfg = json!({
            "configOptions": [
                { "id": "mode", "category": "mode", "currentValue": "auto" },
                { "id": "model", "category": "model", "currentValue": "gemini-3-pro" }
            ]
        });
        assert_eq!(
            extract_model_from_session_result(&with_cfg).as_deref(),
            Some("gemini-3-pro")
        );
    }

    #[tokio::test]
    async fn acp_session_client_correlates_rpc_notifications_reverse_requests_and_exit() {
        let (out_tx, mut out_rx) = mpsc::unbounded_channel::<RpcMessage>();
        let (raw_tx, raw_rx) = mpsc::unbounded_channel::<AcpWorkerEvent>();
        let proc = AcpWorkerProcess {
            worker_id: 7,
            pid: None,
            rss_bytes: Arc::new(AtomicU64::new(0)),
            tx: out_tx,
            kill_tx: None,
        };
        let (client, mut ev_rx) = AcpSessionClient::from_parts(proc, raw_rx);

        // Mock server task handling `initialize`, emitting a notification + reverse request,
        // then exiting while a second call is in-flight.
        let server = tokio::spawn(async move {
            let Some(RpcMessage::Request { id, method, .. }) = out_rx.recv().await else {
                panic!("expected initialize request");
            };
            assert_eq!(method, "initialize");
            let _ = raw_tx.send(AcpWorkerEvent::Message(RpcMessage::ok_response(
                id,
                json!({
                    "protocolVersion": 1,
                    "agentCapabilities": {
                        "loadSession": true,
                        "sessionCapabilities": { "fork": {} }
                    }
                }),
            )));
            let _ = raw_tx.send(AcpWorkerEvent::Message(RpcMessage::notification(
                "session/update",
                json!({ "sessionId": "s1" }),
            )));
            let _ = raw_tx.send(AcpWorkerEvent::Message(RpcMessage::request(
                json!(99),
                "session/request_permission",
                json!({ "toolCall": { "title": "run bash" } }),
            )));
            let Some(RpcMessage::Response {
                id: rev_id, result, ..
            }) = out_rx.recv().await
            else {
                panic!("expected reverse response");
            };
            assert_eq!(rev_id, json!(99));
            assert_eq!(result, Some(json!({ "outcome": "allow_once" })));

            // Wait for next request, then exit unexpectedly so caller wakes cleanly.
            let _ = out_rx.recv().await;
            let _ = raw_tx.send(AcpWorkerEvent::Exited { code: Some(1) });
        });

        let (_, caps) = client
            .initialize(json!({}), Duration::from_secs(2))
            .await
            .expect("initialize");
        assert!(caps.load_session);
        assert!(caps.fork_session);

        match ev_rx.recv().await.expect("notification") {
            AcpClientEvent::Notification { method, .. } => assert_eq!(method, "session/update"),
            other => panic!("unexpected event: {other:?}"),
        }
        match ev_rx.recv().await.expect("reverse req") {
            AcpClientEvent::ReverseRequest { id, method, .. } => {
                assert_eq!(method, "session/request_permission");
                client
                    .respond_ok(id, json!({ "outcome": "allow_once" }))
                    .expect("respond_ok");
            }
            other => panic!("unexpected event: {other:?}"),
        }

        let err = client
            .call("session/prompt", json!({}), Duration::from_secs(2))
            .await
            .expect_err("must wake on worker exit");
        assert!(err.to_string().contains("exited unexpectedly"), "{err}");
        assert!(matches!(
            ev_rx.recv().await,
            Some(AcpClientEvent::Exited { code: Some(1) })
        ));
        server.await.expect("server task");
    }
}
