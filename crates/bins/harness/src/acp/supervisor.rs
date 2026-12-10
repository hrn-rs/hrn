//! Multi-session ACP (Agent Client Protocol) supervisor bridging Zed (stdio NDJSON) to isolated
//! per-session agent workers (`agy.exe acp --stdio` or `hrn acp-worker`) and live `hrn-mux`
//! daemon tabs.

use crate::acp::daemon_link::{
    BridgeRegistrationResult, BridgeSessionMeta, DaemonBridgeHandle, list_live_session_owners,
};
use crate::acp::{derive_transcript_path, resolve_worker_command};
use hrn_agents::{
    AcpSpawnSpec, AcpWorkerEvent, AcpWorkerProcess, RPC_INTERNAL_ERROR, RPC_INVALID_PARAMS,
    RpcMessage, acp_stderr_log, extract_model_from_session_result, extract_prompt_text,
    extract_session_id_param, inject_agy_system_prompt, read_ndjson_line, rpc_id_key,
    spawn_ndjson_writer,
};
use hrn_edge_ipc::{
    AcpBridgeEvent, AcpCredProxy, AcpDaemonMessage, AgentDriverKind, HookIngestBody, generate_token,
};
use hrn_edge_proc::ProcessJob;
use hrn_kernel::Result;
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::BufReader;
use tokio::sync::mpsc;

const CONTROL_IDLE_TIMEOUT: Duration = Duration::from_mins(1);
const CONTROL_IDLE_TICK: Duration = Duration::from_secs(15);
const MAX_WORKER_RESTARTS: u32 = 3;
const INITIAL_INTERNAL_REQ_ID: i64 = 1_000_000;

/// Configuration for running the multi-session ACP supervisor.
pub(crate) struct SupervisorConfig {
    pub(crate) driver: AgentDriverKind,
    pub(crate) client: Option<String>,
    pub(crate) model: Option<String>,
    pub(crate) run_file: PathBuf,
    pub(crate) overlays: Vec<PathBuf>,
    pub(crate) profile: Option<String>,
    pub(crate) worker_bin_override: Option<PathBuf>,
}

enum SupervisorEvent {
    ZedMessage(RpcMessage),
    ZedEof,
    WorkerMessage {
        worker_id: u64,
        msg: RpcMessage,
    },
    WorkerExited {
        worker_id: u64,
        code: Option<i32>,
    },
    ControlMessage {
        worker_id: u64,
        msg: RpcMessage,
    },
    ControlExited {
        worker_id: u64,
    },
    DaemonCommand {
        session_id: String,
        msg: AcpDaemonMessage,
    },
    ControlIdleTick,
}

enum ControlPending {
    Initialize { zed_req_id: Value },
    InternalInit,
    SessionList { zed_req_id: Value },
    Passthrough { zed_req_id: Value },
}

struct ControlWorker {
    proc: AcpWorkerProcess,
    initialized: bool,
    last_used: Instant,
    pending: HashMap<i64, ControlPending>,
    queued_reqs: Vec<(Value, String, Option<Value>)>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StartKind {
    New,
    Load,
}

enum StartStage {
    AwaitingInit { init_req_id: i64 },
    AwaitingSession { sess_req_id: i64 },
}

struct PendingSessionStart {
    zed_req_id: Value,
    kind: StartKind,
    method: String,
    cwd: String,
    session_params: Value,
    expected_session_id: Option<String>,
    local_sid: String,
    local_secret: String,
    workspace_id: Option<String>,
    system_prompt: String,
    bridge: DaemonBridgeHandle,
    inbound_rx: Option<mpsc::UnboundedReceiver<AcpDaemonMessage>>,
    worker: AcpWorkerProcess,
    stage: StartStage,
    early_notifications: Vec<RpcMessage>,
}

enum ActiveTurn {
    Zed {
        zed_req_id: Value,
        worker_req_id: i64,
    },
    Director {
        worker_req_id: i64,
        assistant_msg_id: String,
    },
}

struct PendingZedForward {
    zed_req_id: Value,
    method: String,
    params: Option<Value>,
}

struct PendingWorkerRequest {
    worker_id: u64,
    session_id: String,
    orig_id: Value,
    method: String,
}

struct SessionSlot {
    local_sid: String,
    local_secret: String,
    workspace_id: Option<String>,
    cwd: String,
    system_prompt: String,
    worker: AcpWorkerProcess,
    bridge: DaemonBridgeHandle,
    active_turn: Option<ActiveTurn>,
    queued_zed_prompt: Option<(Value, Option<Value>)>,
    queued_director_prompts: VecDeque<String>,
    assistant_text_buf: String,
    pending_forwards: HashMap<i64, PendingZedForward>,
    recovering: bool,
    recovery_init_req_id: Option<i64>,
    recovery_load_req_id: Option<i64>,
    restart_count: u32,
    closed: bool,
}

struct Supervisor {
    cfg: SupervisorConfig,
    cred_proxy: Arc<AcpCredProxy>,
    job: Arc<ProcessJob>,
    zed_tx: mpsc::UnboundedSender<RpcMessage>,
    ev_tx: mpsc::UnboundedSender<SupervisorEvent>,
    next_worker_id: u64,
    next_session_seq: u64,
    next_internal_id: i64,
    next_dir_msg_seq: u64,
    cached_init_params: Option<Value>,
    control: Option<ControlWorker>,
    pending_starts: HashMap<u64, PendingSessionStart>,
    sessions: HashMap<String, SessionSlot>,
    worker_to_session: HashMap<u64, String>,
    /// Maps remapped supervisor->Zed request ID back to owning worker request.
    pending_worker_reqs: HashMap<i64, PendingWorkerRequest>,
}

/// Run the multi-session ACP supervisor over stdin/stdout until Zed closes stdin.
pub(crate) async fn run_supervisor(cfg: SupervisorConfig) -> Result<()> {
    let cred_proxy = Arc::new(AcpCredProxy::bind().await?);
    let job = Arc::new(ProcessJob::new()?);

    let (zed_tx, zed_writer_task) = spawn_ndjson_writer(tokio::io::stdout());
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel::<SupervisorEvent>();

    // Spawn stdin reader for Zed -> supervisor NDJSON messages.
    let stdin_ev_tx = ev_tx.clone();
    tokio::spawn(async move {
        let mut reader = BufReader::new(tokio::io::stdin());
        loop {
            if let Ok(Some(line)) = read_ndjson_line(&mut reader).await {
                match RpcMessage::parse_line(&line) {
                    Ok(msg) => {
                        if stdin_ev_tx.send(SupervisorEvent::ZedMessage(msg)).is_err() {
                            break;
                        }
                    }
                    Err(err) => {
                        acp_stderr_log(&format!("ignoring malformed Zed JSON-RPC frame: {err}"));
                    }
                }
            } else {
                let _ = stdin_ev_tx.send(SupervisorEvent::ZedEof);
                break;
            }
        }
    });

    // Periodic tick to evict idle control-worker.
    let tick_ev_tx = ev_tx.clone();
    let tick_task = tokio::spawn(async move {
        let mut interval = tokio::time::interval(CONTROL_IDLE_TICK);
        loop {
            interval.tick().await;
            if tick_ev_tx.send(SupervisorEvent::ControlIdleTick).is_err() {
                break;
            }
        }
    });

    let mut sup = Supervisor {
        cfg,
        cred_proxy: Arc::clone(&cred_proxy),
        job: Arc::clone(&job),
        zed_tx,
        ev_tx,
        next_worker_id: 1,
        next_session_seq: 1,
        next_internal_id: INITIAL_INTERNAL_REQ_ID,
        next_dir_msg_seq: 1,
        cached_init_params: None,
        control: None,
        pending_starts: HashMap::new(),
        sessions: HashMap::new(),
        worker_to_session: HashMap::new(),
        pending_worker_reqs: HashMap::new(),
    };

    while let Some(ev) = ev_rx.recv().await {
        match ev {
            SupervisorEvent::ZedEof => break,
            SupervisorEvent::ZedMessage(msg) => sup.handle_zed_message(msg).await,
            SupervisorEvent::WorkerMessage { worker_id, msg } => {
                sup.handle_worker_message(worker_id, msg);
            }
            SupervisorEvent::WorkerExited { worker_id, code } => {
                sup.handle_worker_exited(worker_id, code);
            }
            SupervisorEvent::ControlMessage { worker_id, msg } => {
                sup.handle_control_message(worker_id, msg).await;
            }
            SupervisorEvent::ControlExited { worker_id } => {
                sup.handle_control_exited(worker_id);
            }
            SupervisorEvent::DaemonCommand { session_id, msg } => {
                sup.handle_daemon_command(&session_id, msg);
            }
            SupervisorEvent::ControlIdleTick => sup.evict_idle_control_worker(),
        }
    }

    tick_task.abort();
    sup.shutdown();
    drop(sup);
    let _ = zed_writer_task.await;
    let _ = job.terminate();
    if let Ok(proxy) = Arc::try_unwrap(cred_proxy) {
        proxy.shutdown().await;
    }
    Ok(())
}

impl Supervisor {
    fn alloc_worker_id(&mut self) -> u64 {
        let id = self.next_worker_id;
        self.next_worker_id = id.saturating_add(1);
        id
    }

    fn alloc_internal_id(&mut self) -> i64 {
        let id = self.next_internal_id;
        self.next_internal_id = id.saturating_add(1);
        id
    }

    fn alloc_local_sid(&mut self) -> String {
        let seq = self.next_session_seq;
        self.next_session_seq = seq.saturating_add(1);
        format!("acp_s{seq}")
    }

    fn send_to_zed(&self, msg: RpcMessage) {
        let _ = self.zed_tx.send(msg);
    }

    fn shutdown(&mut self) {
        if let Some(mut ctrl) = self.control.take() {
            ctrl.proc.kill();
        }
        for (_, mut pending) in self.pending_starts.drain() {
            pending.bridge.close(Some(0));
            pending.worker.kill();
        }
        for (_, mut session) in self.sessions.drain() {
            session.closed = true;
            session.bridge.close(Some(0));
            session.worker.kill();
        }
        self.worker_to_session.clear();
        self.pending_worker_reqs.clear();
    }

    fn spawn_worker_process(
        &mut self,
        cwd: &Path,
        extra_env: &[(&str, String)],
        append_system_prompt: Option<&str>,
        is_control: bool,
    ) -> Result<AcpWorkerProcess> {
        let (program, args) = resolve_worker_command(
            self.cfg.driver,
            self.cfg.worker_bin_override.as_deref(),
            &self.cfg.overlays,
            self.cfg.profile.as_deref(),
            self.cfg.model.as_deref(),
            append_system_prompt,
        )?;

        let worker_id = self.alloc_worker_id();
        let spec = AcpSpawnSpec {
            program,
            args,
            cwd: cwd.to_path_buf(),
            extra_env: extra_env
                .iter()
                .map(|(k, v)| ((*k).to_owned(), v.clone()))
                .collect(),
            log_stderr_prefix: Some(format!("worker[{worker_id}]")),
        };

        let (raw_tx, mut raw_rx) = mpsc::unbounded_channel::<AcpWorkerEvent>();
        let worker = AcpWorkerProcess::spawn_into_job(worker_id, &spec, &self.job, raw_tx)?;

        let ev_tx = self.ev_tx.clone();
        tokio::spawn(async move {
            while let Some(ev) = raw_rx.recv().await {
                let mapped = match ev {
                    AcpWorkerEvent::Message(msg) => {
                        if is_control {
                            SupervisorEvent::ControlMessage { worker_id, msg }
                        } else {
                            SupervisorEvent::WorkerMessage { worker_id, msg }
                        }
                    }
                    AcpWorkerEvent::StderrLine(_) => continue,
                    AcpWorkerEvent::Exited { code } => {
                        if is_control {
                            SupervisorEvent::ControlExited { worker_id }
                        } else {
                            SupervisorEvent::WorkerExited { worker_id, code }
                        }
                    }
                };
                if ev_tx.send(mapped).is_err() {
                    break;
                }
            }
        });

        Ok(worker)
    }

    fn build_session_env(
        &self,
        local_sid: &str,
        local_secret: &str,
        workspace_id: Option<&str>,
    ) -> Vec<(&'static str, String)> {
        let mut env = vec![
            ("HRN_ROLE", "session".to_owned()),
            ("HRN_MUX_DRIVER", self.cfg.driver.as_str().to_owned()),
            ("HRN_MUX_URL", self.cred_proxy.base_url()),
            ("HRN_TAB_ID", local_sid.to_owned()),
            ("HRN_TAB_TOKEN", local_secret.to_owned()),
            ("HRN_MUX_NATIVE_HOOKS", "0".to_owned()),
        ];
        if let Some(ws_id) = workspace_id {
            env.push(("HRN_WORKSPACE_ID", ws_id.to_owned()));
        }
        env
    }

    fn build_control_env(&self) -> Vec<(&'static str, String)> {
        vec![
            ("HRN_ROLE", "session".to_owned()),
            ("HRN_MUX_DRIVER", self.cfg.driver.as_str().to_owned()),
            ("HRN_TAB_ID", "acp_control".to_owned()),
            ("HRN_MUX_NATIVE_HOOKS", "0".to_owned()),
        ]
    }

    // -------------------------------------------------------------------------
    // Zed -> Supervisor handling
    // -------------------------------------------------------------------------

    async fn handle_zed_message(&mut self, msg: RpcMessage) {
        match msg {
            RpcMessage::Request { id, method, params } => {
                self.handle_zed_request(id, method, params).await;
            }
            RpcMessage::Notification { method, params } => {
                self.handle_zed_notification(method, params);
            }
            RpcMessage::Response { id, result, error } => {
                self.handle_zed_response(&id, result, error);
            }
        }
    }

    async fn handle_zed_request(&mut self, id: Value, method: String, params: Option<Value>) {
        match method.as_str() {
            "initialize" => {
                self.cached_init_params.clone_from(&params);
                self.dispatch_to_control(id, method, params, true);
            }
            "session/list" | "authenticate" | "logout" => {
                self.dispatch_to_control(id, method, params, false);
            }
            "session/new" => {
                self.start_session(id, method, params, StartKind::New).await;
            }
            "session/load" | "session/resume" => {
                self.start_session(id, method, params, StartKind::Load)
                    .await;
            }
            "session/prompt" => {
                self.handle_zed_prompt(id, params);
            }
            "session/close" => {
                self.handle_zed_close(id, params);
            }
            _ => {
                self.forward_session_request(id, method, params);
            }
        }
    }

    fn handle_zed_notification(&mut self, method: String, params: Option<Value>) {
        if method == "$/cancel_request" {
            self.handle_zed_cancel_request(params.as_ref());
            return;
        }
        if let Some(session_id) = params.as_ref().and_then(extract_session_id_param)
            && let Some(session) = self.sessions.get(&session_id)
        {
            let _ = session
                .worker
                .send(RpcMessage::Notification { method, params });
        }
    }

    fn handle_zed_cancel_request(&mut self, params: Option<&Value>) {
        let Some(req_id) = params.and_then(|p| p.get("requestId")) else {
            return;
        };
        // 1. Check if Zed is cancelling a worker -> Zed reverse request (e.g. permission/fs).
        if let Some(remapped_id) = req_id.as_i64()
            && let Some(pending) = self.pending_worker_reqs.get(&remapped_id)
            && let Some(session) = self.sessions.get(&pending.session_id)
        {
            let _ = session.worker.send(RpcMessage::notification(
                "$/cancel_request",
                json!({ "requestId": pending.orig_id }),
            ));
            return;
        }

        // 2. Check if Zed is cancelling an active Zed -> worker request.
        let target_key = rpc_id_key(req_id);
        for session in self.sessions.values() {
            if let Some(ActiveTurn::Zed {
                zed_req_id,
                worker_req_id,
            }) = &session.active_turn
                && rpc_id_key(zed_req_id) == target_key
            {
                let _ = session.worker.send(RpcMessage::notification(
                    "$/cancel_request",
                    json!({ "requestId": worker_req_id }),
                ));
                return;
            }
            for (&worker_req_id, fwd) in &session.pending_forwards {
                if rpc_id_key(&fwd.zed_req_id) == target_key {
                    let _ = session.worker.send(RpcMessage::notification(
                        "$/cancel_request",
                        json!({ "requestId": worker_req_id }),
                    ));
                    return;
                }
            }
        }
    }

    fn handle_zed_response(&mut self, id: &Value, result: Option<Value>, error: Option<Value>) {
        let Some(remapped_id) = id.as_i64() else {
            return;
        };
        let Some(pending) = self.pending_worker_reqs.remove(&remapped_id) else {
            return;
        };
        if let Some(session) = self.sessions.get(&pending.session_id)
            && session.worker.worker_id() == pending.worker_id
        {
            if pending.method == "session/request_permission" {
                emit_hook(
                    &session.bridge,
                    self.cfg.driver,
                    if self.cfg.driver == AgentDriverKind::Agy {
                        "PostInvocation"
                    } else {
                        "post_tool"
                    },
                    json!({}),
                );
            }
            let _ = session.worker.send(RpcMessage::Response {
                id: pending.orig_id,
                result,
                error,
            });
        }
    }

    // -------------------------------------------------------------------------
    // Control worker (`initialize`, `session/list`, `authenticate`, `logout`)
    // -------------------------------------------------------------------------

    fn dispatch_to_control(
        &mut self,
        zed_req_id: Value,
        method: String,
        params: Option<Value>,
        is_initialize: bool,
    ) {
        if self.control.is_none() {
            let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
            let env = self.build_control_env();
            match self.spawn_worker_process(&cwd, &env, None, true) {
                Ok(proc) => {
                    self.control = Some(ControlWorker {
                        proc,
                        initialized: false,
                        last_used: Instant::now(),
                        pending: HashMap::new(),
                        queued_reqs: Vec::new(),
                    });
                }
                Err(err) => {
                    self.send_to_zed(RpcMessage::err_response(
                        zed_req_id,
                        RPC_INTERNAL_ERROR,
                        err.to_string(),
                    ));
                    return;
                }
            }
        }

        let ctrl_req_id = self.alloc_internal_id();
        let cached_init = self.cached_init_params.clone();
        let Some(ctrl) = self.control.as_mut() else {
            return;
        };
        ctrl.last_used = Instant::now();

        if is_initialize {
            ctrl.pending
                .insert(ctrl_req_id, ControlPending::Initialize { zed_req_id });
            let _ = ctrl.proc.send(RpcMessage::Request {
                id: json!(ctrl_req_id),
                method,
                params,
            });
            return;
        }

        if !ctrl.initialized {
            let need_init = !ctrl.pending.values().any(|p| {
                matches!(
                    p,
                    ControlPending::InternalInit | ControlPending::Initialize { .. }
                )
            });
            ctrl.queued_reqs.push((zed_req_id, method, params));
            if need_init {
                let init_params = cached_init.unwrap_or_else(|| {
                    json!({
                        "protocolVersion": 1,
                        "clientCapabilities": {},
                    })
                });
                ctrl.pending
                    .insert(ctrl_req_id, ControlPending::InternalInit);
                let _ = ctrl.proc.send(RpcMessage::Request {
                    id: json!(ctrl_req_id),
                    method: "initialize".to_owned(),
                    params: Some(init_params),
                });
            }
            return;
        }

        let kind = if method == "session/list" {
            ControlPending::SessionList { zed_req_id }
        } else {
            ControlPending::Passthrough { zed_req_id }
        };
        ctrl.pending.insert(ctrl_req_id, kind);
        let _ = ctrl.proc.send(RpcMessage::Request {
            id: json!(ctrl_req_id),
            method,
            params,
        });
    }

    async fn handle_control_message(&mut self, worker_id: u64, msg: RpcMessage) {
        let Some(ctrl) = self.control.as_mut() else {
            return;
        };
        if ctrl.proc.worker_id() != worker_id {
            return;
        }
        ctrl.last_used = Instant::now();

        let RpcMessage::Response { id, result, error } = msg else {
            return;
        };
        let Some(req_id) = id.as_i64() else {
            return;
        };
        let Some(pending) = ctrl.pending.remove(&req_id) else {
            return;
        };

        match pending {
            ControlPending::Initialize { zed_req_id } => {
                if error.is_none() {
                    ctrl.initialized = true;
                }
                self.send_to_zed(RpcMessage::Response {
                    id: zed_req_id,
                    result,
                    error,
                });
                self.flush_control_queue();
            }
            ControlPending::InternalInit => {
                if let Some(err) = error {
                    let queued = std::mem::take(&mut ctrl.queued_reqs);
                    for (zed_id, _, _) in queued {
                        self.send_to_zed(RpcMessage::Response {
                            id: zed_id,
                            result: None,
                            error: Some(err.clone()),
                        });
                    }
                } else {
                    ctrl.initialized = true;
                    self.flush_control_queue();
                }
            }
            ControlPending::SessionList { zed_req_id } => {
                let filtered = if let Some(mut res) = result {
                    self.filter_foreign_leased_sessions(&mut res).await;
                    Some(res)
                } else {
                    None
                };
                self.send_to_zed(RpcMessage::Response {
                    id: zed_req_id,
                    result: filtered,
                    error,
                });
            }
            ControlPending::Passthrough { zed_req_id } => {
                self.send_to_zed(RpcMessage::Response {
                    id: zed_req_id,
                    result,
                    error,
                });
            }
        }
    }

    fn flush_control_queue(&mut self) {
        let queued = match self.control.as_mut() {
            Some(ctrl) if ctrl.initialized => std::mem::take(&mut ctrl.queued_reqs),
            _ => return,
        };
        for (zed_req_id, method, params) in queued {
            self.dispatch_to_control(zed_req_id, method, params, false);
        }
    }

    fn handle_control_exited(&mut self, worker_id: u64) {
        let Some(ctrl) = self.control.as_ref() else {
            return;
        };
        if ctrl.proc.worker_id() != worker_id {
            return;
        }
        let Some(ctrl) = self.control.take() else {
            return;
        };
        for pending in ctrl.pending.into_values() {
            let zed_id = match pending {
                ControlPending::Initialize { zed_req_id }
                | ControlPending::SessionList { zed_req_id }
                | ControlPending::Passthrough { zed_req_id } => Some(zed_req_id),
                ControlPending::InternalInit => None,
            };
            if let Some(id) = zed_id {
                self.send_to_zed(RpcMessage::err_response(
                    id,
                    RPC_INTERNAL_ERROR,
                    "ACP control worker exited unexpectedly",
                ));
            }
        }
        for (zed_id, _, _) in ctrl.queued_reqs {
            self.send_to_zed(RpcMessage::err_response(
                zed_id,
                RPC_INTERNAL_ERROR,
                "ACP control worker exited before serving request",
            ));
        }
    }

    fn evict_idle_control_worker(&mut self) {
        let should_evict = self.control.as_ref().is_some_and(|ctrl| {
            ctrl.pending.is_empty()
                && ctrl.queued_reqs.is_empty()
                && ctrl.last_used.elapsed() >= CONTROL_IDLE_TIMEOUT
        });
        if should_evict && let Some(mut ctrl) = self.control.take() {
            ctrl.proc.kill();
        }
    }

    async fn filter_foreign_leased_sessions(&self, result: &mut Value) {
        let owned_tabs: HashSet<String> = self
            .sessions
            .values()
            .filter_map(|s| s.bridge.current_tab_id())
            .collect();
        let owners = list_live_session_owners(&self.cfg.run_file, self.cfg.driver).await;
        let foreign_sids: HashSet<String> = owners
            .into_iter()
            .filter(|(tab_id, _)| !owned_tabs.contains(tab_id))
            .map(|(_, sid)| sid)
            .collect();
        if foreign_sids.is_empty() {
            return;
        }
        if let Some(arr) = result.get_mut("sessions").and_then(Value::as_array_mut) {
            arr.retain(|entry| {
                entry
                    .get("sessionId")
                    .and_then(Value::as_str)
                    .is_none_or(|sid| !foreign_sids.contains(sid))
            });
        }
    }

    // -------------------------------------------------------------------------
    // Session startup (`session/new`, `session/load`, `session/resume`)
    // -------------------------------------------------------------------------

    #[expect(
        clippy::too_many_lines,
        reason = "orchestrates daemon registration, proxy setup, worker spawn, and initialize replay"
    )]
    async fn start_session(
        &mut self,
        zed_req_id: Value,
        method: String,
        params: Option<Value>,
        kind: StartKind,
    ) {
        let mut session_params = params.unwrap_or_else(|| json!({}));
        let cwd = session_params
            .get("cwd")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map_or_else(
                || {
                    std::env::current_dir()
                        .map_or_else(|_| ".".to_owned(), |p| p.to_string_lossy().into_owned())
                },
                str::to_owned,
            );

        let expected_session_id = if kind == StartKind::Load {
            let Some(sid) = extract_session_id_param(&session_params) else {
                self.send_to_zed(RpcMessage::err_response(
                    zed_req_id,
                    RPC_INVALID_PARAMS,
                    format!("`{method}` requires a non-empty `sessionId`"),
                ));
                return;
            };
            // If this supervisor already holds a live worker for `sid`, close it cleanly first so
            // Zed re-loading a thread never leaks an orphan worker.
            if let Some(mut existing) = self.sessions.remove(&sid) {
                self.worker_to_session.remove(&existing.worker.worker_id());
                existing.closed = true;
                existing.bridge.close(Some(0));
                existing.worker.kill();
            }
            Some(sid)
        } else {
            None
        };

        let local_sid = self.alloc_local_sid();
        let local_secret = match generate_token() {
            Ok(tok) => tok,
            Err(err) => {
                self.send_to_zed(RpcMessage::err_response(
                    zed_req_id,
                    RPC_INTERNAL_ERROR,
                    err.to_string(),
                ));
                return;
            }
        };
        self.cred_proxy
            .register_session(local_sid.clone(), local_secret.clone());

        let transcript_path = expected_session_id
            .as_deref()
            .and_then(|sid| derive_transcript_path(self.cfg.driver, sid));
        let initial_meta = BridgeSessionMeta {
            driver: self.cfg.driver,
            cwd: cwd.clone(),
            workspace_id: None,
            title: None,
            model: self.cfg.model.clone(),
            cli_session_id: expected_session_id.clone(),
            transcript_path,
            client: self.cfg.client.clone(),
        };

        let BridgeRegistrationResult {
            handle: bridge,
            tab,
            system_prompt,
            inbound_rx,
        } = match DaemonBridgeHandle::connect_and_register(
            self.cfg.run_file.clone(),
            local_sid.clone(),
            Arc::clone(&self.cred_proxy),
            initial_meta,
            false,
        )
        .await
        {
            Ok(reg) => reg,
            Err(err) => {
                self.cred_proxy.remove_session(&local_sid);
                self.send_to_zed(RpcMessage::err_response(
                    zed_req_id,
                    RPC_INTERNAL_ERROR,
                    err.to_string(),
                ));
                return;
            }
        };

        if self.cfg.driver == AgentDriverKind::Agy {
            inject_agy_system_prompt(&mut session_params, &system_prompt);
        }

        let extra_env =
            self.build_session_env(&local_sid, &local_secret, tab.workspace_id.as_deref());
        let worker_append =
            (self.cfg.driver == AgentDriverKind::Hrn).then_some(system_prompt.as_str());
        let worker =
            match self.spawn_worker_process(Path::new(&cwd), &extra_env, worker_append, false) {
                Ok(w) => w,
                Err(err) => {
                    bridge.close(Some(1));
                    self.send_to_zed(RpcMessage::err_response(
                        zed_req_id,
                        RPC_INTERNAL_ERROR,
                        err.to_string(),
                    ));
                    return;
                }
            };

        let init_req_id = self.alloc_internal_id();
        let init_params = self.cached_init_params.clone().unwrap_or_else(|| {
            json!({
                "protocolVersion": 1,
                "clientCapabilities": {},
            })
        });
        let _ = worker.send(RpcMessage::Request {
            id: json!(init_req_id),
            method: "initialize".to_owned(),
            params: Some(init_params),
        });

        let worker_id = worker.worker_id();
        self.pending_starts.insert(
            worker_id,
            PendingSessionStart {
                zed_req_id,
                kind,
                method,
                cwd,
                session_params,
                expected_session_id,
                local_sid,
                local_secret,
                workspace_id: tab.workspace_id,
                system_prompt,
                bridge,
                inbound_rx: Some(inbound_rx),
                worker,
                stage: StartStage::AwaitingInit { init_req_id },
                early_notifications: Vec::new(),
            },
        );
    }

    // -------------------------------------------------------------------------
    // Worker -> Supervisor message handling
    // -------------------------------------------------------------------------

    fn handle_worker_message(&mut self, worker_id: u64, msg: RpcMessage) {
        if self.pending_starts.contains_key(&worker_id) {
            self.handle_pending_start_message(worker_id, msg);
            return;
        }
        let Some(session_id) = self.worker_to_session.get(&worker_id).cloned() else {
            return;
        };
        let is_recovering = self.sessions.get(&session_id).is_some_and(|s| s.recovering);
        if is_recovering {
            self.handle_recovery_worker_message(&session_id, worker_id, msg);
            return;
        }

        match msg {
            RpcMessage::Request { id, method, params } => {
                self.handle_worker_reverse_request(worker_id, &session_id, id, method, params);
            }
            RpcMessage::Notification { method, params } => {
                self.handle_worker_notification(&session_id, method, params);
            }
            RpcMessage::Response { id, result, error } => {
                self.handle_worker_response(&session_id, &id, result, error);
            }
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "handles initialize->session/new|load state machine, notification buffering, and promotion"
    )]
    fn handle_pending_start_message(&mut self, worker_id: u64, msg: RpcMessage) {
        match msg {
            RpcMessage::Notification { method, params } => {
                let Some(pending) = self.pending_starts.get_mut(&worker_id) else {
                    return;
                };
                if pending.kind == StartKind::Load {
                    // Per ACP spec & Zed `acp.rs:1218`, replay updates MUST reach Zed BEFORE the
                    // `session/load` response arrives.
                    if method == "session/update"
                        && let Some(p) = params.as_ref()
                    {
                        mirror_replay_update_to_pane(&pending.bridge, p);
                    }
                    self.send_to_zed(RpcMessage::Notification { method, params });
                } else {
                    // For `session/new`, Zed inserts into `self.sessions` AFTER the response
                    // (`acp.rs:1685`), so buffer early notifications until after replying.
                    pending
                        .early_notifications
                        .push(RpcMessage::Notification { method, params });
                }
            }
            RpcMessage::Response { id, result, error } => {
                let Some(resp_id) = id.as_i64() else {
                    return;
                };
                let stage_action = self.pending_starts.get(&worker_id).map(|p| match p.stage {
                    StartStage::AwaitingInit { init_req_id } if init_req_id == resp_id => 1u8,
                    StartStage::AwaitingSession { sess_req_id } if sess_req_id == resp_id => 2u8,
                    _ => 0u8,
                });
                match stage_action {
                    Some(1) => {
                        if let Some(err) = error {
                            if let Some(mut pending) = self.pending_starts.remove(&worker_id) {
                                pending.bridge.close(Some(1));
                                pending.worker.kill();
                                self.send_to_zed(RpcMessage::Response {
                                    id: pending.zed_req_id,
                                    result: None,
                                    error: Some(err),
                                });
                            }
                            return;
                        }
                        let sess_req_id = self.alloc_internal_id();
                        if let Some(pending) = self.pending_starts.get_mut(&worker_id) {
                            pending.stage = StartStage::AwaitingSession { sess_req_id };
                            let _ = pending.worker.send(RpcMessage::Request {
                                id: json!(sess_req_id),
                                method: pending.method.clone(),
                                params: Some(pending.session_params.clone()),
                            });
                        }
                    }
                    Some(2) => {
                        let Some(mut pending) = self.pending_starts.remove(&worker_id) else {
                            return;
                        };
                        if let Some(err) = error {
                            pending.bridge.close(Some(1));
                            pending.worker.kill();
                            self.send_to_zed(RpcMessage::Response {
                                id: pending.zed_req_id,
                                result: None,
                                error: Some(err),
                            });
                            return;
                        }
                        let res_val = result.unwrap_or_else(|| json!({}));
                        let session_id = res_val
                            .get("sessionId")
                            .and_then(Value::as_str)
                            .map(str::to_owned)
                            .or_else(|| pending.expected_session_id.clone())
                            .unwrap_or_else(|| pending.local_sid.clone());
                        let model = extract_model_from_session_result(&res_val);
                        let transcript_path = derive_transcript_path(self.cfg.driver, &session_id);
                        pending.bridge.send_event(AcpBridgeEvent::Metadata {
                            title: None,
                            model,
                            cli_session_id: Some(session_id.clone()),
                            transcript_path,
                        });

                        // Send `session/new` / `session/load` response to Zed first...
                        self.send_to_zed(RpcMessage::Response {
                            id: pending.zed_req_id,
                            result: Some(res_val),
                            error: None,
                        });
                        // ...then flush buffered early notifications (for `session/new`).
                        for early in pending.early_notifications.drain(..) {
                            if let RpcMessage::Notification {
                                ref method,
                                ref params,
                            } = early
                                && method == "session/update"
                                && let Some(p) = params.as_ref()
                            {
                                mirror_replay_update_to_pane(&pending.bridge, p);
                            }
                            self.send_to_zed(early);
                        }

                        // Wire daemon -> supervisor inbound command pump for this session.
                        if let Some(mut inbound_rx) = pending.inbound_rx.take() {
                            let sid = session_id.clone();
                            let ev_tx = self.ev_tx.clone();
                            tokio::spawn(async move {
                                while let Some(msg) = inbound_rx.recv().await {
                                    if ev_tx
                                        .send(SupervisorEvent::DaemonCommand {
                                            session_id: sid.clone(),
                                            msg,
                                        })
                                        .is_err()
                                    {
                                        break;
                                    }
                                }
                            });
                        }

                        self.worker_to_session.insert(worker_id, session_id.clone());
                        self.sessions.insert(
                            session_id,
                            SessionSlot {
                                local_sid: pending.local_sid,
                                local_secret: pending.local_secret,
                                workspace_id: pending.workspace_id,
                                cwd: pending.cwd,
                                system_prompt: pending.system_prompt,
                                worker: pending.worker,
                                bridge: pending.bridge,
                                active_turn: None,
                                queued_zed_prompt: None,
                                queued_director_prompts: VecDeque::new(),
                                assistant_text_buf: String::new(),
                                pending_forwards: HashMap::new(),
                                recovering: false,
                                recovery_init_req_id: None,
                                recovery_load_req_id: None,
                                restart_count: 0,
                                closed: false,
                            },
                        );
                    }
                    _ => {}
                }
            }
            RpcMessage::Request { id, method, .. } => {
                // Unexpected reverse request before session start finishes: return error safely.
                if let Some(pending) = self.pending_starts.get(&worker_id) {
                    let _ = pending.worker.send(RpcMessage::err_response(
                        id,
                        RPC_INTERNAL_ERROR,
                        format!("reverse request `{method}` received before session initialized"),
                    ));
                }
            }
        }
    }

    fn handle_worker_reverse_request(
        &mut self,
        worker_id: u64,
        session_id: &str,
        orig_id: Value,
        method: String,
        params: Option<Value>,
    ) {
        let remapped_id = self.alloc_internal_id();
        if method == "session/request_permission"
            && let Some(session) = self.sessions.get(session_id)
        {
            let title = params
                .as_ref()
                .and_then(|p| p.get("toolCall"))
                .and_then(|tc| tc.get("title"))
                .and_then(Value::as_str)
                .unwrap_or("Permission requested");
            emit_hook(
                &session.bridge,
                self.cfg.driver,
                "Notification",
                json!({
                    "notification_type": "permission_prompt",
                    "message": title,
                }),
            );
            session.bridge.send_event(AcpBridgeEvent::ScreenChunk {
                text: format!("\n\x1b[1;33m? {title}\x1b[0m\n"),
            });
        }
        self.pending_worker_reqs.insert(
            remapped_id,
            PendingWorkerRequest {
                worker_id,
                session_id: session_id.to_owned(),
                orig_id,
                method: method.clone(),
            },
        );
        self.send_to_zed(RpcMessage::Request {
            id: json!(remapped_id),
            method,
            params,
        });
    }

    fn handle_worker_notification(
        &mut self,
        session_id: &str,
        method: String,
        mut params: Option<Value>,
    ) {
        if method == "session/update"
            && let Some(p) = params.as_mut()
            && let Some(session) = self.sessions.get_mut(session_id)
        {
            process_live_session_update(session, p);
        }
        self.send_to_zed(RpcMessage::Notification { method, params });
    }

    #[expect(
        clippy::too_many_lines,
        reason = "handles active turn completion + forwarded session RPC responses and model sync"
    )]
    fn handle_worker_response(
        &mut self,
        session_id: &str,
        id: &Value,
        result: Option<Value>,
        error: Option<Value>,
    ) {
        let Some(worker_req_id) = id.as_i64() else {
            return;
        };
        let Some(session) = self.sessions.get_mut(session_id) else {
            return;
        };

        // 1. Check if this response finishes the active turn.
        let active_matches = match &session.active_turn {
            Some(
                ActiveTurn::Zed {
                    worker_req_id: wid, ..
                }
                | ActiveTurn::Director {
                    worker_req_id: wid, ..
                },
            ) => *wid == worker_req_id,
            None => false,
        };
        if active_matches {
            let finished = session.active_turn.take();
            let final_text = std::mem::take(&mut session.assistant_text_buf);
            let err_note = error
                .as_ref()
                .and_then(|e| e.get("message"))
                .and_then(Value::as_str)
                .map(str::to_owned);
            let mut stop_payload = Map::new();
            if !final_text.trim().is_empty() {
                stop_payload.insert(
                    "last_assistant_message".to_owned(),
                    Value::String(final_text),
                );
            }
            if let Some(err) = err_note {
                stop_payload.insert("error".to_owned(), Value::String(err));
            }
            emit_hook(
                &session.bridge,
                self.cfg.driver,
                if self.cfg.driver == AgentDriverKind::Agy {
                    "Stop"
                } else {
                    "turn_end"
                },
                Value::Object(stop_payload),
            );
            session.bridge.send_event(AcpBridgeEvent::ScreenChunk {
                text: "\n".to_owned(),
            });

            if let Some(ActiveTurn::Zed { zed_req_id, .. }) = finished {
                self.send_to_zed(RpcMessage::Response {
                    id: zed_req_id,
                    result,
                    error,
                });
            }
            self.drain_next_queued_turn(session_id);
            return;
        }

        // 2. Check regular forwarded per-session request.
        if let Some(fwd) = session.pending_forwards.remove(&worker_req_id) {
            if error.is_none() {
                if fwd.method == "session/set_model"
                    && let Some(model_id) = fwd
                        .params
                        .as_ref()
                        .and_then(|p| p.get("modelId"))
                        .and_then(Value::as_str)
                {
                    session.bridge.send_event(AcpBridgeEvent::Metadata {
                        title: None,
                        model: Some(model_id.to_owned()),
                        cli_session_id: None,
                        transcript_path: None,
                    });
                } else if fwd.method == "session/set_config_option"
                    && let Some(model_id) = result
                        .as_ref()
                        .and_then(extract_model_from_session_result)
                        .or_else(|| {
                            fwd.params
                                .as_ref()
                                .filter(|p| {
                                    p.get("configId").and_then(Value::as_str) == Some("model")
                                })
                                .and_then(|p| p.get("value"))
                                .and_then(Value::as_str)
                                .map(str::to_owned)
                        })
                {
                    session.bridge.send_event(AcpBridgeEvent::Metadata {
                        title: None,
                        model: Some(model_id),
                        cli_session_id: None,
                        transcript_path: None,
                    });
                }
            }
            self.send_to_zed(RpcMessage::Response {
                id: fwd.zed_req_id,
                result,
                error,
            });
        }
    }

    // -------------------------------------------------------------------------
    // Turn Coordinator (`session/prompt` vs Director `SendPrompt`)
    // -------------------------------------------------------------------------

    fn handle_zed_prompt(&mut self, zed_req_id: Value, params: Option<Value>) {
        let Some(session_id) = params.as_ref().and_then(extract_session_id_param) else {
            self.send_to_zed(RpcMessage::err_response(
                zed_req_id,
                RPC_INVALID_PARAMS,
                "`session/prompt` requires `sessionId`",
            ));
            return;
        };
        let Some(session) = self.sessions.get_mut(&session_id) else {
            self.send_to_zed(RpcMessage::err_response(
                zed_req_id,
                RPC_INVALID_PARAMS,
                format!("unknown ACP session `{session_id}`"),
            ));
            return;
        };
        session.bridge.send_event(AcpBridgeEvent::HumanInput);
        if session.active_turn.is_some() || session.recovering {
            if let Some((prev_id, _)) = session.queued_zed_prompt.replace((zed_req_id, params)) {
                self.send_to_zed(RpcMessage::err_response(
                    prev_id,
                    RPC_INTERNAL_ERROR,
                    "superseded by newer prompt",
                ));
            }
            return;
        }
        self.dispatch_zed_prompt(&session_id, zed_req_id, params);
    }

    fn dispatch_zed_prompt(&mut self, session_id: &str, zed_req_id: Value, params: Option<Value>) {
        let worker_req_id = self.alloc_internal_id();
        let Some(session) = self.sessions.get_mut(session_id) else {
            return;
        };
        let prompt_text = params.as_ref().map(extract_prompt_text).unwrap_or_default();
        emit_hook(
            &session.bridge,
            self.cfg.driver,
            if self.cfg.driver == AgentDriverKind::Agy {
                "PreInvocation"
            } else {
                "UserPromptSubmit"
            },
            json!({ "prompt": prompt_text }),
        );
        if !prompt_text.is_empty() {
            session.bridge.send_event(AcpBridgeEvent::ScreenChunk {
                text: format!("\n\x1b[1;32m❯\x1b[0m {prompt_text}\n"),
            });
        }
        session.assistant_text_buf.clear();
        session.active_turn = Some(ActiveTurn::Zed {
            zed_req_id: zed_req_id.clone(),
            worker_req_id,
        });
        if !session.worker.send(RpcMessage::Request {
            id: json!(worker_req_id),
            method: "session/prompt".to_owned(),
            params,
        }) {
            session.active_turn = None;
            self.send_to_zed(RpcMessage::err_response(
                zed_req_id,
                RPC_INTERNAL_ERROR,
                "session worker stdin closed",
            ));
        }
    }

    fn handle_daemon_command(&mut self, session_id: &str, msg: AcpDaemonMessage) {
        match msg {
            AcpDaemonMessage::SendPrompt { prompt } => {
                let Some(session) = self.sessions.get_mut(session_id) else {
                    return;
                };
                if session.closed {
                    return;
                }
                if session.active_turn.is_some() || session.recovering {
                    session.queued_director_prompts.push_back(prompt);
                } else {
                    self.dispatch_director_prompt(session_id, &prompt);
                }
            }
            AcpDaemonMessage::Cancel => {
                if let Some(session) = self.sessions.get(session_id) {
                    let _ = session.worker.send(RpcMessage::notification(
                        "session/cancel",
                        json!({ "sessionId": session_id }),
                    ));
                }
            }
            AcpDaemonMessage::Close => {
                if let Some(mut session) = self.sessions.remove(session_id) {
                    self.worker_to_session.remove(&session.worker.worker_id());
                    session.closed = true;
                    session.bridge.close(Some(0));
                    session.worker.kill();
                    self.clear_pending_worker_reqs(session.worker.worker_id());
                }
            }
            AcpDaemonMessage::Registered { .. } | AcpDaemonMessage::Error { .. } => {}
        }
    }

    fn dispatch_director_prompt(&mut self, session_id: &str, prompt: &str) {
        let worker_req_id = self.alloc_internal_id();
        let seq = self.next_dir_msg_seq;
        self.next_dir_msg_seq = seq.saturating_add(1);
        let user_msg_id = format!("hrn-dir-u-{seq}");
        let assistant_msg_id = format!("hrn-dir-a-{seq}");

        // Render Director's prompt as an explicit user turn in Zed with a unique messageId.
        self.send_to_zed(RpcMessage::notification(
            "session/update",
            json!({
                "sessionId": session_id,
                "update": {
                    "sessionUpdate": "user_message_chunk",
                    "messageId": user_msg_id,
                    "content": {
                        "type": "text",
                        "text": format!("[hrn-mux] {prompt}"),
                    }
                }
            }),
        ));

        let Some(session) = self.sessions.get_mut(session_id) else {
            return;
        };
        session.assistant_text_buf.clear();
        session.active_turn = Some(ActiveTurn::Director {
            worker_req_id,
            assistant_msg_id,
        });
        let sent = session.worker.send(RpcMessage::request(
            json!(worker_req_id),
            "session/prompt",
            json!({
                "sessionId": session_id,
                "prompt": [{ "type": "text", "text": prompt }],
            }),
        ));
        if !sent {
            session.active_turn = None;
            emit_hook(
                &session.bridge,
                self.cfg.driver,
                if self.cfg.driver == AgentDriverKind::Agy {
                    "Stop"
                } else {
                    "turn_end"
                },
                json!({ "error": "session worker stdin closed" }),
            );
        }
    }

    fn drain_next_queued_turn(&mut self, session_id: &str) {
        let next_zed = self
            .sessions
            .get_mut(session_id)
            .and_then(|s| s.queued_zed_prompt.take());
        if let Some((zed_req_id, params)) = next_zed {
            self.dispatch_zed_prompt(session_id, zed_req_id, params);
            return;
        }
        let next_dir = self
            .sessions
            .get_mut(session_id)
            .and_then(|s| s.queued_director_prompts.pop_front());
        if let Some(prompt) = next_dir {
            self.dispatch_director_prompt(session_id, &prompt);
        }
    }

    fn handle_zed_close(&mut self, zed_req_id: Value, params: Option<Value>) {
        let Some(session_id) = params.as_ref().and_then(extract_session_id_param) else {
            self.send_to_zed(RpcMessage::ok_response(zed_req_id, json!({})));
            return;
        };
        if let Some(mut session) = self.sessions.remove(&session_id) {
            self.worker_to_session.remove(&session.worker.worker_id());
            self.clear_pending_worker_reqs(session.worker.worker_id());
            session.closed = true;
            let _ = session.worker.send(RpcMessage::request(
                json!(self.alloc_internal_id()),
                "session/close",
                params.unwrap_or_else(|| json!({ "sessionId": session_id })),
            ));
            session.bridge.close(Some(0));
            session.worker.kill();
        }
        self.send_to_zed(RpcMessage::ok_response(zed_req_id, json!({})));
    }

    fn forward_session_request(
        &mut self,
        zed_req_id: Value,
        method: String,
        params: Option<Value>,
    ) {
        let Some(session_id) = params.as_ref().and_then(extract_session_id_param) else {
            self.dispatch_to_control(zed_req_id, method, params, false);
            return;
        };
        let worker_req_id = self.alloc_internal_id();
        let Some(session) = self.sessions.get_mut(&session_id) else {
            self.send_to_zed(RpcMessage::err_response(
                zed_req_id,
                RPC_INVALID_PARAMS,
                format!("unknown ACP session `{session_id}`"),
            ));
            return;
        };
        session.pending_forwards.insert(
            worker_req_id,
            PendingZedForward {
                zed_req_id: zed_req_id.clone(),
                method: method.clone(),
                params: params.clone(),
            },
        );
        if !session.worker.send(RpcMessage::Request {
            id: json!(worker_req_id),
            method,
            params,
        }) {
            session.pending_forwards.remove(&worker_req_id);
            self.send_to_zed(RpcMessage::err_response(
                zed_req_id,
                RPC_INTERNAL_ERROR,
                "session worker stdin closed",
            ));
        }
    }

    // -------------------------------------------------------------------------
    // Crash recovery for dead session workers
    // -------------------------------------------------------------------------

    fn clear_pending_worker_reqs(&mut self, worker_id: u64) {
        self.pending_worker_reqs
            .retain(|_, req| req.worker_id != worker_id);
    }

    #[expect(
        clippy::too_many_lines,
        reason = "cleans up in-flight requests and respawns crashed session worker for silent reload"
    )]
    fn handle_worker_exited(&mut self, worker_id: u64, code: Option<i32>) {
        self.clear_pending_worker_reqs(worker_id);

        if let Some(pending) = self.pending_starts.remove(&worker_id) {
            pending.bridge.close(code.or(Some(1)));
            self.send_to_zed(RpcMessage::err_response(
                pending.zed_req_id,
                RPC_INTERNAL_ERROR,
                format!(
                    "ACP worker exited during `{}` (exit code: {:?})",
                    pending.method, code
                ),
            ));
            return;
        }

        let Some(session_id) = self.worker_to_session.remove(&worker_id) else {
            return;
        };
        let (active_zed_id, stale_forwards, respawn_spec) = {
            let Some(session) = self.sessions.get_mut(&session_id) else {
                return;
            };
            if session.closed || session.worker.worker_id() != worker_id {
                return;
            }

            let mut active_zed_id = None;
            if let Some(active) = session.active_turn.take() {
                emit_hook(
                    &session.bridge,
                    self.cfg.driver,
                    if self.cfg.driver == AgentDriverKind::Agy {
                        "Stop"
                    } else {
                        "turn_end"
                    },
                    json!({ "error": "session worker exited unexpectedly" }),
                );
                if let ActiveTurn::Zed { zed_req_id, .. } = active {
                    active_zed_id = Some(zed_req_id);
                }
            }
            let stale_forwards: Vec<PendingZedForward> =
                session.pending_forwards.drain().map(|(_, v)| v).collect();

            let respawn = if session.restart_count >= MAX_WORKER_RESTARTS {
                acp_stderr_log(&format!(
                    "session `{session_id}` exceeded max worker restarts ({MAX_WORKER_RESTARTS}); closing"
                ));
                session.closed = true;
                session.bridge.close(code.or(Some(1)));
                None
            } else {
                session.restart_count = session.restart_count.saturating_add(1);
                Some((
                    session.local_sid.clone(),
                    session.local_secret.clone(),
                    session.workspace_id.clone(),
                    session.cwd.clone(),
                    session.system_prompt.clone(),
                ))
            };
            (active_zed_id, stale_forwards, respawn)
        };

        if let Some(zed_req_id) = active_zed_id {
            self.send_to_zed(RpcMessage::err_response(
                zed_req_id,
                RPC_INTERNAL_ERROR,
                "ACP worker exited unexpectedly; recovering session",
            ));
        }
        for fwd in stale_forwards {
            self.send_to_zed(RpcMessage::err_response(
                fwd.zed_req_id,
                RPC_INTERNAL_ERROR,
                "ACP worker exited unexpectedly",
            ));
        }
        let Some((local_sid, local_secret, workspace_id, cwd, system_prompt)) = respawn_spec else {
            return;
        };

        let env = self.build_session_env(&local_sid, &local_secret, workspace_id.as_deref());
        let worker_append =
            (self.cfg.driver == AgentDriverKind::Hrn).then_some(system_prompt.as_str());
        let new_worker =
            match self.spawn_worker_process(Path::new(&cwd), &env, worker_append, false) {
                Ok(w) => w,
                Err(err) => {
                    acp_stderr_log(&format!(
                        "failed to respawn worker for `{session_id}`: {err}"
                    ));
                    if let Some(s) = self.sessions.get_mut(&session_id) {
                        s.closed = true;
                        s.bridge.close(code.or(Some(1)));
                    }
                    return;
                }
            };

        let init_req_id = self.alloc_internal_id();
        let init_params = self.cached_init_params.clone().unwrap_or_else(|| {
            json!({
                "protocolVersion": 1,
                "clientCapabilities": {},
            })
        });
        let _ = new_worker.send(RpcMessage::Request {
            id: json!(init_req_id),
            method: "initialize".to_owned(),
            params: Some(init_params),
        });

        let new_wid = new_worker.worker_id();
        self.worker_to_session.insert(new_wid, session_id.clone());
        if let Some(s) = self.sessions.get_mut(&session_id) {
            s.worker = new_worker;
            s.recovering = true;
            s.recovery_init_req_id = Some(init_req_id);
            s.recovery_load_req_id = None;
        }
        acp_stderr_log(&format!(
            "respawned crashed ACP worker for `{session_id}` (worker_id={new_wid}); reloading silently"
        ));
    }

    fn handle_recovery_worker_message(
        &mut self,
        session_id: &str,
        worker_id: u64,
        msg: RpcMessage,
    ) {
        // Suppress replay notifications during silent recovery so Zed does not duplicate history.
        let RpcMessage::Response { id, error, .. } = msg else {
            return;
        };
        let Some(resp_id) = id.as_i64() else {
            return;
        };

        let stage = {
            let Some(session) = self.sessions.get_mut(session_id) else {
                return;
            };
            if session.worker.worker_id() != worker_id {
                return;
            }
            if session.recovery_init_req_id == Some(resp_id) {
                session.recovery_init_req_id = None;
                if error.is_some() {
                    session.recovering = false;
                    session.closed = true;
                    session.bridge.close(Some(1));
                    session.worker.kill();
                    None
                } else {
                    Some((true, session.cwd.clone(), session.system_prompt.clone()))
                }
            } else if session.recovery_load_req_id == Some(resp_id) {
                session.recovery_load_req_id = None;
                session.recovering = false;
                if error.is_some() {
                    session.closed = true;
                    session.bridge.close(Some(1));
                    session.worker.kill();
                    None
                } else {
                    Some((false, String::new(), String::new()))
                }
            } else {
                None
            }
        };

        match stage {
            Some((true, cwd, system_prompt)) => {
                let load_req_id = self.alloc_internal_id();
                let mut load_params = json!({
                    "sessionId": session_id,
                    "cwd": cwd,
                    "mcpServers": [],
                });
                if self.cfg.driver == AgentDriverKind::Agy {
                    inject_agy_system_prompt(&mut load_params, &system_prompt);
                }
                if let Some(s) = self.sessions.get_mut(session_id) {
                    s.recovery_load_req_id = Some(load_req_id);
                    let _ = s.worker.send(RpcMessage::Request {
                        id: json!(load_req_id),
                        method: "session/load".to_owned(),
                        params: Some(load_params),
                    });
                }
            }
            Some((false, _, _)) => {
                acp_stderr_log(&format!("silently recovered ACP session `{session_id}`"));
                self.drain_next_queued_turn(session_id);
            }
            None => {}
        }
    }
}

// -----------------------------------------------------------------------------
// ACP <-> hrn-mux translation helpers
// -----------------------------------------------------------------------------

fn emit_hook(bridge: &DaemonBridgeHandle, driver: AgentDriverKind, event: &str, payload: Value) {
    bridge.send_event(AcpBridgeEvent::Hook {
        body: HookIngestBody {
            driver: driver.as_str().to_owned(),
            event: event.to_owned(),
            payload,
        },
    });
}

fn process_live_session_update(session: &mut SessionSlot, params: &mut Value) {
    let Some(update) = params.get_mut("update").and_then(Value::as_object_mut) else {
        return;
    };
    let kind = update
        .get("sessionUpdate")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();

    match kind.as_str() {
        "agent_message_chunk" => {
            if let Some(ActiveTurn::Director {
                assistant_msg_id, ..
            }) = &session.active_turn
            {
                update.insert(
                    "messageId".to_owned(),
                    Value::String(assistant_msg_id.clone()),
                );
            }
            if let Some(text) = update
                .get("content")
                .and_then(|c| c.get("text"))
                .and_then(Value::as_str)
                && !text.is_empty()
            {
                session.assistant_text_buf.push_str(text);
                session.bridge.send_event(AcpBridgeEvent::ScreenChunk {
                    text: text.to_owned(),
                });
            }
        }
        "tool_call" => {
            let title = update
                .get("title")
                .and_then(Value::as_str)
                .unwrap_or("tool");
            session.bridge.send_event(AcpBridgeEvent::ScreenChunk {
                text: format!("\n\x1b[33m● {title}\x1b[0m\n"),
            });
        }
        "tool_call_update" => {
            let status = update.get("status").and_then(Value::as_str).unwrap_or("");
            if matches!(status, "completed" | "failed") {
                let color = if status == "failed" { "31" } else { "32" };
                let title = update
                    .get("title")
                    .and_then(Value::as_str)
                    .unwrap_or("tool");
                session.bridge.send_event(AcpBridgeEvent::ScreenChunk {
                    text: format!("\x1b[{color}m  └ {title} ({status})\x1b[0m\n"),
                });
            }
        }
        "session_info_update" => {
            if let Some(title) = update
                .get("title")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                session.bridge.send_event(AcpBridgeEvent::Metadata {
                    title: Some(title.to_owned()),
                    model: None,
                    cli_session_id: None,
                    transcript_path: None,
                });
            }
        }
        "config_option_update" => {
            if let Some(model) = extract_model_from_session_result(&Value::Object(update.clone())) {
                session.bridge.send_event(AcpBridgeEvent::Metadata {
                    title: None,
                    model: Some(model),
                    cli_session_id: None,
                    transcript_path: None,
                });
            }
        }
        _ => {}
    }
}

fn mirror_replay_update_to_pane(bridge: &DaemonBridgeHandle, params: &Value) {
    let Some(update) = params.get("update").and_then(Value::as_object) else {
        return;
    };
    let kind = update
        .get("sessionUpdate")
        .and_then(Value::as_str)
        .unwrap_or("");
    match kind {
        "user_message_chunk" => {
            if let Some(text) = update
                .get("content")
                .and_then(|c| c.get("text"))
                .and_then(Value::as_str)
                && !text.trim().is_empty()
            {
                bridge.send_event(AcpBridgeEvent::ScreenChunk {
                    text: format!("\n\x1b[2;32m❯ {text}\x1b[0m\n"),
                });
            }
        }
        "agent_message_chunk" => {
            if let Some(text) = update
                .get("content")
                .and_then(|c| c.get("text"))
                .and_then(Value::as_str)
                && !text.is_empty()
            {
                bridge.send_event(AcpBridgeEvent::ScreenChunk {
                    text: text.to_owned(),
                });
            }
        }
        "session_info_update" => {
            if let Some(title) = update
                .get("title")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                bridge.send_event(AcpBridgeEvent::Metadata {
                    title: Some(title.to_owned()),
                    model: None,
                    cli_session_id: None,
                    transcript_path: None,
                });
            }
        }
        _ => {}
    }
}
