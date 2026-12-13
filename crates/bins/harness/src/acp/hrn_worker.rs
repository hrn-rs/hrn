//! Isolated single-session ACP v1 stdio server backed by `hrn`'s native [`AgentRuntime`]
//! (`NativeLoop`) and shared [`SqliteStore`].
//!
//! Features:
//! - Full ACP v1 lifecycle: `initialize`, `session/list`, `session/new`, `session/load`,
//!   `session/resume`, `session/set_model`, `session/set_mode`, `session/set_config_option`,
//!   `session/prompt`, `session/cancel`, `session/close`.
//! - Streams `AgentEvent` (`ThinkingDelta`, `TextDelta`, `ToolStart`, `ToolDelta`, `ToolDone`,
//!   `TodosUpdated`) into standard ACP `session/update` notifications.
//! - Bridges [`ApprovalGate`] to ACP `session/request_permission` (honoring `CancelFlag` and
//!   `$/cancel_request`).
//! - Installs [`hrn_edge_tools::set_atomic_write_interceptor`] when the ACP client advertises
//!   `fs.writeTextFile: true`, funneling UTF-8 workspace file writes through Zed's
//!   `fs/write_text_file` RPC so Zed's native Keep/Reject diff review (`ActionLog`) works
//!   automatically across all `hrn` edit tools (`edit`, `hashline`, `write`, `apply_patch`).
//! - Disables `hrn` LSP `format_on_write` and `edit.auto_repair` in ACP mode so it never fights
//!   the host IDE's `format_on_save` or rewrites buffers behind Zed's back.

use crate::cli::{AcpMcpMode, AcpWorkerArgs};
use crate::commands::format_utc;
use crate::config::Config;
use crate::session_hub::lock_unpoisoned;
use crate::wiring::{
    Background, build_runtime_with_mcp, build_runtime_with_tools, load_config_with_discovery,
    open_store,
};
use hrn_agents::{
    RPC_INTERNAL_ERROR, RPC_INVALID_PARAMS, RPC_METHOD_NOT_FOUND, RpcMessage, acp_stderr_log,
    read_ndjson_line, spawn_ndjson_writer,
};
use hrn_edge_ipc::call_bridge;
use hrn_edge_llm::resolve_alias;
use hrn_edge_mcp::{McpManager, McpToolSet};
use hrn_edge_store::SqliteStore;
use hrn_edge_tools::{AtomicWriteInterceptor, set_atomic_write_interceptor};
use hrn_harness::{AgentRuntime, SessionControl, TurnIo};
use hrn_kernel::{
    AgentEvent, ApprovalDecision, ApprovalGate, ApprovalRequest, AskHandler, AskRequest, BoxFuture,
    CancelFlag, DagPayload, EventSink, HrnError, ImageAttachment, PermissionMode, Result, Role,
    SessionMeta, SessionStore, Submission, TodoPhase, TodoStatus, Tool, ToolApproval, ToolContext,
    ToolEffect, ToolOutput, ToolSpec,
};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::BufReader;
use tokio::sync::{mpsc, oneshot};

const FS_WRITE_TIMEOUT: Duration = Duration::from_secs(30);
const SESSION_LIST_LIMIT: usize = 50;

enum ClientResponseSlot {
    Async(oneshot::Sender<Result<Value>>),
    Sync(std::sync::mpsc::SyncSender<Result<Value>>),
}

/// Shared RPC client bridge allowing `AcpApprovalGate` and `write_atomic` interceptors to issue
/// reverse JSON-RPC requests (`session/request_permission`, `fs/write_text_file`) to Zed while
/// the main stdin loop processes incoming responses concurrently.
#[derive(Clone)]
struct ClientRpcBridge {
    out_tx: mpsc::UnboundedSender<RpcMessage>,
    next_id: Arc<AtomicI64>,
    pending: Arc<Mutex<HashMap<i64, ClientResponseSlot>>>,
}

impl ClientRpcBridge {
    fn new(out_tx: mpsc::UnboundedSender<RpcMessage>) -> Self {
        Self {
            out_tx,
            next_id: Arc::new(AtomicI64::new(1)),
            pending: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn notify(&self, method: &str, params: Value) {
        let _ = self.out_tx.send(RpcMessage::notification(method, params));
    }

    async fn call_async(&self, method: &str, params: Value, cancel: &CancelFlag) -> Result<Value> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        lock_unpoisoned(&self.pending).insert(id, ClientResponseSlot::Async(tx));
        if self
            .out_tx
            .send(RpcMessage::request(json!(id), method, params))
            .is_err()
        {
            lock_unpoisoned(&self.pending).remove(&id);
            return Err(HrnError::Io("ACP stdout closed".to_owned()));
        }

        tokio::select! {
            res = rx => {
                match res {
                    Ok(v) => v,
                    Err(_) => Err(HrnError::Cancelled),
                }
            }
            () = cancel.cancelled() => {
                lock_unpoisoned(&self.pending).remove(&id);
                Err(HrnError::Cancelled)
            }
        }
    }

    fn call_blocking(&self, method: &str, params: Value, timeout: Duration) -> Result<Value> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        lock_unpoisoned(&self.pending).insert(id, ClientResponseSlot::Sync(tx));
        if self
            .out_tx
            .send(RpcMessage::request(json!(id), method, params))
            .is_err()
        {
            lock_unpoisoned(&self.pending).remove(&id);
            return Err(HrnError::Io("ACP stdout closed".to_owned()));
        }

        let wait_fn = || match rx.recv_timeout(timeout) {
            Ok(v) => v,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                lock_unpoisoned(&self.pending).remove(&id);
                Err(HrnError::Io(format!(
                    "ACP client did not respond to `{method}` within {}s",
                    timeout.as_secs()
                )))
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => Err(HrnError::Cancelled),
        };

        let is_multithread = tokio::runtime::Handle::try_current()
            .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
        if is_multithread {
            tokio::task::block_in_place(wait_fn)
        } else {
            wait_fn()
        }
    }

    fn resolve_response(&self, id: &Value, result: Option<Value>, error: Option<Value>) {
        let Some(num_id) = id.as_i64() else {
            return;
        };
        let slot = lock_unpoisoned(&self.pending).remove(&num_id);
        let outcome = if let Some(err) = error {
            let msg = err
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("ACP client returned error");
            Err(HrnError::Tool(msg.to_owned()))
        } else {
            Ok(result.unwrap_or(Value::Null))
        };
        if let Some(slot) = slot {
            match slot {
                ClientResponseSlot::Async(tx) => {
                    let _ = tx.send(outcome);
                }
                ClientResponseSlot::Sync(tx) => {
                    let _ = tx.send(outcome);
                }
            }
        }
    }

    fn cancel_request(&self, req_id: &Value) {
        if let Some(num_id) = req_id.as_i64()
            && let Some(slot) = lock_unpoisoned(&self.pending).remove(&num_id)
        {
            match slot {
                ClientResponseSlot::Async(tx) => {
                    let _ = tx.send(Err(HrnError::Cancelled));
                }
                ClientResponseSlot::Sync(tx) => {
                    let _ = tx.send(Err(HrnError::Cancelled));
                }
            }
        }
    }

    fn fail_all(&self) {
        let mut guard = lock_unpoisoned(&self.pending);
        for (_, slot) in guard.drain() {
            match slot {
                ClientResponseSlot::Async(tx) => {
                    let _ = tx.send(Err(HrnError::Io("ACP connection closed".to_owned())));
                }
                ClientResponseSlot::Sync(tx) => {
                    let _ = tx.send(Err(HrnError::Io("ACP connection closed".to_owned())));
                }
            }
        }
    }
}

struct ActiveSession {
    session_id: String,
    runtime: AgentRuntime,
    control: SessionControl,
    mcp_manager: Option<McpManager>,
    active_cancel: Option<CancelFlag>,
}

struct WorkerState {
    overlays: Vec<PathBuf>,
    approval_override: Option<PermissionMode>,
    args: AcpWorkerArgs,
    store: Arc<SqliteStore>,
    rpc: ClientRpcBridge,
    client_supports_write_text_file: bool,
    client_supports_hrn_extensions: bool,
    loaded_config: Option<(Config, Vec<hrn_edge_llm::Catalog>)>,
    session: Option<ActiveSession>,
}

enum WorkerEvent {
    ClientMessage(RpcMessage),
    ClientEof,
    TurnFinished {
        req_id: Value,
        session_id: String,
        outcome: Result<hrn_harness::TurnResult>,
        cancelled: bool,
    },
}

/// Run the isolated single-session native `hrn` ACP server over stdin/stdout.
pub(crate) async fn run_worker(
    overlays: &[PathBuf],
    approval_override: Option<PermissionMode>,
    db_path: PathBuf,
    args: AcpWorkerArgs,
) -> Result<()> {
    if let Some(parent) = db_path.parent().filter(|p| !p.as_os_str().is_empty()) {
        let _ = std::fs::create_dir_all(parent);
    }
    let store = open_store(&db_path, false)?;
    let (out_tx, writer_task) = spawn_ndjson_writer(tokio::io::stdout());
    let rpc = ClientRpcBridge::new(out_tx.clone());
    let (ev_tx, mut ev_rx) = mpsc::unbounded_channel::<WorkerEvent>();

    let stdin_tx = ev_tx.clone();
    tokio::spawn(async move {
        let mut reader = BufReader::new(tokio::io::stdin());
        loop {
            if let Ok(Some(line)) = read_ndjson_line(&mut reader).await {
                match RpcMessage::parse_line(&line) {
                    Ok(msg) => {
                        if stdin_tx.send(WorkerEvent::ClientMessage(msg)).is_err() {
                            break;
                        }
                    }
                    Err(err) => {
                        acp_stderr_log(&format!("hrn-worker ignored malformed frame: {err}"));
                    }
                }
            } else {
                let _ = stdin_tx.send(WorkerEvent::ClientEof);
                break;
            }
        }
    });

    let mut state = WorkerState {
        overlays: overlays.to_vec(),
        approval_override,
        args,
        store,
        rpc: rpc.clone(),
        client_supports_write_text_file: false,
        client_supports_hrn_extensions: false,
        loaded_config: None,
        session: None,
    };

    while let Some(ev) = ev_rx.recv().await {
        match ev {
            WorkerEvent::ClientEof => break,
            WorkerEvent::ClientMessage(msg) => {
                state.handle_message(msg, &ev_tx).await;
            }
            WorkerEvent::TurnFinished {
                req_id,
                session_id,
                outcome,
                cancelled,
            } => {
                state.handle_turn_finished(req_id, &session_id, outcome, cancelled);
            }
        }
    }

    set_atomic_write_interceptor(None);
    rpc.fail_all();
    if let Some(mut sess) = state.session.take() {
        if let Some(cancel) = sess.active_cancel.take() {
            cancel.cancel();
        }
        sess.runtime.agents().cancel_tree(&sess.session_id);
        if let Some(mgr) = sess.mcp_manager.take() {
            mgr.shutdown().await;
        }
    }
    drop(state);
    drop(rpc);
    drop(out_tx);
    let _ = writer_task.await;
    Ok(())
}

impl WorkerState {
    fn send(&self, msg: RpcMessage) {
        let _ = self.rpc.out_tx.send(msg);
    }

    async fn ensure_config(&mut self) -> Result<(Config, Vec<hrn_edge_llm::Catalog>)> {
        if let Some(cached) = &self.loaded_config {
            return Ok(cached.clone());
        }
        let (mut cfg, _, merged, _, discovered) =
            load_config_with_discovery(&self.overlays).await?;
        cfg.apply_output_default(&merged, false);
        if let Some(mode) = self.approval_override {
            cfg.approval_mode = mode;
        }
        apply_acp_safe_module_overrides(
            &mut cfg,
            self.client_supports_write_text_file,
            self.args.append_system_prompt.as_deref(),
        );
        self.loaded_config = Some((cfg.clone(), discovered.clone()));
        Ok((cfg, discovered))
    }

    async fn handle_message(
        &mut self,
        msg: RpcMessage,
        ev_tx: &mpsc::UnboundedSender<WorkerEvent>,
    ) {
        match msg {
            RpcMessage::Request { id, method, params } => {
                self.handle_request(id, method, params, ev_tx).await;
            }
            RpcMessage::Notification { method, params } => {
                self.handle_notification(&method, params.as_ref());
            }
            RpcMessage::Response { id, result, error } => {
                self.rpc.resolve_response(&id, result, error);
            }
        }
    }

    async fn handle_request(
        &mut self,
        id: Value,
        method: String,
        params: Option<Value>,
        ev_tx: &mpsc::UnboundedSender<WorkerEvent>,
    ) {
        let params = params.unwrap_or_else(|| json!({}));
        match method.as_str() {
            "initialize" => self.handle_initialize(id, &params),
            "session/list" => self.handle_session_list(id, &params),
            "session/new" => self.handle_session_new(id, &params).await,
            "session/load" => self.handle_session_load(id, &params, true).await,
            "session/resume" => self.handle_session_load(id, &params, false).await,
            "session/set_model" => self.handle_set_model(id, &params),
            "session/set_mode" => self.handle_set_mode(id, &params),
            "session/set_config_option" => self.handle_set_config_option(id, &params),
            "session/prompt" => self.handle_prompt(id, &params, ev_tx),
            "session/close" => self.handle_close(id).await,
            "session/fork" | "_hrn/fork" => self.handle_hrn_fork(id, &params),
            "_hrn/rewind" => self.handle_hrn_rewind(id, &params),
            "_hrn/compact" => self.handle_hrn_compact(id, &params).await,
            "authenticate" | "logout" => {
                self.send(RpcMessage::ok_response(id, json!({})));
            }
            _ => {
                self.send(RpcMessage::err_response(
                    id,
                    RPC_METHOD_NOT_FOUND,
                    format!("unsupported ACP method `{method}`"),
                ));
            }
        }
    }

    fn handle_notification(&mut self, method: &str, params: Option<&Value>) {
        match method {
            "session/cancel" => {
                if let Some(sess) = &self.session
                    && let Some(cancel) = &sess.active_cancel
                {
                    cancel.cancel();
                    sess.runtime.agents().cancel_tree(&sess.session_id);
                }
            }
            "$/cancel_request" => {
                if let Some(req_id) = params.and_then(|p| p.get("requestId")) {
                    self.rpc.cancel_request(req_id);
                }
            }
            _ => {}
        }
    }

    fn handle_initialize(&mut self, id: Value, params: &Value) {
        self.client_supports_write_text_file = params
            .get("clientCapabilities")
            .and_then(|c| c.get("fs"))
            .and_then(|f| f.get("writeTextFile"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        self.client_supports_hrn_extensions = params
            .get("_meta")
            .or_else(|| {
                params
                    .get("clientCapabilities")
                    .and_then(|c| c.get("_meta"))
            })
            .and_then(|m| m.get("hrnExtensions"))
            .and_then(Value::as_bool)
            .unwrap_or(false);

        self.send(RpcMessage::ok_response(
            id,
            json!({
                "protocolVersion": 1,
                "agentInfo": {
                    "name": "hrn",
                    "title": "Harness (hrn)",
                    "version": env!("CARGO_PKG_VERSION"),
                },
                "agentCapabilities": {
                    "loadSession": true,
                    "sessionCapabilities": {
                        "list": {},
                        "fork": {},
                        "resume": {},
                        "close": {},
                    },
                    "promptCapabilities": {
                        "image": true,
                        "audio": false,
                        "embeddedContext": true,
                    }
                },
                "_meta": {
                    "hrnExtensions": true,
                },
                "authMethods": [],
            }),
        ));
    }

    fn handle_session_list(&self, id: Value, params: &Value) {
        let cwd_filter = params
            .get("cwd")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|p| normalize_path_key(Path::new(p)));

        let list = match self.store.list_sessions(SESSION_LIST_LIMIT) {
            Ok(items) => items,
            Err(err) => {
                self.send(RpcMessage::err_response(
                    id,
                    RPC_INTERNAL_ERROR,
                    err.to_string(),
                ));
                return;
            }
        };

        let sessions: Vec<Value> = list
            .into_iter()
            .filter(|m| {
                cwd_filter
                    .as_deref()
                    .is_none_or(|want| normalize_path_key(Path::new(&m.cwd)) == want)
            })
            .map(|m| {
                json!({
                    "sessionId": m.id,
                    "cwd": m.cwd,
                    "title": m.title,
                    "updatedAt": format_iso_ms(m.updated_at_ms),
                })
            })
            .collect();

        self.send(RpcMessage::ok_response(id, json!({ "sessions": sessions })));
    }

    async fn build_runtime_for_cwd(
        &mut self,
        cwd: &Path,
    ) -> Result<(Config, AgentRuntime, Option<McpManager>)> {
        let (mut cfg, discovered) = self.ensure_config().await?;
        let background = Background::new();
        background.set_discovered(discovered);
        background.reapply_discovered(&mut cfg);

        let (runtime, mcp_mgr) = if self.args.mcp == AcpMcpMode::Daemon {
            let mut rt = build_runtime_with_tools(
                &cfg,
                Arc::clone(&self.store),
                cwd,
                &McpToolSet::default(),
                &background,
            )?;
            if let Ok(sock) = std::env::var("HRN_TOOL_SOCK")
                && !sock.trim().is_empty()
            {
                let mut tools = rt.tools().clone();
                for proxy in load_daemon_mcp_proxy_tools(&sock, cwd).await {
                    tools.register(proxy);
                }
                rt = rt.with_tools(tools);
            }
            (rt, None)
        } else if cfg.mcp_servers.is_empty() {
            let rt = build_runtime_with_tools(
                &cfg,
                Arc::clone(&self.store),
                cwd,
                &McpToolSet::default(),
                &background,
            )?;
            (rt, None)
        } else {
            let (rt, mgr, warnings) =
                build_runtime_with_mcp(&mut cfg, Arc::clone(&self.store), cwd, &background).await?;
            for warn in warnings {
                acp_stderr_log(&format!("mcp warning: {warn}"));
            }
            (rt, Some(mgr))
        };
        Ok((cfg, runtime, mcp_mgr))
    }

    async fn handle_session_new(&mut self, id: Value, params: &Value) {
        let cwd = match resolve_param_cwd(params) {
            Ok(dir) => dir,
            Err(err) => {
                self.send(RpcMessage::err_response(
                    id,
                    RPC_INVALID_PARAMS,
                    err.to_string(),
                ));
                return;
            }
        };
        let (cfg, runtime, mcp_manager) = match self.build_runtime_for_cwd(&cwd).await {
            Ok(built) => built,
            Err(err) => {
                self.send(RpcMessage::err_response(
                    id,
                    RPC_INTERNAL_ERROR,
                    err.to_string(),
                ));
                return;
            }
        };

        let model = match resolve_alias(&cfg.llm, self.args.model.as_deref()) {
            Ok(m) => m,
            Err(err) => {
                self.send(RpcMessage::err_response(
                    id,
                    RPC_INTERNAL_ERROR,
                    err.to_string(),
                ));
                return;
            }
        };
        let thinking = crate::roles::thinking_for(&cfg, self.args.model.as_deref(), None);
        let mode = cfg.approval_mode;

        let meta = match runtime.create_session(
            "New session",
            &cwd,
            Some(model.clone()),
            thinking,
            mode,
        ) {
            Ok(m) => m,
            Err(err) => {
                self.send(RpcMessage::err_response(
                    id,
                    RPC_INTERNAL_ERROR,
                    err.to_string(),
                ));
                return;
            }
        };

        self.install_write_interceptor(&meta.id, &cwd);
        let resp = build_session_open_response(&meta, &runtime, true);
        self.session = Some(ActiveSession {
            session_id: meta.id,
            runtime,
            control: SessionControl::default(),
            mcp_manager,
            active_cancel: None,
        });
        self.send(RpcMessage::ok_response(id, resp));
    }

    async fn handle_session_load(&mut self, id: Value, params: &Value, replay_history: bool) {
        let Some(session_id) = params
            .get("sessionId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
        else {
            self.send(RpcMessage::err_response(
                id,
                RPC_INVALID_PARAMS,
                "`session/load` requires `sessionId`",
            ));
            return;
        };

        let meta = match self.store.get_session(&session_id) {
            Ok(Some(m)) => m,
            Ok(None) => {
                self.send(RpcMessage::err_response(
                    id,
                    RPC_INVALID_PARAMS,
                    format!("unknown hrn session `{session_id}`"),
                ));
                return;
            }
            Err(err) => {
                self.send(RpcMessage::err_response(
                    id,
                    RPC_INTERNAL_ERROR,
                    err.to_string(),
                ));
                return;
            }
        };

        let cwd = resolve_param_cwd(params).unwrap_or_else(|_| PathBuf::from(&meta.cwd));
        let (_, runtime, mcp_manager) = match self.build_runtime_for_cwd(&cwd).await {
            Ok(built) => built,
            Err(err) => {
                self.send(RpcMessage::err_response(
                    id,
                    RPC_INTERNAL_ERROR,
                    err.to_string(),
                ));
                return;
            }
        };

        if replay_history && let Some(head) = meta.head_node_id.as_deref() {
            if let Ok(nodes) = self.store.load_branch(&meta.id, head) {
                for node in &nodes {
                    emit_replay_node(&self.rpc, &meta.id, &node.payload);
                }
            }
            if !meta.title.trim().is_empty() {
                self.rpc.notify(
                    "session/update",
                    json!({
                        "sessionId": meta.id,
                        "update": {
                            "sessionUpdate": "session_info_update",
                            "title": meta.title,
                        }
                    }),
                );
            }
        }

        self.install_write_interceptor(&meta.id, &cwd);
        let resp = build_session_open_response(&meta, &runtime, false);
        self.session = Some(ActiveSession {
            session_id: meta.id,
            runtime,
            control: SessionControl::default(),
            mcp_manager,
            active_cancel: None,
        });
        self.send(RpcMessage::ok_response(id, resp));
    }

    fn install_write_interceptor(&self, session_id: &str, cwd: &Path) {
        if !self.client_supports_write_text_file {
            set_atomic_write_interceptor(None);
            return;
        }
        let interceptor = build_zed_write_interceptor(self.rpc.clone(), session_id.to_owned(), cwd);
        set_atomic_write_interceptor(Some(interceptor));
    }

    fn handle_set_model(&self, id: Value, params: &Value) {
        let Some(sess) = &self.session else {
            self.send(RpcMessage::err_response(
                id,
                RPC_INVALID_PARAMS,
                "no active session",
            ));
            return;
        };
        let Some(model_id) = params
            .get("modelId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            self.send(RpcMessage::err_response(
                id,
                RPC_INVALID_PARAMS,
                "missing `modelId`",
            ));
            return;
        };
        match self.update_session_model(&sess.session_id, model_id) {
            Ok(()) => self.send(RpcMessage::ok_response(id, json!({}))),
            Err(err) => self.send(RpcMessage::err_response(
                id,
                RPC_INTERNAL_ERROR,
                err.to_string(),
            )),
        }
    }

    fn handle_set_mode(&self, id: Value, params: &Value) {
        let Some(sess) = &self.session else {
            self.send(RpcMessage::err_response(
                id,
                RPC_INVALID_PARAMS,
                "no active session",
            ));
            return;
        };
        let Some(mode_id) = params
            .get("modeId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            self.send(RpcMessage::err_response(
                id,
                RPC_INVALID_PARAMS,
                "missing `modeId`",
            ));
            return;
        };
        match self.update_session_mode(&sess.session_id, mode_id) {
            Ok(mode) => {
                self.rpc.notify(
                    "session/update",
                    json!({
                        "sessionId": sess.session_id,
                        "update": {
                            "sessionUpdate": "current_mode_update",
                            "currentModeId": mode.as_str(),
                        }
                    }),
                );
                self.send(RpcMessage::ok_response(id, json!({})));
            }
            Err(err) => self.send(RpcMessage::err_response(
                id,
                RPC_INVALID_PARAMS,
                err.to_string(),
            )),
        }
    }

    fn handle_set_config_option(&self, id: Value, params: &Value) {
        let Some(sess) = &self.session else {
            self.send(RpcMessage::err_response(
                id,
                RPC_INVALID_PARAMS,
                "no active session",
            ));
            return;
        };
        let config_id = params.get("configId").and_then(Value::as_str).unwrap_or("");
        let value = params.get("value").and_then(Value::as_str).unwrap_or("");
        let update_res = match config_id {
            "model" => self.update_session_model(&sess.session_id, value),
            "mode" => self
                .update_session_mode(&sess.session_id, value)
                .map(|_| ()),
            other => Err(HrnError::Config(format!("unknown config option `{other}`"))),
        };
        if let Err(err) = update_res {
            self.send(RpcMessage::err_response(
                id,
                RPC_INVALID_PARAMS,
                err.to_string(),
            ));
            return;
        }
        if let Ok(Some(meta)) = self.store.get_session(&sess.session_id) {
            let options = build_config_options(&meta, &sess.runtime);
            self.send(RpcMessage::ok_response(
                id,
                json!({ "configOptions": options }),
            ));
        } else {
            self.send(RpcMessage::ok_response(id, json!({ "configOptions": [] })));
        }
    }

    fn update_session_model(&self, session_id: &str, model_id: &str) -> Result<()> {
        let mut meta = self
            .store
            .get_session(session_id)?
            .ok_or_else(|| HrnError::NotFound(format!("unknown session `{session_id}`")))?;
        meta.model = Some(model_id.to_owned());
        self.store.update_session(&meta)
    }

    fn update_session_mode(&self, session_id: &str, mode_id: &str) -> Result<PermissionMode> {
        let mode = PermissionMode::parse(mode_id)
            .ok_or_else(|| HrnError::Config(format!("unknown permission mode `{mode_id}`")))?;
        let mut meta = self
            .store
            .get_session(session_id)?
            .ok_or_else(|| HrnError::NotFound(format!("unknown session `{session_id}`")))?;
        meta.permission_mode = mode;
        self.store.update_session(&meta)?;
        Ok(mode)
    }

    fn handle_prompt(
        &mut self,
        req_id: Value,
        params: &Value,
        ev_tx: &mpsc::UnboundedSender<WorkerEvent>,
    ) {
        let Some(sess) = self.session.as_mut() else {
            self.send(RpcMessage::err_response(
                req_id,
                RPC_INVALID_PARAMS,
                "no active session",
            ));
            return;
        };
        if sess.active_cancel.is_some() {
            self.send(RpcMessage::err_response(
                req_id,
                RPC_INTERNAL_ERROR,
                "session already has an active turn",
            ));
            return;
        }

        let (prompt_text, images) = extract_prompt_and_images(params);
        if prompt_text.trim().is_empty() && images.is_empty() {
            self.send(RpcMessage::err_response(
                req_id,
                RPC_INVALID_PARAMS,
                "empty prompt",
            ));
            return;
        }

        let cancel = CancelFlag::new();
        sess.active_cancel = Some(cancel.clone());
        let runtime = sess.runtime.clone();
        let control = sess.control.clone();
        let session_id = sess.session_id.clone();
        let rpc = self.rpc.clone();
        let done_tx = ev_tx.clone();
        let enable_ask = self.client_supports_hrn_extensions;

        tokio::spawn(async move {
            let sink = Arc::new(AcpEventSink {
                session_id: session_id.clone(),
                rpc: rpc.clone(),
            });
            let approval = Arc::new(AcpApprovalGate {
                session_id: session_id.clone(),
                rpc: rpc.clone(),
            });
            let ask: Option<Arc<dyn AskHandler>> = enable_ask.then(|| {
                Arc::new(AcpAskHandler {
                    session_id: session_id.clone(),
                    rpc,
                }) as Arc<dyn AskHandler>
            });
            let io = TurnIo {
                cancel: cancel.clone(),
                events: sink,
                approval: Some(approval),
                ask,
            };
            let outcome = runtime
                .run_turn_with_images(&session_id, &prompt_text, images, &control, io)
                .await;
            let cancelled = cancel.is_cancelled() || matches!(outcome, Err(HrnError::Cancelled));
            let _ = done_tx.send(WorkerEvent::TurnFinished {
                req_id,
                session_id,
                outcome,
                cancelled,
            });
        });
    }

    fn handle_turn_finished(
        &mut self,
        req_id: Value,
        session_id: &str,
        outcome: Result<hrn_harness::TurnResult>,
        cancelled: bool,
    ) {
        if let Some(sess) = self.session.as_mut()
            && sess.session_id == session_id
        {
            sess.active_cancel = None;
        }

        if let Ok(Some(meta)) = self.store.get_session(session_id)
            && !meta.title.trim().is_empty()
            && meta.title != "New session"
        {
            self.rpc.notify(
                "session/update",
                json!({
                    "sessionId": session_id,
                    "update": {
                        "sessionUpdate": "session_info_update",
                        "title": meta.title,
                    }
                }),
            );
        }

        match outcome {
            Ok(_) => {
                self.send(RpcMessage::ok_response(
                    req_id,
                    json!({ "stopReason": if cancelled { "cancelled" } else { "end_turn" } }),
                ));
            }
            Err(HrnError::Cancelled) => {
                self.send(RpcMessage::ok_response(
                    req_id,
                    json!({ "stopReason": "cancelled" }),
                ));
            }
            Err(err) => {
                self.send(RpcMessage::err_response(
                    req_id,
                    RPC_INTERNAL_ERROR,
                    err.to_string(),
                ));
            }
        }
    }

    async fn handle_close(&mut self, id: Value) {
        set_atomic_write_interceptor(None);
        if let Some(mut sess) = self.session.take() {
            if let Some(cancel) = sess.active_cancel.take() {
                cancel.cancel();
            }
            sess.runtime.agents().cancel_tree(&sess.session_id);
            if let Some(mgr) = sess.mcp_manager.take() {
                mgr.shutdown().await;
            }
        }
        self.send(RpcMessage::ok_response(id, json!({})));
    }

    fn handle_hrn_fork(&self, id: Value, params: &Value) {
        let Some(sess) = &self.session else {
            self.send(RpcMessage::err_response(
                id,
                RPC_INVALID_PARAMS,
                "no active session",
            ));
            return;
        };
        let from_id = params
            .get("fromNodeId")
            .or_else(|| params.get("from_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        match sess.runtime.fork_session(&sess.session_id, from_id) {
            Ok(mut forked) => {
                if let Some(label) = params
                    .get("label")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    label.clone_into(&mut forked.title);
                    let _ = self.store.update_session(&forked);
                }
                self.send(RpcMessage::ok_response(
                    id,
                    json!({
                        "sessionId": forked.id,
                        "headNodeId": forked.head_node_id,
                        "title": forked.title,
                    }),
                ));
            }
            Err(err) => self.send(RpcMessage::err_response(
                id,
                RPC_INTERNAL_ERROR,
                err.to_string(),
            )),
        }
    }

    fn handle_hrn_rewind(&self, id: Value, params: &Value) {
        let Some(sess) = &self.session else {
            self.send(RpcMessage::err_response(
                id,
                RPC_INVALID_PARAMS,
                "no active session",
            ));
            return;
        };
        let target_id = params
            .get("targetNodeId")
            .or_else(|| params.get("target_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let turns = params
            .get("turns")
            .and_then(Value::as_u64)
            .and_then(|v| usize::try_from(v).ok())
            .unwrap_or(1)
            .max(1);
        match rewind_session_head(&self.store, &sess.session_id, target_id, turns) {
            Ok(head_id) => self.send(RpcMessage::ok_response(
                id,
                json!({
                    "sessionId": sess.session_id,
                    "headNodeId": head_id,
                }),
            )),
            Err(err) => self.send(RpcMessage::err_response(
                id,
                RPC_INTERNAL_ERROR,
                err.to_string(),
            )),
        }
    }

    async fn handle_hrn_compact(&self, id: Value, params: &Value) {
        let Some(sess) = &self.session else {
            self.send(RpcMessage::err_response(
                id,
                RPC_INVALID_PARAMS,
                "no active session",
            ));
            return;
        };
        let instructions = params
            .get("instructions")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let cancel = CancelFlag::new();
        let sink: Arc<dyn EventSink> = Arc::new(AcpEventSink {
            session_id: sess.session_id.clone(),
            rpc: self.rpc.clone(),
        });
        match sess
            .runtime
            .compact_now(&sess.session_id, instructions, &cancel, &sink)
            .await
        {
            Ok(covered) => self.send(RpcMessage::ok_response(
                id,
                json!({
                    "sessionId": sess.session_id,
                    "compacted": covered.is_some(),
                    "coversNodeId": covered,
                }),
            )),
            Err(err) => self.send(RpcMessage::err_response(
                id,
                RPC_INTERNAL_ERROR,
                err.to_string(),
            )),
        }
    }
}

fn rewind_session_head(
    store: &Arc<SqliteStore>,
    session_id: &str,
    target_node_id: Option<&str>,
    turns: usize,
) -> Result<Option<String>> {
    let mut meta = store
        .get_session(session_id)?
        .ok_or_else(|| HrnError::NotFound(format!("unknown session `{session_id}`")))?;
    let Some(cur_head) = meta.head_node_id.clone() else {
        return Ok(None);
    };
    let branch = store.load_branch(session_id, &cur_head)?;
    let new_head = if let Some(explicit) = target_node_id {
        if !branch.iter().any(|n| n.id == explicit) {
            return Err(HrnError::Store(format!(
                "target node `{explicit}` not found on active branch"
            )));
        }
        Some(explicit.to_owned())
    } else {
        let mut user_turn_indices = Vec::new();
        for (idx, node) in branch.iter().enumerate() {
            if let DagPayload::Message { msg, .. } = &node.payload
                && msg.role == Role::User
            {
                user_turn_indices.push(idx);
            }
        }
        let drop_from = user_turn_indices
            .len()
            .checked_sub(turns)
            .and_then(|pos| user_turn_indices.get(pos).copied());
        match drop_from {
            Some(0) | None => None,
            Some(idx) => branch.get(idx - 1).map(|n| n.id.clone()),
        }
    };
    meta.head_node_id.clone_from(&new_head);
    store.update_session(&meta)?;
    Ok(new_head)
}

// -----------------------------------------------------------------------------
// EventSink, ApprovalGate, and AtomicWriteInterceptor bridges
// -----------------------------------------------------------------------------

struct AcpEventSink {
    session_id: String,
    rpc: ClientRpcBridge,
}

impl AcpEventSink {
    fn emit_update(&self, update: Value) {
        let mut obj = serde_json::Map::with_capacity(2);
        obj.insert(
            "sessionId".to_owned(),
            Value::String(self.session_id.clone()),
        );
        obj.insert("update".to_owned(), update);
        self.rpc.notify("session/update", Value::Object(obj));
    }
}

impl EventSink for AcpEventSink {
    #[expect(
        clippy::too_many_lines,
        reason = "maps all canonical AgentEvent variants onto ACP session/update notifications"
    )]
    fn emit(&self, event: AgentEvent) -> BoxFuture<bool> {
        match event {
            AgentEvent::ThinkingDelta { delta } if !delta.is_empty() => {
                self.emit_update(json!({
                    "sessionUpdate": "agent_thought_chunk",
                    "content": { "type": "text", "text": delta },
                }));
            }
            AgentEvent::TextDelta { delta } if !delta.is_empty() => {
                self.emit_update(json!({
                    "sessionUpdate": "agent_message_chunk",
                    "content": { "type": "text", "text": delta },
                }));
            }
            AgentEvent::ToolStart {
                call_id,
                name,
                arguments,
            } => {
                let raw_input: Value =
                    serde_json::from_str(&arguments).unwrap_or(Value::String(arguments));
                self.emit_update(json!({
                    "sessionUpdate": "tool_call",
                    "toolCallId": call_id,
                    "title": tool_display_title(&name, &raw_input),
                    "kind": infer_tool_kind(&name),
                    "status": "in_progress",
                    "rawInput": raw_input,
                }));
            }
            AgentEvent::ToolDelta { call_id, delta } if !delta.is_empty() => {
                self.emit_update(json!({
                    "sessionUpdate": "tool_call_update",
                    "toolCallId": call_id,
                    "status": "in_progress",
                    "content": [{
                        "type": "content",
                        "content": { "type": "text", "text": delta },
                    }],
                }));
            }
            AgentEvent::ToolDone {
                call_id,
                name,
                output,
                is_error,
                duration_ms,
                exit_code,
                diff,
                ..
            } => {
                let status = if is_error { "failed" } else { "completed" };
                let body = diff.clone().unwrap_or_else(|| output.clone());
                let content = if body.trim().is_empty() {
                    Vec::new()
                } else {
                    vec![json!({
                        "type": "content",
                        "content": { "type": "text", "text": body },
                    })]
                };
                self.emit_update(json!({
                    "sessionUpdate": "tool_call_update",
                    "toolCallId": call_id,
                    "title": name,
                    "status": status,
                    "content": content,
                    "rawOutput": {
                        "output": output,
                        "isError": is_error,
                        "durationMs": duration_ms,
                        "exitCode": exit_code,
                        "diff": diff,
                    },
                }));
            }
            AgentEvent::LlmCall {
                model,
                first_token_ms,
                duration_ms,
                finish_reason,
                usage,
                context_window,
            } => {
                self.emit_update(json!({
                    "sessionUpdate": "_hrn_llm_call",
                    "model": model,
                    "firstTokenMs": first_token_ms,
                    "durationMs": duration_ms,
                    "finishReason": finish_reason,
                    "usage": usage,
                    "contextWindow": context_window,
                }));
            }
            AgentEvent::TodosUpdated { phases } => {
                self.emit_update(json!({
                    "sessionUpdate": "plan",
                    "entries": build_plan_entries(&phases),
                }));
            }
            _ => {}
        }
        Box::pin(async { true })
    }
}

struct AcpApprovalGate {
    session_id: String,
    rpc: ClientRpcBridge,
}

impl ApprovalGate for AcpApprovalGate {
    fn await_decision(
        &self,
        request: ApprovalRequest,
        cancel: CancelFlag,
    ) -> BoxFuture<Result<ApprovalDecision>> {
        let session_id = self.session_id.clone();
        let rpc = self.rpc.clone();
        Box::pin(async move {
            let params = json!({
                "sessionId": session_id,
                "toolCall": {
                    "toolCallId": request.id,
                    "title": format!("{}: {}", request.tool_name, request.summary),
                    "kind": infer_tool_kind(&request.tool_name),
                    "status": "pending",
                },
                "options": [
                    { "optionId": "allow_once", "name": "Allow once", "kind": "allow_once" },
                    { "optionId": "allow_always", "name": "Allow for session", "kind": "allow_always" },
                    { "optionId": "reject_once", "name": "Reject", "kind": "reject_once" },
                ],
            });
            match rpc
                .call_async("session/request_permission", params, &cancel)
                .await
            {
                Ok(resp) => Ok(parse_permission_outcome(&resp)),
                Err(HrnError::Cancelled) => Ok(ApprovalDecision::Deny),
                Err(err) => Err(err),
            }
        })
    }
}

fn parse_permission_outcome(resp: &Value) -> ApprovalDecision {
    let outcome = resp.get("outcome").unwrap_or(resp);
    let kind = outcome.get("outcome").and_then(Value::as_str).unwrap_or("");
    if kind != "selected" {
        return ApprovalDecision::Deny;
    }
    match outcome.get("optionId").and_then(Value::as_str) {
        Some("allow_once") => ApprovalDecision::once(),
        Some("allow_always") => ApprovalDecision::tool_session(),
        _ => ApprovalDecision::Deny,
    }
}

/// Build an [`AtomicWriteInterceptor`] forwarding UTF-8 writes inside `workspace_root` to the ACP
/// client's `fs/write_text_file` RPC so Zed records native Keep/Reject hunks in `ActionLog`.
fn build_zed_write_interceptor(
    rpc: ClientRpcBridge,
    session_id: String,
    workspace_root: &Path,
) -> AtomicWriteInterceptor {
    let root_key = normalize_path_key(workspace_root);
    Arc::new(move |path: &Path, bytes: &[u8]| {
        // Keep BOM-prefixed or non-UTF-8 files on native byte-exact atomic write.
        if bytes.starts_with(b"\xEF\xBB\xBF") {
            return None;
        }
        let Ok(content) = std::str::from_utf8(bytes) else {
            return None;
        };
        let abs_path = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
        if !is_path_inside_root(&abs_path, &root_key) {
            return None;
        }
        let params = json!({
            "sessionId": session_id,
            "path": abs_path.to_string_lossy().into_owned(),
            "content": content,
        });
        match rpc.call_blocking("fs/write_text_file", params, FS_WRITE_TIMEOUT) {
            Ok(_) => Some(Ok(())),
            Err(err) => Some(Err(io::Error::other(err.to_string()))),
        }
    })
}

// -----------------------------------------------------------------------------
// Config, replay, and formatting helpers
// -----------------------------------------------------------------------------

/// Disable post-write LSP auto-formatting and AST auto-repair ONLY when the ACP client
/// advertises `fs.writeTextFile == true` (e.g. Zed's `ActionLog`), so `hrn-mux` (`writeTextFile:
/// false`) preserves full `format_on_write` and `auto_repair` behavior.
pub(crate) fn apply_acp_safe_module_overrides(
    cfg: &mut Config,
    disable_post_write_hooks: bool,
    append_system_prompt: Option<&str>,
) {
    if disable_post_write_hooks {
        let lsp_table = cfg
            .module_overrides
            .entry("lsp".to_owned())
            .or_insert_with(|| Value::Object(serde_json::Map::new()));
        if let Some(map) = lsp_table.as_object_mut() {
            map.insert("format_on_write".to_owned(), Value::Bool(false));
        }

        let edit_table = cfg
            .module_overrides
            .entry("edit".to_owned())
            .or_insert_with(|| Value::Object(serde_json::Map::new()));
        if let Some(map) = edit_table.as_object_mut() {
            map.insert("auto_repair".to_owned(), Value::Bool(false));
        }
    }

    if let Some(extra) = append_system_prompt
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        cfg.append_system_override = match cfg.append_system_override.take() {
            Some(existing) if !existing.trim().is_empty() => Some(format!("{existing}\n\n{extra}")),
            _ => Some(extra.to_owned()),
        };
    }
}

struct AcpAskHandler {
    session_id: String,
    rpc: ClientRpcBridge,
}

impl AskHandler for AcpAskHandler {
    fn ask(&self, request: AskRequest, cancel: CancelFlag) -> BoxFuture<Result<Submission>> {
        let session_id = self.session_id.clone();
        let rpc = self.rpc.clone();
        Box::pin(async move {
            let params = json!({
                "sessionId": session_id,
                "request": request,
            });
            match rpc.call_async("_hrn/ask", params, &cancel).await {
                Ok(val) => {
                    if val.is_null() || val.get("cancelled").and_then(Value::as_bool) == Some(true)
                    {
                        return Err(HrnError::Cancelled);
                    }
                    let sub_val = val.get("submission").cloned().unwrap_or(val);
                    if sub_val.is_null() {
                        return Err(HrnError::Cancelled);
                    }
                    let timed_out = sub_val
                        .get("timed_out")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    let values = sub_val.get("values").cloned().unwrap_or(sub_val);
                    Ok(Submission { values, timed_out })
                }
                Err(err) => Err(err),
            }
        })
    }
}

struct DaemonMcpProxyTool {
    spec: ToolSpec,
    mutating: bool,
    addr: std::net::SocketAddr,
    token: String,
    cid: String,
}

impl Tool for DaemonMcpProxyTool {
    fn spec(&self) -> ToolSpec {
        self.spec.clone()
    }

    fn effect(&self) -> ToolEffect {
        if self.mutating {
            ToolEffect::Mutating
        } else {
            ToolEffect::ReadOnly
        }
    }

    fn approval(&self, _args: &Value) -> ToolApproval {
        if self.mutating {
            ToolApproval::write()
        } else {
            ToolApproval::read()
        }
    }

    fn execute(&self, ctx: &ToolContext, args: Value) -> BoxFuture<Result<ToolOutput>> {
        let addr = self.addr;
        let token = self.token.clone();
        let cid = self.cid.clone();
        let name = self.spec.name.clone();
        let cwd = ctx.cwd.to_string_lossy().into_owned();
        Box::pin(async move {
            let body = json!({
                "mode": "mcp_call",
                "token": token,
                "cid_str": cid,
                "tool": name,
                "args": args,
                "cwd": cwd,
            })
            .to_string();
            let reply = tokio::task::spawn_blocking(move || call_bridge(addr, &body))
                .await
                .map_err(|e| HrnError::Tool(format!("daemon MCP proxy join error: {e}")))??;
            if reply.code == 2 {
                let err_text = String::from_utf8_lossy(&reply.stderr).trim().to_owned();
                return Ok(ToolOutput::err(if err_text.is_empty() {
                    format!("daemon MCP proxy refused `{name}`")
                } else {
                    err_text
                }));
            }
            if let Ok(parsed) = serde_json::from_slice::<Value>(&reply.stdout) {
                let content = parsed
                    .get("content")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                let is_error = parsed
                    .get("is_error")
                    .and_then(Value::as_bool)
                    .unwrap_or(reply.code != 0);
                let mut out = if is_error {
                    ToolOutput::err(content)
                } else {
                    ToolOutput::ok(content)
                };
                out.notice = parsed
                    .get("notice")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                return Ok(out);
            }
            let text = String::from_utf8_lossy(&reply.stdout).into_owned();
            if reply.code == 0 {
                Ok(ToolOutput::ok(text))
            } else {
                Ok(ToolOutput::err(
                    String::from_utf8_lossy(&reply.stderr).into_owned(),
                ))
            }
        })
    }
}

fn parse_tool_sock(raw: &str) -> Option<(std::net::SocketAddr, String, String)> {
    let parts: Vec<&str> = raw.trim().splitn(3, ':').collect();
    let [port_str, token, cid] = parts.as_slice() else {
        return None;
    };
    let port: u16 = port_str.parse().ok()?;
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    Some((addr, (*token).to_owned(), (*cid).to_owned()))
}

async fn load_daemon_mcp_proxy_tools(sock: &str, cwd: &Path) -> Vec<Arc<dyn Tool>> {
    let Some((addr, token, cid)) = parse_tool_sock(sock) else {
        return Vec::new();
    };
    let body = json!({
        "mode": "mcp_list",
        "token": token,
        "cid_str": cid,
        "cwd": cwd.to_string_lossy(),
    })
    .to_string();
    let reply = match tokio::task::spawn_blocking(move || call_bridge(addr, &body)).await {
        Ok(Ok(r)) if r.code == 0 => r,
        Ok(Ok(r)) => {
            acp_stderr_log(&format!(
                "daemon mcp_list returned code {}: {}",
                r.code,
                String::from_utf8_lossy(&r.stderr).trim()
            ));
            return Vec::new();
        }
        Ok(Err(err)) => {
            acp_stderr_log(&format!("daemon mcp_list failed: {err}"));
            return Vec::new();
        }
        Err(_) => return Vec::new(),
    };
    let Ok(items) = serde_json::from_slice::<Vec<Value>>(&reply.stdout) else {
        return Vec::new();
    };
    let Some((_, token, cid)) = parse_tool_sock(sock) else {
        return Vec::new();
    };
    items
        .into_iter()
        .filter_map(|item| {
            let name = item.get("name")?.as_str()?.to_owned();
            if !name.starts_with("mcp__") {
                return None;
            }
            let description = item
                .get("description")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            let parameters = item
                .get("parameters")
                .cloned()
                .unwrap_or_else(|| json!({ "type": "object", "properties": {} }));
            let mutating = item
                .get("mutating")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            Some(Arc::new(DaemonMcpProxyTool {
                spec: ToolSpec {
                    name,
                    description,
                    parameters,
                },
                mutating,
                addr,
                token: token.clone(),
                cid: cid.clone(),
            }) as Arc<dyn Tool>)
        })
        .collect()
}

fn resolve_param_cwd(params: &Value) -> Result<PathBuf> {
    let raw = params
        .get("cwd")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(PathBuf::from);
    let base = match raw {
        Some(dir) => dir,
        None => std::env::current_dir()?,
    };
    let abs = std::path::absolute(&base)?;
    if !abs.is_dir() {
        return Err(HrnError::Config(format!(
            "`cwd` is not a directory: {}",
            abs.display()
        )));
    }
    Ok(abs)
}

fn build_session_open_response(
    meta: &SessionMeta,
    runtime: &AgentRuntime,
    include_session_id: bool,
) -> Value {
    let models_list = runtime.llm().models();
    let current_model = meta
        .model
        .clone()
        .or_else(|| {
            models_list
                .iter()
                .find(|m| m.default)
                .map(|m| m.alias.clone())
        })
        .unwrap_or_else(|| "default".to_owned());

    let available_models: Vec<Value> = models_list
        .iter()
        .map(|m| {
            json!({
                "modelId": m.alias,
                "name": format!("{} ({}/{})", m.alias, m.provider, m.id),
            })
        })
        .collect();

    let mode_entries = vec![
        json!({ "id": "default", "name": "Ask", "description": "Read auto; ask before writes and shell commands" }),
        json!({ "id": "auto-edit", "name": "Auto-edit", "description": "File edits auto; ask before shell commands" }),
        json!({ "id": "yolo", "name": "Auto", "description": "Auto-approve edits and commands" }),
        json!({ "id": "plan", "name": "Plan", "description": "Read-only exploration" }),
    ];

    let config_options = build_config_options(meta, runtime);
    let mut obj = serde_json::Map::new();
    if include_session_id {
        obj.insert("sessionId".to_owned(), Value::String(meta.id.clone()));
    }
    obj.insert(
        "models".to_owned(),
        json!({
            "currentModelId": current_model,
            "availableModels": available_models,
        }),
    );
    obj.insert(
        "modes".to_owned(),
        json!({
            "currentModeId": meta.permission_mode.as_str(),
            "availableModes": mode_entries,
        }),
    );
    obj.insert("configOptions".to_owned(), Value::Array(config_options));
    Value::Object(obj)
}

fn build_config_options(meta: &SessionMeta, runtime: &AgentRuntime) -> Vec<Value> {
    let models_list = runtime.llm().models();
    let current_model = meta
        .model
        .clone()
        .or_else(|| {
            models_list
                .iter()
                .find(|m| m.default)
                .map(|m| m.alias.clone())
        })
        .unwrap_or_else(|| "default".to_owned());

    let model_options: Vec<Value> = models_list
        .iter()
        .map(|m| {
            json!({
                "value": m.alias,
                "name": format!("{} ({})", m.alias, m.id),
            })
        })
        .collect();

    vec![
        json!({
            "id": "mode",
            "name": "Approval Mode",
            "category": "mode",
            "type": "select",
            "currentValue": meta.permission_mode.as_str(),
            "options": [
                { "value": "default", "name": "Ask" },
                { "value": "auto-edit", "name": "Auto-edit" },
                { "value": "yolo", "name": "Auto" },
                { "value": "plan", "name": "Plan" },
            ],
        }),
        json!({
            "id": "model",
            "name": "Model",
            "category": "model",
            "type": "select",
            "currentValue": current_model,
            "options": model_options,
        }),
    ]
}

fn extract_prompt_and_images(params: &Value) -> (String, Vec<ImageAttachment>) {
    let Some(blocks) = params.get("prompt").and_then(Value::as_array) else {
        return (String::new(), Vec::new());
    };
    let mut parts = Vec::new();
    let mut images = Vec::new();

    for block in blocks {
        let kind = block.get("type").and_then(Value::as_str).unwrap_or("");
        match kind {
            "text" => {
                if let Some(t) = block.get("text").and_then(Value::as_str)
                    && !t.is_empty()
                {
                    parts.push(t.to_owned());
                }
            }
            "resource" => {
                if let Some(res) = block.get("resource") {
                    let uri = res.get("uri").and_then(Value::as_str).unwrap_or("resource");
                    if let Some(text) = res.get("text").and_then(Value::as_str) {
                        parts.push(format!("<context uri=\"{uri}\">\n{text}\n</context>"));
                    } else {
                        parts.push(format!("[resource: {uri}]"));
                    }
                }
            }
            "resource_link" => {
                if let Some(uri) = block.get("uri").and_then(Value::as_str) {
                    parts.push(format!("[resource: {uri}]"));
                }
            }
            "image" => {
                if let Some(data) = block.get("data").and_then(Value::as_str)
                    && !data.is_empty()
                {
                    let media_type = block
                        .get("mimeType")
                        .and_then(Value::as_str)
                        .unwrap_or("image/png")
                        .to_owned();
                    images.push(ImageAttachment {
                        media_type,
                        data_base64: data.to_owned(),
                        label: block.get("uri").and_then(Value::as_str).map(str::to_owned),
                        width: None,
                        height: None,
                    });
                }
            }
            _ => {}
        }
    }
    (parts.join("\n"), images)
}

fn emit_replay_node(rpc: &ClientRpcBridge, session_id: &str, payload: &DagPayload) {
    let DagPayload::Message { msg, .. } = payload else {
        return;
    };
    match msg.role {
        Role::User => {
            if !msg.content.is_empty() {
                rpc.notify(
                    "session/update",
                    json!({
                        "sessionId": session_id,
                        "update": {
                            "sessionUpdate": "user_message_chunk",
                            "content": { "type": "text", "text": msg.content },
                        }
                    }),
                );
            }
        }
        Role::Assistant => {
            if let Some(reasoning) = msg.reasoning.as_deref().filter(|s| !s.is_empty()) {
                rpc.notify(
                    "session/update",
                    json!({
                        "sessionId": session_id,
                        "update": {
                            "sessionUpdate": "agent_thought_chunk",
                            "content": { "type": "text", "text": reasoning },
                        }
                    }),
                );
            }
            for tc in &msg.tool_calls {
                let raw_input: Value = serde_json::from_str(&tc.arguments)
                    .unwrap_or_else(|_| Value::String(tc.arguments.clone()));
                rpc.notify(
                    "session/update",
                    json!({
                        "sessionId": session_id,
                        "update": {
                            "sessionUpdate": "tool_call",
                            "toolCallId": tc.id,
                            "title": tool_display_title(&tc.name, &raw_input),
                            "kind": infer_tool_kind(&tc.name),
                            "status": "completed",
                            "rawInput": raw_input,
                        }
                    }),
                );
            }
            if !msg.content.is_empty() {
                rpc.notify(
                    "session/update",
                    json!({
                        "sessionId": session_id,
                        "update": {
                            "sessionUpdate": "agent_message_chunk",
                            "content": { "type": "text", "text": msg.content },
                        }
                    }),
                );
            }
        }
        Role::Tool => {
            if let Some(call_id) = msg.tool_call_id.as_deref() {
                rpc.notify(
                    "session/update",
                    json!({
                        "sessionId": session_id,
                        "update": {
                            "sessionUpdate": "tool_call_update",
                            "toolCallId": call_id,
                            "status": if msg.is_error { "failed" } else { "completed" },
                            "content": [{
                                "type": "content",
                                "content": { "type": "text", "text": msg.content },
                            }],
                        }
                    }),
                );
            }
        }
        Role::System => {}
    }
}

fn build_plan_entries(phases: &[TodoPhase]) -> Vec<Value> {
    let mut entries = Vec::new();
    for phase in phases {
        for task in &phase.tasks {
            let status = match task.status {
                TodoStatus::Pending => "pending",
                TodoStatus::InProgress => "in_progress",
                TodoStatus::Completed | TodoStatus::Abandoned => "completed",
            };
            entries.push(json!({
                "content": task.content,
                "priority": "medium",
                "status": status,
            }));
        }
    }
    entries
}

fn infer_tool_kind(name: &str) -> &'static str {
    match name {
        "read" | "read_file" | "ls" | "list_dir" => "read",
        "edit" | "write" | "write_file" | "apply_patch" => "edit",
        "bash" | "shell" | "run_command" => "execute",
        "grep" | "find" | "glob" | "ast" | "lsp" => "search",
        "web" | "fetch" | "web_search" => "fetch",
        "think" => "think",
        _ => "other",
    }
}

fn tool_display_title(name: &str, args: &Value) -> String {
    for key in ["path", "file", "command", "pattern", "query", "url"] {
        if let Some(val) = args
            .get(key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let short = if val.len() > 80 {
                let cut = val.floor_char_boundary(80);
                format!("{}...", val.get(..cut).unwrap_or(""))
            } else {
                val.to_owned()
            };
            return format!("{name} `{short}`");
        }
    }
    name.to_owned()
}

fn normalize_path_key(path: &Path) -> String {
    let abs = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    let raw = abs.to_string_lossy();
    let stripped = raw.strip_prefix(r"\\?\").unwrap_or(&raw);
    let normalized = stripped.replace('\\', "/");
    let trimmed = normalized.trim_end_matches('/');
    #[cfg(windows)]
    {
        trimmed.to_ascii_lowercase()
    }
    #[cfg(not(windows))]
    {
        trimmed.to_owned()
    }
}

fn is_path_inside_root(path: &Path, root_key: &str) -> bool {
    let key = normalize_path_key(path);
    if key == root_key {
        return true;
    }
    key.strip_prefix(root_key)
        .is_some_and(|rest| rest.starts_with('/'))
}

fn format_iso_ms(ms: i64) -> String {
    format!("{}Z", format_utc(ms).replacen(' ', "T", 1))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_permission_outcome_maps_allow_and_deny() {
        assert_eq!(
            parse_permission_outcome(
                &json!({ "outcome": { "outcome": "selected", "optionId": "allow_once" } })
            ),
            ApprovalDecision::once()
        );
        assert_eq!(
            parse_permission_outcome(
                &json!({ "outcome": { "outcome": "selected", "optionId": "allow_always" } })
            ),
            ApprovalDecision::tool_session()
        );
        assert_eq!(
            parse_permission_outcome(
                &json!({ "outcome": { "outcome": "selected", "optionId": "reject_once" } })
            ),
            ApprovalDecision::Deny
        );
        assert_eq!(
            parse_permission_outcome(&json!({ "outcome": { "outcome": "cancelled" } })),
            ApprovalDecision::Deny
        );
    }

    #[test]
    fn path_inside_root_checks_directory_boundary() {
        let root = normalize_path_key(Path::new("C:/work/repo"));
        assert!(is_path_inside_root(
            Path::new("C:/work/repo/src/lib.rs"),
            &root
        ));
        assert!(!is_path_inside_root(
            Path::new("C:/work/repo2/src/lib.rs"),
            &root
        ));
        assert!(!is_path_inside_root(
            Path::new("C:/Windows/temp.txt"),
            &root
        ));
    }

    #[test]
    fn write_interceptor_bridges_utf8_workspace_files_to_fs_write_text_file() {
        let (out_tx, mut out_rx) = mpsc::unbounded_channel::<RpcMessage>();
        let rpc = ClientRpcBridge::new(out_tx);
        let root = std::env::temp_dir().join("hrn-acp-write-int-test");
        let interceptor = build_zed_write_interceptor(rpc.clone(), "sess_1".to_owned(), &root);

        // Spawn a responder simulating Zed receiving `fs/write_text_file` and returning `{}`.
        let responder_rpc = rpc;
        let seen = Arc::new(Mutex::new(None::<(String, String)>));
        let seen_clone = Arc::clone(&seen);
        let responder = std::thread::spawn(move || {
            if let Some(RpcMessage::Request { id, method, params }) = out_rx.blocking_recv() {
                assert_eq!(method, "fs/write_text_file");
                let p = params.expect("params");
                let path = p["path"].as_str().expect("path").to_owned();
                let content = p["content"].as_str().expect("content").to_owned();
                *lock_unpoisoned(&seen_clone) = Some((path, content));
                responder_rpc.resolve_response(&id, Some(json!({})), None);
            }
        });

        let target = root.join("hello.rs");
        let res = interceptor(&target, b"fn main() {}\n");
        assert!(res.expect("intercepted").is_ok());
        responder.join().expect("join responder");

        let captured = lock_unpoisoned(&seen).clone().expect("captured");
        assert!(captured.0.ends_with("hello.rs"));
        assert_eq!(captured.1, "fn main() {}\n");

        // Outside-workspace paths and BOM files return `None` (normal disk write fallback).
        let outside = std::env::temp_dir().join("other-dir/out.txt");
        assert!(interceptor(&outside, b"hi").is_none());
        assert!(interceptor(&target, b"\xEF\xBB\xBFbom").is_none());
    }

    #[test]
    fn post_write_overrides_are_tied_strictly_to_write_text_file_capability() {
        let seed = "\
[[providers]]
name = \"gateway\"
kind = \"openai_chat\"
base_url = \"http://127.0.0.1:1/v1\"
api_key_env = \"OPENAI_API_KEY\"

[models.test]
provider = \"gateway\"
id = \"test-model\"
context_window = 128000

[roles]
default = \"test\"
";
        let mut zed_cfg = Config::parse(seed).expect("parse seed");
        apply_acp_safe_module_overrides(&mut zed_cfg, true, Some("extra"));
        assert_eq!(
            zed_cfg.module_overrides["lsp"]["format_on_write"],
            json!(false)
        );
        assert_eq!(
            zed_cfg.module_overrides["edit"]["auto_repair"],
            json!(false)
        );
        assert_eq!(zed_cfg.append_system_override.as_deref(), Some("extra"));

        let mut mux_cfg = Config::parse(seed).expect("parse seed");
        apply_acp_safe_module_overrides(&mut mux_cfg, false, Some("extra"));
        assert!(!mux_cfg.module_overrides.contains_key("lsp"));
        assert!(!mux_cfg.module_overrides.contains_key("edit"));
        assert_eq!(mux_cfg.append_system_override.as_deref(), Some("extra"));
    }
}
