//! Daemon-managed `hrn acp-worker --mcp=daemon` structured session backend (`HrnAcp`).

use crate::acp_client::{
    AcpCapabilities, AcpClientEvent, AcpSessionClient, AcpSpawnSpec,
    extract_model_from_session_result,
};
use crate::rpc::RPC_METHOD_NOT_FOUND;
use crate::session::{
    AgentSession, AgentSessionUpdate, PendingPermission, acp_image_block, acp_permission_response,
    image_prompt_blocks, map_acp_session_update, parse_acp_permission_options,
    parse_acp_permission_request,
};
use crate::supervise::StderrRing;
use hrn_edge_ipc::{
    BackendCaps, DiagnosticSeverity, PromptImage, StructuredProtocol, TabEvent,
    TabSessionActionKind, TabSessionActionRequest, TabStatus, model_context_window,
};
use hrn_edge_proc::ProcessJob;
use hrn_edge_rt::lock_unpoisoned;
use hrn_kernel::{ApprovalDecision, AskRequest, BoxFuture, HrnError, Result, turn_error_code};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;

const MAX_INLINE_IMAGE_BYTES: u64 = 8 * 1024 * 1024;
const INIT_TIMEOUT: Duration = Duration::from_secs(20);
const SESSION_OPEN_TIMEOUT: Duration = Duration::from_secs(30);
const ACTION_TIMEOUT: Duration = Duration::from_secs(30);

/// Launch configuration for spawning an isolated `hrn acp-worker --mcp=daemon` tab session.
#[derive(Clone, Debug)]
pub struct HrnAcpLaunchConfig {
    /// Path to the `hrn` executable (`MuxHost::resolve_self_exe`).
    pub hrn_exe: PathBuf,
    /// Working directory for the tab.
    pub cwd: PathBuf,
    /// Optional active `hrn` profile (`--profile`).
    pub profile: Option<String>,
    /// Optional model alias override (`--model`).
    pub model: Option<String>,
    /// Optional system prompt appendix (`--append-system-prompt`).
    pub append_system_prompt: Option<String>,
    /// Optional saved native `hrn` session ID to reload via `session/load`.
    pub resume_session_id: Option<String>,
    /// Explicit per-tab environment variables (`HRN_TAB_ID`, `HRN_TAB_TOKEN`, `HRN_TOOL_SOCK`, ...).
    pub extra_env: Vec<(String, String)>,
}

struct HrnAcpInner {
    client: Arc<AcpSessionClient>,
    session_id: Mutex<String>,
    model: Mutex<Option<String>>,
    context_window: Mutex<Option<u64>>,
    context_used: Mutex<Option<u64>>,
    caps: Mutex<BackendCaps>,
    active_turn_id: Mutex<Option<String>>,
    replaying: AtomicBool,
    turn_seq: AtomicU64,
    pending_permissions: Mutex<HashMap<String, PendingPermission>>,
    pending_asks: Mutex<HashMap<String, Value>>,
    updates_tx: mpsc::UnboundedSender<AgentSessionUpdate>,
}

/// Structured [`AgentSession`] backed by `hrn acp-worker --mcp=daemon` over [`AcpSessionClient`].
pub struct HrnAcpSession {
    inner: Arc<HrnAcpInner>,
}

impl HrnAcpSession {
    /// Spawn `hrn acp-worker --mcp=daemon` inside `job`, negotiate ACP + `_hrn/*` capabilities,
    /// open or load the session, and return the live session handle plus update stream.
    pub async fn spawn(
        worker_id: u64,
        cfg: HrnAcpLaunchConfig,
        job: &ProcessJob,
    ) -> Result<(Arc<Self>, mpsc::UnboundedReceiver<AgentSessionUpdate>)> {
        let args = build_hrn_worker_args(&cfg);
        let spec = AcpSpawnSpec {
            program: cfg.hrn_exe,
            args,
            cwd: cfg.cwd.clone(),
            extra_env: cfg.extra_env,
            log_stderr_prefix: None,
        };
        let (client, raw_ev_rx) = AcpSessionClient::spawn(worker_id, &spec, job)?;
        let client = Arc::new(client);

        // Advertise `fs.writeTextFile: false` so `hrn acp-worker` preserves LSP `format_on_write`
        // and `edit.auto_repair`, and enable `_hrn/*` extensions (`fork`, `rewind`, `compact`, `ask`).
        let (_, acp_caps) = client
            .initialize(
                json!({
                    "fs": { "writeTextFile": false },
                    "_meta": { "hrnExtensions": true }
                }),
                INIT_TIMEOUT,
            )
            .await?;

        let (updates_tx, updates_rx) = mpsc::unbounded_channel::<AgentSessionUpdate>();
        let backend_caps = caps_from_acp(&acp_caps);
        let inner = Arc::new(HrnAcpInner {
            client: Arc::clone(&client),
            session_id: Mutex::new(String::new()),
            model: Mutex::new(cfg.model.clone()),
            context_window: Mutex::new(None),
            context_used: Mutex::new(None),
            caps: Mutex::new(backend_caps.clone()),
            active_turn_id: Mutex::new(None),
            replaying: AtomicBool::new(false),
            turn_seq: AtomicU64::new(1),
            pending_permissions: Mutex::new(HashMap::new()),
            pending_asks: Mutex::new(HashMap::new()),
            updates_tx,
        });

        let pump_inner = Arc::clone(&inner);
        tokio::spawn(run_hrn_event_pump(pump_inner, raw_ev_rx));

        let cwd_str = cfg.cwd.to_string_lossy().into_owned();
        let (session_id, open_res) = open_or_load_session(
            &inner,
            &cwd_str,
            cfg.resume_session_id.as_deref(),
            acp_caps.load_session,
        )
        .await?;

        lock_unpoisoned(&inner.session_id).clone_from(&session_id);
        let discovered_model = extract_model_from_session_result(&open_res).or(cfg.model);
        if let Some(ref m) = discovered_model {
            *lock_unpoisoned(&inner.model) = Some(m.clone());
        }
        let _ = inner.updates_tx.send(AgentSessionUpdate::Metadata {
            title: None,
            model: discovered_model,
            cli_session_id: Some(session_id),
            capabilities: Some(backend_caps),
        });
        let _ = inner
            .updates_tx
            .send(AgentSessionUpdate::Status(TabStatus::Idle));

        Ok((Arc::new(Self { inner }), updates_rx))
    }
}

fn build_hrn_worker_args(cfg: &HrnAcpLaunchConfig) -> Vec<String> {
    let mut args = Vec::new();
    if let Some(p) = cfg
        .profile
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        args.push("--profile".to_owned());
        args.push(p.to_owned());
    }
    args.push("acp-worker".to_owned());
    args.push("--mcp".to_owned());
    args.push("daemon".to_owned());
    if let Some(m) = cfg
        .model
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        args.push("--model".to_owned());
        args.push(m.to_owned());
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

const fn caps_from_acp(caps: &AcpCapabilities) -> BackendCaps {
    BackendCaps {
        structured: true,
        streaming_thinking: true,
        tool_approvals: true,
        fork: caps.fork_session || caps.hrn_extensions,
        rewind: caps.hrn_extensions,
        compact: caps.hrn_extensions,
        ask_form: caps.hrn_extensions,
        images: caps.supports_images,
        switch_to_pty: true,
    }
}

async fn open_or_load_session(
    inner: &HrnAcpInner,
    cwd: &str,
    resume_id: Option<&str>,
    can_load: bool,
) -> Result<(String, Value)> {
    if let Some(sid) = resume_id.map(str::trim).filter(|s| !s.is_empty())
        && can_load
    {
        inner.replaying.store(true, Ordering::Release);
        let load_res = inner
            .client
            .call(
                "session/load",
                json!({ "sessionId": sid, "cwd": cwd, "mcpServers": [] }),
                SESSION_OPEN_TIMEOUT,
            )
            .await;
        inner.replaying.store(false, Ordering::Release);
        if let Ok(val) = load_res {
            let actual = val
                .get("sessionId")
                .and_then(Value::as_str)
                .map_or_else(|| sid.to_owned(), str::to_owned);
            return Ok((actual, val));
        }
    }
    let val = inner
        .client
        .call(
            "session/new",
            json!({ "cwd": cwd, "mcpServers": [] }),
            SESSION_OPEN_TIMEOUT,
        )
        .await?;
    let sid = val
        .get("sessionId")
        .and_then(Value::as_str)
        .ok_or_else(|| HrnError::Io("`session/new` response missing `sessionId`".to_owned()))?
        .to_owned();
    Ok((sid, val))
}

async fn run_hrn_event_pump(
    inner: Arc<HrnAcpInner>,
    mut rx: mpsc::UnboundedReceiver<AcpClientEvent>,
) {
    let mut stderr_ring = StderrRing::new(40, 240);
    let mut prompt_seq: u64 = 1;
    while let Some(ev) = rx.recv().await {
        match ev {
            AcpClientEvent::Notification { method, params } => {
                if method == "session/update"
                    && let Some(p) = params.as_ref()
                {
                    let mapped = map_acp_session_update(p);
                    let replaying = inner.replaying.load(Ordering::Acquire);
                    let turn_id = lock_unpoisoned(&inner.active_turn_id).clone();
                    for event in mapped.events {
                        if let TabEvent::LlmCall {
                            context_window,
                            context_used,
                            ..
                        } = &event
                        {
                            if context_window.is_some() {
                                *lock_unpoisoned(&inner.context_window) = *context_window;
                            }
                            if context_used.is_some() {
                                *lock_unpoisoned(&inner.context_used) = *context_used;
                            }
                        }
                        let _ = inner.updates_tx.send(AgentSessionUpdate::Event {
                            turn_id: turn_id.clone(),
                            step_id: None,
                            sub_id: None,
                            event,
                            replaying,
                        });
                    }
                    if mapped.title.is_some() || mapped.model.is_some() {
                        if let Some(ref m) = mapped.model {
                            *lock_unpoisoned(&inner.model) = Some(m.clone());
                        }
                        let _ = inner.updates_tx.send(AgentSessionUpdate::Metadata {
                            title: mapped.title,
                            model: mapped.model,
                            cli_session_id: None,
                            capabilities: None,
                        });
                    }
                }
            }
            AcpClientEvent::ReverseRequest { id, method, params } => {
                handle_hrn_reverse_request(&inner, id, &method, params.as_ref(), &mut prompt_seq);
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
                            message: format!("hrn acp-worker stderr:\n{batch}"),
                            artifact: None,
                        },
                        replaying: false,
                    });
                }
                lock_unpoisoned(&inner.pending_permissions).clear();
                lock_unpoisoned(&inner.pending_asks).clear();
                let _ = inner.updates_tx.send(AgentSessionUpdate::Exited { code });
                break;
            }
        }
    }
}

fn handle_hrn_reverse_request(
    inner: &HrnAcpInner,
    rpc_id: Value,
    method: &str,
    params: Option<&Value>,
    prompt_seq: &mut u64,
) {
    let session_id = lock_unpoisoned(&inner.session_id).clone();
    let turn_id = lock_unpoisoned(&inner.active_turn_id).clone();
    match method {
        "session/request_permission" => {
            let prompt_id = format!("apr_{}", *prompt_seq);
            *prompt_seq = prompt_seq.saturating_add(1);
            let request = parse_acp_permission_request(&session_id, prompt_id.clone(), params);
            let options = parse_acp_permission_options(params);
            lock_unpoisoned(&inner.pending_permissions)
                .insert(prompt_id, PendingPermission { rpc_id, options });
            let _ = inner
                .updates_tx
                .send(AgentSessionUpdate::Status(TabStatus::WaitingInput));
            let _ = inner.updates_tx.send(AgentSessionUpdate::Event {
                turn_id,
                step_id: None,
                sub_id: None,
                event: TabEvent::ApprovalRequested { request },
                replaying: false,
            });
        }
        "_hrn/ask" => {
            let parsed_req = params
                .and_then(|p| p.get("request"))
                .and_then(|r| serde_json::from_value::<AskRequest>(r.clone()).ok());
            if let Some(request) = parsed_req {
                lock_unpoisoned(&inner.pending_asks).insert(request.id.clone(), rpc_id);
                let _ = inner
                    .updates_tx
                    .send(AgentSessionUpdate::Status(TabStatus::WaitingInput));
                let _ = inner.updates_tx.send(AgentSessionUpdate::Event {
                    turn_id,
                    step_id: None,
                    sub_id: None,
                    event: TabEvent::AskRequested { request },
                    replaying: false,
                });
            } else {
                let _ = inner
                    .client
                    .respond_ok(rpc_id, json!({ "cancelled": true }));
            }
        }
        other => {
            let _ = inner.client.respond_err(
                rpc_id,
                RPC_METHOD_NOT_FOUND,
                format!("unsupported reverse ACP method `{other}`"),
            );
        }
    }
}

impl HrnAcpSession {
    fn start_turn(
        &self,
        prompt: String,
        blocks: Vec<Value>,
        client_msg_id: Option<String>,
    ) -> BoxFuture<Result<()>> {
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            let session_id = lock_unpoisoned(&inner.session_id).clone();
            if session_id.is_empty() {
                return Err(HrnError::Internal(
                    "hrn acp session has not finished initializing".to_owned(),
                ));
            }
            let turn_num = inner.turn_seq.fetch_add(1, Ordering::Relaxed);
            let turn_id = format!("turn_{turn_num}");
            *lock_unpoisoned(&inner.active_turn_id) = Some(turn_id.clone());

            let (_, resp_rx) = inner.client.start_request(
                "session/prompt",
                json!({
                    "sessionId": session_id,
                    "prompt": blocks,
                }),
            )?;

            let _ = inner
                .updates_tx
                .send(AgentSessionUpdate::Status(TabStatus::Working));
            let _ = inner.updates_tx.send(AgentSessionUpdate::Event {
                turn_id: Some(turn_id.clone()),
                step_id: None,
                sub_id: None,
                event: TabEvent::TurnStart {
                    turn_id: turn_id.clone(),
                    user_text: prompt,
                    client_msg_id,
                },
                replaying: false,
            });

            let done_inner = Arc::clone(&inner);
            tokio::spawn(async move {
                let outcome = resp_rx.await;
                *lock_unpoisoned(&done_inner.active_turn_id) = None;
                let model = lock_unpoisoned(&done_inner.model).clone();
                match outcome {
                    Ok(Ok(_)) => {
                        let _ = done_inner.updates_tx.send(AgentSessionUpdate::Event {
                            turn_id: Some(turn_id.clone()),
                            step_id: None,
                            sub_id: None,
                            event: TabEvent::TurnDone {
                                turn_id,
                                context_window: lock_unpoisoned(&done_inner.context_window)
                                    .or_else(|| model.as_deref().and_then(model_context_window)),
                                model,
                                text: String::new(),
                                usage: None,
                                context_used: *lock_unpoisoned(&done_inner.context_used),
                            },
                            replaying: false,
                        });
                        let _ = done_inner
                            .updates_tx
                            .send(AgentSessionUpdate::Status(TabStatus::Idle));
                    }
                    Ok(Err(err)) => {
                        let code = if matches!(err, HrnError::Cancelled) {
                            turn_error_code::CANCELLED
                        } else {
                            turn_error_code::BACKEND
                        };
                        let _ = done_inner.updates_tx.send(AgentSessionUpdate::Event {
                            turn_id: Some(turn_id.clone()),
                            step_id: None,
                            sub_id: None,
                            event: TabEvent::TurnError {
                                turn_id,
                                code: code.to_owned(),
                                message: err.to_string(),
                            },
                            replaying: false,
                        });
                        let _ = done_inner
                            .updates_tx
                            .send(AgentSessionUpdate::Status(TabStatus::Idle));
                    }
                    Err(_) => {
                        let _ = done_inner.updates_tx.send(AgentSessionUpdate::Event {
                            turn_id: Some(turn_id.clone()),
                            step_id: None,
                            sub_id: None,
                            event: TabEvent::TurnError {
                                turn_id,
                                code: turn_error_code::TRANSPORT_EXIT.to_owned(),
                                message: "hrn acp-worker closed during active turn".to_owned(),
                            },
                            replaying: false,
                        });
                    }
                }
            });
            Ok(())
        })
    }
}

impl AgentSession for HrnAcpSession {
    fn protocol(&self) -> StructuredProtocol {
        StructuredProtocol::HrnAcp
    }

    fn capabilities(&self) -> BackendCaps {
        lock_unpoisoned(&self.inner.caps).clone()
    }

    fn cli_session_id(&self) -> Option<String> {
        let sid = lock_unpoisoned(&self.inner.session_id).clone();
        (!sid.is_empty()).then_some(sid)
    }

    fn model(&self) -> Option<String> {
        lock_unpoisoned(&self.inner.model).clone()
    }

    fn send_prompt(&self, prompt: String, client_msg_id: Option<String>) -> BoxFuture<Result<()>> {
        let blocks = vec![json!({ "type": "text", "text": prompt })];
        self.start_turn(prompt, blocks, client_msg_id)
    }

    fn send_prompt_with_images(
        &self,
        prompt: String,
        client_msg_id: Option<String>,
        images: Vec<PromptImage>,
    ) -> BoxFuture<Result<()>> {
        let inline = self.capabilities().images;
        let (user_text, blocks) = image_prompt_blocks(&prompt, &images, |img| {
            inline
                .then(|| acp_image_block(img, MAX_INLINE_IMAGE_BYTES))
                .flatten()
        });
        self.start_turn(user_text, blocks, client_msg_id)
    }

    fn cancel(&self) -> BoxFuture<Result<()>> {
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            let session_id = lock_unpoisoned(&inner.session_id).clone();
            // Reject any open permission/ask prompts first so the turn cannot deadlock waiting.
            let pending_aprs: Vec<(String, PendingPermission)> =
                lock_unpoisoned(&inner.pending_permissions)
                    .drain()
                    .collect();
            for (apr_id, p) in pending_aprs {
                let _ = inner.client.respond_ok(
                    p.rpc_id,
                    acp_permission_response(&ApprovalDecision::Deny, &p.options),
                );
                let _ = inner.updates_tx.send(AgentSessionUpdate::Event {
                    turn_id: lock_unpoisoned(&inner.active_turn_id).clone(),
                    step_id: None,
                    sub_id: None,
                    event: TabEvent::ApprovalResolved {
                        id: apr_id,
                        decision: ApprovalDecision::Deny,
                        resolved_by: Some("cancel".to_owned()),
                    },
                    replaying: false,
                });
            }
            let pending_asks: Vec<(String, Value)> =
                lock_unpoisoned(&inner.pending_asks).drain().collect();
            for (ask_id, rpc_id) in pending_asks {
                let _ = inner
                    .client
                    .respond_ok(rpc_id, json!({ "cancelled": true }));
                let _ = inner.updates_tx.send(AgentSessionUpdate::Event {
                    turn_id: lock_unpoisoned(&inner.active_turn_id).clone(),
                    step_id: None,
                    sub_id: None,
                    event: TabEvent::AskResolved {
                        id: ask_id,
                        answered: false,
                        resolved_by: Some("cancel".to_owned()),
                    },
                    replaying: false,
                });
            }
            if !session_id.is_empty() {
                inner
                    .client
                    .notify("session/cancel", json!({ "sessionId": session_id }))?;
            }
            Ok(())
        })
    }

    fn resolve_approval(&self, id: String, decision: ApprovalDecision) -> BoxFuture<Result<()>> {
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            let pending = lock_unpoisoned(&inner.pending_permissions)
                .remove(&id)
                .ok_or_else(|| HrnError::NotFound(format!("no pending approval `{id}`")))?;
            inner.client.respond_ok(
                pending.rpc_id,
                acp_permission_response(&decision, &pending.options),
            )?;
            let _ = inner.updates_tx.send(AgentSessionUpdate::Event {
                turn_id: lock_unpoisoned(&inner.active_turn_id).clone(),
                step_id: None,
                sub_id: None,
                event: TabEvent::ApprovalResolved {
                    id,
                    decision,
                    resolved_by: Some("user".to_owned()),
                },
                replaying: false,
            });
            let _ = inner
                .updates_tx
                .send(AgentSessionUpdate::Status(TabStatus::Working));
            Ok(())
        })
    }

    fn resolve_ask(&self, id: String, answers: Option<Value>) -> BoxFuture<Result<()>> {
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            let rpc_id = lock_unpoisoned(&inner.pending_asks)
                .remove(&id)
                .ok_or_else(|| HrnError::NotFound(format!("no pending ask `{id}`")))?;
            let answered = answers.is_some();
            let payload = match answers {
                Some(sub) => json!({ "submission": sub }),
                None => json!({ "cancelled": true }),
            };
            inner.client.respond_ok(rpc_id, payload)?;
            let _ = inner.updates_tx.send(AgentSessionUpdate::Event {
                turn_id: lock_unpoisoned(&inner.active_turn_id).clone(),
                step_id: None,
                sub_id: None,
                event: TabEvent::AskResolved {
                    id,
                    answered,
                    resolved_by: Some("user".to_owned()),
                },
                replaying: false,
            });
            let _ = inner
                .updates_tx
                .send(AgentSessionUpdate::Status(TabStatus::Working));
            Ok(())
        })
    }

    fn session_action(&self, req: TabSessionActionRequest) -> BoxFuture<Result<Value>> {
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            let session_id = lock_unpoisoned(&inner.session_id).clone();
            match req.kind {
                TabSessionActionKind::Fork { from_id, label } => {
                    inner
                        .client
                        .call(
                            "_hrn/fork",
                            json!({
                                "sessionId": session_id,
                                "fromNodeId": from_id,
                                "label": label,
                            }),
                            ACTION_TIMEOUT,
                        )
                        .await
                }
                TabSessionActionKind::Rewind { target_id, turns } => {
                    inner
                        .client
                        .call(
                            "_hrn/rewind",
                            json!({
                                "sessionId": session_id,
                                "targetNodeId": target_id,
                                "turns": turns,
                            }),
                            ACTION_TIMEOUT,
                        )
                        .await
                }
                TabSessionActionKind::Compact => {
                    inner
                        .client
                        .call(
                            "_hrn/compact",
                            json!({ "sessionId": session_id }),
                            ACTION_TIMEOUT,
                        )
                        .await
                }
                TabSessionActionKind::SetModel { model } => {
                    let res = inner
                        .client
                        .call(
                            "session/set_model",
                            json!({ "sessionId": session_id, "modelId": model }),
                            ACTION_TIMEOUT,
                        )
                        .await?;
                    *lock_unpoisoned(&inner.model) = Some(model.clone());
                    let _ = inner.updates_tx.send(AgentSessionUpdate::Metadata {
                        title: None,
                        model: Some(model),
                        cli_session_id: None,
                        capabilities: None,
                    });
                    Ok(res)
                }
                TabSessionActionKind::SetMode { mode } => {
                    inner
                        .client
                        .call(
                            "session/set_mode",
                            json!({ "sessionId": session_id, "modeId": mode }),
                            ACTION_TIMEOUT,
                        )
                        .await
                }
            }
        })
    }

    fn rss_bytes(&self) -> Option<u64> {
        self.inner.client.rss_bytes()
    }

    fn shutdown(&self) -> BoxFuture<Result<()>> {
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            let _ = inner
                .client
                .call("session/close", json!({}), Duration::from_secs(2))
                .await;
            inner.client.kill();
            Ok(())
        })
    }
}
