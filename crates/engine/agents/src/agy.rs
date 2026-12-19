//! Daemon-managed `agy acp --stdio` structured session backend (`AgyAcp`) built on the shared
//! [`AcpSessionClient`] with `#2390` stream idle watchdog and `#2443` `ProcessJob` RSS watchdog.
//!
//! Safety invariants enforced by construction (Spec Section 5.2 #4):
//! - Launches strictly `agy acp --stdio` (never `--process-per-session`, never
//!   `--dangerously-skip-permissions`, and never `AcpCredProxy`).
//! - Passes `"mcpServers": []` on `session/new` and `session/load` so heavy stdio MCP servers
//!   cannot trigger upstream `#1746` (10s preload timeout) or `#2284` (10 KB MCP output cutoff);
//!   workspace tools flow over `HRN_TOOL_SOCK` (`hrn tool`).
//! - Dynamic capabilities (`fork`, `images`) are parsed strictly from `initialize`;
//!   `switch_to_pty` is pinned `false` until live `--resume` across ACP/PTY is verified.
//! - Runs `IdleWatchdog` (90s `#2390`) and `RssWatchdog` (4 GiB `#2443`), surfacing
//!   `TabEvent::Diagnostic` warnings without silently hanging.

use crate::acp_client::{
    AcpCapabilities, AcpClientEvent, AcpSessionClient, AcpSpawnSpec,
    extract_model_from_session_result, inject_agy_system_prompt,
};
use crate::rpc::RPC_METHOD_NOT_FOUND;
use crate::session::{
    AgentSession, AgentSessionUpdate, PendingPermission, acp_image_block, acp_permission_response,
    image_prompt_blocks, map_acp_session_update, parse_acp_permission_options,
    parse_acp_permission_request,
};
use crate::supervise::{
    DEFAULT_AGY_IDLE_WATCHDOG, DEFAULT_AGY_RSS_LIMIT_BYTES, IdleWatchdog, RssWatchdog, StderrRing,
};
use hrn_edge_ipc::{
    BackendCaps, DiagnosticSeverity, PromptImage, StructuredProtocol, TabEvent,
    TabSessionActionKind, TabSessionActionRequest, TabStatus, model_context_window,
};
use hrn_edge_proc::ProcessJob;
use hrn_edge_rt::lock_unpoisoned;
use hrn_kernel::{ApprovalDecision, BoxFuture, CancelFlag, HrnError, Result, turn_error_code};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

const MAX_INLINE_IMAGE_BYTES: u64 = 8 * 1024 * 1024;
const INIT_TIMEOUT: Duration = Duration::from_secs(20);
const SESSION_OPEN_TIMEOUT: Duration = Duration::from_secs(30);
const ACTION_TIMEOUT: Duration = Duration::from_secs(30);
const WATCHDOG_POLL_INTERVAL: Duration = Duration::from_secs(5);
const RSS_ALERT_COOLDOWN: Duration = Duration::from_mins(5);
const STDERR_RING_LINES: usize = 48;
const STDERR_LINE_CHARS: usize = 512;

/// Launch configuration for spawning an opt-in `agy acp --stdio` structured tab session.
#[derive(Clone, Debug)]
pub struct AgyAcpLaunchConfig {
    /// Executable path (`agy.exe` or direct `.cmd` shim path; Rust `std` escapes shim args).
    pub agy_exe: PathBuf,
    /// Optional leading arguments before `["acp", "--stdio"]`.
    pub leading_args: Vec<String>,
    /// Working directory for the tab.
    pub cwd: PathBuf,
    /// Optional role system prompt injected on the first turn via [`inject_agy_system_prompt`].
    pub system_prompt: Option<String>,
    /// Optional saved AGY session ID to reload via `session/load`.
    pub resume_session_id: Option<String>,
    /// Explicit per-tab environment variables (`HRN_TAB_ID`, `HRN_TAB_TOKEN`, `HRN_TOOL_SOCK`, ...).
    pub extra_env: Vec<(String, String)>,
}

/// Build the strictly compliant argument list for daemon-managed `agy acp --stdio`.
#[must_use]
pub fn build_agy_acp_args(leading_args: &[String]) -> Vec<String> {
    let mut args = leading_args.to_vec();
    args.push("acp".to_owned());
    args.push("--stdio".to_owned());
    args
}

/// Map negotiated ACP `initialize` capabilities into [`BackendCaps`] for `AgyAcp`.
#[must_use]
pub fn agy_caps_from_initialize(acp: &AcpCapabilities) -> BackendCaps {
    BackendCaps {
        structured: true,
        streaming_thinking: true,
        tool_approvals: true,
        fork: acp.fork_session,
        images: acp.supports_images,
        // Strictly false per Spec Section 5.2 #4 until AGY PTY --resume of ACP sessions is verified.
        switch_to_pty: false,
        ..BackendCaps::default()
    }
}

/// Build `session/new` params with `"mcpServers": []` (zero heavy stdio MCPs; bypasses `#1746`/`#2284`).
#[must_use]
pub fn build_agy_session_new_params(cwd: &str) -> Value {
    json!({
        "cwd": cwd,
        "mcpServers": [],
    })
}

struct AgyInner {
    client: Arc<AcpSessionClient>,
    session_id: Mutex<String>,
    model: Mutex<Option<String>>,
    caps: Mutex<BackendCaps>,
    system_prompt: Mutex<Option<String>>,
    active_turn_id: Mutex<Option<String>>,
    replaying: AtomicBool,
    turn_seq: AtomicU64,
    pending_permissions: Mutex<HashMap<String, PendingPermission>>,
    idle_watchdog: Mutex<IdleWatchdog>,
    rss_watchdog: Mutex<RssWatchdog>,
    watchdog_cancel: CancelFlag,
    updates_tx: mpsc::UnboundedSender<AgentSessionUpdate>,
}

/// Structured [`AgentSession`] backed by `agy acp --stdio` over [`AcpSessionClient`].
pub struct AgyAcpSession {
    inner: Arc<AgyInner>,
}

impl Drop for AgyAcpSession {
    fn drop(&mut self) {
        self.inner.watchdog_cancel.cancel();
    }
}

impl AgyAcpSession {
    /// Spawn `agy acp --stdio` inside `job`, negotiate dynamic capabilities, open or load the
    /// session with `"mcpServers": []`, start idle/RSS watchdogs, and return the live session.
    pub async fn spawn(
        worker_id: u64,
        cfg: AgyAcpLaunchConfig,
        job: &ProcessJob,
    ) -> Result<(Arc<Self>, mpsc::UnboundedReceiver<AgentSessionUpdate>)> {
        let args = build_agy_acp_args(&cfg.leading_args);
        let spec = AcpSpawnSpec {
            program: cfg.agy_exe,
            args,
            cwd: cfg.cwd.clone(),
            extra_env: cfg.extra_env,
            log_stderr_prefix: None,
        };
        let (client, raw_ev_rx) = AcpSessionClient::spawn(worker_id, &spec, job)?;
        let client = Arc::new(client);

        let (_, acp_caps) = client
            .initialize(json!({ "fs": { "writeTextFile": false } }), INIT_TIMEOUT)
            .await?;
        let backend_caps = agy_caps_from_initialize(&acp_caps);

        let (updates_tx, updates_rx) = mpsc::unbounded_channel::<AgentSessionUpdate>();
        let inner = Arc::new(AgyInner {
            client: Arc::clone(&client),
            session_id: Mutex::new(String::new()),
            model: Mutex::new(None),
            caps: Mutex::new(backend_caps.clone()),
            system_prompt: Mutex::new(cfg.system_prompt.filter(|s| !s.trim().is_empty())),
            active_turn_id: Mutex::new(None),
            replaying: AtomicBool::new(false),
            turn_seq: AtomicU64::new(1),
            pending_permissions: Mutex::new(HashMap::new()),
            idle_watchdog: Mutex::new(IdleWatchdog::new(DEFAULT_AGY_IDLE_WATCHDOG)),
            rss_watchdog: Mutex::new(RssWatchdog::new(
                DEFAULT_AGY_RSS_LIMIT_BYTES,
                RSS_ALERT_COOLDOWN,
            )),
            watchdog_cancel: CancelFlag::new(),
            updates_tx,
        });

        let pump_inner = Arc::clone(&inner);
        tokio::spawn(run_agy_event_pump(pump_inner, raw_ev_rx));

        let cwd_str = cfg.cwd.to_string_lossy().into_owned();
        let (session_id, model) = open_or_load_agy_session(
            &inner,
            &cwd_str,
            cfg.resume_session_id.as_deref(),
            acp_caps.load_session,
        )
        .await?;
        lock_unpoisoned(&inner.session_id).clone_from(&session_id);
        if let Some(ref m) = model {
            *lock_unpoisoned(&inner.model) = Some(m.clone());
        }

        let wd_inner = Arc::clone(&inner);
        tokio::spawn(run_agy_watchdog_loop(wd_inner));

        let _ = inner.updates_tx.send(AgentSessionUpdate::Metadata {
            title: None,
            model,
            cli_session_id: Some(session_id),
            capabilities: Some(backend_caps),
        });
        let _ = inner
            .updates_tx
            .send(AgentSessionUpdate::Status(TabStatus::Idle));

        Ok((Arc::new(Self { inner }), updates_rx))
    }
}

async fn open_or_load_agy_session(
    inner: &AgyInner,
    cwd: &str,
    resume_session_id: Option<&str>,
    supports_load: bool,
) -> Result<(String, Option<String>)> {
    if supports_load && let Some(sid) = resume_session_id.map(str::trim).filter(|s| !s.is_empty()) {
        inner.replaying.store(true, Ordering::Release);
        let load_res = inner
            .client
            .call(
                "session/load",
                json!({
                    "sessionId": sid,
                    "cwd": cwd,
                    "mcpServers": [],
                }),
                SESSION_OPEN_TIMEOUT,
            )
            .await;
        inner.replaying.store(false, Ordering::Release);
        if let Ok(val) = load_res {
            let model = extract_model_from_session_result(&val);
            return Ok((sid.to_owned(), model));
        }
    }

    let val = inner
        .client
        .call(
            "session/new",
            build_agy_session_new_params(cwd),
            SESSION_OPEN_TIMEOUT,
        )
        .await?;
    let sid = val
        .get("sessionId")
        .and_then(Value::as_str)
        .ok_or_else(|| HrnError::Io("agy `session/new` response missing `sessionId`".to_owned()))?
        .to_owned();
    let model = extract_model_from_session_result(&val);
    Ok((sid, model))
}

async fn run_agy_watchdog_loop(inner: Arc<AgyInner>) {
    let mut ticker = tokio::time::interval(WATCHDOG_POLL_INTERVAL);
    ticker.tick().await;
    loop {
        ticker.tick().await;
        if inner.watchdog_cancel.is_cancelled() {
            return;
        }
        let now = Instant::now();
        let stalled = lock_unpoisoned(&inner.idle_watchdog).poll_stalled(now);
        if let Some(silent) = stalled {
            let turn_id = lock_unpoisoned(&inner.active_turn_id).clone();
            let _ = inner.updates_tx.send(AgentSessionUpdate::Event {
                turn_id,
                step_id: None,
                sub_id: None,
                event: TabEvent::Diagnostic {
                    severity: DiagnosticSeverity::Warning,
                    message: format!(
                        "AGY stream idle for {}s without progress (upstream #2390); \
                         cancel or retry the active turn",
                        silent.as_secs()
                    ),
                    artifact: None,
                },
                replaying: false,
            });
        }
        if let Some(rss) = inner.client.rss_bytes() {
            let exceeded = {
                let mut wd = lock_unpoisoned(&inner.rss_watchdog);
                wd.check(rss, now).map(|bytes| (bytes, wd.limit_bytes()))
            };
            if let Some((bytes, limit)) = exceeded {
                let mib = bytes / (1024 * 1024);
                let limit_mib = limit / (1024 * 1024);
                let _ = inner.updates_tx.send(AgentSessionUpdate::Event {
                    turn_id: None,
                    step_id: None,
                    sub_id: None,
                    event: TabEvent::Diagnostic {
                        severity: DiagnosticSeverity::Warning,
                        message: format!(
                            "AGY worker RSS reached {mib} MiB (limit {limit_mib} MiB, upstream #2443); \
                             consider soft restarting the tab with session/load"
                        ),
                        artifact: None,
                    },
                    replaying: false,
                });
            }
        }
    }
}

async fn run_agy_event_pump(
    inner: Arc<AgyInner>,
    mut raw_rx: mpsc::UnboundedReceiver<AcpClientEvent>,
) {
    let mut stderr_ring = StderrRing::new(STDERR_RING_LINES, STDERR_LINE_CHARS);
    while let Some(ev) = raw_rx.recv().await {
        match ev {
            AcpClientEvent::Notification { method, params } => {
                if method == "session/update"
                    && let Some(p) = params.as_ref()
                {
                    handle_agy_session_update(&inner, p);
                }
            }
            AcpClientEvent::ReverseRequest { id, method, params } => {
                handle_agy_reverse_request(&inner, id, &method, params.as_ref());
            }
            AcpClientEvent::StderrLine(line) => {
                stderr_ring.push(&line);
            }
            AcpClientEvent::Exited { code } => {
                inner.watchdog_cancel.cancel();
                lock_unpoisoned(&inner.idle_watchdog).on_turn_end();
                if code.unwrap_or(0) != 0
                    && let Some(summary) = stderr_ring.drain_joined()
                {
                    let _ = inner.updates_tx.send(AgentSessionUpdate::Event {
                        turn_id: None,
                        step_id: None,
                        sub_id: None,
                        event: TabEvent::Diagnostic {
                            severity: DiagnosticSeverity::Warning,
                            message: format!("agy acp stderr:\n{summary}"),
                            artifact: None,
                        },
                        replaying: false,
                    });
                }
                let _ = inner.updates_tx.send(AgentSessionUpdate::Exited { code });
                return;
            }
        }
    }
    inner.watchdog_cancel.cancel();
    let _ = inner
        .updates_tx
        .send(AgentSessionUpdate::Exited { code: None });
}

fn handle_agy_session_update(inner: &AgyInner, params: &Value) {
    let replaying = inner.replaying.load(Ordering::Acquire);
    if !replaying {
        lock_unpoisoned(&inner.idle_watchdog).on_activity(Instant::now());
    }
    let mapped = map_acp_session_update(params);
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
    let turn_id = lock_unpoisoned(&inner.active_turn_id).clone();
    for event in mapped.events {
        let _ = inner.updates_tx.send(AgentSessionUpdate::Event {
            turn_id: turn_id.clone(),
            step_id: None,
            sub_id: None,
            event,
            replaying,
        });
    }
}

fn handle_agy_reverse_request(inner: &AgyInner, id: Value, method: &str, params: Option<&Value>) {
    if method == "session/request_permission" {
        lock_unpoisoned(&inner.idle_watchdog).on_activity(Instant::now());
        let sid = lock_unpoisoned(&inner.session_id).clone();
        let prompt_id = format!("perm-{}", crate::rpc::rpc_id_key(&id));
        let request = parse_acp_permission_request(&sid, prompt_id.clone(), params);
        let options = parse_acp_permission_options(params);
        lock_unpoisoned(&inner.pending_permissions).insert(
            prompt_id,
            PendingPermission {
                rpc_id: id,
                options,
            },
        );
        let turn_id = lock_unpoisoned(&inner.active_turn_id).clone();
        let _ = inner.updates_tx.send(AgentSessionUpdate::Event {
            turn_id,
            step_id: None,
            sub_id: None,
            event: TabEvent::ApprovalRequested { request },
            replaying: false,
        });
        return;
    }
    let _ = inner.client.respond_err(
        id,
        RPC_METHOD_NOT_FOUND,
        format!("unsupported client method `{method}`"),
    );
}

impl AgyAcpSession {
    fn start_turn(
        &self,
        prompt: String,
        blocks: Vec<Value>,
        client_msg_id: Option<String>,
    ) -> BoxFuture<Result<()>> {
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            let sid = lock_unpoisoned(&inner.session_id).clone();
            if sid.is_empty() {
                return Err(HrnError::Internal(
                    "agy session has not finished initializing".to_owned(),
                ));
            }
            let seq = inner.turn_seq.fetch_add(1, Ordering::Relaxed);
            let turn_id = format!("turn-{seq}");
            *lock_unpoisoned(&inner.active_turn_id) = Some(turn_id.clone());
            lock_unpoisoned(&inner.idle_watchdog).on_turn_start(Instant::now());

            let _ = inner.updates_tx.send(AgentSessionUpdate::Event {
                turn_id: Some(turn_id.clone()),
                step_id: None,
                sub_id: None,
                event: TabEvent::TurnStart {
                    turn_id: turn_id.clone(),
                    user_text: prompt.clone(),
                    client_msg_id,
                },
                replaying: false,
            });

            let mut params = json!({
                "sessionId": sid,
                "prompt": blocks,
            });
            if let Some(sp) = lock_unpoisoned(&inner.system_prompt).take() {
                inject_agy_system_prompt(&mut params, &sp);
            }

            let prompt_inner = Arc::clone(&inner);
            tokio::spawn(async move {
                let res = prompt_inner
                    .client
                    .call("session/prompt", params, Duration::from_hours(1))
                    .await;
                lock_unpoisoned(&prompt_inner.idle_watchdog).on_turn_end();
                *lock_unpoisoned(&prompt_inner.active_turn_id) = None;
                match res {
                    Ok(val) => {
                        let stop = val
                            .get("stopReason")
                            .and_then(Value::as_str)
                            .unwrap_or("end_turn");
                        if stop == "cancelled" {
                            let _ = prompt_inner.updates_tx.send(AgentSessionUpdate::Event {
                                turn_id: Some(turn_id.clone()),
                                step_id: None,
                                sub_id: None,
                                event: TabEvent::TurnError {
                                    turn_id,
                                    code: turn_error_code::CANCELLED.to_owned(),
                                    message: "turn cancelled".to_owned(),
                                },
                                replaying: false,
                            });
                        } else {
                            let model = lock_unpoisoned(&prompt_inner.model).clone();
                            let _ = prompt_inner.updates_tx.send(AgentSessionUpdate::Event {
                                turn_id: Some(turn_id.clone()),
                                step_id: None,
                                sub_id: None,
                                event: TabEvent::TurnDone {
                                    turn_id,
                                    context_window: model.as_deref().and_then(model_context_window),
                                    model,
                                    text: String::new(),
                                    usage: None,
                                    context_used: None,
                                },
                                replaying: false,
                            });
                        }
                    }
                    Err(err) => {
                        let _ = prompt_inner.updates_tx.send(AgentSessionUpdate::Event {
                            turn_id: Some(turn_id.clone()),
                            step_id: None,
                            sub_id: None,
                            event: TabEvent::TurnError {
                                turn_id,
                                code: turn_error_code::BACKEND.to_owned(),
                                message: err.to_string(),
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

impl AgentSession for AgyAcpSession {
    fn protocol(&self) -> StructuredProtocol {
        StructuredProtocol::AgyAcp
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
            lock_unpoisoned(&inner.idle_watchdog).on_turn_end();
            let pending: Vec<(String, PendingPermission)> =
                lock_unpoisoned(&inner.pending_permissions)
                    .drain()
                    .collect();
            for (prompt_id, p) in pending {
                let _ = inner.client.respond_ok(
                    p.rpc_id,
                    acp_permission_response(&ApprovalDecision::Deny, &p.options),
                );
                let _ = inner.updates_tx.send(AgentSessionUpdate::Event {
                    turn_id: lock_unpoisoned(&inner.active_turn_id).clone(),
                    step_id: None,
                    sub_id: None,
                    event: TabEvent::ApprovalResolved {
                        id: prompt_id,
                        decision: ApprovalDecision::Deny,
                        resolved_by: Some("cancel".to_owned()),
                    },
                    replaying: false,
                });
            }
            let sid = lock_unpoisoned(&inner.session_id).clone();
            if !sid.is_empty() {
                let _ = inner
                    .client
                    .notify("session/cancel", json!({ "sessionId": sid }));
            }
            Ok(())
        })
    }

    fn resolve_approval(&self, id: String, decision: ApprovalDecision) -> BoxFuture<Result<()>> {
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            let pending = lock_unpoisoned(&inner.pending_permissions)
                .remove(&id)
                .ok_or_else(|| HrnError::NotFound(format!("unknown pending approval `{id}`")))?;
            lock_unpoisoned(&inner.idle_watchdog).on_activity(Instant::now());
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
            Ok(())
        })
    }

    fn resolve_ask(&self, _id: String, _answers: Option<Value>) -> BoxFuture<Result<()>> {
        Box::pin(async {
            Err(HrnError::Config(
                "agy acp backend does not support `_hrn/ask` forms".to_owned(),
            ))
        })
    }

    fn session_action(&self, req: TabSessionActionRequest) -> BoxFuture<Result<Value>> {
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            let caps = lock_unpoisoned(&inner.caps).clone();
            let sid = lock_unpoisoned(&inner.session_id).clone();
            match req.kind {
                TabSessionActionKind::Fork { .. } => {
                    if !caps.fork {
                        return Err(HrnError::Config(
                            "installed `agy` CLI did not advertise `session/fork` in initialize"
                                .to_owned(),
                        ));
                    }
                    inner
                        .client
                        .call("session/fork", json!({ "sessionId": sid }), ACTION_TIMEOUT)
                        .await
                }
                other => Err(HrnError::Config(format!(
                    "agy acp does not support session action `{other:?}`"
                ))),
            }
        })
    }

    fn rss_bytes(&self) -> Option<u64> {
        self.inner.client.rss_bytes()
    }

    fn shutdown(&self) -> BoxFuture<Result<()>> {
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            inner.watchdog_cancel.cancel();
            lock_unpoisoned(&inner.idle_watchdog).on_turn_end();
            inner.client.kill();
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::acp_client::parse_initialize_caps;

    #[test]
    fn agy_launch_args_are_strictly_acp_stdio_without_unsafe_flags() {
        let args = build_agy_acp_args(&[]);
        assert_eq!(args, vec!["acp".to_owned(), "--stdio".to_owned()]);
        assert!(!args.iter().any(|a| a.contains("process-per-session")));
        assert!(!args.iter().any(|a| a.contains("dangerously-skip")));
    }

    #[test]
    fn agy_caps_read_dynamically_from_initialize_and_pin_switch_to_pty_false() {
        // agy 1.5.27: loadSession=true, fork=false.
        let init_1527 = json!({
            "agentCapabilities": {
                "loadSession": true,
                "promptCapabilities": { "image": true }
            }
        });
        let caps_1527 = agy_caps_from_initialize(&parse_initialize_caps(&init_1527));
        assert!(caps_1527.structured);
        assert!(caps_1527.images);
        assert!(!caps_1527.fork);
        assert!(!caps_1527.switch_to_pty);

        // agy 1.5.28+: fork advertised dynamically.
        let init_1528 = json!({
            "agentCapabilities": {
                "loadSession": true,
                "sessionCapabilities": { "fork": {} }
            }
        });
        let caps_1528 = agy_caps_from_initialize(&parse_initialize_caps(&init_1528));
        assert!(caps_1528.fork);
        assert!(!caps_1528.switch_to_pty);
    }

    #[test]
    fn agy_session_new_passes_empty_mcp_servers_array() {
        let params = build_agy_session_new_params("C:/work/repo");
        assert_eq!(params["cwd"], "C:/work/repo");
        assert_eq!(params["mcpServers"], json!([]));
    }
}
