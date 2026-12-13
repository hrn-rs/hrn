//! Shared live session event broadcast, pending approval/ask prompt registries, and `TurnIo`
//! channel adapters unifying `hrn daemon`, `hrn remote pair` (`RuntimeMobileBackend`), and live
//! TUI `/remote` (`RemoteLiveHub`).

use crate::remote_web::{answers_to_submission, approval_decision_from_mobile};
use hrn_edge_ipc::{
    DaemonEvent, MobileApproveRequest, MobileAskAnswerRequest, SessionSummaryDto,
    SessionTranscriptDto,
};
use hrn_harness::{SessionControl, TurnIo};
use hrn_kernel::{
    AgentEvent, ApprovalDecision, ApprovalGate, ApprovalGrantScope, ApprovalRequest, AskHandler,
    AskRequest, BoxFuture, CancelFlag, EventSink, HrnError, Result, SessionMeta, SessionStore,
    Submission,
};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{broadcast, oneshot};

pub(crate) use hrn_edge_rt::lock_unpoisoned;

/// Default per-session event broadcast capacity for multi-session hubs.
pub(crate) const DEFAULT_EVENT_BUS_CAP: usize = 256;
/// Cancellation poll cadence while awaiting an interactive approval or `ask` reply.
const PROMPT_CANCEL_POLL: Duration = Duration::from_millis(100);

/// First-responder-wins channel shared between desktop UI prompts and remote/daemon clients.
pub(crate) type SharedApprovalReply = Arc<Mutex<Option<oneshot::Sender<ApprovalDecision>>>>;
/// First-responder-wins channel shared between desktop `ask` forms and remote/daemon clients.
pub(crate) type SharedAskReply = Arc<Mutex<Option<oneshot::Sender<Option<Submission>>>>>;

/// Sequenced broadcast bus emitting [`DaemonEvent`]s for a session or live TUI hub.
pub(crate) struct SessionEventBus {
    tx: broadcast::Sender<DaemonEvent>,
    seq: AtomicU64,
}

impl SessionEventBus {
    /// Create a sequenced event bus with `capacity` buffered frames.
    pub(crate) fn new(capacity: usize) -> Self {
        let (tx, _) = broadcast::channel(capacity);
        Self {
            tx,
            seq: AtomicU64::new(1),
        }
    }

    /// Assign the next monotonic sequence number and broadcast `event` to subscribers.
    pub(crate) fn publish(&self, session_id: &str, event: AgentEvent) {
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        let _ = self.tx.send(DaemonEvent {
            seq,
            session_id: session_id.to_owned(),
            event,
        });
    }

    /// Subscribe to subsequent [`DaemonEvent`] broadcasts.
    pub(crate) fn subscribe(&self) -> broadcast::Receiver<DaemonEvent> {
        self.tx.subscribe()
    }

    /// Number of currently active broadcast subscribers.
    pub(crate) fn subscriber_count(&self) -> usize {
        self.tx.receiver_count()
    }
}

/// Thread-safe registry of in-flight approval and `ask` prompts for a session.
#[derive(Default)]
pub(crate) struct PendingPrompts {
    approvals: Mutex<HashMap<String, (ApprovalRequest, SharedApprovalReply)>>,
    asks: Mutex<HashMap<String, (AskRequest, SharedAskReply)>>,
}

impl PendingPrompts {
    /// Register a pending approval prompt with a first-responder-wins reply slot.
    pub(crate) fn insert_approval(&self, request: ApprovalRequest, reply: SharedApprovalReply) {
        lock_unpoisoned(&self.approvals).insert(request.id.clone(), (request, reply));
    }

    /// Remove and return a pending approval entry, if still present.
    pub(crate) fn take_approval(
        &self,
        call_id: &str,
    ) -> Option<(ApprovalRequest, SharedApprovalReply)> {
        lock_unpoisoned(&self.approvals).remove(call_id)
    }

    /// Snapshot all outstanding [`ApprovalRequest`] prompts.
    pub(crate) fn pending_approvals(&self) -> Vec<ApprovalRequest> {
        lock_unpoisoned(&self.approvals)
            .values()
            .map(|(req, _)| req.clone())
            .collect()
    }

    /// Resolve a pending approval using a simple boolean allow/deny decision (loopback daemon IPC).
    pub(crate) fn resolve_approval_bool(
        &self,
        call_id: &str,
        approved: bool,
    ) -> Option<ApprovalRequest> {
        let (req, reply) = self.take_approval(call_id)?;
        if let Some(tx) = lock_unpoisoned(&reply).take() {
            let _ = tx.send(ApprovalDecision::from_bool(approved));
        }
        Some(req)
    }

    /// Resolve a pending approval using mobile `(approved, always)` semantics, returning the
    /// removed [`ApprovalRequest`] and effective [`ApprovalDecision`].
    pub(crate) fn resolve_approval_mobile(
        &self,
        call_id: &str,
        approved: bool,
        always: bool,
    ) -> Option<(ApprovalRequest, ApprovalDecision)> {
        let (req, reply) = self.take_approval(call_id)?;
        let decision = approval_decision_from_mobile(&req, approved, always);
        if let Some(tx) = lock_unpoisoned(&reply).take() {
            let _ = tx.send(decision.clone());
        }
        Some((req, decision))
    }

    /// Register a pending `ask` form prompt with a first-responder-wins reply slot.
    pub(crate) fn insert_ask(&self, request: AskRequest, reply: SharedAskReply) {
        lock_unpoisoned(&self.asks).insert(request.id.clone(), (request, reply));
    }

    /// Remove and return a pending `ask` entry, if still present.
    pub(crate) fn take_ask(&self, id: &str) -> Option<(AskRequest, SharedAskReply)> {
        lock_unpoisoned(&self.asks).remove(id)
    }

    /// Snapshot all outstanding [`AskRequest`] prompts.
    pub(crate) fn pending_asks(&self) -> Vec<AskRequest> {
        lock_unpoisoned(&self.asks)
            .values()
            .map(|(req, _)| req.clone())
            .collect()
    }

    /// Resolve a pending `ask` form from ordered string answers.
    pub(crate) fn resolve_ask_answers(&self, id: &str, answers: &[String]) -> Option<AskRequest> {
        let (req, reply) = self.take_ask(id)?;
        let submission = answers_to_submission(&req.form, answers);
        if let Some(tx) = lock_unpoisoned(&reply).take() {
            let _ = tx.send(Some(submission));
        }
        Some(req)
    }
}

/// Per-session live turn control, sequenced event bus, and pending interactive prompt state.
pub(crate) struct SessionChannel {
    pub(crate) control: SessionControl,
    pub(crate) events: SessionEventBus,
    pub(crate) prompts: PendingPrompts,
}

impl SessionChannel {
    /// Allocate a new session channel with default broadcast buffering.
    pub(crate) fn new() -> Self {
        Self {
            control: SessionControl::default(),
            events: SessionEventBus::new(DEFAULT_EVENT_BUS_CAP),
            prompts: PendingPrompts::default(),
        }
    }

    /// Publish an [`AgentEvent`] to all subscribers of this session.
    pub(crate) fn publish(&self, session_id: &str, event: AgentEvent) {
        self.events.publish(session_id, event);
    }

    /// Subscribe to live [`DaemonEvent`] frames on this session.
    pub(crate) fn subscribe(&self) -> broadcast::Receiver<DaemonEvent> {
        self.events.subscribe()
    }

    /// Build a [`TurnIo`] wired to this channel's event sink, approval gate, and optional ask handler.
    pub(crate) fn build_turn_io(self: &Arc<Self>, session_id: &str, opts: TurnIoOptions) -> TurnIo {
        let ask: Option<Arc<dyn AskHandler>> = opts.enable_ask.then(|| {
            Arc::new(ChannelAskHandler {
                session_id: session_id.to_owned(),
                chan: Arc::clone(self),
            }) as Arc<dyn AskHandler>
        });
        TurnIo {
            cancel: CancelFlag::new(),
            events: Arc::new(ChannelEventSink {
                session_id: session_id.to_owned(),
                chan: Arc::clone(self),
            }),
            approval: Some(Arc::new(ChannelApprovalGate::new(
                session_id.to_owned(),
                Arc::clone(self),
                opts.auto_approve,
                opts.fail_closed_without_subscribers,
            ))),
            ask,
        }
    }
}

/// Options controlling how [`SessionChannel::build_turn_io`] wires approval and ask bridges.
#[derive(Clone, Copy, Debug)]
pub(crate) struct TurnIoOptions {
    /// Auto-approve non-mandatory tool calls (never overrides restricted/plain-only prompts).
    pub(crate) auto_approve: bool,
    /// Fail closed (`ApprovalDecision::Deny`) if a mandatory prompt fires with 0 subscribers.
    pub(crate) fail_closed_without_subscribers: bool,
    /// Attach [`ChannelAskHandler`] so interactive `ask` forms route over the event bus.
    pub(crate) enable_ask: bool,
}

/// [`EventSink`] forwarding every [`AgentEvent`] into a [`SessionChannel`].
pub(crate) struct ChannelEventSink {
    session_id: String,
    chan: Arc<SessionChannel>,
}

impl EventSink for ChannelEventSink {
    fn emit(&self, event: AgentEvent) -> BoxFuture<bool> {
        self.chan.publish(&self.session_id, event);
        Box::pin(async { true })
    }
}

/// [`ApprovalGate`] routing approval prompts through a [`SessionChannel`].
pub(crate) struct ChannelApprovalGate {
    session_id: String,
    auto_approve: bool,
    fail_closed_without_subscribers: bool,
    chan: Arc<SessionChannel>,
}

impl ChannelApprovalGate {
    /// Construct an approval gate backed by `chan`.
    pub(crate) fn new(
        session_id: String,
        chan: Arc<SessionChannel>,
        auto_approve: bool,
        fail_closed_without_subscribers: bool,
    ) -> Self {
        Self {
            session_id,
            auto_approve,
            fail_closed_without_subscribers,
            chan,
        }
    }
}

impl ApprovalGate for ChannelApprovalGate {
    fn await_decision(
        &self,
        request: ApprovalRequest,
        cancel: CancelFlag,
    ) -> BoxFuture<Result<ApprovalDecision>> {
        let must_ask =
            request.choices.as_slice() == [ApprovalGrantScope::Once] || request.reason.is_some();
        if self.auto_approve && !must_ask {
            return Box::pin(async { Ok(ApprovalDecision::once()) });
        }
        if self.fail_closed_without_subscribers
            && must_ask
            && self.chan.events.subscriber_count() == 0
        {
            return Box::pin(async { Ok(ApprovalDecision::Deny) });
        }
        let approval_id = request.id.clone();
        let (tx, rx) = oneshot::channel();
        let reply: SharedApprovalReply = Arc::new(Mutex::new(Some(tx)));
        self.chan.prompts.insert_approval(request.clone(), reply);
        self.chan
            .publish(&self.session_id, AgentEvent::ApprovalRequested { request });
        let chan = Arc::clone(&self.chan);
        Box::pin(async move {
            let mut ticker = tokio::time::interval(PROMPT_CANCEL_POLL);
            tokio::pin!(rx);
            loop {
                tokio::select! {
                    res = &mut rx => {
                        return Ok(res.unwrap_or(ApprovalDecision::Deny));
                    }
                    _ = ticker.tick() => {
                        if cancel.is_cancelled() {
                            let _ = chan.prompts.take_approval(&approval_id);
                            return Err(HrnError::Cancelled);
                        }
                    }
                }
            }
        })
    }
}

/// [`AskHandler`] routing structured `ask` forms through a [`SessionChannel`].
pub(crate) struct ChannelAskHandler {
    session_id: String,
    chan: Arc<SessionChannel>,
}

impl AskHandler for ChannelAskHandler {
    fn ask(&self, request: AskRequest, cancel: CancelFlag) -> BoxFuture<Result<Submission>> {
        let ask_id = request.id.clone();
        let (tx, rx) = oneshot::channel();
        let reply: SharedAskReply = Arc::new(Mutex::new(Some(tx)));
        self.chan.prompts.insert_ask(request.clone(), reply);
        self.chan
            .publish(&self.session_id, AgentEvent::AskRequested { request });
        let chan = Arc::clone(&self.chan);
        Box::pin(async move {
            let mut ticker = tokio::time::interval(PROMPT_CANCEL_POLL);
            tokio::pin!(rx);
            loop {
                tokio::select! {
                    res = &mut rx => {
                        let maybe = res.map_err(|_| HrnError::Cancelled)?;
                        return maybe.ok_or_else(|| {
                            HrnError::Tool("the user cancelled the form".to_owned())
                        });
                    }
                    _ = ticker.tick() => {
                        if cancel.is_cancelled() {
                            let _ = chan.prompts.take_ask(&ask_id);
                            return Err(HrnError::Cancelled);
                        }
                    }
                }
            }
        })
    }
}

/// Multi-session registry of [`SessionChannel`]s shared by daemon and mobile web backends.
#[derive(Default)]
pub(crate) struct SessionHub {
    channels: Mutex<HashMap<String, Arc<SessionChannel>>>,
}

impl SessionHub {
    /// Create an empty session hub.
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Look up or initialize the [`SessionChannel`] for `session_id`.
    pub(crate) fn channel(&self, session_id: &str) -> Arc<SessionChannel> {
        let mut map = lock_unpoisoned(&self.channels);
        Arc::clone(
            map.entry(session_id.to_owned())
                .or_insert_with(|| Arc::new(SessionChannel::new())),
        )
    }

    /// True if `session_id` currently has an active running turn.
    pub(crate) fn is_active(&self, session_id: &str) -> bool {
        lock_unpoisoned(&self.channels)
            .get(session_id)
            .is_some_and(|c| c.control.is_running())
    }

    /// Snapshot session IDs that currently have an active running turn.
    pub(crate) fn active_session_ids(&self) -> HashSet<String> {
        lock_unpoisoned(&self.channels)
            .iter()
            .filter(|(_, c)| c.control.is_running())
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// List up to 200 persisted sessions annotated with live `active_turn` status.
    pub(crate) fn list_sessions(
        &self,
        store: &Arc<dyn SessionStore>,
    ) -> BoxFuture<Result<Vec<SessionSummaryDto>>> {
        let store = Arc::clone(store);
        let active = self.active_session_ids();
        Box::pin(async move {
            let metas = store.list_sessions(200)?;
            Ok(metas
                .into_iter()
                .map(|m| {
                    let active_turn = active.contains(&m.id);
                    session_summary_dto(m, active_turn)
                })
                .collect())
        })
    }

    /// Subscribe to live [`DaemonEvent`] updates for an existing persisted session.
    pub(crate) fn subscribe(
        &self,
        store: &Arc<dyn SessionStore>,
        session_id: String,
    ) -> BoxFuture<Result<broadcast::Receiver<DaemonEvent>>> {
        let store = Arc::clone(store);
        let chan = self.channel(&session_id);
        Box::pin(async move {
            if store.get_session(&session_id)?.is_none() {
                return Err(HrnError::NotFound(format!(
                    "unknown session `{session_id}`"
                )));
            }
            Ok(chan.subscribe())
        })
    }

    /// Queue a steering message on `session_id`.
    pub(crate) fn steer(&self, session_id: &str, text: String) {
        self.channel(session_id).control.push_steer(text);
    }

    /// Interrupt an active turn on `session_id`.
    pub(crate) fn interrupt(&self, session_id: &str) {
        self.channel(session_id).control.interrupt();
    }

    /// Resolve a pending approval using loopback daemon boolean semantics.
    pub(crate) fn approve_bool(
        &self,
        session_id: &str,
        call_id: &str,
        approved: bool,
    ) -> Result<()> {
        let chan = self.channel(session_id);
        if chan
            .prompts
            .resolve_approval_bool(call_id, approved)
            .is_some()
        {
            Ok(())
        } else {
            Err(HrnError::Tool(format!(
                "no pending approval `{call_id}` for session `{session_id}`"
            )))
        }
    }

    /// Resolve a pending approval using mobile `(approved, always)` semantics and broadcast
    /// [`AgentEvent::ApprovalResolved`].
    pub(crate) fn approve_mobile(&self, session_id: &str, req: MobileApproveRequest) -> Result<()> {
        let chan = self.channel(session_id);
        let Some((_, decision)) =
            chan.prompts
                .resolve_approval_mobile(&req.call_id, req.approved, req.always)
        else {
            return Err(HrnError::Tool(format!(
                "no pending approval `{}` for session `{session_id}`",
                req.call_id
            )));
        };
        chan.publish(
            session_id,
            AgentEvent::ApprovalResolved {
                id: req.call_id,
                decision,
                resolved_by: Some("mobile".to_owned()),
            },
        );
        Ok(())
    }

    /// Resolve a pending `ask` form from a mobile client.
    pub(crate) fn answer_ask_mobile(
        &self,
        session_id: &str,
        req: &MobileAskAnswerRequest,
    ) -> Result<()> {
        let chan = self.channel(session_id);
        if chan
            .prompts
            .resolve_ask_answers(&req.id, &req.answers)
            .is_some()
        {
            chan.publish(
                session_id,
                AgentEvent::AskResolved {
                    id: req.id.clone(),
                    answered: true,
                    resolved_by: Some("mobile".to_owned()),
                },
            );
            Ok(())
        } else {
            Err(HrnError::Tool(format!(
                "no pending ask `{}` for session `{session_id}`",
                req.id
            )))
        }
    }
}

/// Convert persisted [`SessionMeta`] plus live turn state into a [`SessionSummaryDto`].
pub(crate) fn session_summary_dto(meta: SessionMeta, active_turn: bool) -> SessionSummaryDto {
    SessionSummaryDto {
        id: meta.id,
        title: meta.title,
        cwd: meta.cwd,
        model: meta.model,
        status: meta.status,
        active_turn,
        updated_at_ms: u64::try_from(meta.updated_at_ms).unwrap_or(0),
    }
}

/// Load a full [`SessionTranscriptDto`] snapshot from `store` combined with live busy/prompt state.
pub(crate) fn load_session_transcript(
    store: &dyn SessionStore,
    session_id: &str,
    busy: bool,
    pending_approvals: Vec<ApprovalRequest>,
    pending_asks: Vec<AskRequest>,
) -> Result<SessionTranscriptDto> {
    let meta = store
        .get_session(session_id)?
        .ok_or_else(|| HrnError::NotFound(format!("unknown session `{session_id}`")))?;
    let nodes = match meta.head_node_id.as_deref() {
        Some(head) => store.load_branch(&meta.id, head)?,
        None => Vec::new(),
    };
    let thinking = meta.thinking;
    let permission_mode = meta.permission_mode;
    let summary = session_summary_dto(meta, busy);
    Ok(SessionTranscriptDto {
        meta: summary,
        busy,
        thinking,
        permission_mode,
        nodes,
        pending_approvals,
        pending_asks,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use hrn_kernel::{Choice, Field, Form, Item, Kind};

    fn sample_approval(id: &str) -> ApprovalRequest {
        ApprovalRequest {
            id: id.to_owned(),
            session_id: "s1".to_owned(),
            call_id: Some(id.to_owned()),
            tool_name: "bash".to_owned(),
            summary: "cargo test".to_owned(),
            diff: None,
            reason: None,
            targets: Vec::new(),
            choices: vec![ApprovalGrantScope::Once, ApprovalGrantScope::ToolSession],
            tier: None,
            expires_at_ms: None,
        }
    }

    fn sample_ask(id: &str) -> AskRequest {
        AskRequest {
            id: id.to_owned(),
            session_id: "s1".to_owned(),
            form: Form {
                items: vec![Item::Field(Field {
                    name: "env".to_owned(),
                    question: "Env?".to_owned(),
                    required: true,
                    kind: Kind::One,
                    options: vec![Choice {
                        label: "Staging".to_owned(),
                        value: "staging".to_owned(),
                        checked: true,
                    }],
                    other: false,
                })],
            },
        }
    }

    #[tokio::test]
    async fn session_hub_routes_mobile_approvals_asks_and_cancellation() {
        let hub = SessionHub::new();
        let chan = hub.channel("s1");
        let mut rx = chan.subscribe();
        let io = chan.build_turn_io(
            "s1",
            TurnIoOptions {
                auto_approve: false,
                fail_closed_without_subscribers: false,
                enable_ask: true,
            },
        );
        let gate = io.approval.expect("gate");
        let ask_handler = io.ask.expect("ask");

        // Approval resolution broadcasts ApprovalRequested then ApprovalResolved.
        let pending_apr = gate.await_decision(sample_approval("a1"), CancelFlag::new());
        let ev1 = rx.recv().await.expect("ev1");
        assert!(matches!(ev1.event, AgentEvent::ApprovalRequested { .. }));
        hub.approve_mobile(
            "s1",
            MobileApproveRequest {
                call_id: "a1".to_owned(),
                approved: true,
                always: true,
            },
        )
        .expect("approve");
        let ev2 = rx.recv().await.expect("ev2");
        assert!(matches!(
            ev2.event,
            AgentEvent::ApprovalResolved { ref decision, .. } if decision.is_approved()
        ));
        assert_eq!(
            pending_apr.await.expect("decision"),
            ApprovalDecision::tool_session()
        );

        // Ask form submission delivers parsed Submission.
        let pending_ask = ask_handler.ask(sample_ask("q1"), CancelFlag::new());
        let ev3 = rx.recv().await.expect("ev3");
        assert!(matches!(ev3.event, AgentEvent::AskRequested { .. }));
        hub.answer_ask_mobile(
            "s1",
            &MobileAskAnswerRequest {
                id: "q1".to_owned(),
                answers: vec!["staging".to_owned()],
            },
        )
        .expect("answer ask");
        let sub = pending_ask.await.expect("submission");
        assert!(!sub.timed_out);
        assert_eq!(
            sub.values.get("env").and_then(serde_json::Value::as_str),
            Some("staging")
        );

        // Cancellation cleans up pending approval entry promptly.
        let cancel = CancelFlag::new();
        let pending_cancel = gate.await_decision(sample_approval("a2"), cancel.clone());
        cancel.cancel();
        assert!(matches!(pending_cancel.await, Err(HrnError::Cancelled)));
        let pending = chan.prompts.pending_approvals();
        assert!(pending.is_empty(), "{pending:?}");
    }
}
