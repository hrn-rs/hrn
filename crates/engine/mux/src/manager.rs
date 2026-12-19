//! Stateful `hrn-mux` multiplexer manager implementing [`MuxBackend`]: owns per-tab `ProcessJob`
//! isolation, constant-time per-tab hook & subagent tokens, dual-channel hook/transcript updates,
//! optional Tab `#0` Conductor (`HRN_HUB_ADMIN=1`), and flat (`depth = 1`) leaf subagents.

use crate::config_store::{detect_available_drivers, normalize_mux_config};
use crate::drivers::{
    CleanupGuard, PASTE_ENTER_DELAY, TabLaunchContext, TabLaunchRole, build_launch_spec,
    build_structured_tab_env, graceful_exit_pane, paste_enter_delay_for,
    spawn_claude_trust_watcher, submit_prompt_to_pane, system_prompt_for_role,
};
use crate::event_store::{DEFAULT_REPLAY_LIMIT, EventMeta, TabEventStore, apply_artifact_spills};
use crate::hooks::{parse_hook_event, read_last_assistant_from_transcript};
use crate::host::MuxHost;
use crate::notify::{
    DEFAULT_TAB_WAIT_TIMEOUT_SECS, InboxReadiness, NoticeKind, OrchestratorInbox,
    PendingOrchestratorNotice, TabWatch, classify_transition_notice,
    disarm_watchers_on_human_takeover, format_rate_limit_warning, format_wakeup_prompt,
    register_tab_watch, should_disarm_watchers_on_human_input, tab_matches_wait_mode,
};
use crate::session_store::{
    OrchestratorDefaults, PersistedMuxState, PersistedTabRecord,
    extract_session_id_from_transcript, find_last_director, find_last_subdirector,
    find_saved_director, find_saved_subdirector, is_valid_session_id_for_driver,
    load_persisted_sessions, plan_orchestrator_restore, push_recent_closed,
    record_matches_workspace, resolve_session_id, save_persisted_state, upsert_subdirector_history,
    validate_resume_id,
};
use crate::side_query::{MAX_CONCURRENT_SIDE_QUERIES, TabSideSnapshot, execute_side_query};
use crate::structured::{
    PromptClaim, StructuredSpawnSpec, StructuredTabRuntime, default_transport_for_driver,
    format_event_for_virtual_pane, spawn_structured_session, structured_protocol_for_driver,
    unattached_approval_timeout,
};
use crate::subagents::{
    InitialSubagentSpec, LeafOutcome, LeafRuntimeTarget, SharedIsolation, TierALeafInput,
    TierCLeafInput, await_tier_c_leaf, initial_subagent_dto, preview_text, resolve_leaf_target,
    run_tier_a_leaf, salvage_leaf_isolation, spawn_tier_c_leaf,
};
use crate::tool_bridge::{MuxToolBridge, TabToolPublication};
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use hrn_agents::AgentSessionUpdate;
use hrn_edge_ipc::auth::{ct_eq, now_unix_ms};
use hrn_edge_ipc::mux_protocol::{TabCancelRequest, TabMutationOutcome};
use hrn_edge_ipc::{
    AcpBridgeAttachment, AcpBridgeEvent, AcpBridgeRegister, AcpDaemonMessage, AgentDriverKind,
    ChatTurnEntry, CreateTabRequest, CreateWorkspaceRequest, DiagnosticSeverity, HookIngestBody,
    MAX_WAIT_TIMEOUT_SECS, MUX_EVENT_RETAINED, MuxBackend, MuxConfigDto, MuxEvent,
    MuxEventEnvelope, MuxEventLog, MuxEventsAttachment, MuxPtyAttachment, PaneSnapshotDto,
    PruneTabsResponse, PtyInputRequest, RestartTabFailure, RestartTabRequest, RestartTabsRequest,
    RestartTabsResponse, SavedWorkspaceDto, SendPromptRequest, SendPromptResponse,
    SideQueryRequest, SideQueryResponse, StructuredProtocol, SubBatchRequest, SubResultDto,
    SubSpawnRequest, SubWaitRequest, SubagentPaneDto, SubagentStatus, SubagentTier,
    SwitchTransportRequest, TabApproveRequest, TabAskAnswerRequest, TabAttention, TabDto, TabEvent,
    TabEventEnvelope, TabEventsAttachment, TabRole, TabSessionActionRequest, TabStatus,
    TabTransport, WaitTabsRequest, WaitTabsResponse, WorkspaceDto, generate_token,
};
use hrn_edge_proc::{ProcessJob, PtyPane, VirtualPane, remove_worktree};
use hrn_edge_rt::lock_unpoisoned;
use hrn_harness::{AgentRuntime, ScopePolicy};
use hrn_kernel::{
    ApprovalDecision, ApprovalGrantScope, ApprovalRequest, BoxFuture, CancelFlag, HrnError, Result,
    SessionId,
};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, Semaphore, broadcast, mpsc, oneshot};

mod prompt_queue;
use prompt_queue::{
    Enqueue, PromptParts, PromptSource, QueueTake, enqueue_if_busy, response_for_known_client_msg,
    take_queued,
};
mod pty_events;
#[cfg(test)]
mod retry_tests;

const MUX_EVENT_CAPACITY: usize = 512;
const MAX_CHAT_HISTORY: usize = 200;
const GRACEFUL_CLOSE_WAIT: Duration = Duration::from_millis(1500);
const DEFAULT_WAIT_TIMEOUT_SECS: u64 = 600;
const INITIAL_PROMPT_SETTLE_MAX: Duration = Duration::from_secs(8);
const STARTUP_READY_WATCH_TIMEOUT: Duration = Duration::from_secs(15);
const STARTUP_READY_POLL_FALLBACK: Duration = Duration::from_millis(50);
const STATUS_WATCH_IDLE_POLL: Duration = Duration::from_millis(500);
const STATUS_WATCH_OUTPUT_COALESCE: Duration = Duration::from_millis(100);
const WORKING_IDLE_QUIET_SETTLE: Duration = Duration::from_millis(2500);
const WORKING_IDLE_MIN_AGE_MS: u64 = 2500;
const AGY_HOOK_IDLE_FALLBACK_SETTLE: Duration = Duration::from_secs(12);
const AGY_HOOK_IDLE_FALLBACK_MIN_AGE_MS: u64 = 12_000;
const TURN_DONE_MAX_CONFIRM_WAIT: Duration = Duration::from_secs(8);
const GIT_BRANCH_CACHE_TTL: Duration = Duration::from_secs(2);

struct WorkspaceEntry {
    dto: WorkspaceDto,
    ws_token: String,
    git_checked_at: Instant,
}

#[derive(Clone, Debug)]
struct WorkspaceBinding {
    id: String,
    name: String,
    ws_token: String,
}

struct SubagentEntry {
    dto: SubagentPaneDto,
    cancel: CancelFlag,
    ready_tx: Option<oneshot::Sender<()>>,
    done_tx: Option<oneshot::Sender<Option<String>>>,
    active_isolation: SharedIsolation,
}

/// Pending turn-completion confirmation tracked on a PTY tab so intermediate `Stop` hooks while
/// spinners or background subagents are still active cannot trigger premature wakeups or `wait`.
#[derive(Clone, Copy, Debug)]
struct PendingTurnDone {
    idle_stamp: u64,
    prev_status: TabStatus,
    turn_finished_hook: bool,
    defer_notify: bool,
}

#[derive(Clone)]
enum PaneHandle {
    Pty(Arc<PtyPane>),
    Virtual(Arc<VirtualPane>),
}

impl PaneHandle {
    const fn is_virtual(&self) -> bool {
        matches!(self, Self::Virtual(_))
    }

    fn is_alive(&self) -> bool {
        match self {
            Self::Pty(p) => p.is_alive(),
            Self::Virtual(p) => p.is_alive(),
        }
    }

    fn size(&self) -> (u16, u16) {
        match self {
            Self::Pty(p) => p.size(),
            Self::Virtual(p) => p.size(),
        }
    }

    fn cursor_position(&self) -> (u16, u16) {
        match self {
            Self::Pty(p) => p.cursor_position(),
            Self::Virtual(p) => p.cursor_position(),
        }
    }

    fn screen_text(&self) -> String {
        match self {
            Self::Pty(p) => p.screen_text(),
            Self::Virtual(p) => p.screen_text(),
        }
    }

    fn screen_state_formatted(&self) -> Vec<u8> {
        match self {
            Self::Pty(p) => p.screen_state_formatted(),
            Self::Virtual(p) => p.screen_state_formatted(),
        }
    }

    fn subscribe(&self) -> broadcast::Receiver<Vec<u8>> {
        match self {
            Self::Pty(p) => p.subscribe(),
            Self::Virtual(p) => p.subscribe(),
        }
    }

    fn as_pty(&self) -> Option<&Arc<PtyPane>> {
        match self {
            Self::Pty(p) => Some(p),
            Self::Virtual(_) => None,
        }
    }
}

enum TabBacking {
    Pty {
        pane: Arc<PtyPane>,
        job: Arc<ProcessJob>,
    },
    ExternalAcp {
        pane: Arc<VirtualPane>,
        sub_job: Arc<ProcessJob>,
        control_tx: mpsc::UnboundedSender<AcpDaemonMessage>,
    },
    Structured {
        pane: Arc<VirtualPane>,
        job: Arc<ProcessJob>,
        runtime: Arc<StructuredTabRuntime>,
    },
}

impl TabBacking {
    const fn is_acp(&self) -> bool {
        matches!(self, Self::ExternalAcp { .. })
    }

    const fn is_structured(&self) -> bool {
        matches!(self, Self::Structured { .. })
    }

    fn is_alive(&self) -> bool {
        match self {
            Self::Pty { pane, .. } => pane.is_alive(),
            Self::ExternalAcp { pane, .. } | Self::Structured { pane, .. } => pane.is_alive(),
        }
    }

    fn size(&self) -> (u16, u16) {
        match self {
            Self::Pty { pane, .. } => pane.size(),
            Self::ExternalAcp { pane, .. } | Self::Structured { pane, .. } => pane.size(),
        }
    }

    fn screen_text(&self) -> String {
        match self {
            Self::Pty { pane, .. } => pane.screen_text(),
            Self::ExternalAcp { pane, .. } | Self::Structured { pane, .. } => pane.screen_text(),
        }
    }

    fn job_for_subs(&self) -> Arc<ProcessJob> {
        match self {
            Self::Pty { job, .. } | Self::Structured { job, .. } => Arc::clone(job),
            Self::ExternalAcp { sub_job, .. } => Arc::clone(sub_job),
        }
    }

    fn as_pty(&self) -> Option<(&Arc<PtyPane>, &Arc<ProcessJob>)> {
        match self {
            Self::Pty { pane, job } => Some((pane, job)),
            Self::ExternalAcp { .. } | Self::Structured { .. } => None,
        }
    }

    fn as_virtual(&self) -> Option<&Arc<VirtualPane>> {
        match self {
            Self::ExternalAcp { pane, .. } | Self::Structured { pane, .. } => Some(pane),
            Self::Pty { .. } => None,
        }
    }

    fn as_structured(&self) -> Option<&Arc<StructuredTabRuntime>> {
        match self {
            Self::Structured { runtime, .. } => Some(runtime),
            Self::Pty { .. } | Self::ExternalAcp { .. } => None,
        }
    }
}

/// Why a tab is being removed from `MuxManager`, used to decide whether watching orchestrators
/// should receive a close/eviction notice.
#[derive(Clone, Debug, PartialEq, Eq)]
enum TabCloseReason {
    /// Closed explicitly by the user (TUI), Global Director, or admin CLI.
    /// Does not notify watchers and prunes stale pending notices for that tab.
    ExternalClose,
    /// Closed by a workspace Sub-director (`hrn mux close` / `prune` inside that workspace).
    WorkspaceClose { actor_workspace_id: String },
    /// Automatically evicted by `max_tabs_per_workspace` or `max_total_tabs`.
    LimitEviction,
    /// Replaced because an external ACP host claimed the same `cli_session_id` lease.
    AcpTakeover,
    /// Daemon shutdown or parent workspace teardown (`shutdown_all`, `close_workspace_inner`).
    Shutdown,
}

/// Role-based watcher flags persisted across daemon restarts so restored sessions re-attach to
/// their workspace Sub-director or Global Director even when tab IDs change.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct PersistedWatchRoles {
    subdirector: bool,
    director: bool,
}

#[expect(
    clippy::struct_excessive_bools,
    reason = "tracks independent per-tab lifecycle flags (prompt, hook, agy bg wait, auto_approve)"
)]
struct TabEntry {
    dto: TabDto,
    cwd: PathBuf,
    backing: TabBacking,
    pane_gen: u64,
    hook_token: String,
    tab_token: String,
    artifacts_dir: PathBuf,
    cleanup_guards: Vec<CleanupGuard>,
    tool_publication: Option<TabToolPublication>,
    exit_watcher: Option<tokio::task::JoinHandle<()>>,
    ready_watcher: Option<tokio::task::JoinHandle<()>>,
    prompt_count: usize,
    initial_prompt_pending: bool,
    seen_hook: bool,
    agy_waiting_background: bool,
    pending_turn_done: Option<PendingTurnDone>,
    auto_approve: bool,
    pending_pty_approval_id: Option<String>,
    /// `notify_tab_id` of queued prompts, keyed by queue item id.
    queued_notify: HashMap<String, String>,
    watchers: HashMap<String, TabWatch>,
    persisted_watch: PersistedWatchRoles,
    inbox: OrchestratorInbox,
    sub_seq: usize,
    subagents: HashMap<String, SubagentEntry>,
    sub_order: Vec<String>,
}

impl TabEntry {
    fn snapshot_dto(&self) -> TabDto {
        let mut dto = self.dto.clone();
        let (cols, rows) = self.backing.size();
        dto.cols = cols;
        dto.rows = rows;
        dto.subagents = self
            .sub_order
            .iter()
            .filter_map(|id| self.subagents.get(id).map(|e| e.dto.clone()))
            .collect();
        if let Some(rt) = self.backing.as_structured() {
            // Structured tabs stream history via `GET /v1/mux/tabs/{id}/events`; omit
            // `chat_history` so `MuxEvent::TabUpdated` stays compact.
            dto.chat_history.clear();
            dto.capabilities = Some(rt.session.capabilities());
            dto.pending_approvals = rt.pending_approval_count();
            dto.attention =
                rt.compute_attention(dto.status, dto.attention == TabAttention::Stalled);
        } else if dto.status == TabStatus::Error {
            dto.attention = TabAttention::Error;
        }
        dto
    }
}

struct MuxState {
    next_tab_index: usize,
    next_workspace_index: usize,
    persist_seq: u64,
    workspaces: HashMap<String, WorkspaceEntry>,
    tabs: HashMap<String, TabEntry>,
    panes: HashMap<String, PaneHandle>,
    restarting_tabs: HashSet<String>,
    /// Tabs that passed the tab limits and are still spawning (see [`TabReservation`]).
    pending_tabs: usize,
    pending_ws_sessions: HashMap<String, usize>,
    last_director: Option<PersistedTabRecord>,
    last_subdirectors: Vec<PersistedTabRecord>,
    recent_closed: Vec<PersistedTabRecord>,
}

impl MuxState {
    fn new() -> Self {
        Self {
            next_tab_index: 1,
            next_workspace_index: 1,
            persist_seq: 0,
            workspaces: HashMap::new(),
            tabs: HashMap::new(),
            panes: HashMap::new(),
            restarting_tabs: HashSet::new(),
            pending_tabs: 0,
            pending_ws_sessions: HashMap::new(),
            last_director: None,
            last_subdirectors: Vec::new(),
            recent_closed: Vec::new(),
        }
    }
}

/// Coalescing, ordered persistence queue for `mux-sessions.json`.
///
/// Snapshots are tagged with a strictly monotonic sequence number assigned under `MuxState`'s lock
/// so an older snapshot can never overwrite a newer one, and disk writes run off the async
/// executor on Tokio's blocking pool (strictly serialized by `io_lock`).
struct PersistQueue {
    pending: Mutex<Option<(u64, PersistedMuxState)>>,
    last_written_seq: AtomicU64,
    io_lock: Mutex<()>,
    flushing: AtomicBool,
}

impl PersistQueue {
    fn new() -> Self {
        Self {
            pending: Mutex::new(None),
            last_written_seq: AtomicU64::new(0),
            io_lock: Mutex::new(()),
            flushing: AtomicBool::new(false),
        }
    }

    fn enqueue(&self, seq: u64, snapshot: PersistedMuxState) {
        if seq <= self.last_written_seq.load(Ordering::Acquire) {
            return;
        }
        let mut slot = lock_unpoisoned(&self.pending);
        if slot.as_ref().is_some_and(|(prev, _)| *prev >= seq) {
            return;
        }
        *slot = Some((seq, snapshot));
    }

    fn drain_blocking(&self, data_dir: &Path) {
        let _io_guard = lock_unpoisoned(&self.io_lock);
        loop {
            let next = lock_unpoisoned(&self.pending).take();
            let Some((seq, snapshot)) = next else {
                break;
            };
            if seq <= self.last_written_seq.load(Ordering::Acquire) {
                continue;
            }
            if save_persisted_state(data_dir, snapshot).is_ok() {
                self.last_written_seq.store(seq, Ordering::Release);
            }
        }
    }

    fn drain_loop(&self, data_dir: &Path) {
        loop {
            self.drain_blocking(data_dir);
            self.flushing.store(false, Ordering::Release);
            let has_more = lock_unpoisoned(&self.pending).is_some();
            if !has_more
                || self
                    .flushing
                    .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                    .is_err()
            {
                return;
            }
        }
    }
}

/// Compute a monotonic wait deadline while clamping client-supplied timeouts to
/// [`MAX_WAIT_TIMEOUT_SECS`] and guarding `Instant` addition against overflow panics.
fn compute_wait_deadline(now: Instant, requested_secs: Option<u64>, default_secs: u64) -> Instant {
    let clamped_secs = requested_secs
        .unwrap_or(default_secs)
        .min(MAX_WAIT_TIMEOUT_SECS);
    now.checked_add(Duration::from_secs(clamped_secs))
        .unwrap_or(now)
}

struct RestartingTabGuard {
    mgr: Arc<MuxManager>,
    tab_id: String,
}

impl Drop for RestartingTabGuard {
    fn drop(&mut self) {
        let mut guard = lock_unpoisoned(&self.mgr.state);
        guard.restarting_tabs.remove(&self.tab_id);
    }
}

/// A slot under the tab limits, counted until the created tab is in `MuxState::tabs` (or its
/// creation failed); spawning awaits, so concurrent creations would otherwise all pass the check.
struct TabReservation {
    mgr: Arc<MuxManager>,
    total: bool,
    ws_id: Option<String>,
}

impl Drop for TabReservation {
    fn drop(&mut self) {
        let mut guard = lock_unpoisoned(&self.mgr.state);
        if self.total {
            guard.pending_tabs = guard.pending_tabs.saturating_sub(1);
        }
        if let Some(ws_id) = &self.ws_id
            && let Some(n) = guard.pending_ws_sessions.get_mut(ws_id)
        {
            *n = n.saturating_sub(1);
            if *n == 0 {
                guard.pending_ws_sessions.remove(ws_id);
            }
        }
    }
}

/// Daemon-side `hrn-mux` state manager implementing [`MuxBackend`].
pub struct MuxManager {
    runtime: Arc<RwLock<AgentRuntime>>,
    host: Arc<dyn MuxHost>,
    data_dir: PathBuf,
    admin_token: String,
    boot_epoch: String,
    config_path: Option<PathBuf>,
    mux_config: Mutex<MuxConfigDto>,
    daemon_addr: Mutex<Option<SocketAddr>>,
    tool_bridge: Mutex<Option<Arc<MuxToolBridge>>>,
    state: Mutex<MuxState>,
    persist: Arc<PersistQueue>,
    event_store: Option<Arc<TabEventStore>>,
    fallback_event_seq: AtomicU64,
    structured_worker_seq: AtomicU64,
    mux_events: MuxEventLog,
    sub_notify: Arc<Notify>,
    tab_notify: Arc<Notify>,
    inbox_notify: Arc<Notify>,
    dispatcher_started: AtomicBool,
    dispatcher_cancel: CancelFlag,
    shutting_down: AtomicBool,
    restoring_sessions: AtomicBool,
    transcript_tailer_started: AtomicBool,
    prompt_drainer_started: AtomicBool,
    pty_event_txs: Mutex<HashMap<String, broadcast::Sender<TabEventEnvelope>>>,
    /// Running turn of each PTY tab, as read from its transcript.
    pty_running_turns: Mutex<HashMap<String, String>>,
    side_query_sem: Arc<Semaphore>,
}

impl Drop for MuxManager {
    fn drop(&mut self) {
        self.dispatcher_cancel.cancel();
        self.inbox_notify.notify_waiters();
        self.tab_notify.notify_waiters();
    }
}

impl MuxManager {
    /// Create a multiplexer manager initialized from daemon `[mux]` config, optional persistence
    /// target path (`config.toml`), and host integration callbacks.
    pub fn new_with_config(
        runtime: Arc<RwLock<AgentRuntime>>,
        data_dir: PathBuf,
        admin_token: String,
        mux_config: MuxConfigDto,
        config_path: Option<PathBuf>,
        host: Arc<dyn MuxHost>,
    ) -> Self {
        let mux_config = normalize_mux_config(mux_config);
        let mut initial_state = MuxState::new();
        if mux_config.persist_sessions {
            let saved = load_persisted_sessions(&data_dir);
            seed_history_from_persisted(&mut initial_state, &saved);
        }
        let boot_epoch = generate_token()
            .ok()
            .and_then(|t| t.get(..4).map(str::to_owned))
            .unwrap_or_else(|| "0000".to_owned());
        let event_store = TabEventStore::open(&data_dir)
            .ok()
            .or_else(|| TabEventStore::open_in_memory().ok())
            .map(Arc::new);
        if let Some(store) = &event_store {
            initial_state.next_tab_index = initial_state
                .next_tab_index
                .max(store.max_tab_index().saturating_add(1));
        }
        Self {
            runtime,
            host,
            data_dir,
            admin_token,
            boot_epoch,
            config_path,
            mux_config: Mutex::new(mux_config),
            daemon_addr: Mutex::new(None),
            tool_bridge: Mutex::new(None),
            state: Mutex::new(initial_state),
            persist: Arc::new(PersistQueue::new()),
            event_store,
            fallback_event_seq: AtomicU64::new(1),
            structured_worker_seq: AtomicU64::new(1),
            // Starting at the boot time keeps seqs rising across daemon restarts.
            mux_events: MuxEventLog::new(now_unix_ms(), MUX_EVENT_RETAINED, MUX_EVENT_CAPACITY),
            sub_notify: Arc::new(Notify::new()),
            tab_notify: Arc::new(Notify::new()),
            inbox_notify: Arc::new(Notify::new()),
            dispatcher_started: AtomicBool::new(false),
            dispatcher_cancel: CancelFlag::new(),
            shutting_down: AtomicBool::new(false),
            restoring_sessions: AtomicBool::new(false),
            transcript_tailer_started: AtomicBool::new(false),
            prompt_drainer_started: AtomicBool::new(false),
            pty_event_txs: Mutex::new(HashMap::new()),
            pty_running_turns: Mutex::new(HashMap::new()),
            side_query_sem: Arc::new(Semaphore::new(MAX_CONCURRENT_SIDE_QUERIES)),
        }
    }

    /// Ensure the background orchestrator wakeup dispatcher is running (idempotent, leak-free).
    pub fn ensure_notification_dispatcher(self: &Arc<Self>) {
        self.ensure_transcript_tailer();
        self.ensure_prompt_queue_drainer();
        if self
            .dispatcher_started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        if tokio::runtime::Handle::try_current().is_err() {
            self.dispatcher_started.store(false, Ordering::Release);
            return;
        }
        let weak = Arc::downgrade(self);
        tokio::spawn(async move {
            run_notification_dispatcher(weak).await;
        });
    }

    fn orchestrator_notify_config(&self) -> (bool, usize) {
        let guard = lock_unpoisoned(&self.mux_config);
        (guard.orchestrator_notify, guard.notify_max_per_hour)
    }

    fn current_runtime(&self) -> AgentRuntime {
        self.runtime
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn ensure_tool_bridge(&self) -> Option<Arc<MuxToolBridge>> {
        let mut slot = lock_unpoisoned(&self.tool_bridge);
        if let Some(existing) = slot.as_ref() {
            return Some(Arc::clone(existing));
        }
        let bridge = Arc::new(MuxToolBridge::start(Arc::clone(&self.runtime)).ok()?);
        *slot = Some(Arc::clone(&bridge));
        Some(bridge)
    }

    /// Synchronously restore persisted `[mux.workspaces]` directories before clients attach.
    pub fn restore_saved_workspaces(&self) {
        let saved = {
            let guard = lock_unpoisoned(&self.mux_config);
            guard.workspaces.clone()
        };
        let mut migrated_missing_id = false;
        for ws in saved {
            let dir = PathBuf::from(&ws.cwd);
            if !dir.is_dir() {
                continue;
            }
            let saved_id = ws.id.as_deref().map(str::trim).filter(|s| !s.is_empty());
            if saved_id.is_none() {
                migrated_missing_id = true;
            }
            let key = normalize_cwd_key(&dir);
            let branch = detect_git_branch(&dir);
            let mut guard = lock_unpoisoned(&self.state);
            let exists = saved_id.is_some_and(|id| guard.workspaces.contains_key(id))
                || guard
                    .workspaces
                    .values()
                    .any(|e| normalize_cwd_key(Path::new(&e.dto.cwd)) == key);
            if exists {
                continue;
            }
            let _ =
                allocate_workspace_locked(&mut guard, &dir, ws.name.as_deref(), saved_id, branch);
        }
        if migrated_missing_id {
            self.sync_saved_workspaces();
        }
    }

    /// Optionally auto-start the Global Director and/or per-workspace Sub-directors and restore
    /// persisted sessions from `mux-sessions.json` after daemon boot.
    pub async fn auto_start_orchestrators(self: Arc<Self>, default_cwd: PathBuf) {
        self.sweep_stale_attachments();
        let cfg = { lock_unpoisoned(&self.mux_config).clone() };
        let saved = if cfg.persist_sessions {
            load_persisted_sessions(&self.data_dir)
        } else {
            PersistedMuxState::default()
        };
        {
            let mut guard = lock_unpoisoned(&self.state);
            seed_history_from_persisted(&mut guard, &saved);
        }
        // Keep `restoring_sessions = true` throughout boot restoration; if the daemon is aborted
        // mid-restore, we intentionally leave the flag set so `shutdown_all` does not overwrite
        // `mux-sessions.json` with a partial subset of tabs.
        self.restoring_sessions.store(true, Ordering::Release);

        self.restore_director(&cfg, &saved, &default_cwd).await;
        self.restore_subdirectors(&cfg, &saved).await;
        if cfg.persist_sessions {
            self.restore_session_tabs(&saved).await;
        }

        self.restoring_sessions.store(false, Ordering::Release);
        if cfg.persist_sessions {
            self.persist_live_sessions();
        }
        let mgr = Arc::clone(&self);
        let _ = tokio::task::spawn_blocking(move || mgr.prune_and_compact_event_store()).await;
    }

    /// Restored tabs get fresh ids, so only tabs already live keep their attachments.
    fn sweep_stale_attachments(&self) {
        let live: HashSet<String> = lock_unpoisoned(&self.state).tabs.keys().cloned().collect();
        crate::attachments::sweep(&self.data_dir, &|name| live.contains(name));
    }

    /// Prune orphaned dead tabs from `tab_events.sqlite` (preserving every active/restored tab)
    /// and compact active tabs to the configured per-tab retention cap.
    fn prune_and_compact_event_store(&self) {
        let Some(store) = &self.event_store else {
            return;
        };
        let active_tabs: HashSet<String> =
            lock_unpoisoned(&self.state).tabs.keys().cloned().collect();
        let _ = store.prune_orphaned_tabs(&active_tabs);
        let _ = store.compact_all_tabs();
    }

    async fn restore_director(
        self: &Arc<Self>,
        cfg: &MuxConfigDto,
        saved: &PersistedMuxState,
        default_cwd: &Path,
    ) {
        let saved_live = find_saved_director(saved);
        let saved_hist = find_last_director(saved);
        let Some(plan) = plan_orchestrator_restore(
            OrchestratorDefaults {
                auto_start: cfg.director.auto_start,
                override_driver: None,
                override_model: None,
                global_driver: cfg.director.driver,
                global_model: cfg.director.model.as_deref(),
            },
            saved_live,
            saved_hist,
        ) else {
            return;
        };
        let record = plan.record;
        let cwd = record
            .map(|r| PathBuf::from(&r.cwd))
            .filter(|p| p.is_dir())
            .unwrap_or_else(|| default_cwd.to_path_buf());
        let title = record.map_or_else(|| "Director".to_owned(), |r| r.title.clone());
        let transport = record.and_then(|r| restored_transport_for_record(&r.transport));
        let (driver, model, resume_session_id) = (plan.driver, plan.model, plan.resume_session_id);
        let (cols, rows) = (record.map(|r| r.cols), record.map(|r| r.rows));
        let transcript_path = record.and_then(|r| r.transcript_path.clone());

        let resumed = resume_session_id.is_some();
        if let Ok(tab) = Arc::clone(self)
            .create_tab_inner(CreateTabRequest {
                driver,
                transport,
                cwd: cwd.to_string_lossy().into_owned(),
                workspace_id: None,
                title: Some(title),
                model,
                initial_prompt: None,
                is_conductor: true,
                role: TabRole::Director,
                cols,
                rows,
                notify_tab_id: None,
                resume_session_id,
                fresh: false,
                auto_approve: None,
            })
            .await
            && resumed
            && let Some(tp) = transcript_path
        {
            self.seed_restored_transcript_path(&tab.id, tp);
        }
    }

    async fn restore_subdirectors(self: &Arc<Self>, cfg: &MuxConfigDto, saved: &PersistedMuxState) {
        let workspaces = self.list_workspaces_inner();
        for ws in workspaces {
            let ws_key = normalize_cwd_key(Path::new(&ws.cwd));
            let saved_live =
                find_saved_subdirector(saved, Some(ws.id.as_str()), &ws_key, normalize_cwd_key);
            let saved_hist =
                find_last_subdirector(saved, Some(ws.id.as_str()), &ws_key, normalize_cwd_key);
            if !cfg.subdirector.auto_start && saved_live.is_none() {
                continue;
            }
            let ws_cfg = cfg
                .workspaces
                .iter()
                .find(|s| s.id.as_deref() == Some(ws.id.as_str()))
                .or_else(|| {
                    cfg.workspaces
                        .iter()
                        .find(|s| normalize_cwd_key(Path::new(&s.cwd)) == ws_key)
                });
            let Some(plan) = plan_orchestrator_restore(
                OrchestratorDefaults {
                    auto_start: cfg.subdirector.auto_start,
                    override_driver: ws_cfg.and_then(|s| s.subdirector_driver),
                    override_model: ws_cfg.and_then(|s| s.subdirector_model.as_deref()),
                    global_driver: cfg.subdirector.driver,
                    global_model: cfg.subdirector.model.as_deref(),
                },
                saved_live,
                saved_hist,
            ) else {
                continue;
            };
            let record = plan.record;
            let title = record.map_or_else(|| "Sub-director".to_owned(), |r| r.title.clone());
            let transport = record.and_then(|r| restored_transport_for_record(&r.transport));
            let (driver, model, resume_session_id) =
                (plan.driver, plan.model, plan.resume_session_id);
            let (cols, rows) = (record.map(|r| r.cols), record.map(|r| r.rows));
            let transcript_path = record.and_then(|r| r.transcript_path.clone());

            let resumed = resume_session_id.is_some();
            if let Ok(tab) = Arc::clone(self)
                .create_tab_inner(CreateTabRequest {
                    driver,
                    transport,
                    cwd: ws.cwd,
                    workspace_id: Some(ws.id),
                    title: Some(title),
                    model,
                    initial_prompt: None,
                    is_conductor: false,
                    role: TabRole::Subdirector,
                    cols,
                    rows,
                    notify_tab_id: None,
                    resume_session_id,
                    fresh: false,
                    auto_approve: None,
                })
                .await
                && resumed
                && let Some(tp) = transcript_path
            {
                self.seed_restored_transcript_path(&tab.id, tp);
            }
        }
    }

    async fn restore_session_tabs(self: &Arc<Self>, saved: &PersistedMuxState) {
        let live_workspaces = self.list_workspaces_inner();
        let live_ws_ids: HashSet<String> = live_workspaces.iter().map(|ws| ws.id.clone()).collect();
        let ws_by_key: HashMap<String, String> = live_workspaces
            .into_iter()
            .map(|ws| (normalize_cwd_key(Path::new(&ws.cwd)), ws.id))
            .collect();
        for record in saved.tabs.iter().filter(|r| r.role == TabRole::Session) {
            if record.transport.is_acp() {
                continue;
            }
            let cwd_path = Path::new(&record.cwd);
            if !cwd_path.is_dir() {
                self.report_restore_failure(
                    record.workspace_id.as_deref(),
                    record,
                    &format!("directory no longer exists: {}", record.cwd),
                );
                continue;
            }
            let workspace_id = record
                .workspace_id
                .as_deref()
                .filter(|id| live_ws_ids.contains(*id))
                .map(str::to_owned)
                .or_else(|| {
                    record
                        .workspace_cwd
                        .as_deref()
                        .and_then(|wc| ws_by_key.get(&normalize_cwd_key(Path::new(wc))))
                        .cloned()
                })
                .or_else(|| ws_by_key.get(&normalize_cwd_key(cwd_path)).cloned());
            let resume_session_id = validate_resume_id(
                record.driver,
                record.cli_session_id.as_deref(),
                record.transcript_path.as_deref(),
            );
            let resumed = resume_session_id.is_some();
            match Arc::clone(self)
                .create_tab_inner(CreateTabRequest {
                    driver: record.driver,
                    transport: restored_transport_for_record(&record.transport),
                    cwd: record.cwd.clone(),
                    workspace_id: workspace_id.clone(),
                    title: Some(record.title.clone()),
                    model: record.model.clone(),
                    initial_prompt: None,
                    is_conductor: false,
                    role: TabRole::Session,
                    cols: Some(record.cols),
                    rows: Some(record.rows),
                    notify_tab_id: None,
                    resume_session_id,
                    fresh: false,
                    auto_approve: None,
                })
                .await
            {
                Ok(tab) => {
                    if resumed && let Some(tp) = record.transcript_path.clone() {
                        self.seed_restored_transcript_path(&tab.id, tp);
                    }
                    self.restore_tab_watchers(
                        &tab.id,
                        tab.workspace_id.as_deref(),
                        record.watched_by_subdirector,
                        record.watched_by_director,
                    );
                }
                Err(err) => {
                    self.report_restore_failure(workspace_id.as_deref(), record, &err.to_string());
                }
            }
        }
    }

    fn restore_tab_watchers(
        &self,
        tab_id: &str,
        workspace_id: Option<&str>,
        watched_by_subdirector: bool,
        watched_by_director: bool,
    ) {
        let mut guard = lock_unpoisoned(&self.state);
        let sub_id = workspace_id.and_then(|ws_id| {
            guard
                .tabs
                .values()
                .find(|t| {
                    t.dto.workspace_id.as_deref() == Some(ws_id)
                        && t.dto.effective_role() == TabRole::Subdirector
                        && is_entry_alive(t)
                })
                .map(|t| t.dto.id.clone())
        });
        let has_director = guard.tabs.get("tab_0").is_some_and(is_entry_alive);
        let Some(tab) = guard.tabs.get_mut(tab_id) else {
            return;
        };
        tab.persisted_watch.subdirector = watched_by_subdirector || sub_id.is_some();
        tab.persisted_watch.director = watched_by_director;
        if let Some(observer) = sub_id {
            register_tab_watch(&mut tab.watchers, tab_id, &observer, false);
        }
        if watched_by_director && has_director {
            register_tab_watch(&mut tab.watchers, tab_id, "tab_0", false);
        }
    }

    fn report_restore_failure(
        &self,
        workspace_id: Option<&str>,
        record: &PersistedTabRecord,
        reason: &str,
    ) {
        let (notify_enabled, _) = self.orchestrator_notify_config();
        let now_ms = now_unix_ms();
        let msg = format!(
            "[hrn-mux] failed to restore session \"{}\" [{}] ({}): {reason}",
            record.title,
            record.driver.as_str(),
            record.cwd
        );
        let emitted = {
            let mut guard = lock_unpoisoned(&self.state);
            let target_id = workspace_id
                .and_then(|ws_id| {
                    guard
                        .tabs
                        .values()
                        .find(|t| {
                            t.dto.workspace_id.as_deref() == Some(ws_id)
                                && t.dto.effective_role() == TabRole::Subdirector
                                && is_entry_alive(t)
                        })
                        .map(|t| t.dto.id.clone())
                })
                .or_else(|| {
                    guard
                        .tabs
                        .get("tab_0")
                        .filter(|t| is_entry_alive(t))
                        .map(|t| t.dto.id.clone())
                });
            let Some(observer_id) = target_id else {
                return;
            };
            let Some(observer) = guard.tabs.get_mut(&observer_id) else {
                return;
            };
            let entry = ChatTurnEntry {
                role: "system".to_owned(),
                text: msg.clone(),
                timestamp_ms: now_ms,
            };
            push_chat_entry(&mut observer.dto.chat_history, entry.clone());
            observer.dto.last_message = Some(preview_text(&msg, 300));
            observer.dto.updated_at_ms = now_ms;
            if notify_enabled {
                observer.inbox.enqueue(
                    PendingOrchestratorNotice {
                        source_tab_id: format!("restore:{}", record.title),
                        source_index: 0,
                        workspace_id: workspace_id.map(str::to_owned),
                        title: record.title.clone(),
                        driver: record.driver,
                        kind: NoticeKind::Error,
                        exit_code: None,
                        summary: Some(format!("failed to restore on daemon restart: {reason}")),
                    },
                    Instant::now(),
                );
            }
            (observer_id, entry, observer.snapshot_dto())
        };
        self.emit(MuxEvent::ChatMessage {
            tab_id: emitted.0,
            entry: emitted.1,
        });
        self.emit(MuxEvent::TabUpdated { tab: emitted.2 });
        if notify_enabled {
            self.inbox_notify.notify_waiters();
        }
    }

    fn seed_restored_transcript_path(&self, tab_id: &str, transcript_path: String) {
        let mut guard = lock_unpoisoned(&self.state);
        if let Some(tab) = guard.tabs.get_mut(tab_id)
            && tab.dto.transcript_path.is_none()
        {
            tab.dto.transcript_path = Some(transcript_path);
        }
    }

    fn capture_persisted_snapshot(&self) -> Option<(u64, PersistedMuxState)> {
        if self.shutting_down.load(Ordering::Acquire)
            || self.restoring_sessions.load(Ordering::Acquire)
        {
            return None;
        }
        let persist_enabled = lock_unpoisoned(&self.mux_config).persist_sessions;
        if !persist_enabled {
            return None;
        }
        let mut guard = lock_unpoisoned(&self.state);
        let live_ids: Vec<(usize, String)> = {
            let mut pairs: Vec<(usize, String)> = guard
                .tabs
                .values()
                .filter(|t| is_entry_alive(t) && !t.backing.is_acp())
                .map(|t| (t.dto.index, t.dto.id.clone()))
                .collect();
            pairs.sort_by_key(|(idx, _)| *idx);
            pairs
        };
        let mut records = Vec::with_capacity(live_ids.len());
        for (_, tid) in &live_ids {
            record_tab_history_locked(&mut guard, tid, false);
            if let Some(record) = build_persisted_record_locked(&guard, tid) {
                records.push(record);
            }
        }
        guard.persist_seq = guard.persist_seq.saturating_add(1);
        let seq = guard.persist_seq;
        let snapshot = PersistedMuxState {
            tabs: records,
            last_director: guard.last_director.clone(),
            last_subdirectors: guard.last_subdirectors.clone(),
            recent_closed: guard.recent_closed.clone(),
            ..PersistedMuxState::default()
        };
        Some((seq, snapshot))
    }

    fn persist_live_sessions(&self) {
        let Some((seq, snapshot)) = self.capture_persisted_snapshot() else {
            return;
        };
        self.persist.enqueue(seq, snapshot);
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            self.persist.drain_blocking(&self.data_dir);
            return;
        };
        if self
            .persist
            .flushing
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let persist = Arc::clone(&self.persist);
        let data_dir = self.data_dir.clone();
        drop(handle.spawn_blocking(move || {
            persist.drain_loop(&data_dir);
        }));
    }

    async fn flush_persisted_sessions(&self) {
        let persist = Arc::clone(&self.persist);
        let data_dir = self.data_dir.clone();
        let _ = tokio::task::spawn_blocking(move || {
            persist.drain_blocking(&data_dir);
        })
        .await;
    }

    async fn persist_live_sessions_flush(&self) {
        if let Some((seq, snapshot)) = self.capture_persisted_snapshot() {
            self.persist.enqueue(seq, snapshot);
        }
        self.flush_persisted_sessions().await;
    }

    fn get_mux_config_inner(&self) -> MuxConfigDto {
        let mut cfg = lock_unpoisoned(&self.mux_config).clone();
        cfg.detected_drivers = detect_available_drivers();
        cfg
    }

    fn update_mux_config_inner(&self, next: MuxConfigDto) -> Result<MuxConfigDto> {
        let mut next = normalize_mux_config(next);
        if next.persist_workspaces {
            let live = self.live_workspaces_snapshot();
            next.workspaces = merge_saved_workspaces(&live, &next.workspaces);
        }
        if let Some(path) = self.config_path.as_deref() {
            self.host.save_mux_config(path, &next)?;
        }
        let mut snapshot = {
            let mut guard = lock_unpoisoned(&self.mux_config);
            *guard = next;
            guard.clone()
        };
        if !snapshot.orchestrator_notify {
            let mut guard = lock_unpoisoned(&self.state);
            for tab in guard.tabs.values_mut() {
                tab.inbox.clear_pending();
            }
        }
        self.inbox_notify.notify_waiters();
        if snapshot.persist_sessions {
            self.persist_live_sessions();
        }
        snapshot.detected_drivers = detect_available_drivers();
        self.emit(MuxEvent::ConfigUpdated {
            config: Box::new(snapshot.clone()),
        });
        Ok(snapshot)
    }

    fn live_workspaces_snapshot(&self) -> Vec<WorkspaceDto> {
        let guard = lock_unpoisoned(&self.state);
        let mut list: Vec<WorkspaceDto> =
            guard.workspaces.values().map(|e| e.dto.clone()).collect();
        list.sort_by_key(|w| w.index);
        list
    }

    fn sync_saved_workspaces(&self) {
        let live = self.live_workspaces_snapshot();
        let updated = {
            let mut guard = lock_unpoisoned(&self.mux_config);
            if !guard.persist_workspaces {
                return;
            }
            guard.workspaces = merge_saved_workspaces(&live, &guard.workspaces);
            guard.clone()
        };
        if let Some(path) = self.config_path.as_deref() {
            let _ = self.host.save_mux_config(path, &updated);
        }
        let mut snapshot = updated;
        snapshot.detected_drivers = detect_available_drivers();
        self.emit(MuxEvent::ConfigUpdated {
            config: Box::new(snapshot),
        });
    }

    /// Record the bound loopback HTTP daemon address so newly spawned tabs receive exact
    /// `HRN_MUX_URL` and `HRN_HOOK_URL` endpoints.
    pub fn set_daemon_addr(&self, addr: SocketAddr) {
        *lock_unpoisoned(&self.daemon_addr) = Some(addr);
    }

    fn base_url(&self) -> Result<String> {
        let addr = *lock_unpoisoned(&self.daemon_addr);
        let addr = addr.ok_or_else(|| {
            HrnError::Internal("mux daemon address has not been initialized".to_owned())
        })?;
        Ok(format!("http://{addr}"))
    }

    /// Subscribe to the live broadcast stream of [`MuxEventEnvelope`] updates.
    pub fn subscribe_events(&self) -> broadcast::Receiver<MuxEventEnvelope> {
        self.mux_events.subscribe()
    }

    fn emit(&self, event: MuxEvent) {
        self.mux_events.emit(event, now_unix_ms());
    }

    /// Gracefully close every active tab in parallel and terminate all `ProcessJob`s during daemon
    /// shutdown so multi-tab teardown stays bounded by a single tab's grace period.
    pub async fn shutdown_all(self: &Arc<Self>) {
        // Persist live tabs BEFORE setting `shutting_down` and tearing down PTYs so `mux-sessions.json`
        // captures the exact live session set and shutdown teardown never clears it.
        self.persist_live_sessions_flush().await;
        self.shutting_down.store(true, Ordering::Release);
        self.dispatcher_cancel.cancel();
        self.inbox_notify.notify_waiters();
        self.tab_notify.notify_waiters();
        let tab_ids: Vec<String> = {
            let guard = lock_unpoisoned(&self.state);
            guard.tabs.keys().cloned().collect()
        };
        let mut set = tokio::task::JoinSet::new();
        for tab_id in tab_ids {
            let mgr = Arc::clone(self);
            set.spawn(async move {
                let _ = mgr.close_tab_inner(tab_id, TabCloseReason::Shutdown).await;
            });
        }
        while set.join_next().await.is_some() {}
    }

    fn list_workspaces_inner(&self) -> Vec<WorkspaceDto> {
        let stale: Vec<(String, PathBuf)> = {
            let guard = lock_unpoisoned(&self.state);
            guard
                .workspaces
                .iter()
                .filter(|(_, entry)| entry.git_checked_at.elapsed() >= GIT_BRANCH_CACHE_TTL)
                .map(|(id, entry)| (id.clone(), PathBuf::from(&entry.dto.cwd)))
                .collect()
        };
        let refreshed: Vec<(String, Option<String>)> = stale
            .into_iter()
            .map(|(id, cwd)| {
                let branch = detect_git_branch(&cwd);
                (id, branch)
            })
            .collect();
        let mut guard = lock_unpoisoned(&self.state);
        if !refreshed.is_empty() {
            let now = Instant::now();
            for (id, branch) in refreshed {
                if let Some(entry) = guard.workspaces.get_mut(&id) {
                    entry.dto.git_branch = branch;
                    entry.git_checked_at = now;
                }
            }
        }
        let mut list: Vec<WorkspaceDto> = guard
            .workspaces
            .values()
            .map(|entry| entry.dto.clone())
            .collect();
        list.sort_by_key(|w| w.index);
        list
    }

    fn create_workspace_inner(&self, req: &CreateWorkspaceRequest) -> Result<WorkspaceDto> {
        let cwd = PathBuf::from(&req.cwd);
        if !cwd.is_dir() {
            return Err(HrnError::Config(format!(
                "`cwd` is not a directory: {}",
                cwd.display()
            )));
        }
        let git_branch = detect_git_branch(&cwd);
        let dto = {
            let mut guard = lock_unpoisoned(&self.state);
            allocate_workspace_locked(&mut guard, &cwd, req.name.as_deref(), None, git_branch)?
        };
        self.emit(MuxEvent::WorkspaceCreated {
            workspace: dto.clone(),
        });
        self.sync_saved_workspaces();
        Ok(dto)
    }

    fn rename_workspace_inner(&self, workspace_id: &str, name: &str) -> Result<WorkspaceDto> {
        let trimmed = name.trim().to_owned();
        if trimmed.is_empty() {
            return Err(HrnError::Config(
                "workspace name cannot be empty".to_owned(),
            ));
        }
        let cwd = {
            let guard = lock_unpoisoned(&self.state);
            guard
                .workspaces
                .get(workspace_id)
                .map(|entry| PathBuf::from(&entry.dto.cwd))
                .ok_or_else(|| HrnError::NotFound(format!("unknown workspace `{workspace_id}`")))?
        };
        let git_branch = detect_git_branch(&cwd);
        let updated = {
            let mut guard = lock_unpoisoned(&self.state);
            let entry = guard
                .workspaces
                .get_mut(workspace_id)
                .ok_or_else(|| HrnError::NotFound(format!("unknown workspace `{workspace_id}`")))?;
            entry.dto.name = trimmed;
            entry.dto.git_branch = git_branch;
            entry.dto.updated_at_ms = now_unix_ms();
            entry.git_checked_at = Instant::now();
            entry.dto.clone()
        };
        self.emit(MuxEvent::WorkspaceUpdated {
            workspace: updated.clone(),
        });
        self.sync_saved_workspaces();
        Ok(updated)
    }

    async fn close_workspace_inner(self: Arc<Self>, workspace_id: String) -> Result<()> {
        let tab_ids: Vec<String> = {
            let guard = lock_unpoisoned(&self.state);
            if !guard.workspaces.contains_key(&workspace_id) {
                return Err(HrnError::NotFound(format!(
                    "unknown workspace `{workspace_id}`"
                )));
            }
            guard
                .tabs
                .values()
                .filter(|t| t.dto.workspace_id.as_deref() == Some(workspace_id.as_str()))
                .map(|t| t.dto.id.clone())
                .collect()
        };
        let mut set = tokio::task::JoinSet::new();
        for tab_id in tab_ids {
            let mgr = Arc::clone(&self);
            set.spawn(async move {
                let _ = mgr.close_tab_inner(tab_id, TabCloseReason::Shutdown).await;
            });
        }
        while set.join_next().await.is_some() {}

        let removed = {
            let mut guard = lock_unpoisoned(&self.state);
            guard.workspaces.remove(&workspace_id).is_some()
        };
        if removed {
            self.emit(MuxEvent::WorkspaceClosed { workspace_id });
            self.sync_saved_workspaces();
        }
        Ok(())
    }

    fn rename_tab_inner(&self, tab_id: &str, title: &str) -> Result<TabDto> {
        let trimmed = title.trim().to_owned();
        if trimmed.is_empty() {
            return Err(HrnError::Config("tab title cannot be empty".to_owned()));
        }
        let updated = {
            let mut guard = lock_unpoisoned(&self.state);
            let tab = guard
                .tabs
                .get_mut(tab_id)
                .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{tab_id}`")))?;
            tab.dto.title = trimmed;
            tab.dto.updated_at_ms = now_unix_ms();
            tab.snapshot_dto()
        };
        self.emit(MuxEvent::TabUpdated {
            tab: updated.clone(),
        });
        self.persist_live_sessions();
        Ok(updated)
    }

    fn validate_requested_workspace(
        &self,
        requested: Option<&str>,
        is_director: bool,
    ) -> Result<Option<WorkspaceBinding>> {
        if is_director {
            return Ok(None);
        }
        let Some(ws_id) = requested.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(None);
        };
        let guard = lock_unpoisoned(&self.state);
        let entry = guard
            .workspaces
            .get(ws_id)
            .ok_or_else(|| HrnError::NotFound(format!("unknown workspace `{ws_id}`")))?;
        Ok(Some(WorkspaceBinding {
            id: entry.dto.id.clone(),
            name: entry.dto.name.clone(),
            ws_token: entry.ws_token.clone(),
        }))
    }

    fn resolve_or_create_workspace_binding(
        &self,
        explicit_ws: Option<WorkspaceBinding>,
        cwd: &Path,
    ) -> Result<WorkspaceBinding> {
        if let Some(binding) = explicit_ws {
            return Ok(binding);
        }
        let target_key = normalize_cwd_key(cwd);
        let existing = {
            let guard = lock_unpoisoned(&self.state);
            guard
                .workspaces
                .values()
                .filter(|entry| normalize_cwd_key(Path::new(&entry.dto.cwd)) == target_key)
                .min_by_key(|entry| entry.dto.index)
                .map(|entry| WorkspaceBinding {
                    id: entry.dto.id.clone(),
                    name: entry.dto.name.clone(),
                    ws_token: entry.ws_token.clone(),
                })
        };
        if let Some(binding) = existing {
            return Ok(binding);
        }
        let git_branch = detect_git_branch(cwd);
        let (binding, created) = {
            let mut guard = lock_unpoisoned(&self.state);
            let existing = guard
                .workspaces
                .values()
                .filter(|entry| normalize_cwd_key(Path::new(&entry.dto.cwd)) == target_key)
                .min_by_key(|entry| entry.dto.index)
                .map(|entry| WorkspaceBinding {
                    id: entry.dto.id.clone(),
                    name: entry.dto.name.clone(),
                    ws_token: entry.ws_token.clone(),
                });
            if let Some(binding) = existing {
                (binding, None)
            } else {
                let dto = allocate_workspace_locked(&mut guard, cwd, None, None, git_branch)?;
                let ws_token = guard
                    .workspaces
                    .get(&dto.id)
                    .map(|e| e.ws_token.clone())
                    .unwrap_or_default();
                let binding = WorkspaceBinding {
                    id: dto.id.clone(),
                    name: dto.name.clone(),
                    ws_token,
                };
                (binding, Some(dto))
            }
        };
        if let Some(workspace) = created {
            self.emit(MuxEvent::WorkspaceCreated { workspace });
            self.sync_saved_workspaces();
        }
        Ok(binding)
    }

    fn prepare_tab_creation(
        self: &Arc<Self>,
        req: &CreateTabRequest,
        cwd: &Path,
    ) -> Result<PreparedTabCreation> {
        let tab_role = req.effective_role();
        let is_director = tab_role == TabRole::Director;
        let explicit_ws =
            self.validate_requested_workspace(req.workspace_id.as_deref(), is_director)?;
        if is_director {
            if let Some(dto) = self.existing_alive_director() {
                return Ok(PreparedTabCreation::ExistingAlive(Box::new(dto)));
            }
            if self.has_tab("tab_0") {
                return Ok(PreparedTabCreation::RestartDead("tab_0".to_owned()));
            }
            return Ok(PreparedTabCreation::SpawnNew(None));
        }
        let ws_binding = self.resolve_or_create_workspace_binding(explicit_ws, cwd)?;
        if tab_role == TabRole::Subdirector {
            if let Some(dto) = self.existing_alive_subdirector(&ws_binding.id) {
                return Ok(PreparedTabCreation::ExistingAlive(Box::new(dto)));
            }
            if let Some(dead_id) = self.existing_dead_subdirector_id(&ws_binding.id) {
                return Ok(PreparedTabCreation::RestartDead(dead_id));
            }
        }
        Ok(PreparedTabCreation::SpawnNew(Some(ws_binding)))
    }

    fn lookup_orchestrator_history(
        &self,
        role: TabRole,
        driver: AgentDriverKind,
        ws_binding: Option<&WorkspaceBinding>,
    ) -> Option<PersistedTabRecord> {
        let guard = lock_unpoisoned(&self.state);
        match role {
            TabRole::Director => guard
                .last_director
                .as_ref()
                .filter(|r| r.driver == driver)
                .cloned(),
            TabRole::Subdirector => {
                let ws_id = ws_binding.map(|w| w.id.as_str())?;
                let ws_cwd = guard.workspaces.get(ws_id)?.dto.cwd.as_str();
                let ws_key = normalize_cwd_key(Path::new(ws_cwd));
                guard
                    .last_subdirectors
                    .iter()
                    .find(|r| {
                        r.driver == driver
                            && record_matches_workspace(r, Some(ws_id), &ws_key, &normalize_cwd_key)
                    })
                    .cloned()
            }
            TabRole::Session => None,
        }
    }

    fn resolve_initial_tab_cwd(&self, req: &CreateTabRequest) -> Result<PathBuf> {
        let trimmed = req.cwd.trim();
        let cwd = if trimmed.is_empty() && req.effective_role() == TabRole::Director {
            let saved_dir = if req.fresh {
                None
            } else {
                let guard = lock_unpoisoned(&self.state);
                guard
                    .last_director
                    .as_ref()
                    .map(|r| PathBuf::from(&r.cwd))
                    .filter(|p| p.is_dir())
            };
            match saved_dir {
                Some(dir) => dir,
                None => std::env::current_dir().map_err(|e| {
                    HrnError::Config(format!("failed to determine current directory: {e}"))
                })?,
            }
        } else {
            PathBuf::from(&req.cwd)
        };
        if !cwd.is_dir() {
            return Err(HrnError::Config(format!(
                "`cwd` is not a directory: {}",
                cwd.display()
            )));
        }
        Ok(cwd)
    }

    fn validate_notify_observer(
        &self,
        observer_id: Option<&str>,
        scope_workspace: Option<&str>,
    ) -> Result<Option<String>> {
        let Some(observer) = observer_id.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(None);
        };
        let guard = lock_unpoisoned(&self.state);
        let tab = guard
            .tabs
            .get(observer)
            .ok_or_else(|| HrnError::NotFound(format!("unknown notify tab `{observer}`")))?;
        let role = tab.dto.effective_role();
        if let Some(ws_id) = scope_workspace {
            if role != TabRole::Subdirector || tab.dto.workspace_id.as_deref() != Some(ws_id) {
                return Err(HrnError::Auth(format!(
                    "workspace `{ws_id}` cannot register notifications for tab `{observer}`"
                )));
            }
        } else if !matches!(role, TabRole::Director | TabRole::Subdirector) {
            return Err(HrnError::Config(format!(
                "notify target `{observer}` must be a Director or Sub-director"
            )));
        }
        Ok(Some(observer.to_owned()))
    }

    fn resolve_create_tab_resume(
        &self,
        req: &CreateTabRequest,
        tab_role: TabRole,
        ws_binding: Option<&WorkspaceBinding>,
        cwd: &mut PathBuf,
    ) -> (Option<String>, Option<String>, Option<String>) {
        let mut model = req.model.clone();
        let mut auto_transcript_path = None;
        let resume_session_id = if req.fresh {
            None
        } else if let Some(explicit) =
            normalize_resume_session_id(req.driver, req.resume_session_id.as_deref())
        {
            Some(explicit)
        } else if matches!(tab_role, TabRole::Director | TabRole::Subdirector) {
            self.lookup_orchestrator_history(tab_role, req.driver, ws_binding)
                .and_then(|saved| {
                    let sid = validate_resume_id(
                        req.driver,
                        saved.cli_session_id.as_deref(),
                        saved.transcript_path.as_deref(),
                    )?;
                    auto_transcript_path = saved.transcript_path;
                    if model.is_none() {
                        model = saved.model;
                    }
                    if tab_role == TabRole::Director {
                        let saved_cwd = PathBuf::from(&saved.cwd);
                        if saved_cwd.is_dir() {
                            *cwd = saved_cwd;
                        }
                    }
                    Some(sid)
                })
        } else {
            None
        };
        (resume_session_id, model, auto_transcript_path)
    }

    async fn restart_dead_orchestrator_tab(
        self: Arc<Self>,
        dead_id: String,
        req: CreateTabRequest,
        notify_observer: Option<String>,
    ) -> Result<TabDto> {
        crate::attachments::remove_tab_dir(&self.data_dir, &dead_id);
        let dto = Arc::clone(&self)
            .restart_tab_inner(
                dead_id,
                RestartTabRequest {
                    fresh: req.fresh,
                    resume_session_id: req.resume_session_id,
                    driver: Some(req.driver),
                    model: req.model,
                    cols: req.cols,
                    rows: req.rows,
                },
            )
            .await?;
        self.spawn_initial_prompt_if_any(dto.id.clone(), req.initial_prompt, notify_observer);
        Ok(dto)
    }

    fn ensure_native_hrn_model_configured(
        &self,
        driver: AgentDriverKind,
        requested_model: Option<&str>,
    ) -> Result<()> {
        if driver != AgentDriverKind::Hrn {
            return Ok(());
        }
        let models = self.current_runtime().llm().models();
        let has_default = models.iter().any(|m| m.default);
        let has_requested = requested_model
            .map(str::trim)
            .filter(|m| !m.is_empty())
            .is_some_and(|_| !models.is_empty());
        if has_default || has_requested {
            return Ok(());
        }
        Err(HrnError::Config(
            "no native LLM provider configured (missing [roles].default in config.toml) · \
             run `hrn login` to enable native `hrn` tabs, or open an `agy`/`claude`/`codex`/`shell` tab"
                .to_owned(),
        ))
    }

    #[expect(
        clippy::too_many_lines,
        reason = "validates workspace, enforces limits and session lease, spawns PTY, and registers tab"
    )]
    async fn create_tab_inner(self: Arc<Self>, req: CreateTabRequest) -> Result<TabDto> {
        self.ensure_notification_dispatcher();
        let mut cwd = self.resolve_initial_tab_cwd(&req)?;
        let notify_observer = self.validate_notify_observer(req.notify_tab_id.as_deref(), None)?;
        let tab_role = req.effective_role();
        let is_director = tab_role == TabRole::Director;
        let ws_binding = match self.prepare_tab_creation(&req, &cwd)? {
            PreparedTabCreation::SpawnNew(binding) => binding,
            PreparedTabCreation::ExistingAlive(existing) => {
                let existing = *existing;
                self.spawn_initial_prompt_if_any(
                    existing.id.clone(),
                    req.initial_prompt,
                    notify_observer,
                );
                return Ok(existing);
            }
            PreparedTabCreation::RestartDead(dead_id) => {
                return self
                    .restart_dead_orchestrator_tab(dead_id, req, notify_observer)
                    .await;
            }
        };
        let _reservation = self
            .enforce_tab_limits(tab_role, ws_binding.as_ref())
            .await?;
        self.ensure_native_hrn_model_configured(req.driver, req.model.as_deref())?;

        let base_url = self.base_url()?;
        let hook_token = generate_token()?;
        let tab_token = generate_token()?;
        let (tab_id, index) = self.allocate_tab_slot(is_director);
        let pane_id = format!("pane_{tab_id}");
        let cols = req.cols.unwrap_or(120).max(20);
        let rows = req.rows.unwrap_or(36).max(6);
        let launch_role = self.build_tab_role(
            tab_role,
            ws_binding.as_ref(),
            &tab_id,
            &tab_token,
            &base_url,
        )?;
        let (resume_session_id, model, auto_transcript_path) =
            self.resolve_create_tab_resume(&req, tab_role, ws_binding.as_ref(), &mut cwd);
        if let Some(ref sid) = resume_session_id {
            let conflict = {
                let guard = lock_unpoisoned(&self.state);
                find_live_session_id_owner(&guard, req.driver, sid, None)
            };
            if let Some(owner) = conflict {
                self.rollback_tab_slot(is_director, index);
                return Err(session_lease_conflict_error(sid, &owner));
            }
        }
        let mut tool_publication = self
            .ensure_tool_bridge()
            .and_then(|b| b.publish_tab(&tab_id, cwd.clone(), false).ok());
        let requested_transport = req.transport.clone();
        let target_transport = requested_transport
            .clone()
            .unwrap_or_else(|| default_transport_for_driver(req.driver));
        let mut codex_fallback_warning: Option<String> = None;
        if let TabTransport::Structured { protocol } = target_transport {
            match self
                .try_create_structured_tab(
                    StructuredTabCreateCtx {
                        tab_id: tab_id.clone(),
                        index,
                        pane_id: pane_id.clone(),
                        protocol,
                        driver: req.driver,
                        cwd: cwd.clone(),
                        workspace_id: ws_binding.as_ref().map(|w| w.id.clone()),
                        title: req.title.clone(),
                        model: model.clone(),
                        role: tab_role,
                        launch_role: launch_role.clone(),
                        cols,
                        rows,
                        hook_token: hook_token.clone(),
                        tab_token: tab_token.clone(),
                        resume_session_id: resume_session_id.clone(),
                        auto_transcript_path: auto_transcript_path.clone(),
                        initial_prompt: req.initial_prompt.clone(),
                        notify_observer: notify_observer.clone(),
                    },
                    &mut tool_publication,
                )
                .await
            {
                Ok(dto) => return Ok(dto),
                Err(err)
                    if requested_transport.is_none()
                        && protocol == StructuredProtocol::CodexAppServer =>
                {
                    codex_fallback_warning = Some(format!(
                        "Codex app-server unavailable ({err}); fell back to ConPTY transport"
                    ));
                }
                Err(err) => {
                    self.rollback_tab_slot(is_director, index);
                    return Err(err);
                }
            }
        }
        let auto_approve = req
            .auto_approve
            .unwrap_or_else(|| lock_unpoisoned(&self.mux_config).auto_approve);
        let (job, pane, cleanup_guards) = match spawn_tab_pane_and_job(TabSpawnSpec {
            tab_id: &tab_id,
            driver: req.driver,
            cwd: &cwd,
            model: model.clone(),
            auto_approve,
            resume_session_id: resume_session_id.clone(),
            cols,
            rows,
            base_url: &base_url,
            hook_token: &hook_token,
            tool_sock: tool_publication.as_ref().map(TabToolPublication::sock),
            role: launch_role,
        }) {
            Ok(spawned) => spawned,
            Err(err) => {
                self.rollback_tab_slot(is_director, index);
                return Err(err);
            }
        };

        let has_initial_prompt = req
            .initial_prompt
            .as_deref()
            .is_some_and(|p| !p.trim().is_empty());
        let mut dto = build_initial_tab_dto(InitialTabDtoSpec {
            tab_id: &tab_id,
            index,
            workspace_id: ws_binding.map(|w| w.id),
            title: req.title.as_deref(),
            driver: req.driver,
            transport: TabTransport::Pty,
            cwd: &cwd,
            pane_id: &pane_id,
            role: tab_role,
            initial_status: TabStatus::Starting,
            model,
            cli_session_id: resume_session_id,
            cols,
            rows,
        });
        if dto.cli_session_id.is_some() && auto_transcript_path.is_some() {
            dto.transcript_path = auto_transcript_path;
        }
        if let Some(warning) = codex_fallback_warning {
            let env = self.append_tab_event(
                &tab_id,
                EventMeta::default(),
                TabEvent::Diagnostic {
                    severity: DiagnosticSeverity::Warning,
                    message: warning,
                    artifact: None,
                },
            );
            dto.last_seq = env.seq;
        }
        let entry = self.build_tab_entry(
            dto.clone(),
            cwd,
            Arc::clone(&pane),
            job,
            hook_token,
            tab_token,
            cleanup_guards,
            tool_publication,
            has_initial_prompt,
            notify_observer.as_deref(),
            auto_approve,
        );
        self.register_spawned_tab(pane_id, pane, tab_id, entry, &dto, req.initial_prompt);
        Ok(dto)
    }

    #[expect(
        clippy::too_many_lines,
        reason = "spawns structured backend, builds VirtualPane/runtime, registers watchers, and broadcasts creation"
    )]
    async fn try_create_structured_tab(
        self: &Arc<Self>,
        ctx: StructuredTabCreateCtx,
        tool_publication: &mut Option<TabToolPublication>,
    ) -> Result<TabDto> {
        let artifacts_dir = self.data_dir.join("mux-artifacts").join(&ctx.tab_id);
        let extra_env = build_structured_tab_env(
            ctx.driver,
            &ctx.launch_role,
            tool_publication.as_ref().map(TabToolPublication::sock),
            &artifacts_dir,
        );
        let system_prompt = system_prompt_for_role(&ctx.launch_role);
        let job = Arc::new(ProcessJob::new()?);
        let worker_id = self.structured_worker_seq.fetch_add(1, Ordering::Relaxed);
        let (session, updates_rx) = spawn_structured_session(
            StructuredSpawnSpec {
                worker_id,
                protocol: ctx.protocol,
                cwd: &ctx.cwd,
                data_dir: &self.data_dir,
                model: ctx.model.as_deref(),
                system_prompt: Some(&system_prompt),
                resume_session_id: ctx.resume_session_id.as_deref(),
                extra_env,
                host: self.host.as_ref(),
            },
            &job,
        )
        .await?;

        let pane = Arc::new(VirtualPane::new(ctx.cols, ctx.rows));
        let runtime = Arc::new(StructuredTabRuntime::new(Arc::clone(&session), 1));
        let has_initial_prompt = ctx
            .initial_prompt
            .as_deref()
            .is_some_and(|p| !p.trim().is_empty());
        let caps = session.capabilities();
        let resolved_sid = session.cli_session_id().or(ctx.resume_session_id);
        let resolved_model = session.model().or(ctx.model);
        let mut dto = build_initial_tab_dto(InitialTabDtoSpec {
            tab_id: &ctx.tab_id,
            index: ctx.index,
            workspace_id: ctx.workspace_id,
            title: ctx.title.as_deref(),
            driver: ctx.driver,
            transport: TabTransport::Structured {
                protocol: ctx.protocol,
            },
            cwd: &ctx.cwd,
            pane_id: &ctx.pane_id,
            role: ctx.role,
            initial_status: TabStatus::Idle,
            model: resolved_model,
            cli_session_id: resolved_sid,
            cols: ctx.cols,
            rows: ctx.rows,
        });
        dto.capabilities = Some(caps);
        dto.last_seq = self.last_tab_event_seq(&ctx.tab_id);
        if dto.cli_session_id.is_some() && ctx.auto_transcript_path.is_some() {
            dto.transcript_path = ctx.auto_transcript_path;
        }

        let mut watchers = HashMap::new();
        if let Some(observer) = ctx.notify_observer.as_deref() {
            register_tab_watch(&mut watchers, &dto.id, observer, has_initial_prompt);
        }
        let loop_handle = tokio::spawn(run_structured_tab_loop(
            Arc::clone(self),
            ctx.tab_id.clone(),
            Arc::clone(&runtime),
            Arc::clone(&pane),
            artifacts_dir.clone(),
            updates_rx,
        ));
        let entry = TabEntry {
            dto: dto.clone(),
            cwd: ctx.cwd,
            backing: TabBacking::Structured {
                pane: Arc::clone(&pane),
                job,
                runtime,
            },
            pane_gen: 1,
            hook_token: ctx.hook_token,
            tab_token: ctx.tab_token,
            artifacts_dir,
            cleanup_guards: Vec::new(),
            tool_publication: tool_publication.take(),
            exit_watcher: Some(loop_handle),
            ready_watcher: None,
            prompt_count: 0,
            initial_prompt_pending: has_initial_prompt,
            seen_hook: false,
            agy_waiting_background: false,
            pending_turn_done: None,
            auto_approve: false,
            pending_pty_approval_id: None,
            queued_notify: HashMap::new(),
            watchers,
            persisted_watch: PersistedWatchRoles::default(),
            inbox: OrchestratorInbox::default(),
            sub_seq: 0,
            subagents: HashMap::new(),
            sub_order: Vec::new(),
        };
        {
            let mut guard = lock_unpoisoned(&self.state);
            guard
                .panes
                .insert(ctx.pane_id, PaneHandle::Virtual(Arc::clone(&pane)));
            guard.tabs.insert(ctx.tab_id.clone(), entry);
            if dto.effective_role() == TabRole::Subdirector
                && let Some(ws_id) = dto.workspace_id.as_deref()
            {
                for other in guard.tabs.values_mut() {
                    if other.dto.effective_role() == TabRole::Session
                        && other.dto.workspace_id.as_deref() == Some(ws_id)
                        && other.persisted_watch.subdirector
                        && is_entry_alive(other)
                    {
                        register_tab_watch(&mut other.watchers, &other.dto.id, &ctx.tab_id, false);
                    }
                }
            }
            record_tab_history_locked(&mut guard, &ctx.tab_id, false);
        }
        self.emit(MuxEvent::TabCreated { tab: dto.clone() });
        self.persist_live_sessions();
        self.tab_notify.notify_waiters();
        self.spawn_initial_prompt_if_any(ctx.tab_id, ctx.initial_prompt, None);
        Ok(dto)
    }

    fn register_spawned_tab(
        self: &Arc<Self>,
        pane_id: String,
        pane: Arc<PtyPane>,
        tab_id: String,
        entry: TabEntry,
        dto: &TabDto,
        initial_prompt: Option<String>,
    ) {
        {
            let mut guard = lock_unpoisoned(&self.state);
            guard.panes.insert(pane_id, PaneHandle::Pty(pane));
            guard.tabs.insert(tab_id.clone(), entry);
            // When a workspace Sub-director launches on demand, re-attach it (exit/error/input
            // notices only, `arm_turn_done: false`) to any live L1 sessions in the same workspace
            // that were previously watched across a restart.
            if dto.effective_role() == TabRole::Subdirector
                && let Some(ws_id) = dto.workspace_id.as_deref()
            {
                for other in guard.tabs.values_mut() {
                    if other.dto.effective_role() == TabRole::Session
                        && other.dto.workspace_id.as_deref() == Some(ws_id)
                        && other.persisted_watch.subdirector
                        && is_entry_alive(other)
                    {
                        register_tab_watch(&mut other.watchers, &other.dto.id, &tab_id, false);
                    }
                }
            }
            record_tab_history_locked(&mut guard, &tab_id, false);
        }
        self.emit(MuxEvent::TabCreated { tab: dto.clone() });
        self.persist_live_sessions();
        self.tab_notify.notify_waiters();
        self.spawn_initial_prompt_if_any(tab_id, initial_prompt, None);
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "internal constructor assembling owned fields for TabEntry"
    )]
    fn build_tab_entry(
        self: &Arc<Self>,
        dto: TabDto,
        cwd: PathBuf,
        pane: Arc<PtyPane>,
        job: Arc<ProcessJob>,
        hook_token: String,
        tab_token: String,
        cleanup_guards: Vec<CleanupGuard>,
        tool_publication: Option<TabToolPublication>,
        initial_prompt_pending: bool,
        notify_observer: Option<&str>,
        auto_approve: bool,
    ) -> TabEntry {
        let mut watchers = HashMap::new();
        if let Some(observer) = notify_observer {
            register_tab_watch(&mut watchers, &dto.id, observer, initial_prompt_pending);
        }
        let tab_id = dto.id.clone();
        let driver = dto.driver;
        TabEntry {
            dto,
            cwd,
            backing: TabBacking::Pty {
                pane: Arc::clone(&pane),
                job,
            },
            pane_gen: 1,
            hook_token,
            tab_token,
            artifacts_dir: self.data_dir.join("mux-artifacts").join(&tab_id),
            cleanup_guards,
            tool_publication,
            exit_watcher: Some(spawn_pane_exit_watcher(
                Arc::clone(self),
                tab_id.clone(),
                Arc::clone(&pane),
            )),
            ready_watcher: Some(spawn_tab_status_watcher(
                Arc::clone(self),
                tab_id,
                driver,
                pane,
            )),
            prompt_count: 0,
            initial_prompt_pending,
            seen_hook: false,
            agy_waiting_background: false,
            pending_turn_done: None,
            auto_approve,
            pending_pty_approval_id: None,
            queued_notify: HashMap::new(),
            watchers,
            persisted_watch: PersistedWatchRoles::default(),
            inbox: OrchestratorInbox::default(),
            sub_seq: 0,
            subagents: HashMap::new(),
            sub_order: Vec::new(),
        }
    }

    fn has_tab(&self, tab_id: &str) -> bool {
        let guard = lock_unpoisoned(&self.state);
        guard.tabs.contains_key(tab_id)
    }

    fn existing_alive_director(&self) -> Option<TabDto> {
        let guard = lock_unpoisoned(&self.state);
        guard
            .tabs
            .get("tab_0")
            .filter(|t| is_entry_alive(t))
            .map(TabEntry::snapshot_dto)
    }

    fn existing_alive_subdirector(&self, workspace_id: &str) -> Option<TabDto> {
        let guard = lock_unpoisoned(&self.state);
        guard
            .tabs
            .values()
            .find(|t| {
                t.dto.workspace_id.as_deref() == Some(workspace_id)
                    && t.dto.effective_role() == TabRole::Subdirector
                    && is_entry_alive(t)
            })
            .map(TabEntry::snapshot_dto)
    }

    fn existing_dead_subdirector_id(&self, workspace_id: &str) -> Option<String> {
        let guard = lock_unpoisoned(&self.state);
        guard
            .tabs
            .values()
            .find(|t| {
                t.dto.workspace_id.as_deref() == Some(workspace_id)
                    && t.dto.effective_role() == TabRole::Subdirector
                    && !is_entry_alive(t)
            })
            .map(|t| t.dto.id.clone())
    }

    fn allocate_tab_slot(&self, is_director: bool) -> (String, usize) {
        let slot = if is_director {
            ("tab_0".to_owned(), 0)
        } else {
            let mut guard = lock_unpoisoned(&self.state);
            let idx = guard.next_tab_index;
            guard.next_tab_index = idx.saturating_add(1);
            (format!("tab_{idx}"), idx)
        };
        crate::attachments::remove_tab_dir(&self.data_dir, &slot.0);
        slot
    }

    fn rollback_tab_slot(&self, is_director: bool, index: usize) {
        if !is_director {
            let mut guard = lock_unpoisoned(&self.state);
            if guard.next_tab_index == index.saturating_add(1) {
                guard.next_tab_index = index;
            }
        }
    }

    fn build_tab_role(
        &self,
        role: TabRole,
        ws_binding: Option<&WorkspaceBinding>,
        tab_id: &str,
        tab_token: &str,
        base_url: &str,
    ) -> Result<TabLaunchRole> {
        match role {
            TabRole::Director => Ok(TabLaunchRole::Director {
                tab_id: tab_id.to_owned(),
                tab_token: tab_token.to_owned(),
                mux_url: base_url.to_owned(),
                admin_token: self.admin_token.clone(),
            }),
            TabRole::Subdirector => {
                let ws = ws_binding.ok_or_else(|| {
                    HrnError::Config("sub-director requires a target workspace".to_owned())
                })?;
                Ok(TabLaunchRole::Subdirector {
                    tab_id: tab_id.to_owned(),
                    tab_token: tab_token.to_owned(),
                    workspace_id: ws.id.clone(),
                    workspace_name: ws.name.clone(),
                    ws_token: ws.ws_token.clone(),
                    mux_url: base_url.to_owned(),
                })
            }
            TabRole::Session => Ok(TabLaunchRole::Main {
                tab_id: tab_id.to_owned(),
                tab_token: tab_token.to_owned(),
                workspace_id: ws_binding.map(|w| w.id.clone()),
                mux_url: base_url.to_owned(),
            }),
        }
    }

    fn spawn_initial_prompt_if_any(
        self: &Arc<Self>,
        tab_id: String,
        initial_prompt: Option<String>,
        notify_tab_id: Option<String>,
    ) {
        if let Some(prompt) = initial_prompt
            .map(|p| p.trim().to_owned())
            .filter(|p| !p.is_empty())
        {
            let mgr = Arc::clone(self);
            tokio::spawn(async move {
                wait_for_tab_ready(&mgr, &tab_id).await;
                let res = mgr
                    .send_prompt_inner(
                        tab_id.clone(),
                        SendPromptRequest {
                            prompt,
                            notify_tab_id,
                            client_msg_id: None,
                            mode: hrn_edge_ipc::PromptMode::Queue,
                            attachments: Vec::new(),
                        },
                    )
                    .await;
                if res.is_err() {
                    let mut guard = lock_unpoisoned(&mgr.state);
                    if let Some(tab) = guard.tabs.get_mut(&tab_id) {
                        tab.initial_prompt_pending = false;
                    }
                    drop(guard);
                    mgr.tab_notify.notify_waiters();
                }
            });
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "dispatches prompt across PTY, external ACP, and structured tab backings with state rollback"
    )]
    async fn dispatch_prompt(
        &self,
        tab_id: String,
        source: PromptSource,
    ) -> Result<Option<SendPromptResponse>> {
        enum PromptDispatch {
            Pty {
                driver: AgentDriverKind,
                cwd: PathBuf,
                pane: Arc<PtyPane>,
                cli_session_id: Option<String>,
                use_codex_queue: bool,
            },
            Acp {
                pane: Arc<VirtualPane>,
                control_tx: mpsc::UnboundedSender<AcpDaemonMessage>,
            },
            Structured {
                runtime: Arc<StructuredTabRuntime>,
                client_msg_id: Option<String>,
                images: Vec<hrn_edge_ipc::PromptImage>,
            },
        }
        enum Locked {
            Dispatch(PromptDispatch, TabDto, Option<ChatTurnEntry>, String),
            Queued(SendPromptResponse, TabDto, bool),
            Changed(TabDto),
            Failed(TabDto, HrnError),
        }

        let request = match source {
            PromptSource::Request(req) => {
                let prompt = hrn_edge_ipc::neutralize_image_markers(req.prompt.trim()).into_owned();
                if prompt.is_empty() && req.attachments.is_empty() {
                    return Err(HrnError::Config("prompt cannot be empty".to_owned()));
                }
                crate::attachments::resolve(&self.data_dir, &tab_id, &req.attachments)?;
                let notify = self.validate_notify_observer(req.notify_tab_id.as_deref(), None)?;
                Some(PromptParts {
                    prompt,
                    client_msg_id: req.client_msg_id,
                    notify,
                    mode: req.mode,
                    attachments: req.attachments,
                })
            }
            PromptSource::Drain => None,
        };
        let locked = {
            let mut guard = lock_unpoisoned(&self.state);
            let tab = guard
                .tabs
                .get_mut(&tab_id)
                .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{tab_id}`")))?;
            let parts = match request {
                None => match take_queued(tab) {
                    QueueTake::Next(parts) => Some(Ok(parts)),
                    QueueTake::Empty => return Ok(None),
                    QueueTake::Dropped => None,
                },
                Some(parts) => {
                    if !tab.backing.is_alive() {
                        tab.initial_prompt_pending = false;
                        return Err(HrnError::InvalidState(format!(
                            "tab `{tab_id}` has already exited"
                        )));
                    }
                    if let Some(rt) = tab.backing.as_structured()
                        && let Some(cid) = parts.client_msg_id.as_deref()
                        && rt.record_client_msg_id(cid)
                    {
                        return Ok(Some(response_for_known_client_msg(tab, cid)));
                    }
                    match enqueue_if_busy(tab, parts) {
                        Enqueue::SendNow(parts) => Some(Ok(parts)),
                        Enqueue::Queued {
                            response,
                            interrupt,
                        } => {
                            tab.initial_prompt_pending = false;
                            Some(Err(Locked::Queued(response, tab.snapshot_dto(), interrupt)))
                        }
                    }
                }
            };
            match parts {
                None => Locked::Changed(tab.snapshot_dto()),
                Some(Err(queued)) => queued,
                Some(Ok(parts)) => 'arm: {
                    let PromptParts {
                        prompt,
                        client_msg_id,
                        notify,
                        attachments,
                        ..
                    } = parts;
                    let images =
                        match crate::attachments::resolve(&self.data_dir, &tab_id, &attachments) {
                            Ok(images) => images,
                            Err(err) => {
                                tab.dto.updated_at_ms = now_unix_ms();
                                tab.dto.last_message = Some(format!("prompt not sent: {err}"));
                                break 'arm Locked::Failed(tab.snapshot_dto(), err);
                            }
                        };
                    let marked = hrn_edge_ipc::prompt_with_image_markers(&prompt, &images);
                    tab.initial_prompt_pending = false;
                    tab.agy_waiting_background = false;
                    tab.pending_turn_done = None;
                    if let Some(observer) = notify.as_deref() {
                        register_tab_watch(&mut tab.watchers, &tab_id, observer, true);
                    }
                    let use_queue = tab.prompt_count > 0;
                    tab.prompt_count = tab.prompt_count.saturating_add(1);
                    if tab.dto.driver != AgentDriverKind::Shell {
                        tab.dto.status = TabStatus::Working;
                    }
                    tab.dto.updated_at_ms = now_unix_ms();
                    let entry = if tab.backing.is_structured() {
                        None
                    } else {
                        let e = ChatTurnEntry {
                            role: "user".to_owned(),
                            text: marked.clone(),
                            timestamp_ms: tab.dto.updated_at_ms,
                        };
                        push_chat_entry(&mut tab.dto.chat_history, e.clone());
                        Some(e)
                    };
                    let dispatch = match &tab.backing {
                        TabBacking::Pty { pane, .. } => PromptDispatch::Pty {
                            driver: tab.dto.driver,
                            cwd: tab.cwd.clone(),
                            pane: Arc::clone(pane),
                            cli_session_id: tab.dto.cli_session_id.clone(),
                            use_codex_queue: use_queue && images.is_empty(),
                        },
                        TabBacking::ExternalAcp {
                            pane, control_tx, ..
                        } => PromptDispatch::Acp {
                            pane: Arc::clone(pane),
                            control_tx: control_tx.clone(),
                        },
                        TabBacking::Structured { runtime, .. } => PromptDispatch::Structured {
                            runtime: Arc::clone(runtime),
                            client_msg_id,
                            images,
                        },
                    };
                    let snap = tab.snapshot_dto();
                    let _ = cancel_pending_turn_done_locked(&mut guard, &tab_id);
                    let text = if matches!(dispatch, PromptDispatch::Structured { .. }) {
                        prompt
                    } else {
                        marked
                    };
                    Locked::Dispatch(dispatch, snap, entry, text)
                }
            }
        };
        let (dispatch, updated_tab, chat_entry, prompt) = match locked {
            Locked::Dispatch(dispatch, snap, entry, prompt) => (dispatch, snap, entry, prompt),
            Locked::Queued(response, snap, interrupt) => {
                self.emit(MuxEvent::TabUpdated { tab: snap });
                self.tab_notify.notify_waiters();
                if interrupt {
                    self.cancel_tab_inner(&tab_id).await?;
                }
                return Ok(Some(response));
            }
            Locked::Changed(snap) => {
                self.emit(MuxEvent::TabUpdated { tab: snap });
                self.tab_notify.notify_waiters();
                return Ok(None);
            }
            Locked::Failed(snap, err) => {
                let env = self.append_tab_event(
                    &tab_id,
                    EventMeta::default(),
                    TabEvent::Diagnostic {
                        severity: DiagnosticSeverity::Error,
                        message: format!("prompt not sent: {err}"),
                        artifact: None,
                    },
                );
                if let Ok(rt) = self.structured_runtime_for_tab(&tab_id) {
                    let _ = rt.live_tx.send(env);
                }
                self.emit(MuxEvent::TabUpdated { tab: snap });
                self.tab_notify.notify_waiters();
                return Err(err);
            }
        };

        match dispatch {
            PromptDispatch::Pty {
                driver,
                cwd,
                pane,
                cli_session_id,
                use_codex_queue,
            } => {
                submit_prompt_to_pane(
                    driver,
                    &cwd,
                    &pane,
                    cli_session_id.as_deref(),
                    use_codex_queue,
                    &prompt,
                )
                .await?;
            }
            PromptDispatch::Acp { pane, control_tx } => {
                if control_tx
                    .send(AcpDaemonMessage::SendPrompt {
                        prompt: prompt.clone(),
                    })
                    .is_err()
                {
                    let reverted = {
                        let mut guard = lock_unpoisoned(&self.state);
                        guard.tabs.get_mut(&tab_id).map(|tab| {
                            tab.dto.status = TabStatus::Error;
                            tab.dto.updated_at_ms = now_unix_ms();
                            tab.snapshot_dto()
                        })
                    };
                    if let Some(tab) = reverted {
                        self.emit(MuxEvent::TabUpdated { tab });
                        self.tab_notify.notify_waiters();
                    }
                    return Err(HrnError::InvalidState(format!(
                        "ACP bridge for tab `{tab_id}` is disconnected"
                    )));
                }
                pane.append_text(&format!("\n\x1b[1;36m❯ [mux send]\x1b[0m {prompt}\n"));
            }
            PromptDispatch::Structured {
                runtime,
                client_msg_id,
                images,
            } => {
                let sent = if images.is_empty() {
                    runtime.session.send_prompt(prompt, client_msg_id).await
                } else {
                    runtime
                        .session
                        .send_prompt_with_images(prompt, client_msg_id, images)
                        .await
                };
                if let Err(err) = sent {
                    let reverted = {
                        let mut guard = lock_unpoisoned(&self.state);
                        guard.tabs.get_mut(&tab_id).map(|tab| {
                            tab.dto.status = TabStatus::Idle;
                            tab.dto.updated_at_ms = now_unix_ms();
                            tab.snapshot_dto()
                        })
                    };
                    if let Some(tab) = reverted {
                        self.emit(MuxEvent::TabUpdated { tab });
                        self.tab_notify.notify_waiters();
                    }
                    return Err(err);
                }
            }
        }
        if let Some(entry) = chat_entry {
            self.emit(MuxEvent::ChatMessage {
                tab_id: tab_id.clone(),
                entry,
            });
        }
        self.emit(MuxEvent::TabUpdated { tab: updated_tab });
        self.tab_notify.notify_waiters();
        Ok(Some(SendPromptResponse::sent()))
    }

    async fn close_tab_inner(&self, tab_id: String, reason: TabCloseReason) -> Result<()> {
        let (notify_enabled, _) = self.orchestrator_notify_config();
        let (removed, enqueued_notice) = {
            let mut guard = lock_unpoisoned(&self.state);
            if !guard.tabs.contains_key(&tab_id) {
                return Err(HrnError::NotFound(format!("unknown tab `{tab_id}`")));
            }
            record_tab_history_locked(&mut guard, &tab_id, true);
            let Some(mut tab) = guard.tabs.remove(&tab_id) else {
                return Err(HrnError::NotFound(format!("unknown tab `{tab_id}`")));
            };
            let enqueued =
                notify_watchers_on_close_locked(&mut guard, &tab, &reason, notify_enabled);
            if matches!(reason, TabCloseReason::ExternalClose) {
                cancel_pending_notices_for_tab_locked(&mut guard, &tab_id);
            }
            for other in guard.tabs.values_mut() {
                other.watchers.remove(&tab_id);
            }
            guard.panes.remove(&tab.dto.pane_id);
            for sub in tab.subagents.values() {
                sub.cancel.cancel();
                if let Some(pid) = &sub.dto.pane_id {
                    guard.panes.remove(pid);
                }
            }
            if let Some(watcher) = tab.exit_watcher.take() {
                watcher.abort();
            }
            if let Some(watcher) = tab.ready_watcher.take() {
                watcher.abort();
            }
            (tab, enqueued)
        };

        let driver = removed.dto.driver;
        match removed.backing {
            TabBacking::Pty { pane, job } => {
                graceful_exit_pane(driver, &pane).await;
                let _ = tokio::time::timeout(GRACEFUL_CLOSE_WAIT, pane.wait()).await;
                let _ = job.terminate();
                let _ = pane.kill();
            }
            TabBacking::ExternalAcp {
                pane,
                sub_job,
                control_tx,
            } => {
                let _ = control_tx.send(AcpDaemonMessage::Close);
                pane.mark_exited();
                let _ = sub_job.terminate();
            }
            TabBacking::Structured { pane, job, runtime } => {
                let _ = runtime.session.shutdown().await;
                pane.mark_exited();
                let _ = job.terminate();
            }
        }

        let isolations: Vec<(String, SharedIsolation, Option<String>)> = removed
            .subagents
            .values()
            .map(|s| {
                (
                    s.dto.id.clone(),
                    Arc::clone(&s.active_isolation),
                    s.dto.worktree_path.clone(),
                )
            })
            .collect();
        let tab_cwd = removed.cwd.clone();
        let artifacts_dir = removed.artifacts_dir.clone();
        drop(removed.cleanup_guards);

        for (sub_id, shared_iso, fallback_wt) in isolations {
            if shared_iso.lock().await.is_some() {
                salvage_leaf_isolation(&self.data_dir, &tab_id, &sub_id, &shared_iso).await;
            } else if let Some(wt) = fallback_wt {
                let _ = remove_worktree(&tab_cwd, &wt, true).await;
            }
        }
        let _ = std::fs::remove_dir_all(&artifacts_dir);
        crate::attachments::remove_tab_dir(&self.data_dir, &tab_id);
        self.forget_transcript_tab(&tab_id);
        if !self.shutting_down.load(Ordering::Acquire)
            && let Some(store) = &self.event_store
        {
            let _ = store.delete_tab(&tab_id);
        }

        self.emit(MuxEvent::TabClosed { tab_id });
        self.persist_live_sessions();
        self.sub_notify.notify_waiters();
        self.tab_notify.notify_waiters();
        if enqueued_notice {
            self.inbox_notify.notify_waiters();
        }
        Ok(())
    }

    async fn restart_tab_inner(
        self: Arc<Self>,
        tab_id: String,
        req: RestartTabRequest,
    ) -> Result<TabDto> {
        let this = Arc::clone(&self);
        tokio::spawn(async move { this.restart_tab_detached(tab_id, req).await })
            .await
            .map_err(|err| HrnError::Internal(format!("tab restart task failed: {err}")))?
    }

    async fn teardown_restarted_tab(&self, tab_id: &str, prepared: &mut PreparedTabRestart) {
        if prepared.old_pane.is_alive() {
            graceful_exit_pane(prepared.old_driver, &prepared.old_pane).await;
            let _ = tokio::time::timeout(GRACEFUL_CLOSE_WAIT, prepared.old_pane.wait()).await;
        }
        let _ = prepared.old_job.terminate();
        let _ = prepared.old_pane.kill();
        prepared.old_cleanup_guards.clear();
        for (sub_id, shared_iso, fallback_wt) in &prepared.isolations {
            if shared_iso.lock().await.is_some() {
                salvage_leaf_isolation(&self.data_dir, tab_id, sub_id, shared_iso).await;
            } else if let Some(wt) = fallback_wt {
                let _ = remove_worktree(&prepared.cwd, wt, true).await;
            }
        }
    }

    async fn restart_tab_detached(
        self: Arc<Self>,
        tab_id: String,
        req: RestartTabRequest,
    ) -> Result<TabDto> {
        self.ensure_notification_dispatcher();
        let base_url = self.base_url()?;
        let mut prepared = self.prepare_tab_restart(&tab_id)?;
        let _restarting_guard = RestartingTabGuard {
            mgr: Arc::clone(&self),
            tab_id: tab_id.clone(),
        };
        self.teardown_restarted_tab(&tab_id, &mut prepared).await;

        let effective_driver = req.driver.unwrap_or(prepared.old_driver);
        let effective_model = req.model.or_else(|| {
            (effective_driver == prepared.old_driver)
                .then(|| prepared.old_model.clone())
                .flatten()
        });
        let cols = req.cols.unwrap_or(prepared.old_cols).max(20);
        let rows = req.rows.unwrap_or(prepared.old_rows).max(6);
        let (resume_session_id, preserved_transcript_path) = resolve_restart_resume_spec(
            &prepared,
            effective_driver,
            req.fresh,
            req.resume_session_id.as_deref(),
        );
        if let Some(ref sid) = resume_session_id {
            let conflict = {
                let guard = lock_unpoisoned(&self.state);
                find_live_session_id_owner(&guard, effective_driver, sid, Some(&tab_id))
            };
            if let Some(owner) = conflict {
                self.mark_tab_restart_failed(&tab_id);
                return Err(session_lease_conflict_error(sid, &owner));
            }
        }

        let hook_token = generate_token()?;
        let tab_token = generate_token()?;
        let new_pane_id = format!("pane_{tab_id}_r{}", prepared.next_pane_gen);
        let launch_role = self.build_tab_role(
            prepared.role,
            prepared.ws_binding.as_ref(),
            &tab_id,
            &tab_token,
            &base_url,
        )?;
        let new_tool_publication = self
            .ensure_tool_bridge()
            .and_then(|b| b.publish_tab(&tab_id, prepared.cwd.clone(), false).ok());
        let (new_job, new_pane, new_cleanup_guards) = match spawn_tab_pane_and_job(TabSpawnSpec {
            tab_id: &tab_id,
            driver: effective_driver,
            cwd: &prepared.cwd,
            model: effective_model.clone(),
            auto_approve: prepared.old_auto_approve,
            resume_session_id: resume_session_id.clone(),
            cols,
            rows,
            base_url: &base_url,
            hook_token: &hook_token,
            tool_sock: new_tool_publication.as_ref().map(TabToolPublication::sock),
            role: launch_role,
        }) {
            Ok(spawned) => spawned,
            Err(err) => {
                self.mark_tab_restart_failed(&tab_id);
                return Err(err);
            }
        };

        let dto = self.install_restarted_tab(RestartInstallSpec {
            tab_id,
            old_pane_id: prepared.old_pane_id,
            new_pane_id,
            next_pane_gen: prepared.next_pane_gen,
            effective_driver,
            effective_model,
            resume_session_id,
            preserved_transcript_path,
            fresh: req.fresh,
            cols,
            rows,
            hook_token,
            tab_token,
            new_job,
            new_pane,
            new_cleanup_guards,
            new_tool_publication,
        })?;
        self.emit(MuxEvent::TabUpdated { tab: dto.clone() });
        self.persist_live_sessions();
        self.sub_notify.notify_waiters();
        self.tab_notify.notify_waiters();
        Ok(dto)
    }

    fn install_restarted_tab(self: &Arc<Self>, spec: RestartInstallSpec) -> Result<TabDto> {
        let installed = {
            let mut guard = lock_unpoisoned(&self.state);
            if let Some(tab) = guard.tabs.get_mut(&spec.tab_id) {
                tab.pane_gen = spec.next_pane_gen;
                tab.backing = TabBacking::Pty {
                    pane: Arc::clone(&spec.new_pane),
                    job: spec.new_job,
                };
                tab.hook_token = spec.hook_token;
                tab.tab_token = spec.tab_token;
                tab.cleanup_guards = spec.new_cleanup_guards;
                tab.tool_publication = spec.new_tool_publication;
                tab.prompt_count = 0;
                tab.initial_prompt_pending = false;
                tab.seen_hook = false;
                tab.agy_waiting_background = false;
                tab.pending_turn_done = None;
                tab.pending_pty_approval_id = None;
                tab.dto.pending_approvals = 0;
                tab.dto.attention = TabAttention::None;
                tab.dto.driver = spec.effective_driver;
                tab.dto.model = spec.effective_model;
                tab.dto.pane_id.clone_from(&spec.new_pane_id);
                tab.dto.status = TabStatus::Starting;
                tab.dto.exit_code = None;
                tab.dto.turn_done_at_ms = None;
                tab.dto.cli_session_id = spec.resume_session_id;
                tab.dto.transcript_path = spec.preserved_transcript_path;
                tab.dto.cols = spec.cols;
                tab.dto.rows = spec.rows;
                tab.dto.updated_at_ms = now_unix_ms();
                if spec.fresh {
                    tab.dto.chat_history.clear();
                    tab.dto.last_message = None;
                }
                tab.exit_watcher = Some(spawn_pane_exit_watcher(
                    Arc::clone(self),
                    spec.tab_id.clone(),
                    Arc::clone(&spec.new_pane),
                ));
                tab.ready_watcher = Some(spawn_tab_status_watcher(
                    Arc::clone(self),
                    spec.tab_id.clone(),
                    spec.effective_driver,
                    Arc::clone(&spec.new_pane),
                ));
                let dto = tab.snapshot_dto();
                guard.panes.remove(&spec.old_pane_id);
                guard
                    .panes
                    .insert(spec.new_pane_id, PaneHandle::Pty(spec.new_pane));
                record_tab_history_locked(&mut guard, &spec.tab_id, false);
                Ok(dto)
            } else {
                Err((spec.new_job, spec.new_pane, spec.new_cleanup_guards))
            }
        };
        match installed {
            Ok(dto) => Ok(dto),
            Err((orphan_job, orphan_pane, orphan_guards)) => {
                let _ = orphan_job.terminate();
                let _ = orphan_pane.kill();
                drop(orphan_guards);
                Err(HrnError::NotFound(format!(
                    "tab `{}` was closed while restarting",
                    spec.tab_id
                )))
            }
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "validates restartability, guards ACP tabs, cancels subagents, and snapshots PTY state"
    )]
    fn prepare_tab_restart(&self, tab_id: &str) -> Result<PreparedTabRestart> {
        let mut guard = lock_unpoisoned(&self.state);
        if guard.restarting_tabs.contains(tab_id) {
            return Err(HrnError::Conflict(format!(
                "tab `{tab_id}` is already restarting"
            )));
        }
        let (cwd, role, old_workspace_id) = {
            let tab = guard
                .tabs
                .get(tab_id)
                .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{tab_id}`")))?;
            if tab.backing.is_acp() {
                let hint = tab.dto.cli_session_id.as_deref().map_or_else(
                    || format!("hrn mux new --driver {}", tab.dto.driver.as_str()),
                    |sid| {
                        format!(
                            "hrn mux new --driver {} --resume {sid}",
                            tab.dto.driver.as_str()
                        )
                    },
                );
                return Err(HrnError::InvalidState(format!(
                    "tab `{tab_id}` is managed by an external ACP host and cannot be restarted in place; \
                     close it in the IDE or resume in TUI via `{hint}`"
                )));
            }
            // Checked before `restarting_tabs` and the watchers are touched: for a structured
            // tab `exit_watcher` is the event loop, and the guard that clears the flag only
            // exists once this function returns `Ok`.
            if tab.backing.as_pty().is_none() {
                return Err(HrnError::InvalidState(format!(
                    "tab `{tab_id}` is not backed by a local PTY and cannot be restarted in place; \
                     use switch-transport, or close it and resume with `resume_session_id`"
                )));
            }
            (
                tab.cwd.clone(),
                tab.dto.effective_role(),
                tab.dto.workspace_id.clone(),
            )
        };
        if !cwd.is_dir() {
            return Err(HrnError::Config(format!(
                "`cwd` is not a directory: {}",
                cwd.display()
            )));
        }
        record_tab_history_locked(&mut guard, tab_id, false);
        let ws_binding = old_workspace_id.as_deref().and_then(|ws_id| {
            guard.workspaces.get(ws_id).map(|entry| WorkspaceBinding {
                id: entry.dto.id.clone(),
                name: entry.dto.name.clone(),
                ws_token: entry.ws_token.clone(),
            })
        });
        let fallback_history = match role {
            TabRole::Director => guard.last_director.clone(),
            TabRole::Subdirector => old_workspace_id
                .as_deref()
                .and_then(|ws_id| guard.workspaces.get(ws_id))
                .map(|w| normalize_cwd_key(Path::new(&w.dto.cwd)))
                .and_then(|ws_key| {
                    guard
                        .last_subdirectors
                        .iter()
                        .find(|r| {
                            let cand = r.workspace_cwd.as_deref().unwrap_or(r.cwd.as_str());
                            normalize_cwd_key(Path::new(cand)) == ws_key
                        })
                        .cloned()
                }),
            TabRole::Session => None,
        };
        guard.restarting_tabs.insert(tab_id.to_owned());

        let mut sub_pane_ids = Vec::new();
        let mut isolations = Vec::new();
        let tab = guard
            .tabs
            .get_mut(tab_id)
            .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{tab_id}`")))?;
        if let Some(watcher) = tab.exit_watcher.take() {
            watcher.abort();
        }
        if let Some(watcher) = tab.ready_watcher.take() {
            watcher.abort();
        }
        for sub in tab.subagents.values() {
            sub.cancel.cancel();
            if let Some(pid) = &sub.dto.pane_id {
                sub_pane_ids.push(pid.clone());
            }
            isolations.push((
                sub.dto.id.clone(),
                Arc::clone(&sub.active_isolation),
                sub.dto.worktree_path.clone(),
            ));
        }
        tab.subagents.clear();
        tab.sub_order.clear();

        let Some((old_pane_ref, old_job_ref)) = tab.backing.as_pty() else {
            guard.restarting_tabs.remove(tab_id);
            return Err(HrnError::Internal(format!(
                "tab `{tab_id}` lost its PTY backing while restarting"
            )));
        };
        let (old_cols, old_rows) = old_pane_ref.size();
        let prepared = PreparedTabRestart {
            role,
            ws_binding,
            cwd,
            old_driver: tab.dto.driver,
            old_model: tab.dto.model.clone(),
            old_auto_approve: tab.auto_approve,
            old_cli_session_id: tab.dto.cli_session_id.clone(),
            old_transcript_path: tab.dto.transcript_path.clone(),
            old_pane_id: tab.dto.pane_id.clone(),
            old_pane: Arc::clone(old_pane_ref),
            old_job: Arc::clone(old_job_ref),
            old_cleanup_guards: std::mem::take(&mut tab.cleanup_guards),
            old_cols,
            old_rows,
            next_pane_gen: tab.pane_gen.saturating_add(1),
            isolations,
            fallback_history,
        };
        for pid in sub_pane_ids {
            guard.panes.remove(&pid);
        }
        Ok(prepared)
    }

    fn mark_tab_restart_failed(&self, tab_id: &str) {
        let updated = {
            let mut guard = lock_unpoisoned(&self.state);
            guard.tabs.get_mut(tab_id).map(|tab| {
                tab.dto.status = TabStatus::Error;
                tab.dto.updated_at_ms = now_unix_ms();
                tab.snapshot_dto()
            })
        };
        if let Some(dto) = updated {
            self.emit(MuxEvent::TabUpdated { tab: dto });
            self.tab_notify.notify_waiters();
        }
    }

    async fn restart_tabs_inner(
        self: Arc<Self>,
        scope_workspace: Option<String>,
        req: RestartTabsRequest,
    ) -> Result<RestartTabsResponse> {
        let this = Arc::clone(&self);
        tokio::spawn(async move { this.restart_tabs_detached(scope_workspace, req).await })
            .await
            .map_err(|err| HrnError::Internal(format!("bulk restart task failed: {err}")))?
    }

    fn select_restart_targets(
        &self,
        scope_workspace: Option<&str>,
        req: &RestartTabsRequest,
    ) -> Result<Vec<(usize, String)>> {
        let guard = lock_unpoisoned(&self.state);
        if let Some(ws_id) = scope_workspace
            && !guard.workspaces.contains_key(ws_id)
        {
            return Err(HrnError::NotFound(format!("unknown workspace `{ws_id}`")));
        }
        if let Some(req_ws) = req.workspace_id.as_deref() {
            if !guard.workspaces.contains_key(req_ws) {
                return Err(HrnError::NotFound(format!("unknown workspace `{req_ws}`")));
            }
            if let Some(scope_ws) = scope_workspace
                && scope_ws != req_ws
            {
                return Err(HrnError::Auth(format!(
                    "workspace Sub-director for `{scope_ws}` cannot target `{req_ws}`"
                )));
            }
        }
        let effective_ws = scope_workspace.or(req.workspace_id.as_deref());
        let matches_filters = |t: &TabEntry| {
            if let Some(ws) = effective_ws
                && t.dto.workspace_id.as_deref() != Some(ws)
            {
                return false;
            }
            if let Some(drv) = req.driver
                && t.dto.driver != drv
            {
                return false;
            }
            !(req.only_exited && is_entry_alive(t))
        };
        let mut list: Vec<(usize, String)> = if req.tab_ids.is_empty() {
            guard
                .tabs
                .values()
                .filter(|t| {
                    t.backing.as_pty().is_some()
                        && (scope_workspace.is_none() || t.dto.effective_role() == TabRole::Session)
                        && matches_filters(t)
                })
                .map(|t| (t.dto.index, t.dto.id.clone()))
                .collect()
        } else {
            let mut seen = HashSet::new();
            let mut picked = Vec::new();
            for raw in &req.tab_ids {
                let id = raw.trim();
                if id.is_empty() || !seen.insert(id.to_owned()) {
                    continue;
                }
                let tab = guard
                    .tabs
                    .get(id)
                    .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{id}`")))?;
                if let Some(scope_ws) = scope_workspace
                    && (tab.dto.effective_role() == TabRole::Director
                        || tab.dto.workspace_id.as_deref() != Some(scope_ws))
                {
                    return Err(HrnError::Auth(format!(
                        "tab `{id}` is outside workspace `{scope_ws}`"
                    )));
                }
                if matches_filters(tab) {
                    picked.push((tab.dto.index, tab.dto.id.clone()));
                }
            }
            picked
        };
        list.sort_by_key(|(idx, _)| *idx);
        Ok(list)
    }

    async fn restart_tabs_detached(
        self: Arc<Self>,
        scope_workspace: Option<String>,
        req: RestartTabsRequest,
    ) -> Result<RestartTabsResponse> {
        let targets = self.select_restart_targets(scope_workspace.as_deref(), &req)?;
        let mut set = tokio::task::JoinSet::new();
        for (idx, tab_id) in targets {
            let mgr = Arc::clone(&self);
            let fresh = req.fresh;
            set.spawn(async move {
                let res = mgr
                    .restart_tab_detached(
                        tab_id.clone(),
                        RestartTabRequest {
                            fresh,
                            ..RestartTabRequest::default()
                        },
                    )
                    .await;
                (idx, tab_id, res)
            });
        }

        let mut restarted = Vec::new();
        let mut failed_indexed: Vec<(usize, RestartTabFailure)> = Vec::new();
        while let Some(joined) = set.join_next().await {
            if let Ok((idx, tab_id, res)) = joined {
                match res {
                    Ok(tab) => restarted.push(tab),
                    Err(err) => failed_indexed.push((
                        idx,
                        RestartTabFailure {
                            tab_id,
                            error: err.to_string(),
                        },
                    )),
                }
            }
        }
        restarted.sort_by_key(|t| t.index);
        failed_indexed.sort_by_key(|(idx, _)| *idx);
        let failed = failed_indexed.into_iter().map(|(_, f)| f).collect();
        Ok(RestartTabsResponse { restarted, failed })
    }

    async fn enforce_tab_limits(
        self: &Arc<Self>,
        tab_role: TabRole,
        ws_binding: Option<&WorkspaceBinding>,
    ) -> Result<TabReservation> {
        let (max_per_ws, max_total) = {
            let cfg = lock_unpoisoned(&self.mux_config);
            (cfg.max_tabs_per_workspace, cfg.max_total_tabs)
        };
        let mut reservation = TabReservation {
            mgr: Arc::clone(self),
            total: false,
            ws_id: None,
        };
        if tab_role == TabRole::Session
            && let Some(ws) = ws_binding
        {
            self.enforce_workspace_tab_limit(ws, max_per_ws, &mut reservation)
                .await?;
        }
        self.enforce_total_tab_limit(max_total, &mut reservation)
            .await?;
        Ok(reservation)
    }

    /// `max_per_ws == 0` means no limit; the slot is still reserved.
    async fn enforce_workspace_tab_limit(
        self: &Arc<Self>,
        ws: &WorkspaceBinding,
        max_per_ws: usize,
        reservation: &mut TabReservation,
    ) -> Result<()> {
        loop {
            let (count, victim) = {
                let mut guard = lock_unpoisoned(&self.state);
                let in_ws: Vec<PrunableCandidate> = guard
                    .tabs
                    .values()
                    .filter(|t| {
                        !t.backing.is_acp()
                            && t.dto.workspace_id.as_deref() == Some(ws.id.as_str())
                            && t.dto.effective_role() == TabRole::Session
                    })
                    .map(PrunableCandidate::from_entry)
                    .collect();
                let pending = guard.pending_ws_sessions.get(&ws.id).copied().unwrap_or(0);
                let count = in_ws.len() + pending;
                if max_per_ws == 0 || count < max_per_ws {
                    *guard.pending_ws_sessions.entry(ws.id.clone()).or_default() += 1;
                    reservation.ws_id = Some(ws.id.clone());
                    return Ok(());
                }
                (count, select_oldest_prunable_id(&in_ws))
            };
            if let Some(dead_id) = victim {
                let _ = self
                    .close_tab_inner(dead_id, TabCloseReason::LimitEviction)
                    .await;
                continue;
            }
            return Err(HrnError::Config(format!(
                "workspace `{}` ({}) reached its session limit ({count}/{max_per_ws} live sessions); \
                 close finished sessions with `hrn mux close <tab>`, clean exited ones with `hrn mux prune`, \
                 or raise the cap with `hrn mux config --max-tabs-per-workspace <N>`",
                ws.name, ws.id
            )));
        }
    }

    /// `max_total == 0` means no limit; the slot is still reserved.
    async fn enforce_total_tab_limit(
        self: &Arc<Self>,
        max_total: usize,
        reservation: &mut TabReservation,
    ) -> Result<()> {
        loop {
            let (total, victim) = {
                let mut guard = lock_unpoisoned(&self.state);
                let all: Vec<PrunableCandidate> = guard
                    .tabs
                    .values()
                    .filter(|t| !t.backing.is_acp())
                    .map(PrunableCandidate::from_entry)
                    .collect();
                let total = all.len() + guard.pending_tabs;
                if max_total == 0 || total < max_total {
                    guard.pending_tabs += 1;
                    reservation.total = true;
                    return Ok(());
                }
                (total, select_oldest_prunable_id(&all))
            };
            if let Some(dead_id) = victim {
                let _ = self
                    .close_tab_inner(dead_id, TabCloseReason::LimitEviction)
                    .await;
                continue;
            }
            return Err(HrnError::Config(format!(
                "hrn daemon reached its total tab limit ({total}/{max_total} live tabs); \
                 close finished sessions with `hrn mux close <tab>`, clean exited ones with `hrn mux prune`, \
                 or raise the cap with `hrn mux config --max-total-tabs <N>`"
            )));
        }
    }

    async fn prune_tabs_inner(
        self: Arc<Self>,
        workspace_id: Option<String>,
    ) -> Result<PruneTabsResponse> {
        let mut to_prune: Vec<(usize, String)> = {
            let guard = lock_unpoisoned(&self.state);
            if let Some(ws_id) = workspace_id.as_deref()
                && !guard.workspaces.contains_key(ws_id)
            {
                return Err(HrnError::NotFound(format!("unknown workspace `{ws_id}`")));
            }
            guard
                .tabs
                .values()
                .filter(|t| {
                    workspace_id
                        .as_deref()
                        .is_none_or(|ws| t.dto.workspace_id.as_deref() == Some(ws))
                })
                .filter(|t| {
                    prunable_priority(t.dto.effective_role(), t.dto.status, t.backing.is_alive())
                        .is_some()
                })
                .map(|t| (t.dto.index, t.dto.id.clone()))
                .collect()
        };
        to_prune.sort_by_key(|(idx, _)| *idx);

        let mut pruned_tab_ids = Vec::with_capacity(to_prune.len());
        let close_reason = workspace_id.map_or(TabCloseReason::ExternalClose, |ws_id| {
            TabCloseReason::WorkspaceClose {
                actor_workspace_id: ws_id,
            }
        });
        for (_, tab_id) in to_prune {
            if self
                .close_tab_inner(tab_id.clone(), close_reason.clone())
                .await
                .is_ok()
            {
                pruned_tab_ids.push(tab_id);
            }
        }
        Ok(PruneTabsResponse { pruned_tab_ids })
    }

    fn ingest_hook_inner(
        &self,
        tab_id: &str,
        sub_id: Option<&str>,
        body: &HookIngestBody,
    ) -> Result<()> {
        if sub_id.is_none() {
            let tab_driver = {
                let guard = lock_unpoisoned(&self.state);
                guard
                    .tabs
                    .get(tab_id)
                    .map(|t| t.dto.driver)
                    .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{tab_id}`")))?
            };
            if tab_driver != AgentDriverKind::Shell {
                let Ok(hook_driver) = AgentDriverKind::from_str(&body.driver) else {
                    return Ok(());
                };
                if hook_driver != tab_driver {
                    return Ok(());
                }
            }
        }
        let mut action = parse_hook_event(body);
        let fallback_transcript = action.transcript_path.clone().or_else(|| {
            let guard = lock_unpoisoned(&self.state);
            guard
                .tabs
                .get(tab_id)
                .and_then(|t| t.dto.transcript_path.clone())
        });
        if action.turn_finished
            && action.assistant_text.is_none()
            && let Some(path) = fallback_transcript.as_deref()
        {
            action.assistant_text =
                read_last_assistant_from_transcript(&body.driver, Path::new(path));
        }

        self.emit(MuxEvent::HookReceived {
            tab_id: tab_id.to_owned(),
            sub_id: sub_id.map(str::to_owned),
            driver: body.driver.clone(),
            event: body.event.clone(),
        });

        if let Some(child_sub_id) = sub_id {
            return self.apply_subagent_hook(tab_id, child_sub_id, &action);
        }

        let Some(outcome) = self.apply_tab_hook(tab_id, action)? else {
            return Ok(());
        };
        if outcome.session_meta_changed {
            self.persist_live_sessions();
        }
        for entry in outcome.chats {
            self.emit(MuxEvent::ChatMessage {
                tab_id: tab_id.to_owned(),
                entry,
            });
        }
        for subagent in outcome.passive {
            self.emit(MuxEvent::SubagentUpdated {
                tab_id: tab_id.to_owned(),
                subagent,
            });
        }
        let became_idle = outcome.tab.status == TabStatus::Idle;
        self.emit(MuxEvent::TabUpdated { tab: outcome.tab });
        self.tab_notify.notify_waiters();
        if outcome.enqueued_notice || became_idle {
            self.inbox_notify.notify_waiters();
        }
        Ok(())
    }

    fn apply_subagent_hook(
        &self,
        tab_id: &str,
        child_sub_id: &str,
        action: &crate::hooks::ParsedHookAction,
    ) -> Result<()> {
        let mut guard = lock_unpoisoned(&self.state);
        let Some(tab) = guard.tabs.get_mut(tab_id) else {
            return Err(HrnError::NotFound(format!("unknown tab `{tab_id}`")));
        };
        if let Some(sub) = tab.subagents.get_mut(child_sub_id) {
            if action.status == Some(TabStatus::Idle)
                && !action.turn_finished
                && let Some(tx) = sub.ready_tx.take()
            {
                let _ = tx.send(());
            }
            if action.turn_finished
                && let Some(tx) = sub.done_tx.take()
            {
                let _ = tx.send(action.assistant_text.clone());
            }
        }
        Ok(())
    }

    #[expect(
        clippy::too_many_lines,
        reason = "applies native CLI hooks with structured-tab dedup, metadata backfill, and transition notices"
    )]
    fn apply_tab_hook(
        &self,
        tab_id: &str,
        action: crate::hooks::ParsedHookAction,
    ) -> Result<Option<TabHookOutcome>> {
        let (notify_enabled, _) = self.orchestrator_notify_config();
        let mut guard = lock_unpoisoned(&self.state);
        let tab = guard
            .tabs
            .get(tab_id)
            .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{tab_id}`")))?;
        let tab_driver = tab.dto.driver;
        if is_foreign_session_hook(tab, tab_driver, &action) {
            return Ok(None);
        }

        let candidate_sid =
            resolve_hook_candidate_sid(&guard, tab_driver, tab_id, action.cli_session_id);
        let derived_sid = resolve_hook_derived_sid(
            &guard,
            tab_driver,
            tab_id,
            action.transcript_path.as_deref(),
        );

        let Some(tab) = guard.tabs.get_mut(tab_id) else {
            return Err(HrnError::NotFound(format!("unknown tab `{tab_id}`")));
        };
        tab.seen_hook = true;
        if tab.backing.is_structured() {
            // Native CLI hooks (e.g. Claude `UserPromptSubmit`/`Stop`/`PreToolUse`) may still
            // fire under structured transports; deduplicate against the authoritative structured
            // event stream so we never duplicate chat entries, status transitions, or wakeups.
            let now = now_unix_ms();
            let session_meta_changed = apply_hook_session_metadata(
                tab,
                tab_driver,
                candidate_sid,
                action.transcript_path,
                derived_sid,
            );
            let passive = record_passive_subagents(
                tab,
                tab_id,
                now,
                action.passive_subagent_start,
                action.passive_subagent_stop,
            );
            let dto = tab.snapshot_dto();
            if session_meta_changed {
                record_tab_history_locked(&mut guard, tab_id, false);
            }
            return Ok(Some(TabHookOutcome {
                tab: dto,
                chats: Vec::new(),
                passive,
                enqueued_notice: false,
                session_meta_changed,
            }));
        }
        if tab_driver == AgentDriverKind::Agy {
            if action.agy_busy_stop {
                tab.agy_waiting_background = true;
            } else if action.status.is_some() {
                tab.agy_waiting_background = false;
            }
        }
        let now = now_unix_ms();
        let prev_status = tab.dto.status;
        // Antigravity runs `Stop` hooks synchronously before its TUI erases the spinner, so do not
        // reject a `Stop(fullyIdle: true)` based on the in-flight screen; instead, let
        // `PendingTurnDone` verify the redrawn screen after `turn_done_quiet(Agy)`.
        let turn_finished = action.turn_finished;
        if let Some(status) = action.status {
            tab.dto.status = status;
        }
        let next_status = tab.dto.status;
        let session_meta_changed = apply_hook_session_metadata(
            tab,
            tab_driver,
            candidate_sid,
            action.transcript_path,
            derived_sid,
        );
        if tab.backing.is_acp() && turn_finished && next_status == TabStatus::Idle {
            tab.dto.turn_done_at_ms = Some(now);
        }

        let chats = record_hook_chat_entries(
            tab,
            now,
            action.user_prompt,
            action.assistant_text,
            action.system_note,
        );
        let passive = record_passive_subagents(
            tab,
            tab_id,
            now,
            action.passive_subagent_start,
            action.passive_subagent_stop,
        );
        tab.dto.updated_at_ms = now;
        let defer_turn_done = update_pending_turn_done(
            tab,
            tab_driver,
            prev_status,
            next_status,
            turn_finished,
            now,
        );
        let dto = tab.snapshot_dto();
        if session_meta_changed {
            record_tab_history_locked(&mut guard, tab_id, false);
        }
        if next_status == TabStatus::Working {
            let _ = cancel_pending_turn_done_locked(&mut guard, tab_id);
        }
        let enqueued = if defer_turn_done {
            if prev_status != TabStatus::Idle
                && let Some(t) = guard.tabs.get_mut(tab_id)
            {
                t.inbox.mark_became_idle(Instant::now());
            }
            false
        } else {
            on_tab_status_transition_locked(
                &mut guard,
                tab_id,
                prev_status,
                turn_finished,
                notify_enabled,
            )
        };
        Ok(Some(TabHookOutcome {
            tab: dto,
            chats,
            passive,
            enqueued_notice: enqueued,
            session_meta_changed,
        }))
    }

    async fn sub_spawn_inner(
        self: Arc<Self>,
        tab_id: String,
        req: SubSpawnRequest,
    ) -> Result<SubagentPaneDto> {
        let prompt = req.prompt.trim().to_owned();
        if prompt.is_empty() {
            return Err(HrnError::Config(
                "subagent prompt cannot be empty".to_owned(),
            ));
        }
        let target = resolve_leaf_target(&req.role, req.runtime.as_deref())?;
        let base_url = self.base_url()?;
        let alloc = self.allocate_subagent_slot(&tab_id)?;

        match target {
            LeafRuntimeTarget::TierA { profile_name } => {
                self.spawn_tier_a_subagent(tab_id, alloc, req, prompt, profile_name)
            }
            LeafRuntimeTarget::TierC { driver } => {
                self.spawn_tier_c_subagent(tab_id, alloc, req, prompt, driver, &base_url)
                    .await
            }
        }
    }

    fn allocate_subagent_slot(&self, tab_id: &str) -> Result<SubagentSlot> {
        let mut guard = lock_unpoisoned(&self.state);
        let tab = guard
            .tabs
            .get_mut(tab_id)
            .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{tab_id}`")))?;
        tab.sub_seq = tab.sub_seq.saturating_add(1);
        let sub_id = if tab.backing.is_acp() {
            format!("sub_{}_{:02}", self.boot_epoch, tab.sub_seq)
        } else {
            format!("sub_{:02}", tab.sub_seq)
        };
        Ok(SubagentSlot {
            sub_id,
            tab_cwd: tab.cwd.clone(),
            artifacts_dir: tab.artifacts_dir.clone(),
            hook_token: tab.hook_token.clone(),
            tab_job: tab.backing.job_for_subs(),
        })
    }

    fn spawn_tier_a_subagent(
        self: Arc<Self>,
        tab_id: String,
        alloc: SubagentSlot,
        req: SubSpawnRequest,
        prompt: String,
        profile_name: String,
    ) -> Result<SubagentPaneDto> {
        let cancel = CancelFlag::new();
        let active_isolation: SharedIsolation = Arc::new(tokio::sync::Mutex::new(None));
        let dto = initial_subagent_dto(InitialSubagentSpec {
            id: alloc.sub_id.clone(),
            tab_id: tab_id.clone(),
            pane_id: None,
            role: req.role.clone(),
            runtime: "hrn".to_owned(),
            model: req.model.clone(),
            tier: SubagentTier::TierA,
            prompt: &prompt,
        });
        self.insert_subagent(
            &tab_id,
            &alloc.sub_id,
            dto.clone(),
            cancel.clone(),
            None,
            None,
            Arc::clone(&active_isolation),
        )?;
        let scope = ScopePolicy {
            allowed_paths: req.allowed_paths,
            denied_paths: req.denied_paths,
            read_only: req.read_only.unwrap_or(false),
            allow_tools: req.allow_tools,
            deny_tools: req.deny_tools,
            allow_bash_with_paths: false,
            max_steps: req.max_steps,
        };
        let mgr = Arc::clone(&self);
        let tid = tab_id;
        let sid = alloc.sub_id;
        let input = TierALeafInput {
            runtime: self.current_runtime(),
            data_dir: self.data_dir.clone(),
            tab_id: tid.clone(),
            sub_id: sid.clone(),
            tab_cwd: alloc.tab_cwd,
            artifacts_dir: alloc.artifacts_dir,
            role: req.role,
            profile_name,
            prompt,
            model_override: req.model,
            worktree: req.worktree,
            apply: req.apply,
            checks: req.checks,
            scope,
            active_isolation,
            cancel,
        };
        tokio::spawn(async move {
            let outcome = run_tier_a_leaf(input).await;
            mgr.finish_subagent(&tid, &sid, None, outcome);
        });
        Ok(dto)
    }

    async fn spawn_tier_c_subagent(
        self: Arc<Self>,
        tab_id: String,
        alloc: SubagentSlot,
        req: SubSpawnRequest,
        prompt: String,
        driver: AgentDriverKind,
        base_url: &str,
    ) -> Result<SubagentPaneDto> {
        let cancel = CancelFlag::new();
        let active_isolation: SharedIsolation = Arc::new(tokio::sync::Mutex::new(None));
        let pane_id = format!("pane_{tab_id}_{}", alloc.sub_id);
        let (ready_tx, ready_rx) = oneshot::channel();
        let (done_tx, done_rx) = oneshot::channel();
        let scope = ScopePolicy {
            allowed_paths: req.allowed_paths,
            denied_paths: req.denied_paths,
            read_only: req.read_only.unwrap_or(false),
            allow_tools: req.allow_tools,
            deny_tools: req.deny_tools,
            allow_bash_with_paths: false,
            max_steps: req.max_steps,
        };
        let input = TierCLeafInput {
            runtime: self.current_runtime(),
            data_dir: self.data_dir.clone(),
            tab_id: tab_id.clone(),
            sub_id: alloc.sub_id.clone(),
            tab_cwd: alloc.tab_cwd,
            artifacts_dir: alloc.artifacts_dir,
            role: req.role.clone(),
            driver,
            prompt: prompt.clone(),
            model_override: req.model.clone(),
            worktree: req.worktree,
            apply: req.apply,
            checks: req.checks,
            scope,
            active_isolation: Arc::clone(&active_isolation),
            hook_url: format!("{base_url}/api/hooks/{tab_id}/{}", alloc.sub_id),
            hook_token: alloc.hook_token,
            tool_bridge: self.ensure_tool_bridge(),
            tab_job: alloc.tab_job,
            cancel: cancel.clone(),
            ready_rx,
            done_rx,
        };
        let spawned = spawn_tier_c_leaf(&input).await?;
        let mut dto = initial_subagent_dto(InitialSubagentSpec {
            id: alloc.sub_id.clone(),
            tab_id: tab_id.clone(),
            pane_id: Some(pane_id.clone()),
            role: req.role,
            runtime: driver.as_str().to_owned(),
            model: req.model,
            tier: SubagentTier::TierC,
            prompt: &prompt,
        });
        dto.worktree_path.clone_from(&spawned.worktree_path);
        {
            let mut guard = lock_unpoisoned(&self.state);
            guard
                .panes
                .insert(pane_id.clone(), PaneHandle::Pty(Arc::clone(&spawned.pane)));
        }
        if let Err(err) = self.insert_subagent(
            &tab_id,
            &alloc.sub_id,
            dto.clone(),
            cancel,
            Some(ready_tx),
            Some(done_tx),
            active_isolation,
        ) {
            let _ = spawned.pane.kill();
            let mut guard = lock_unpoisoned(&self.state);
            guard.panes.remove(&pane_id);
            return Err(err);
        }

        let mgr = Arc::clone(&self);
        let sid = alloc.sub_id;
        tokio::spawn(async move {
            let outcome = await_tier_c_leaf(input, spawned).await;
            mgr.finish_subagent(&tab_id, &sid, Some(&pane_id), outcome);
        });
        Ok(dto)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "inserting a subagent registers its dto, cancel flag, hook channels, and isolation slot"
    )]
    fn insert_subagent(
        &self,
        tab_id: &str,
        sub_id: &str,
        dto: SubagentPaneDto,
        cancel: CancelFlag,
        ready_tx: Option<oneshot::Sender<()>>,
        done_tx: Option<oneshot::Sender<Option<String>>>,
        active_isolation: SharedIsolation,
    ) -> Result<()> {
        let updated_tab = {
            let mut guard = lock_unpoisoned(&self.state);
            let tab = guard
                .tabs
                .get_mut(tab_id)
                .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{tab_id}`")))?;
            tab.sub_order.push(sub_id.to_owned());
            tab.subagents.insert(
                sub_id.to_owned(),
                SubagentEntry {
                    dto: dto.clone(),
                    cancel,
                    ready_tx,
                    done_tx,
                    active_isolation,
                },
            );
            tab.dto.updated_at_ms = now_unix_ms();
            tab.snapshot_dto()
        };
        self.emit_structured_subagent_activity(tab_id, &dto);
        self.emit(MuxEvent::SubagentUpdated {
            tab_id: tab_id.to_owned(),
            subagent: dto,
        });
        self.emit(MuxEvent::TabUpdated { tab: updated_tab });
        Ok(())
    }

    fn finish_subagent(
        &self,
        tab_id: &str,
        sub_id: &str,
        pane_id: Option<&str>,
        outcome: LeafOutcome,
    ) {
        let updated = {
            let mut guard = lock_unpoisoned(&self.state);
            if let Some(pid) = pane_id {
                guard.panes.remove(pid);
            }
            let Some(tab) = guard.tabs.get_mut(tab_id) else {
                return;
            };
            let Some(entry) = tab.subagents.get_mut(sub_id) else {
                return;
            };
            entry.dto.status = outcome.status;
            entry.dto.summary = outcome.summary;
            entry.dto.artifact_path = outcome.artifact_path;
            if outcome.worktree_path.is_some() {
                entry.dto.worktree_path = outcome.worktree_path;
            }
            if outcome.patch_path.is_some() {
                entry.dto.patch_path = outcome.patch_path;
            }
            if outcome.branch.is_some() {
                entry.dto.branch = outcome.branch;
            }
            entry.dto.error = outcome.error;
            entry.dto.finished_at_ms = Some(now_unix_ms());
            tab.dto.updated_at_ms = now_unix_ms();
            (entry.dto.clone(), tab.snapshot_dto())
        };
        self.emit_structured_subagent_activity(tab_id, &updated.0);
        self.emit(MuxEvent::SubagentUpdated {
            tab_id: tab_id.to_owned(),
            subagent: updated.0,
        });
        self.emit(MuxEvent::TabUpdated { tab: updated.1 });
        self.sub_notify.notify_waiters();
        self.tab_notify.notify_waiters();
    }

    async fn sub_wait_inner(
        &self,
        tab_id: String,
        req: SubWaitRequest,
    ) -> Result<Vec<SubagentPaneDto>> {
        let deadline =
            compute_wait_deadline(Instant::now(), req.timeout_secs, DEFAULT_WAIT_TIMEOUT_SECS);
        loop {
            let notified = self.sub_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let (dtos, all_done) = {
                let guard = lock_unpoisoned(&self.state);
                let tab = guard
                    .tabs
                    .get(&tab_id)
                    .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{tab_id}`")))?;
                let selected: Vec<SubagentPaneDto> = if req.ids.is_empty() {
                    tab.sub_order
                        .iter()
                        .filter_map(|id| tab.subagents.get(id).map(|e| e.dto.clone()))
                        .collect()
                } else {
                    req.ids
                        .iter()
                        .map(|id| {
                            tab.subagents.get(id).map(|e| e.dto.clone()).ok_or_else(|| {
                                HrnError::NotFound(format!(
                                    "unknown subagent `{id}` in tab `{tab_id}`"
                                ))
                            })
                        })
                        .collect::<Result<Vec<_>>>()?
                };
                let done = selected.iter().all(|s| s.status.is_terminal());
                (selected, done)
            };
            if all_done {
                return Ok(dtos);
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Ok(dtos);
            }
            let _ = tokio::time::timeout(remaining, notified.as_mut()).await;
        }
    }

    fn mark_pane_human_input(&self, pane_id: &str, submits_line: bool) {
        let now = Instant::now();
        let mut guard = lock_unpoisoned(&self.state);
        for tab in guard.tabs.values_mut() {
            if tab.dto.pane_id == pane_id {
                tab.inbox.mark_human_input(now);
                let has_running_subagents = tab
                    .subagents
                    .values()
                    .any(|entry| !entry.dto.status.is_terminal());
                if should_disarm_watchers_on_human_input(
                    tab.dto.effective_role(),
                    tab.dto.status,
                    tab.initial_prompt_pending,
                    has_running_subagents,
                    submits_line,
                ) {
                    disarm_watchers_on_human_takeover(&mut tab.watchers);
                }
                break;
            }
        }
    }

    fn resolve_wait_targets(
        &self,
        workspace_id: Option<&str>,
        requested: &[String],
    ) -> Result<(Vec<String>, HashMap<String, TabStatus>)> {
        let guard = lock_unpoisoned(&self.state);
        if let Some(ws_id) = workspace_id
            && !guard.workspaces.contains_key(ws_id)
        {
            return Err(HrnError::NotFound(format!("unknown workspace `{ws_id}`")));
        }
        let mut target_ids = Vec::new();
        let mut initial_status = HashMap::new();
        if requested.is_empty() {
            let mut in_scope: Vec<(usize, String, TabStatus)> = guard
                .tabs
                .values()
                .filter(|t| t.dto.effective_role() == TabRole::Session)
                .filter(|t| workspace_id.is_none_or(|ws| t.dto.workspace_id.as_deref() == Some(ws)))
                .map(|t| (t.dto.index, t.dto.id.clone(), t.dto.status))
                .collect();
            in_scope.sort_by_key(|(idx, _, _)| *idx);
            for (_, id, status) in in_scope {
                initial_status.insert(id.clone(), status);
                target_ids.push(id);
            }
            return Ok((target_ids, initial_status));
        }

        for raw in requested {
            let id = raw.trim();
            if id.is_empty() || initial_status.contains_key(id) {
                continue;
            }
            let tab = guard
                .tabs
                .get(id)
                .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{id}`")))?;
            if let Some(ws_id) = workspace_id
                && (tab.dto.effective_role() == TabRole::Director
                    || tab.dto.workspace_id.as_deref() != Some(ws_id))
            {
                return Err(HrnError::Auth(format!(
                    "tab `{id}` is outside workspace `{ws_id}`"
                )));
            }
            initial_status.insert(id.to_owned(), tab.dto.status);
            target_ids.push(id.to_owned());
        }
        Ok((target_ids, initial_status))
    }

    async fn wait_tabs_inner(
        &self,
        workspace_id: Option<String>,
        req: WaitTabsRequest,
    ) -> Result<WaitTabsResponse> {
        let (target_ids, initial_status) =
            self.resolve_wait_targets(workspace_id.as_deref(), &req.tab_ids)?;
        if target_ids.is_empty() {
            return Ok(WaitTabsResponse::default());
        }
        let deadline = compute_wait_deadline(
            Instant::now(),
            req.timeout_secs,
            DEFAULT_TAB_WAIT_TIMEOUT_SECS,
        );
        loop {
            let notified = self.tab_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let (matched_tab_ids, tabs, satisfied) = {
                let guard = lock_unpoisoned(&self.state);
                let mut matched = Vec::new();
                let mut snapshots = Vec::with_capacity(target_ids.len());
                for tid in &target_ids {
                    if let Some(tab) = guard.tabs.get(tid) {
                        let dto = tab.snapshot_dto();
                        if tab_matches_wait_mode(
                            req.mode,
                            &dto,
                            tab.backing.is_alive(),
                            tab.initial_prompt_pending
                                || tab.pending_turn_done.is_some_and(|p| p.defer_notify),
                            initial_status.get(tid).copied(),
                        ) {
                            matched.push(tid.clone());
                        }
                        snapshots.push(dto);
                    } else {
                        matched.push(tid.clone());
                    }
                }
                let ok = if req.any {
                    !matched.is_empty()
                } else {
                    matched.len() == target_ids.len()
                };
                (matched, snapshots, ok)
            };

            if satisfied {
                return Ok(WaitTabsResponse {
                    timed_out: false,
                    matched_tab_ids,
                    tabs,
                });
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() || self.dispatcher_cancel.is_cancelled() {
                return Ok(WaitTabsResponse {
                    timed_out: true,
                    matched_tab_ids,
                    tabs,
                });
            }
            let _ = tokio::time::timeout(remaining, notified.as_mut()).await;
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "drains ready orchestrator wakeup digests across both PTY and Structured backings"
    )]
    fn drain_ready_orchestrator_deliveries(&self) -> DrainWakeupsOutput {
        let (notify_enabled, max_per_hour) = self.orchestrator_notify_config();
        let now = Instant::now();
        let now_ms = now_unix_ms();
        let mut deliveries = Vec::new();
        let mut warnings = Vec::new();
        let mut min_sleep: Option<Duration> = None;

        let mut guard = lock_unpoisoned(&self.state);
        if !notify_enabled {
            for tab in guard.tabs.values_mut() {
                tab.inbox.clear_pending();
            }
            return DrainWakeupsOutput {
                deliveries,
                warnings,
                next_sleep: None,
            };
        }

        for tab in guard.tabs.values_mut() {
            if tab.dto.effective_role() == TabRole::Session || tab.inbox.is_empty() {
                continue;
            }
            if !tab.backing.is_alive() || tab.dto.status != TabStatus::Idle {
                continue;
            }
            let target = match &tab.backing {
                TabBacking::Pty { pane, .. } => ReadyWakeupTarget::Pty {
                    cwd: tab.cwd.clone(),
                    pane: Arc::clone(pane),
                    cli_session_id: tab.dto.cli_session_id.clone(),
                    use_codex_queue: tab.prompt_count > 0,
                },
                TabBacking::Structured { pane, runtime, .. } => ReadyWakeupTarget::Structured {
                    pane: Arc::clone(pane),
                    runtime: Arc::clone(runtime),
                },
                TabBacking::ExternalAcp { .. } => continue,
            };
            match tab.inbox.readiness(now, max_per_hour) {
                InboxReadiness::Empty => {}
                InboxReadiness::Wait(delay) => {
                    min_sleep = Some(min_sleep.map_or(delay, |cur| cur.min(delay)));
                }
                InboxReadiness::RateLimited {
                    retry_after,
                    should_warn,
                } => {
                    min_sleep = Some(min_sleep.map_or(retry_after, |cur| cur.min(retry_after)));
                    if should_warn {
                        let text = format_rate_limit_warning(max_per_hour);
                        let entry = ChatTurnEntry {
                            role: "system".to_owned(),
                            text: text.clone(),
                            timestamp_ms: now_ms,
                        };
                        tab.dto.last_message = Some(preview_text(&text, 300));
                        tab.dto.updated_at_ms = now_ms;
                        if !tab.backing.is_structured() {
                            push_chat_entry(&mut tab.dto.chat_history, entry.clone());
                        }
                        warnings.push(WakeupRateLimitWarning {
                            tab_id: tab.dto.id.clone(),
                            entry,
                            tab: tab.snapshot_dto(),
                        });
                    }
                }
                InboxReadiness::Ready => {
                    let (event_seq, batch) = tab.inbox.take_batch(now);
                    if batch.is_empty() {
                        continue;
                    }
                    let prompt = format_wakeup_prompt(event_seq, &batch);
                    tab.prompt_count = tab.prompt_count.saturating_add(1);
                    if tab.dto.driver != AgentDriverKind::Shell {
                        tab.dto.status = TabStatus::Working;
                    }
                    tab.dto.updated_at_ms = now_ms;
                    let entry = if tab.backing.is_structured() {
                        None
                    } else {
                        let e = ChatTurnEntry {
                            role: "system".to_owned(),
                            text: prompt.clone(),
                            timestamp_ms: now_ms,
                        };
                        push_chat_entry(&mut tab.dto.chat_history, e.clone());
                        Some(e)
                    };
                    deliveries.push(ReadyWakeupDelivery {
                        tab_id: tab.dto.id.clone(),
                        driver: tab.dto.driver,
                        target,
                        prompt,
                        updated_tab: tab.snapshot_dto(),
                        chat_entry: entry,
                    });
                }
            }
        }
        DrainWakeupsOutput {
            deliveries,
            warnings,
            next_sleep: min_sleep,
        }
    }

    async fn deliver_orchestrator_wakeup(&self, delivery: ReadyWakeupDelivery) {
        let prompt = hrn_edge_ipc::neutralize_image_markers(&delivery.prompt).into_owned();
        let (submit, still_alive) = match &delivery.target {
            ReadyWakeupTarget::Pty {
                cwd,
                pane,
                cli_session_id,
                use_codex_queue,
            } => (
                submit_prompt_to_pane(
                    delivery.driver,
                    cwd,
                    pane,
                    cli_session_id.as_deref(),
                    *use_codex_queue,
                    &prompt,
                )
                .await,
                pane.is_alive(),
            ),
            ReadyWakeupTarget::Structured { pane, runtime } => (
                runtime.session.send_prompt(prompt.clone(), None).await,
                pane.is_alive(),
            ),
        };
        if submit.is_ok() {
            if let Some(entry) = delivery.chat_entry {
                self.emit(MuxEvent::ChatMessage {
                    tab_id: delivery.tab_id,
                    entry,
                });
            }
            self.emit(MuxEvent::TabUpdated {
                tab: delivery.updated_tab,
            });
            self.tab_notify.notify_waiters();
        } else if delivery.driver != AgentDriverKind::Shell && still_alive {
            let reverted = {
                let mut guard = lock_unpoisoned(&self.state);
                guard.tabs.get_mut(&delivery.tab_id).map(|tab| {
                    tab.dto.status = TabStatus::Idle;
                    tab.dto.updated_at_ms = now_unix_ms();
                    tab.snapshot_dto()
                })
            };
            if let Some(tab) = reverted {
                self.emit(MuxEvent::TabUpdated { tab });
                self.tab_notify.notify_waiters();
            }
        }
    }

    fn ensure_tab_in_workspace(&self, workspace_id: &str, tab_id: &str) -> Result<()> {
        let guard = lock_unpoisoned(&self.state);
        if !guard.workspaces.contains_key(workspace_id) {
            return Err(HrnError::NotFound(format!(
                "unknown workspace `{workspace_id}`"
            )));
        }
        let Some(tab) = guard.tabs.get(tab_id) else {
            return Err(HrnError::NotFound(format!("unknown tab `{tab_id}`")));
        };
        if tab.dto.effective_role() == TabRole::Director
            || tab.dto.workspace_id.as_deref() != Some(workspace_id)
        {
            return Err(HrnError::Auth(format!(
                "tab `{tab_id}` is outside workspace `{workspace_id}`"
            )));
        }
        Ok(())
    }

    fn capture_side_snapshot(&self, tab_id: &str) -> Result<TabSideSnapshot> {
        let guard = lock_unpoisoned(&self.state);
        let tab = guard
            .tabs
            .get(tab_id)
            .ok_or_else(|| HrnError::Store(format!("unknown tab `{tab_id}`")))?;
        let dto = tab.snapshot_dto();
        let cwd = tab.cwd.clone();
        let screen_text = tab.backing.screen_text();
        let (workspace_name, git_branch) = dto
            .workspace_id
            .as_deref()
            .and_then(|ws_id| guard.workspaces.get(ws_id))
            .map_or((None, None), |ws| {
                (Some(ws.dto.name.clone()), ws.dto.git_branch.clone())
            });
        Ok(TabSideSnapshot {
            tab: dto,
            cwd,
            workspace_name,
            git_branch,
            screen_text,
        })
    }

    fn side_query_inner(
        self: &Arc<Self>,
        tab_id: String,
        req: SideQueryRequest,
        caller_is_relay: bool,
    ) -> BoxFuture<Result<SideQueryResponse>> {
        let this = Arc::clone(self);
        Box::pin(async move {
            let snapshot = this.capture_side_snapshot(&tab_id)?;
            let runtime = this.current_runtime();
            let event_store = this.event_store.clone();
            let sem = Arc::clone(&this.side_query_sem);
            execute_side_query(snapshot, req, caller_is_relay, runtime, event_store, sem).await
        })
    }

    fn workspace_pane_snapshot_inner(
        &self,
        workspace_id: &str,
        pane_id: &str,
    ) -> Result<PaneSnapshotDto> {
        let pane = {
            let guard = lock_unpoisoned(&self.state);
            if !guard.workspaces.contains_key(workspace_id) {
                return Err(HrnError::NotFound(format!(
                    "unknown workspace `{workspace_id}`"
                )));
            }
            let owner = guard.tabs.values().find(|t| {
                t.dto.pane_id == pane_id
                    || t.subagents
                        .values()
                        .any(|s| s.dto.pane_id.as_deref() == Some(pane_id))
            });
            let Some(tab) = owner else {
                return Err(HrnError::NotFound(format!("unknown pane `{pane_id}`")));
            };
            if tab.dto.effective_role() == TabRole::Director
                || tab.dto.workspace_id.as_deref() != Some(workspace_id)
            {
                return Err(HrnError::Auth(format!(
                    "pane `{pane_id}` is outside workspace `{workspace_id}`"
                )));
            }
            guard.panes.get(pane_id).cloned()
        };
        pane.map(|pane| {
            let (cols, rows) = pane.size();
            let (cursor_row, cursor_col) = pane.cursor_position();
            PaneSnapshotDto {
                pane_id: pane_id.to_owned(),
                cols,
                rows,
                cursor_row,
                cursor_col,
                alive: pane.is_alive(),
                screen_text: pane.screen_text(),
                state_ansi_base64: B64.encode(pane.screen_state_formatted()),
            }
        })
        .ok_or_else(|| HrnError::NotFound(format!("unknown pane `{pane_id}`")))
    }

    fn mark_tab_human_input(&self, tab_id: &str) {
        let now = Instant::now();
        let mut guard = lock_unpoisoned(&self.state);
        if let Some(tab) = guard.tabs.get_mut(tab_id) {
            tab.inbox.mark_human_input(now);
            let has_running_subagents = tab
                .subagents
                .values()
                .any(|entry| !entry.dto.status.is_terminal());
            if should_disarm_watchers_on_human_input(
                tab.dto.effective_role(),
                tab.dto.status,
                tab.initial_prompt_pending,
                has_running_subagents,
                true,
            ) {
                disarm_watchers_on_human_takeover(&mut tab.watchers);
            }
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "validates ACP driver/cwd/lease, allocates VirtualPane+ProcessJob, and registers tab"
    )]
    async fn acp_register_bridge_inner(
        self: Arc<Self>,
        req: AcpBridgeRegister,
    ) -> Result<AcpBridgeAttachment> {
        self.ensure_notification_dispatcher();
        if !matches!(req.driver, AgentDriverKind::Agy | AgentDriverKind::Hrn) {
            return Err(HrnError::Config(format!(
                "ACP bridge only supports `agy` and `hrn` drivers (got `{}`)",
                req.driver.as_str()
            )));
        }
        let cwd = PathBuf::from(&req.cwd);
        if !cwd.is_dir() {
            return Err(HrnError::Config(format!(
                "`cwd` is not a directory: {}",
                cwd.display()
            )));
        }
        let explicit_ws = self.validate_requested_workspace(req.workspace_id.as_deref(), false)?;
        let ws_binding = self.resolve_or_create_workspace_binding(explicit_ws, &cwd)?;

        let cli_session_id = req
            .cli_session_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .filter(|s| is_valid_session_id_for_driver(req.driver, s))
            .map(str::to_owned);

        if let Some(ref sid) = cli_session_id {
            let conflict = {
                let guard = lock_unpoisoned(&self.state);
                find_live_session_id_owner(&guard, req.driver, sid, None)
            };
            if let Some(owner) = conflict {
                if req.takeover && owner.role == TabRole::Session {
                    let _ = self
                        .close_tab_inner(owner.tab_id, TabCloseReason::AcpTakeover)
                        .await;
                } else {
                    return Err(session_lease_conflict_error(sid, &owner));
                }
            }
        }

        let base_url = self.base_url()?;
        let hook_token = generate_token()?;
        let tab_token = generate_token()?;
        let sub_job = Arc::new(ProcessJob::new()?);
        let (tab_id, index) = self.allocate_tab_slot(false);
        let pane_id = format!("pane_{tab_id}");
        let cols: u16 = 120;
        let rows: u16 = 36;
        let pane = Arc::new(VirtualPane::new(cols, rows));
        let transport = TabTransport::Acp {
            client: req.client.clone(),
        };
        let client_tag = transport.client_badge().unwrap_or_else(|| "ACP".to_owned());
        pane.append_text(&format!(
            "\x1b[2m── {} · {} ({}) ──\x1b[0m\n",
            req.driver.as_str().to_ascii_uppercase(),
            client_tag,
            cwd.display()
        ));

        let (control_tx, control_rx) = mpsc::unbounded_channel();
        let mut dto = build_initial_tab_dto(InitialTabDtoSpec {
            tab_id: &tab_id,
            index,
            workspace_id: Some(ws_binding.id),
            title: req.title.as_deref(),
            driver: req.driver,
            transport,
            cwd: &cwd,
            pane_id: &pane_id,
            role: TabRole::Session,
            initial_status: TabStatus::Idle,
            model: req.model,
            cli_session_id: cli_session_id.clone(),
            cols,
            rows,
        });
        dto.transcript_path = req
            .transcript_path
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());

        let entry = TabEntry {
            dto: dto.clone(),
            cwd,
            backing: TabBacking::ExternalAcp {
                pane: Arc::clone(&pane),
                sub_job,
                control_tx,
            },
            pane_gen: 1,
            hook_token,
            tab_token: tab_token.clone(),
            artifacts_dir: self.data_dir.join("mux-artifacts").join(&tab_id),
            cleanup_guards: Vec::new(),
            tool_publication: None,
            exit_watcher: None,
            ready_watcher: None,
            prompt_count: 0,
            initial_prompt_pending: false,
            seen_hook: false,
            agy_waiting_background: false,
            pending_turn_done: None,
            auto_approve: false,
            pending_pty_approval_id: None,
            queued_notify: HashMap::new(),
            watchers: HashMap::new(),
            persisted_watch: PersistedWatchRoles::default(),
            inbox: OrchestratorInbox::default(),
            sub_seq: 0,
            subagents: HashMap::new(),
            sub_order: Vec::new(),
        };

        {
            let mut guard = lock_unpoisoned(&self.state);
            if let Some(ref sid) = cli_session_id
                && let Some(owner) = find_live_session_id_owner(&guard, req.driver, sid, None)
            {
                if guard.next_tab_index == index.saturating_add(1) {
                    guard.next_tab_index = index;
                }
                return Err(session_lease_conflict_error(sid, &owner));
            }
            guard.panes.insert(pane_id, PaneHandle::Virtual(pane));
            guard.tabs.insert(tab_id.clone(), entry);
        }

        self.emit(MuxEvent::TabCreated { tab: dto.clone() });
        self.tab_notify.notify_waiters();

        Ok(AcpBridgeAttachment {
            tab_id,
            registered: AcpDaemonMessage::Registered {
                tab: Box::new(dto),
                tab_token,
                mux_url: base_url,
                system_prompt: acp_session_system_prompt(),
            },
            outbound_rx: control_rx,
        })
    }

    fn apply_acp_metadata_update(
        &self,
        tab_id: &str,
        title: Option<&str>,
        model: Option<&str>,
        cli_session_id: Option<&str>,
        transcript_path: Option<&str>,
    ) -> Result<()> {
        let updated = {
            let mut guard = lock_unpoisoned(&self.state);
            let driver = guard
                .tabs
                .get(tab_id)
                .map(|t| t.dto.driver)
                .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{tab_id}`")))?;

            let clean_sid = cli_session_id
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .filter(|s| is_valid_session_id_for_driver(driver, s))
                .map(str::to_owned);
            if let Some(ref sid) = clean_sid
                && let Some(owner) = find_live_session_id_owner(&guard, driver, sid, Some(tab_id))
            {
                return Err(session_lease_conflict_error(sid, &owner));
            }

            let tab = guard
                .tabs
                .get_mut(tab_id)
                .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{tab_id}`")))?;
            let mut changed = false;
            if let Some(t) = title.map(str::trim).filter(|s| !s.is_empty())
                && tab.dto.title != t
            {
                t.clone_into(&mut tab.dto.title);
                changed = true;
            }
            if let Some(m) = model.map(str::trim).filter(|s| !s.is_empty())
                && tab.dto.model.as_deref() != Some(m)
            {
                tab.dto.model = Some(m.to_owned());
                changed = true;
            }
            if let Some(sid) = clean_sid
                && tab.dto.cli_session_id.as_deref() != Some(sid.as_str())
            {
                tab.dto.cli_session_id = Some(sid);
                changed = true;
            }
            if let Some(tp) = transcript_path.map(str::trim).filter(|s| !s.is_empty())
                && tab.dto.transcript_path.as_deref() != Some(tp)
            {
                tab.dto.transcript_path = Some(tp.to_owned());
                changed = true;
            }
            if changed {
                tab.dto.updated_at_ms = now_unix_ms();
                Some(tab.snapshot_dto())
            } else {
                None
            }
        };
        if let Some(dto) = updated {
            self.emit(MuxEvent::TabUpdated { tab: dto });
            self.tab_notify.notify_waiters();
        }
        Ok(())
    }

    fn acp_bridge_event_inner(&self, tab_id: &str, event: AcpBridgeEvent) -> Result<()> {
        match event {
            AcpBridgeEvent::Hook { body } => self.ingest_hook_inner(tab_id, None, &body),
            AcpBridgeEvent::HumanInput => {
                self.mark_tab_human_input(tab_id);
                Ok(())
            }
            AcpBridgeEvent::Metadata {
                title,
                model,
                cli_session_id,
                transcript_path,
            } => self.apply_acp_metadata_update(
                tab_id,
                title.as_deref(),
                model.as_deref(),
                cli_session_id.as_deref(),
                transcript_path.as_deref(),
            ),
            AcpBridgeEvent::ScreenChunk { text } => {
                let pane = {
                    let guard = lock_unpoisoned(&self.state);
                    guard
                        .tabs
                        .get(tab_id)
                        .and_then(|t| t.backing.as_virtual().cloned())
                };
                if let Some(vp) = pane {
                    vp.append_text(&text);
                }
                Ok(())
            }
            AcpBridgeEvent::Close { exit_code } => {
                self.acp_bridge_disconnected_inner(tab_id, exit_code);
                Ok(())
            }
        }
    }

    fn acp_bridge_disconnected_inner(&self, tab_id: &str, exit_code: Option<i32>) {
        let (notify_enabled, _) = self.orchestrator_notify_config();
        let outcome = {
            let mut guard = lock_unpoisoned(&self.state);
            let Some(tab) = guard.tabs.get_mut(tab_id) else {
                return;
            };
            if !tab.backing.is_alive()
                && matches!(tab.dto.status, TabStatus::Exited | TabStatus::Error)
            {
                return;
            }
            let prev_status = tab.dto.status;
            if let Some(vp) = tab.backing.as_virtual() {
                vp.mark_exited();
            }
            let sub_job = tab.backing.job_for_subs();
            for sub in tab.subagents.values() {
                sub.cancel.cancel();
            }
            tab.initial_prompt_pending = false;
            let code = exit_code.unwrap_or(0);
            tab.dto.exit_code = Some(code);
            tab.dto.status = if code == 0 {
                TabStatus::Exited
            } else {
                TabStatus::Error
            };
            tab.dto.updated_at_ms = now_unix_ms();
            let dto = tab.snapshot_dto();
            record_tab_history_locked(&mut guard, tab_id, true);
            let enqueued = on_tab_status_transition_locked(
                &mut guard,
                tab_id,
                prev_status,
                false,
                notify_enabled,
            );
            Some((dto, sub_job, enqueued))
        };

        if let Some((dto, sub_job, enqueued)) = outcome {
            let _ = sub_job.terminate();
            self.emit(MuxEvent::TabUpdated { tab: dto });
            self.persist_live_sessions();
            self.sub_notify.notify_waiters();
            self.tab_notify.notify_waiters();
            if enqueued {
                self.inbox_notify.notify_waiters();
            }
        }
    }

    fn last_tab_event_seq(&self, tab_id: &str) -> u64 {
        self.event_store
            .as_ref()
            .map_or(0, |store| store.last_seq(tab_id))
    }

    fn append_tab_event(
        &self,
        tab_id: &str,
        meta: EventMeta<'_>,
        event: TabEvent,
    ) -> TabEventEnvelope {
        // A failed append goes out as an ephemeral `seq == 0` frame: any number here could
        // collide with the tab's durable seq space.
        let seq = match &self.event_store {
            Some(store) => match store.append(tab_id, meta, event.clone()) {
                Ok(env) => return env,
                Err(_) => 0,
            },
            None => self.fallback_event_seq.fetch_add(1, Ordering::Relaxed),
        };
        TabEventEnvelope {
            tab_id: tab_id.to_owned(),
            seq,
            generation: meta.generation,
            timestamp_ms: now_unix_ms(),
            turn_id: meta.turn_id.map(str::to_owned),
            step_id: meta.step_id.map(str::to_owned),
            sub_id: meta.sub_id.map(str::to_owned),
            event,
        }
    }

    fn read_tab_events_after(&self, tab_id: &str, after_seq: u64) -> Result<Vec<TabEventEnvelope>> {
        let Some(store) = &self.event_store else {
            return Ok(Vec::new());
        };
        // Bound replay to the latest `DEFAULT_REPLAY_LIMIT` events so startup replay stays
        // fast and bounded while always reaching the live tail with zero gap before live events.
        store.read_latest_after(tab_id, after_seq, DEFAULT_REPLAY_LIMIT)
    }

    fn emit_structured_subagent_activity(&self, tab_id: &str, sub: &SubagentPaneDto) {
        let runtime = {
            let guard = lock_unpoisoned(&self.state);
            guard
                .tabs
                .get(tab_id)
                .and_then(|t| t.backing.as_structured().cloned())
        };
        let Some(runtime) = runtime else {
            return;
        };
        let event = TabEvent::SubagentActivity {
            sub_id: sub.id.clone(),
            parent_call_id: None,
            tier: Some(sub.tier),
            role: sub.role.clone(),
            status: sub.status,
            summary: sub.summary.clone(),
        };
        let env = self.append_tab_event(
            tab_id,
            EventMeta {
                generation: runtime.generation(),
                sub_id: Some(sub.id.as_str()),
                ..EventMeta::default()
            },
            event,
        );
        let _ = runtime.live_tx.send(env.clone());
        let mut guard = lock_unpoisoned(&self.state);
        if let Some(tab) = guard.tabs.get_mut(tab_id) {
            tab.dto.last_seq = tab.dto.last_seq.max(env.seq);
        }
    }

    fn subscribe_tab_events_inner(
        &self,
        tab_id: &str,
        after_seq: u64,
    ) -> Result<TabEventsAttachment> {
        // Subscribe to the live channel BEFORE reading SQLite so no event emitted between
        // replay read and live attachment can ever be missed.
        let live_rx = {
            let guard = lock_unpoisoned(&self.state);
            let tab = guard
                .tabs
                .get(tab_id)
                .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{tab_id}`")))?;
            if let Some(rt) = tab.backing.as_structured() {
                rt.live_tx.subscribe()
            } else {
                self.pty_live_subscribe(tab)
            }
        };
        let replay = self.read_tab_events_after(tab_id, after_seq)?;
        Ok(TabEventsAttachment { replay, live_rx })
    }

    fn structured_runtime_for_tab(&self, tab_id: &str) -> Result<Arc<StructuredTabRuntime>> {
        let guard = lock_unpoisoned(&self.state);
        let tab = guard
            .tabs
            .get(tab_id)
            .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{tab_id}`")))?;
        tab.backing.as_structured().cloned().ok_or_else(|| {
            HrnError::Config(format!(
                "tab `{tab_id}` is not using a structured transport"
            ))
        })
    }

    async fn approve_tab_inner(&self, tab_id: &str, req: TabApproveRequest) -> Result<()> {
        let pty_agy = {
            let guard = lock_unpoisoned(&self.state);
            let tab = guard
                .tabs
                .get(tab_id)
                .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{tab_id}`")))?;
            match &tab.backing {
                TabBacking::Structured { runtime, .. } => Ok(Arc::clone(runtime)),
                TabBacking::Pty { pane, .. } if tab.dto.driver == AgentDriverKind::Agy => {
                    Err(Some(Arc::clone(pane)))
                }
                TabBacking::Pty { .. } | TabBacking::ExternalAcp { .. } => Err(None),
            }
        };
        match pty_agy {
            Ok(runtime) => runtime.session.resolve_approval(req.id, req.decision).await,
            Err(Some(pane)) => self.resolve_agy_pty_approval(tab_id, &pane, req),
            Err(None) => Err(HrnError::Config(format!(
                "tab `{tab_id}` is not using a structured transport"
            ))),
        }
    }

    async fn answer_tab_ask_inner(&self, tab_id: &str, req: TabAskAnswerRequest) -> Result<()> {
        let runtime = self.structured_runtime_for_tab(tab_id)?;
        runtime.session.resolve_ask(req.id, req.answers).await
    }

    async fn approve_tab_once_inner(
        &self,
        tab_id: &str,
        req: TabApproveRequest,
    ) -> Result<TabMutationOutcome> {
        let target = {
            let guard = lock_unpoisoned(&self.state);
            let tab = guard
                .tabs
                .get(tab_id)
                .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{tab_id}`")))?;
            match &tab.backing {
                TabBacking::Structured { runtime, .. } => Ok(Arc::clone(runtime)),
                TabBacking::Pty { pane, .. } if tab.dto.driver == AgentDriverKind::Agy => Err(
                    Some((Arc::clone(pane), tab.pending_pty_approval_id.clone())),
                ),
                TabBacking::Pty { .. } | TabBacking::ExternalAcp { .. } => Err(None),
            }
        };
        match target {
            Ok(runtime) => {
                match runtime.claim_approval(&req.id, &req.decision) {
                    PromptClaim::Same => return Ok(TabMutationOutcome::Already),
                    PromptClaim::Different => return Ok(TabMutationOutcome::AlreadyResolved),
                    PromptClaim::New => {}
                }
                let id = req.id.clone();
                let result = runtime.session.resolve_approval(req.id, req.decision).await;
                if result.is_err() {
                    runtime.forget_approval(&id);
                }
                result.map(|()| TabMutationOutcome::Applied)
            }
            Err(Some((pane, pending_id))) => {
                if pending_id.as_deref() != Some(req.id.as_str())
                    && detect_agy_permission_prompt(&pane.screen_text()).is_none()
                {
                    return Ok(TabMutationOutcome::AlreadyResolved);
                }
                self.resolve_agy_pty_approval(tab_id, &pane, req)?;
                Ok(TabMutationOutcome::Applied)
            }
            Err(None) => Err(HrnError::Config(format!(
                "tab `{tab_id}` is not using a structured transport"
            ))),
        }
    }

    fn resolve_agy_pty_approval(
        &self,
        tab_id: &str,
        pane: &PtyPane,
        req: TabApproveRequest,
    ) -> Result<()> {
        let screen = pane.screen_text();
        let bytes = agy_pty_approval_bytes(&screen, &req.decision);
        pane.write_input(bytes)?;
        let (notify_enabled, _) = self.orchestrator_notify_config();
        let updated = {
            let mut guard = lock_unpoisoned(&self.state);
            let Some(tab) = guard.tabs.get_mut(tab_id) else {
                return Ok(());
            };
            let prev_status = tab.dto.status;
            tab.pending_pty_approval_id = None;
            tab.dto.pending_approvals = 0;
            if tab.dto.attention == TabAttention::Approval {
                tab.dto.attention = TabAttention::None;
            }
            if tab.dto.status == TabStatus::WaitingInput {
                tab.dto.status = TabStatus::Working;
            }
            tab.dto.updated_at_ms = now_unix_ms();
            let generation = tab.pane_gen;
            let dto = tab.snapshot_dto();
            let _ = on_tab_status_transition_locked(
                &mut guard,
                tab_id,
                prev_status,
                false,
                notify_enabled,
            );
            Some((generation, dto))
        };
        if let Some((generation, dto)) = updated {
            self.publish_pty_event(
                tab_id,
                generation,
                TabEvent::ApprovalResolved {
                    id: req.id,
                    decision: req.decision,
                    resolved_by: Some("user".to_owned()),
                },
            );
            self.emit(MuxEvent::TabUpdated { tab: dto });
            self.tab_notify.notify_waiters();
        }
        Ok(())
    }

    async fn answer_tab_ask_once_inner(
        &self,
        tab_id: &str,
        req: TabAskAnswerRequest,
    ) -> Result<TabMutationOutcome> {
        let runtime = self.structured_runtime_for_tab(tab_id)?;
        match runtime.claim_ask(&req.id, req.answers.as_ref()) {
            PromptClaim::Same => return Ok(TabMutationOutcome::Already),
            PromptClaim::Different => return Ok(TabMutationOutcome::AlreadyResolved),
            PromptClaim::New => {}
        }
        let id = req.id.clone();
        let result = runtime.session.resolve_ask(req.id, req.answers).await;
        if result.is_err() {
            runtime.forget_ask(&id);
        }
        result.map(|()| TabMutationOutcome::Applied)
    }

    async fn cancel_tab_turn_inner(
        &self,
        tab_id: &str,
        req: TabCancelRequest,
    ) -> Result<TabMutationOutcome> {
        if let Some(turn_id) = req.turn_id.as_deref()
            && !self.is_turn_running(tab_id, turn_id)?
        {
            return Ok(TabMutationOutcome::Noop);
        }
        self.cancel_tab_inner(tab_id)
            .await
            .map(|()| TabMutationOutcome::Applied)
    }

    /// Structured tabs track their own turns; PTY tabs use the turns read from the transcript.
    fn is_turn_running(&self, tab_id: &str, turn_id: &str) -> Result<bool> {
        let runtime = {
            let guard = lock_unpoisoned(&self.state);
            let tab = guard
                .tabs
                .get(tab_id)
                .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{tab_id}`")))?;
            tab.backing.as_structured().cloned()
        };
        Ok(match runtime {
            Some(runtime) => runtime.is_turn_running(turn_id),
            None => lock_unpoisoned(&self.pty_running_turns)
                .get(tab_id)
                .is_some_and(|running| running == turn_id),
        })
    }

    async fn cancel_tab_inner(&self, tab_id: &str) -> Result<()> {
        let backing = {
            let guard = lock_unpoisoned(&self.state);
            let tab = guard
                .tabs
                .get(tab_id)
                .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{tab_id}`")))?;
            match &tab.backing {
                TabBacking::Structured { runtime, .. } => Ok(Arc::clone(runtime)),
                TabBacking::Pty { pane, .. } => Err(Some((Arc::clone(pane), tab.dto.driver))),
                TabBacking::ExternalAcp { .. } => Err(None),
            }
        };
        match backing {
            Ok(runtime) => runtime.session.cancel().await,
            Err(Some((pty, driver))) => pty.write_input(pty_interrupt_bytes(driver)),
            Err(None) => Err(HrnError::Config(format!(
                "tab `{tab_id}` is managed by an external ACP host"
            ))),
        }
    }

    async fn tab_session_action_inner(
        &self,
        tab_id: &str,
        req: TabSessionActionRequest,
    ) -> Result<serde_json::Value> {
        let runtime = self.structured_runtime_for_tab(tab_id)?;
        runtime.session.session_action(req).await
    }

    async fn switch_tab_transport_inner(
        self: Arc<Self>,
        tab_id: String,
        req: SwitchTransportRequest,
    ) -> Result<TabDto> {
        let base_url = self.base_url()?;
        let mut prepared = match self.prepare_transport_switch(&tab_id, &req)? {
            PreparedTransportSwitch::Noop(dto) => return Ok(dto),
            PreparedTransportSwitch::Switch(plan) => plan,
        };
        let _guard = RestartingTabGuard {
            mgr: Arc::clone(&self),
            tab_id: tab_id.clone(),
        };

        if let Some(old_backing) = prepared.old_backing.take() {
            if prepared.was_working && req.force {
                cancel_old_backing_for_switch(&old_backing).await;
                tokio::time::sleep(Duration::from_millis(150)).await;
            }
            let old_cleanup_guards = std::mem::take(&mut prepared.old_cleanup_guards);
            teardown_old_backing_for_switch(prepared.driver, old_backing, old_cleanup_guards).await;
        }

        let new_tool_pub = self
            .ensure_tool_bridge()
            .and_then(|b| b.publish_tab(&tab_id, prepared.cwd.clone(), false).ok());
        let launch_role = self.build_tab_role(
            prepared.role,
            prepared.ws_binding.as_ref(),
            &tab_id,
            &prepared.new_tab_token,
            &base_url,
        )?;
        let new_pane_id = format!("pane_{tab_id}_g{}", prepared.next_generation);
        let spawned = match self
            .spawn_replacement_backing_for_switch(
                &tab_id,
                &prepared,
                &base_url,
                launch_role,
                new_tool_pub,
            )
            .await
        {
            Ok(b) => b,
            Err(err) => {
                self.mark_tab_restart_failed(&tab_id);
                return Err(err);
            }
        };

        let dto = self.install_switched_backing(&tab_id, &prepared, new_pane_id, spawned)?;
        self.emit(MuxEvent::TabUpdated { tab: dto.clone() });
        self.persist_live_sessions();
        self.tab_notify.notify_waiters();
        Ok(dto)
    }

    #[expect(
        clippy::too_many_lines,
        reason = "validates switch capability/409 conflict, rotates tokens/generation, and preserves single-owner session lease"
    )]
    fn prepare_transport_switch(
        &self,
        tab_id: &str,
        req: &SwitchTransportRequest,
    ) -> Result<PreparedTransportSwitch> {
        let mut guard = lock_unpoisoned(&self.state);
        if guard.restarting_tabs.contains(tab_id) {
            return Err(HrnError::Conflict(format!(
                "tab `{tab_id}` is already restarting or switching transport"
            )));
        }
        let (driver, from, cli_sid, was_working, cwd, role, ws_id, cols, rows, model, old_pane_id) = {
            let tab = guard
                .tabs
                .get(tab_id)
                .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{tab_id}`")))?;
            if tab.backing.is_acp() {
                return Err(HrnError::InvalidState(format!(
                    "tab `{tab_id}` is managed by an external ACP host and cannot switch transport"
                )));
            }
            if tab.dto.transport == req.transport {
                return Ok(PreparedTransportSwitch::Noop(tab.snapshot_dto()));
            }
            validate_transport_switch_target(tab_id, tab.dto.driver, &tab.backing, &req.transport)?;
            let sid = tab
                .dto
                .cli_session_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .ok_or_else(|| {
                    HrnError::InvalidState(format!(
                        "tab `{tab_id}` has no native `cli_session_id` yet; \
                         complete at least one turn before switching transport"
                    ))
                })?;
            if tab.dto.status == TabStatus::Working && !req.force {
                return Err(HrnError::Conflict(format!(
                    "tab `{tab_id}` is currently working; \
                     pass force=true to cancel and switch transport"
                )));
            }
            let (cols, rows) = tab.backing.size();
            (
                tab.dto.driver,
                tab.dto.transport.clone(),
                sid,
                tab.dto.status == TabStatus::Working,
                tab.cwd.clone(),
                tab.dto.effective_role(),
                tab.dto.workspace_id.clone(),
                cols,
                rows,
                tab.dto.model.clone(),
                tab.dto.pane_id.clone(),
            )
        };

        let ws_binding = ws_id.as_deref().and_then(|id| {
            guard.workspaces.get(id).map(|w| WorkspaceBinding {
                id: w.dto.id.clone(),
                name: w.dto.name.clone(),
                ws_token: w.ws_token.clone(),
            })
        });
        let new_hook_token = generate_token()?;
        let new_tab_token = generate_token()?;

        // Continuous single-owner lease: keep the tab registered while marking it switching.
        guard.restarting_tabs.insert(tab_id.to_owned());
        let tab = guard
            .tabs
            .get_mut(tab_id)
            .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{tab_id}`")))?;
        let next_generation =
            rotate_tab_credentials_locked(tab, new_hook_token.clone(), new_tab_token.clone());
        if let Some(w) = tab.exit_watcher.take() {
            w.abort();
        }
        if let Some(w) = tab.ready_watcher.take() {
            w.abort();
        }
        let old_auto_approve = tab.auto_approve;
        let old_cleanup_guards = std::mem::take(&mut tab.cleanup_guards);
        let old_backing = match &tab.backing {
            TabBacking::Pty { pane, job } => OldSwitchBacking::Pty {
                pane: Arc::clone(pane),
                job: Arc::clone(job),
            },
            TabBacking::Structured { pane, job, runtime } => OldSwitchBacking::Structured {
                pane: Arc::clone(pane),
                job: Arc::clone(job),
                runtime: Arc::clone(runtime),
            },
            TabBacking::ExternalAcp { .. } => {
                return Err(HrnError::Config(
                    "external ACP tabs cannot switch transport".to_owned(),
                ));
            }
        };

        Ok(PreparedTransportSwitch::Switch(TransportSwitchPlan {
            driver,
            from,
            to: req.transport.clone(),
            cli_session_id: cli_sid,
            was_working,
            cwd,
            role,
            ws_binding,
            cols,
            rows,
            model,
            auto_approve: old_auto_approve,
            old_pane_id,
            next_generation,
            new_hook_token,
            new_tab_token,
            old_backing: Some(old_backing),
            old_cleanup_guards,
        }))
    }

    async fn spawn_replacement_backing_for_switch(
        &self,
        tab_id: &str,
        plan: &TransportSwitchPlan,
        base_url: &str,
        launch_role: TabLaunchRole,
        tool_publication: Option<TabToolPublication>,
    ) -> Result<SwitchedBackingSpawn> {
        match plan.to {
            TabTransport::Pty => {
                let (job, pane, cleanup_guards) = spawn_tab_pane_and_job(TabSpawnSpec {
                    tab_id,
                    driver: plan.driver,
                    cwd: &plan.cwd,
                    model: plan.model.clone(),
                    auto_approve: plan.auto_approve,
                    resume_session_id: Some(plan.cli_session_id.clone()),
                    cols: plan.cols,
                    rows: plan.rows,
                    base_url,
                    hook_token: &plan.new_hook_token,
                    tool_sock: tool_publication.as_ref().map(TabToolPublication::sock),
                    role: launch_role,
                })?;
                Ok(SwitchedBackingSpawn::Pty {
                    pane,
                    job,
                    cleanup_guards,
                    tool_publication,
                })
            }
            TabTransport::Structured { protocol } => {
                let artifacts_dir = self.data_dir.join("mux-artifacts").join(tab_id);
                let extra_env = build_structured_tab_env(
                    plan.driver,
                    &launch_role,
                    tool_publication.as_ref().map(TabToolPublication::sock),
                    &artifacts_dir,
                );
                let system_prompt = system_prompt_for_role(&launch_role);
                let job = Arc::new(ProcessJob::new()?);
                let worker_id = self.structured_worker_seq.fetch_add(1, Ordering::Relaxed);
                let (session, updates_rx) = spawn_structured_session(
                    StructuredSpawnSpec {
                        worker_id,
                        protocol,
                        cwd: &plan.cwd,
                        data_dir: &self.data_dir,
                        model: plan.model.as_deref(),
                        system_prompt: Some(&system_prompt),
                        resume_session_id: Some(&plan.cli_session_id),
                        extra_env,
                        host: self.host.as_ref(),
                    },
                    &job,
                )
                .await?;
                let pane = Arc::new(VirtualPane::new(plan.cols, plan.rows));
                let runtime = Arc::new(StructuredTabRuntime::new(session, plan.next_generation));
                Ok(SwitchedBackingSpawn::Structured {
                    pane,
                    job,
                    runtime,
                    updates_rx,
                    artifacts_dir,
                    tool_publication,
                })
            }
            TabTransport::Acp { .. } | TabTransport::Unknown => Err(HrnError::Config(
                "unsupported transport switch target".to_owned(),
            )),
        }
    }

    fn install_switched_backing(
        self: &Arc<Self>,
        tab_id: &str,
        plan: &TransportSwitchPlan,
        new_pane_id: String,
        spawned: SwitchedBackingSpawn,
    ) -> Result<TabDto> {
        let switched_env = self.append_tab_event(
            tab_id,
            EventMeta {
                generation: plan.next_generation,
                ..EventMeta::default()
            },
            TabEvent::TransportSwitched {
                from: plan.from.clone(),
                to: plan.to.clone(),
                generation: plan.next_generation,
            },
        );
        let mut guard = lock_unpoisoned(&self.state);
        let Some(tab) = guard.tabs.get_mut(tab_id) else {
            return Err(HrnError::NotFound(format!(
                "tab `{tab_id}` was closed while switching transport"
            )));
        };
        tab.pane_gen = plan.next_generation;
        tab.dto.transport = plan.to.clone();
        tab.dto.pane_id.clone_from(&new_pane_id);
        tab.dto.last_seq = tab.dto.last_seq.max(switched_env.seq);
        tab.dto.exit_code = None;
        tab.dto.pending_approvals = 0;
        tab.dto.attention = TabAttention::None;
        tab.dto.updated_at_ms = switched_env.timestamp_ms;
        tab.prompt_count = 0;
        tab.initial_prompt_pending = false;
        tab.seen_hook = false;
        tab.agy_waiting_background = false;
        tab.pending_turn_done = None;

        let (dto, pane_handle) = match spawned {
            SwitchedBackingSpawn::Pty {
                pane,
                job,
                cleanup_guards,
                tool_publication,
            } => {
                tab.backing = TabBacking::Pty {
                    pane: Arc::clone(&pane),
                    job,
                };
                tab.cleanup_guards = cleanup_guards;
                tab.tool_publication = tool_publication;
                tab.dto.capabilities = None;
                tab.dto.status = TabStatus::Starting;
                tab.exit_watcher = Some(spawn_pane_exit_watcher(
                    Arc::clone(self),
                    tab_id.to_owned(),
                    Arc::clone(&pane),
                ));
                tab.ready_watcher = Some(spawn_tab_status_watcher(
                    Arc::clone(self),
                    tab_id.to_owned(),
                    plan.driver,
                    Arc::clone(&pane),
                ));
                (tab.snapshot_dto(), PaneHandle::Pty(pane))
            }
            SwitchedBackingSpawn::Structured {
                pane,
                job,
                runtime,
                updates_rx,
                artifacts_dir,
                tool_publication,
            } => {
                let _ = runtime.live_tx.send(switched_env);
                tab.dto.capabilities = Some(runtime.session.capabilities());
                if let Some(sid) = runtime.session.cli_session_id() {
                    tab.dto.cli_session_id = Some(sid);
                }
                if let Some(m) = runtime.session.model() {
                    tab.dto.model = Some(m);
                }
                tab.dto.status = TabStatus::Idle;
                tab.cleanup_guards = Vec::new();
                tab.tool_publication = tool_publication;
                let loop_handle = tokio::spawn(run_structured_tab_loop(
                    Arc::clone(self),
                    tab_id.to_owned(),
                    Arc::clone(&runtime),
                    Arc::clone(&pane),
                    artifacts_dir,
                    updates_rx,
                ));
                tab.exit_watcher = Some(loop_handle);
                tab.ready_watcher = None;
                tab.backing = TabBacking::Structured {
                    pane: Arc::clone(&pane),
                    job,
                    runtime,
                };
                (tab.snapshot_dto(), PaneHandle::Virtual(pane))
            }
        };
        guard.panes.remove(&plan.old_pane_id);
        guard.panes.insert(new_pane_id, pane_handle);
        record_tab_history_locked(&mut guard, tab_id, false);
        Ok(dto)
    }
}

enum PreparedTransportSwitch {
    Noop(TabDto),
    Switch(TransportSwitchPlan),
}

enum OldSwitchBacking {
    Pty {
        pane: Arc<PtyPane>,
        job: Arc<ProcessJob>,
    },
    Structured {
        pane: Arc<VirtualPane>,
        job: Arc<ProcessJob>,
        runtime: Arc<StructuredTabRuntime>,
    },
}

struct TransportSwitchPlan {
    driver: AgentDriverKind,
    from: TabTransport,
    to: TabTransport,
    cli_session_id: String,
    was_working: bool,
    cwd: PathBuf,
    role: TabRole,
    ws_binding: Option<WorkspaceBinding>,
    cols: u16,
    rows: u16,
    model: Option<String>,
    auto_approve: bool,
    old_pane_id: String,
    next_generation: u64,
    new_hook_token: String,
    new_tab_token: String,
    old_backing: Option<OldSwitchBacking>,
    old_cleanup_guards: Vec<CleanupGuard>,
}

enum SwitchedBackingSpawn {
    Pty {
        pane: Arc<PtyPane>,
        job: Arc<ProcessJob>,
        cleanup_guards: Vec<CleanupGuard>,
        tool_publication: Option<TabToolPublication>,
    },
    Structured {
        pane: Arc<VirtualPane>,
        job: Arc<ProcessJob>,
        runtime: Arc<StructuredTabRuntime>,
        updates_rx: mpsc::UnboundedReceiver<AgentSessionUpdate>,
        artifacts_dir: PathBuf,
        tool_publication: Option<TabToolPublication>,
    },
}

fn validate_transport_switch_target(
    tab_id: &str,
    driver: AgentDriverKind,
    backing: &TabBacking,
    target: &TabTransport,
) -> Result<()> {
    match target {
        TabTransport::Pty => {
            if let Some(rt) = backing.as_structured()
                && !rt.session.capabilities().switch_to_pty
            {
                return Err(HrnError::Config(format!(
                    "tab `{tab_id}` ({}) does not support live switching to PTY (`switch_to_pty=false`)",
                    driver.as_str()
                )));
            }
            Ok(())
        }
        TabTransport::Structured { protocol } => {
            let expected = structured_protocol_for_driver(driver).ok_or_else(|| {
                HrnError::Config(format!(
                    "driver `{}` does not support structured transport",
                    driver.as_str()
                ))
            })?;
            if *protocol != expected {
                return Err(HrnError::Config(format!(
                    "driver `{}` requires structured protocol `{expected:?}`, not `{protocol:?}`",
                    driver.as_str()
                )));
            }
            Ok(())
        }
        TabTransport::Acp { .. } | TabTransport::Unknown => Err(HrnError::Config(format!(
            "cannot switch tab `{tab_id}` to `{target:?}`"
        ))),
    }
}

/// Atomically advance `pane_gen` (`transport_generation`), rotate per-tab hook & tab tokens, and
/// drop the previous `HRN_TOOL_SOCK` publication so late requests from the dying process are
/// rejected immediately.
fn rotate_tab_credentials_locked(
    tab: &mut TabEntry,
    new_hook_token: String,
    new_tab_token: String,
) -> u64 {
    let next_gen = tab.pane_gen.saturating_add(1);
    tab.pane_gen = next_gen;
    tab.hook_token = new_hook_token;
    tab.tab_token = new_tab_token;
    tab.tool_publication = None;
    next_gen
}

async fn cancel_old_backing_for_switch(backing: &OldSwitchBacking) {
    match backing {
        OldSwitchBacking::Pty { pane, .. } => {
            let _ = pane.write_input(b"\x03");
        }
        OldSwitchBacking::Structured { runtime, .. } => {
            let _ = runtime.session.cancel().await;
        }
    }
}

async fn teardown_old_backing_for_switch(
    driver: AgentDriverKind,
    backing: OldSwitchBacking,
    cleanup_guards: Vec<CleanupGuard>,
) {
    match backing {
        OldSwitchBacking::Pty { pane, job } => {
            // Keep draining ConPTY stdout continuously throughout graceful exit and
            // `ClosePseudoConsole` to prevent Windows ConPTY pipe deadlocks.
            let mut drain_rx = pane.subscribe();
            let drain_task = tokio::spawn(async move {
                while let Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) =
                    drain_rx.recv().await
                {}
            });
            if pane.is_alive() {
                graceful_exit_pane(driver, &pane).await;
                let _ = tokio::time::timeout(GRACEFUL_CLOSE_WAIT, pane.wait()).await;
            }
            let _ = job.terminate();
            let _ = pane.kill();
            wait_for_job_drain(&job, Duration::from_millis(1500)).await;
            drain_task.abort();
        }
        OldSwitchBacking::Structured { pane, job, runtime } => {
            let _ = runtime.session.shutdown().await;
            pane.mark_exited();
            let _ = job.terminate();
            wait_for_job_drain(&job, Duration::from_millis(1500)).await;
        }
    }
    drop(cleanup_guards);
}

async fn wait_for_job_drain(job: &ProcessJob, timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        match job.active_process_count() {
            Some(0) | None => return,
            Some(_) => tokio::time::sleep(Duration::from_millis(25)).await,
        }
    }
}

struct StructuredTabCreateCtx {
    tab_id: String,
    index: usize,
    pane_id: String,
    protocol: StructuredProtocol,
    driver: AgentDriverKind,
    cwd: PathBuf,
    workspace_id: Option<String>,
    title: Option<String>,
    model: Option<String>,
    role: TabRole,
    launch_role: TabLaunchRole,
    cols: u16,
    rows: u16,
    hook_token: String,
    tab_token: String,
    resume_session_id: Option<String>,
    auto_transcript_path: Option<String>,
    initial_prompt: Option<String>,
    notify_observer: Option<String>,
}

fn restored_transport_for_record(transport: &TabTransport) -> Option<TabTransport> {
    if transport.is_acp() || matches!(transport, TabTransport::Unknown) {
        None
    } else {
        Some(transport.clone())
    }
}

async fn run_structured_tab_loop(
    mgr: Arc<MuxManager>,
    tab_id: String,
    runtime: Arc<StructuredTabRuntime>,
    pane: Arc<VirtualPane>,
    artifacts_dir: PathBuf,
    mut updates_rx: mpsc::UnboundedReceiver<AgentSessionUpdate>,
) {
    while let Some(update) = updates_rx.recv().await {
        match update {
            AgentSessionUpdate::Event {
                turn_id,
                step_id,
                sub_id,
                event,
                replaying,
            } => {
                handle_structured_event(
                    &mgr,
                    &tab_id,
                    &runtime,
                    &pane,
                    &artifacts_dir,
                    StructuredEventInput {
                        turn_id,
                        step_id,
                        sub_id,
                        event,
                        replaying,
                    },
                );
            }
            AgentSessionUpdate::Metadata {
                title,
                model,
                cli_session_id,
                capabilities,
            } => {
                handle_structured_metadata(
                    &mgr,
                    &tab_id,
                    title,
                    model,
                    cli_session_id,
                    capabilities,
                );
            }
            AgentSessionUpdate::Status(status) => {
                handle_structured_status(&mgr, &tab_id, &runtime, status);
            }
            AgentSessionUpdate::Exited { code } => {
                handle_structured_exit(&mgr, &tab_id, &runtime, &pane, code);
                return;
            }
        }
    }
    handle_structured_exit(&mgr, &tab_id, &runtime, &pane, None);
}

struct StructuredEventInput {
    turn_id: Option<String>,
    step_id: Option<String>,
    sub_id: Option<String>,
    event: TabEvent,
    replaying: bool,
}

fn flush_structured_assistant_block(
    mgr: &Arc<MuxManager>,
    tab_id: &str,
    runtime: &Arc<StructuredTabRuntime>,
    meta: EventMeta<'_>,
) -> Option<(u64, String)> {
    let (text, thinking) = runtime.take_accumulated_assistant_block()?;
    let preview = preview_text(&text, 300);
    let env = mgr.append_tab_event(tab_id, meta, TabEvent::AssistantMessage { text, thinking });
    let seq = env.seq;
    let _ = runtime.live_tx.send(env);
    Some((seq, preview))
}

#[expect(
    clippy::too_many_lines,
    reason = "persists write-before-broadcast structured event, updates tab attention/status, and notifies watchers"
)]
fn handle_structured_event(
    mgr: &Arc<MuxManager>,
    tab_id: &str,
    runtime: &Arc<StructuredTabRuntime>,
    pane: &Arc<VirtualPane>,
    artifacts_dir: &Path,
    input: StructuredEventInput,
) {
    if let Some(chunk) = format_event_for_virtual_pane(&input.event) {
        pane.append_text(&chunk);
    }
    if input.event.is_ephemeral() {
        if !input.replaying {
            match &input.event {
                TabEvent::TextDelta { delta, .. } => runtime.push_text_delta(delta),
                TabEvent::ThinkingDelta { delta, .. } => runtime.push_thinking_delta(delta),
                _ => {}
            }
            let _ = runtime.live_tx.send(TabEventEnvelope {
                tab_id: tab_id.to_owned(),
                seq: 0,
                generation: runtime.generation(),
                timestamp_ms: now_unix_ms(),
                turn_id: input.turn_id,
                step_id: input.step_id,
                sub_id: input.sub_id,
                event: input.event,
            });
        }
        return;
    }
    if input.replaying {
        return;
    }

    let meta = EventMeta {
        generation: runtime.generation(),
        turn_id: input.turn_id.as_deref(),
        step_id: input.step_id.as_deref(),
        sub_id: input.sub_id.as_deref(),
    };
    let mut flushed_preview: Option<String> = None;
    let mut max_seq: u64 = 0;
    if matches!(
        input.event,
        TabEvent::ToolStart { .. } | TabEvent::TurnDone { .. } | TabEvent::TurnError { .. }
    ) && let Some((seq, preview)) = flush_structured_assistant_block(mgr, tab_id, runtime, meta)
    {
        max_seq = seq;
        if !preview.trim().is_empty() {
            flushed_preview = Some(preview);
        }
    }

    let mut approval_guard_id: Option<String> = None;
    match &input.event {
        TabEvent::ApprovalRequested { request } => {
            runtime.insert_pending_approval(request.clone());
            if !runtime.has_live_subscribers() {
                approval_guard_id = Some(request.id.clone());
            }
        }
        TabEvent::ApprovalResolved { id, .. } => {
            runtime.remove_pending_approval(id);
        }
        TabEvent::AskRequested { request } => {
            runtime.insert_pending_ask(request.clone());
        }
        TabEvent::AskResolved { id, .. } => {
            runtime.remove_pending_ask(id);
        }
        _ => {}
    }

    let mut event = input.event;
    runtime.enrich_event(&mut event);
    let spilled = apply_artifact_spills(artifacts_dir, event);
    let env = mgr.append_tab_event(tab_id, meta, spilled);
    max_seq = max_seq.max(env.seq);
    let _ = runtime.live_tx.send(env.clone());

    if let Some(req_id) = approval_guard_id {
        spawn_unattached_approval_guard(Arc::clone(mgr), Arc::clone(runtime), req_id);
    }

    let (notify_enabled, _) = mgr.orchestrator_notify_config();
    let outcome = {
        let mut guard = lock_unpoisoned(&mgr.state);
        let Some(tab) = guard.tabs.get_mut(tab_id) else {
            return;
        };
        let prev_status = tab.dto.status;
        let mut turn_finished = false;
        let mut stalled = tab.dto.attention == TabAttention::Stalled;
        tab.dto.last_seq = tab.dto.last_seq.max(max_seq);
        tab.dto.updated_at_ms = env.timestamp_ms;
        if let Some(preview) = flushed_preview {
            tab.dto.last_message = Some(preview);
        }
        match &env.event {
            TabEvent::TurnStart { .. } => {
                tab.dto.status = TabStatus::Working;
                stalled = false;
            }
            TabEvent::AssistantMessage { text, .. } if !text.trim().is_empty() => {
                tab.dto.last_message = Some(preview_text(text, 300));
            }
            TabEvent::TurnDone { text, .. } => {
                tab.dto.status = TabStatus::Idle;
                tab.dto.turn_done_at_ms = Some(env.timestamp_ms);
                if !text.trim().is_empty() {
                    tab.dto.last_message = Some(preview_text(text, 300));
                }
                stalled = false;
                turn_finished = true;
            }
            TabEvent::TurnError { message, .. } => {
                tab.dto.status = TabStatus::Error;
                tab.dto.last_message = Some(preview_text(message, 300));
            }
            TabEvent::ApprovalRequested { .. } | TabEvent::AskRequested { .. } => {
                tab.dto.status = TabStatus::WaitingInput;
            }
            TabEvent::ApprovalResolved { .. } | TabEvent::AskResolved { .. } => {
                if runtime.pending_approval_count() == 0
                    && runtime.pending_ask_count() == 0
                    && tab.dto.status == TabStatus::WaitingInput
                {
                    tab.dto.status = TabStatus::Working;
                }
            }
            TabEvent::Diagnostic { message, .. }
                if message.to_ascii_lowercase().contains("idle") =>
            {
                stalled = true;
            }
            _ => {}
        }
        tab.dto.pending_approvals = runtime.pending_approval_count();
        tab.dto.attention = runtime.compute_attention(tab.dto.status, stalled);
        let next_status = tab.dto.status;
        let dto = tab.snapshot_dto();
        if next_status == TabStatus::Working {
            let _ = cancel_pending_turn_done_locked(&mut guard, tab_id);
        }
        let enqueued = on_tab_status_transition_locked(
            &mut guard,
            tab_id,
            prev_status,
            turn_finished,
            notify_enabled,
        );
        (dto, enqueued)
    };
    mgr.emit(MuxEvent::TabUpdated { tab: outcome.0 });
    mgr.tab_notify.notify_waiters();
    if outcome.1 {
        mgr.inbox_notify.notify_waiters();
    }
}

fn spawn_unattached_approval_guard(
    mgr: Arc<MuxManager>,
    runtime: Arc<StructuredTabRuntime>,
    request_id: String,
) {
    let deadline = unattached_approval_timeout();
    tokio::spawn(async move {
        tokio::time::sleep(deadline).await;
        if mgr.shutting_down.load(Ordering::Acquire) {
            return;
        }
        if runtime.is_approval_pending(&request_id) && !runtime.has_live_subscribers() {
            let _ = runtime
                .session
                .resolve_approval(request_id, ApprovalDecision::Deny)
                .await;
        }
    });
}

fn handle_structured_metadata(
    mgr: &Arc<MuxManager>,
    tab_id: &str,
    title: Option<String>,
    model: Option<String>,
    cli_session_id: Option<String>,
    capabilities: Option<hrn_edge_ipc::BackendCaps>,
) {
    let updated = {
        let mut guard = lock_unpoisoned(&mgr.state);
        let driver = match guard.tabs.get(tab_id) {
            Some(t) => t.dto.driver,
            None => return,
        };
        let allowed_sid = cli_session_id.filter(|sid| {
            !sid.trim().is_empty()
                && find_live_session_id_owner(&guard, driver, sid, Some(tab_id)).is_none()
        });
        let Some(tab) = guard.tabs.get_mut(tab_id) else {
            return;
        };
        let mut changed = false;
        if let Some(t) = title.filter(|s| !s.trim().is_empty())
            && tab.dto.title != t
        {
            tab.dto.title = t;
            changed = true;
        }
        if let Some(m) = model.filter(|s| !s.trim().is_empty())
            && tab.dto.model.as_deref() != Some(m.as_str())
        {
            tab.dto.model = Some(m);
            changed = true;
        }
        if let Some(sid) = allowed_sid
            && tab.dto.cli_session_id.as_deref() != Some(sid.as_str())
        {
            tab.dto.cli_session_id = Some(sid);
            changed = true;
        }
        if let Some(caps) = capabilities {
            tab.dto.capabilities = Some(caps);
            changed = true;
        }
        if !changed {
            return;
        }
        tab.dto.updated_at_ms = now_unix_ms();
        let dto = tab.snapshot_dto();
        record_tab_history_locked(&mut guard, tab_id, false);
        dto
    };
    mgr.emit(MuxEvent::TabUpdated { tab: updated });
    mgr.persist_live_sessions();
    mgr.tab_notify.notify_waiters();
}

fn handle_structured_status(
    mgr: &Arc<MuxManager>,
    tab_id: &str,
    runtime: &Arc<StructuredTabRuntime>,
    status: TabStatus,
) {
    let (notify_enabled, _) = mgr.orchestrator_notify_config();
    let outcome = {
        let mut guard = lock_unpoisoned(&mgr.state);
        let Some(tab) = guard.tabs.get_mut(tab_id) else {
            return;
        };
        let prev_status = tab.dto.status;
        if prev_status == status {
            return;
        }
        tab.dto.status = status;
        tab.dto.updated_at_ms = now_unix_ms();
        tab.dto.pending_approvals = runtime.pending_approval_count();
        tab.dto.attention =
            runtime.compute_attention(status, tab.dto.attention == TabAttention::Stalled);
        let dto = tab.snapshot_dto();
        let enqueued =
            on_tab_status_transition_locked(&mut guard, tab_id, prev_status, false, notify_enabled);
        (dto, enqueued)
    };
    mgr.emit(MuxEvent::TabUpdated { tab: outcome.0 });
    mgr.tab_notify.notify_waiters();
    if outcome.1 {
        mgr.inbox_notify.notify_waiters();
    }
}

fn handle_structured_exit(
    mgr: &Arc<MuxManager>,
    tab_id: &str,
    runtime: &Arc<StructuredTabRuntime>,
    pane: &Arc<VirtualPane>,
    code: Option<i32>,
) {
    if !pane.is_alive() {
        return;
    }
    let meta = EventMeta {
        generation: runtime.generation(),
        ..EventMeta::default()
    };
    let _ = flush_structured_assistant_block(mgr, tab_id, runtime, meta);
    pane.mark_exited();
    let (notify_enabled, _) = mgr.orchestrator_notify_config();
    let outcome = {
        let mut guard = lock_unpoisoned(&mgr.state);
        let Some(tab) = guard.tabs.get_mut(tab_id) else {
            return;
        };
        let prev_status = tab.dto.status;
        tab.initial_prompt_pending = false;
        tab.dto.exit_code = code;
        tab.dto.status = if code.unwrap_or(0) == 0 {
            TabStatus::Exited
        } else {
            TabStatus::Error
        };
        tab.dto.updated_at_ms = now_unix_ms();
        tab.dto.pending_approvals = 0;
        tab.dto.attention = if tab.dto.status == TabStatus::Error {
            TabAttention::Error
        } else {
            TabAttention::None
        };
        let dto = tab.snapshot_dto();
        record_tab_history_locked(&mut guard, tab_id, false);
        let enqueued =
            on_tab_status_transition_locked(&mut guard, tab_id, prev_status, false, notify_enabled);
        (dto, enqueued)
    };
    mgr.emit(MuxEvent::TabUpdated { tab: outcome.0 });
    mgr.persist_live_sessions();
    mgr.tab_notify.notify_waiters();
    if outcome.1 {
        mgr.inbox_notify.notify_waiters();
    }
}

/// Thin newtype implementing [`MuxBackend`] for a shared [`Arc<MuxManager>`].
#[derive(Clone)]
pub struct MuxBackendHandle(pub Arc<MuxManager>);

impl MuxBackend for MuxBackendHandle {
    fn list_workspaces(&self) -> BoxFuture<Result<Vec<WorkspaceDto>>> {
        let list = self.0.list_workspaces_inner();
        Box::pin(async move { Ok(list) })
    }

    fn create_workspace(&self, req: CreateWorkspaceRequest) -> BoxFuture<Result<WorkspaceDto>> {
        let res = self.0.create_workspace_inner(&req);
        Box::pin(async move { res })
    }

    fn rename_workspace(
        &self,
        workspace_id: String,
        name: String,
    ) -> BoxFuture<Result<WorkspaceDto>> {
        let res = self.0.rename_workspace_inner(&workspace_id, &name);
        Box::pin(async move { res })
    }

    fn close_workspace(&self, workspace_id: String) -> BoxFuture<Result<()>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move { this.close_workspace_inner(workspace_id).await })
    }

    fn list_tabs(&self) -> BoxFuture<Result<Vec<TabDto>>> {
        let guard = lock_unpoisoned(&self.0.state);
        let mut list: Vec<TabDto> = guard.tabs.values().map(TabEntry::snapshot_dto).collect();
        list.sort_by_key(|t| t.index);
        Box::pin(async move { Ok(list) })
    }

    fn get_tab(&self, tab_id: String) -> BoxFuture<Result<TabDto>> {
        let res = {
            let guard = lock_unpoisoned(&self.0.state);
            guard
                .tabs
                .get(&tab_id)
                .map(TabEntry::snapshot_dto)
                .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{tab_id}`")))
        };
        Box::pin(async move { res })
    }

    fn create_tab(&self, req: CreateTabRequest) -> BoxFuture<Result<TabDto>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move { this.create_tab_inner(req).await })
    }

    fn rename_tab(&self, tab_id: String, title: String) -> BoxFuture<Result<TabDto>> {
        let res = self.0.rename_tab_inner(&tab_id, &title);
        Box::pin(async move { res })
    }

    fn send_prompt(
        &self,
        tab_id: String,
        req: SendPromptRequest,
    ) -> BoxFuture<Result<SendPromptResponse>> {
        let this = Arc::clone(&self.0);
        this.ensure_prompt_queue_drainer();
        Box::pin(async move { this.send_prompt_inner(tab_id, req).await })
    }

    fn cancel_queued_prompt(&self, tab_id: String, queued_id: String) -> BoxFuture<Result<TabDto>> {
        let res = self.0.cancel_queued_prompt_inner(&tab_id, &queued_id);
        Box::pin(async move { res })
    }

    fn steer_queued_prompt(&self, tab_id: String, queued_id: String) -> BoxFuture<Result<TabDto>> {
        let this = Arc::clone(&self.0);
        this.ensure_prompt_queue_drainer();
        Box::pin(async move { this.steer_queued_prompt_inner(&tab_id, &queued_id).await })
    }

    fn close_tab(&self, tab_id: String) -> BoxFuture<Result<()>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move {
            this.close_tab_inner(tab_id, TabCloseReason::ExternalClose)
                .await
        })
    }

    fn restart_tab(&self, tab_id: String, req: RestartTabRequest) -> BoxFuture<Result<TabDto>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move { this.restart_tab_inner(tab_id, req).await })
    }

    fn restart_tabs(&self, req: RestartTabsRequest) -> BoxFuture<Result<RestartTabsResponse>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move { this.restart_tabs_inner(None, req).await })
    }

    fn prune_tabs(&self) -> BoxFuture<Result<PruneTabsResponse>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move { this.prune_tabs_inner(None).await })
    }

    fn wait_tabs(&self, req: WaitTabsRequest) -> BoxFuture<Result<WaitTabsResponse>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move { this.wait_tabs_inner(None, req).await })
    }

    fn pane_snapshot(&self, pane_id: String) -> BoxFuture<Result<PaneSnapshotDto>> {
        let pane = {
            let guard = lock_unpoisoned(&self.0.state);
            guard.panes.get(&pane_id).cloned()
        };
        let res = pane
            .map(|pane| {
                let (cols, rows) = pane.size();
                let (cursor_row, cursor_col) = pane.cursor_position();
                PaneSnapshotDto {
                    pane_id: pane_id.clone(),
                    cols,
                    rows,
                    cursor_row,
                    cursor_col,
                    alive: pane.is_alive(),
                    screen_text: pane.screen_text(),
                    state_ansi_base64: B64.encode(pane.screen_state_formatted()),
                }
            })
            .ok_or_else(|| HrnError::NotFound(format!("unknown pane `{pane_id}`")));
        Box::pin(async move { res })
    }

    fn pane_write_raw(&self, pane_id: String, data: Vec<u8>) -> BoxFuture<Result<()>> {
        let pane = {
            let guard = lock_unpoisoned(&self.0.state);
            guard.panes.get(&pane_id).cloned()
        };
        let res = match pane {
            None => Err(HrnError::NotFound(format!("unknown pane `{pane_id}`"))),
            Some(PaneHandle::Virtual(_)) => Err(virtual_pane_readonly_error(&pane_id)),
            Some(PaneHandle::Pty(pty)) => {
                let submits_line = data.contains(&b'\r') || data.contains(&b'\n');
                self.0.mark_pane_human_input(&pane_id, submits_line);
                pty.write_input(&data)
            }
        };
        Box::pin(async move { res })
    }

    fn pane_input(&self, pane_id: String, req: PtyInputRequest) -> BoxFuture<Result<()>> {
        let pane = {
            let guard = lock_unpoisoned(&self.0.state);
            guard.panes.get(&pane_id).cloned()
        };
        let Some(pane) = pane else {
            return Box::pin(async move {
                Err(HrnError::NotFound(format!("unknown pane `{pane_id}`")))
            });
        };
        let Some(pty) = pane.as_pty().cloned() else {
            return Box::pin(async move { Err(virtual_pane_readonly_error(&pane_id)) });
        };
        let submits_line = req.submit_enter
            || req
                .text
                .as_deref()
                .is_some_and(|t| t.contains('\r') || t.contains('\n'))
            || req.data_base64.as_deref().is_some_and(|b64| {
                B64.decode(b64.as_bytes())
                    .is_ok_and(|bytes| bytes.contains(&b'\r') || bytes.contains(&b'\n'))
            });
        self.0.mark_pane_human_input(&pane_id, submits_line);
        Box::pin(async move {
            if let Some(b64) = req.data_base64 {
                let bytes = B64
                    .decode(b64.as_bytes())
                    .map_err(|e| HrnError::Config(format!("invalid base64 input: {e}")))?;
                pty.write_input(&bytes)?;
            }
            let mut enter_delay = PASTE_ENTER_DELAY;
            if let Some(text) = req.text {
                if req.bracketed_paste {
                    enter_delay = paste_enter_delay_for(&text);
                    pty.write_bracketed_paste(&text)?;
                } else {
                    pty.write_input(text.as_bytes())?;
                }
            }
            if req.submit_enter {
                tokio::time::sleep(enter_delay).await;
                pty.write_input(b"\r")?;
            }
            Ok(())
        })
    }

    fn pane_resize(&self, pane_id: String, cols: u16, rows: u16) -> BoxFuture<Result<()>> {
        let pane = {
            let guard = lock_unpoisoned(&self.0.state);
            guard.panes.get(&pane_id).cloned()
        };
        let res = match pane {
            None => Err(HrnError::NotFound(format!("unknown pane `{pane_id}`"))),
            Some(PaneHandle::Virtual(_)) => Err(virtual_pane_readonly_error(&pane_id)),
            Some(PaneHandle::Pty(pty)) => pty.resize(cols, rows),
        };
        Box::pin(async move { res })
    }

    fn attach_pane_pty(&self, pane_id: String) -> BoxFuture<Result<MuxPtyAttachment>> {
        let pane = {
            let guard = lock_unpoisoned(&self.0.state);
            guard.panes.get(&pane_id).cloned()
        };
        let res = pane
            .map(|pane| {
                let (cols, rows) = pane.size();
                MuxPtyAttachment {
                    cols,
                    rows,
                    initial_state: pane.screen_state_formatted(),
                    output_rx: pane.subscribe(),
                }
            })
            .ok_or_else(|| HrnError::NotFound(format!("unknown pane `{pane_id}`")));
        Box::pin(async move { res })
    }

    fn subscribe_mux_events(&self) -> BoxFuture<Result<broadcast::Receiver<MuxEventEnvelope>>> {
        let rx = self.0.mux_events.subscribe();
        Box::pin(async move { Ok(rx) })
    }

    fn subscribe_mux_events_after(&self, after_seq: u64) -> BoxFuture<Result<MuxEventsAttachment>> {
        let att = self.0.mux_events.subscribe_after(after_seq);
        Box::pin(async move { Ok(att) })
    }

    fn verify_hook_token(&self, tab_id: &str, token: &str) -> bool {
        let guard = lock_unpoisoned(&self.0.state);
        guard
            .tabs
            .get(tab_id)
            .is_some_and(|t| ct_eq(t.hook_token.as_bytes(), token.as_bytes()))
    }

    fn ingest_hook(
        &self,
        tab_id: String,
        sub_id: Option<String>,
        body: HookIngestBody,
    ) -> BoxFuture<Result<()>> {
        let res = self.0.ingest_hook_inner(&tab_id, sub_id.as_deref(), &body);
        Box::pin(async move { res })
    }

    fn verify_tab_token(&self, tab_id: &str, token: &str) -> bool {
        let guard = lock_unpoisoned(&self.0.state);
        guard
            .tabs
            .get(tab_id)
            .is_some_and(|t| ct_eq(t.tab_token.as_bytes(), token.as_bytes()))
    }

    fn sub_list(&self, tab_id: String) -> BoxFuture<Result<Vec<SubagentPaneDto>>> {
        let res = {
            let guard = lock_unpoisoned(&self.0.state);
            guard
                .tabs
                .get(&tab_id)
                .map(|tab| {
                    tab.sub_order
                        .iter()
                        .filter_map(|id| tab.subagents.get(id).map(|e| e.dto.clone()))
                        .collect()
                })
                .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{tab_id}`")))
        };
        Box::pin(async move { res })
    }

    fn sub_spawn(
        &self,
        tab_id: String,
        req: SubSpawnRequest,
    ) -> BoxFuture<Result<SubagentPaneDto>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move { this.sub_spawn_inner(tab_id, req).await })
    }

    fn sub_batch(
        &self,
        tab_id: String,
        req: SubBatchRequest,
    ) -> BoxFuture<Result<Vec<SubagentPaneDto>>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move {
            let mut spawned = Vec::with_capacity(req.items.len());
            for item in req.items {
                let dto = Arc::clone(&this)
                    .sub_spawn_inner(
                        tab_id.clone(),
                        SubSpawnRequest {
                            role: item.role,
                            prompt: item.prompt,
                            runtime: item.runtime,
                            model: item.model,
                            worktree: item.worktree,
                            read_only: item.read_only,
                            checks: item.checks,
                            apply: item.apply,
                            allowed_paths: item.allowed_paths,
                            denied_paths: item.denied_paths,
                            allow_tools: item.allow_tools,
                            deny_tools: item.deny_tools,
                            max_steps: item.max_steps,
                        },
                    )
                    .await?;
                spawned.push(dto);
            }
            if req.wait && !spawned.is_empty() {
                let ids = spawned.iter().map(|s| s.id.clone()).collect();
                return this
                    .sub_wait_inner(
                        tab_id,
                        SubWaitRequest {
                            ids,
                            timeout_secs: req.timeout_secs,
                        },
                    )
                    .await;
            }
            Ok(spawned)
        })
    }

    fn sub_wait(
        &self,
        tab_id: String,
        req: SubWaitRequest,
    ) -> BoxFuture<Result<Vec<SubagentPaneDto>>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move { this.sub_wait_inner(tab_id, req).await })
    }

    fn sub_result(&self, tab_id: String, sub_id: String) -> BoxFuture<Result<SubResultDto>> {
        let dto_res = {
            let guard = lock_unpoisoned(&self.0.state);
            guard
                .tabs
                .get(&tab_id)
                .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{tab_id}`")))
                .and_then(|t| {
                    t.subagents
                        .get(&sub_id)
                        .map(|e| e.dto.clone())
                        .ok_or_else(|| {
                            HrnError::NotFound(format!(
                                "unknown subagent `{sub_id}` in tab `{tab_id}`"
                            ))
                        })
                })
        };
        Box::pin(async move {
            let dto = dto_res?;
            let artifact_content = match dto.artifact_path.as_deref() {
                Some(path) => tokio::fs::read_to_string(path).await.ok(),
                None => None,
            };
            Ok(SubResultDto {
                subagent: dto,
                artifact_content,
            })
        })
    }

    fn get_mux_config(&self) -> BoxFuture<Result<MuxConfigDto>> {
        let cfg = self.0.get_mux_config_inner();
        Box::pin(async move { Ok(cfg) })
    }

    fn update_mux_config(&self, config: MuxConfigDto) -> BoxFuture<Result<MuxConfigDto>> {
        let res = self.0.update_mux_config_inner(config);
        Box::pin(async move { res })
    }

    fn verify_workspace_token(&self, workspace_id: &str, token: &str) -> bool {
        let guard = lock_unpoisoned(&self.0.state);
        guard
            .workspaces
            .get(workspace_id)
            .is_some_and(|w| ct_eq(w.ws_token.as_bytes(), token.as_bytes()))
    }

    fn verify_tab_workspace_token(&self, tab_id: &str, token: &str) -> bool {
        let guard = lock_unpoisoned(&self.0.state);
        let Some(tab) = guard.tabs.get(tab_id) else {
            return false;
        };
        if tab.dto.effective_role() == TabRole::Director {
            return false;
        }
        let Some(ws_id) = tab.dto.workspace_id.as_deref() else {
            return false;
        };
        guard
            .workspaces
            .get(ws_id)
            .is_some_and(|w| ct_eq(w.ws_token.as_bytes(), token.as_bytes()))
    }

    fn side_query(
        &self,
        tab_id: String,
        req: SideQueryRequest,
        caller_is_relay: bool,
    ) -> BoxFuture<Result<SideQueryResponse>> {
        self.0.side_query_inner(tab_id, req, caller_is_relay)
    }

    fn ws_side_query(
        &self,
        workspace_id: String,
        tab_id: String,
        req: SideQueryRequest,
        caller_is_relay: bool,
    ) -> BoxFuture<Result<SideQueryResponse>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move {
            this.ensure_tab_in_workspace(&workspace_id, &tab_id)?;
            this.side_query_inner(tab_id, req, caller_is_relay).await
        })
    }

    fn list_workspace_tabs(&self, workspace_id: String) -> BoxFuture<Result<Vec<TabDto>>> {
        let res = {
            let guard = lock_unpoisoned(&self.0.state);
            if guard.workspaces.contains_key(&workspace_id) {
                let mut list: Vec<TabDto> = guard
                    .tabs
                    .values()
                    .filter(|t| t.dto.workspace_id.as_deref() == Some(workspace_id.as_str()))
                    .map(TabEntry::snapshot_dto)
                    .collect();
                list.sort_by_key(|t| t.index);
                Ok(list)
            } else {
                Err(HrnError::NotFound(format!(
                    "unknown workspace `{workspace_id}`"
                )))
            }
        };
        Box::pin(async move { res })
    }

    fn get_workspace_tab(&self, workspace_id: String, tab_id: String) -> BoxFuture<Result<TabDto>> {
        let res = self
            .0
            .ensure_tab_in_workspace(&workspace_id, &tab_id)
            .and_then(|()| {
                let guard = lock_unpoisoned(&self.0.state);
                guard
                    .tabs
                    .get(&tab_id)
                    .map(TabEntry::snapshot_dto)
                    .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{tab_id}`")))
            });
        Box::pin(async move { res })
    }

    fn create_workspace_tab(
        &self,
        workspace_id: String,
        mut req: CreateTabRequest,
    ) -> BoxFuture<Result<TabDto>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move {
            if req.effective_role() != TabRole::Session {
                return Err(HrnError::Auth(
                    "workspace Sub-director can only spawn L1 sessions inside its workspace"
                        .to_owned(),
                ));
            }
            if let Some(explicit) = req.workspace_id.as_deref().filter(|s| !s.trim().is_empty())
                && explicit != workspace_id
            {
                return Err(HrnError::Auth(format!(
                    "workspace Sub-director for `{workspace_id}` cannot target `{explicit}`"
                )));
            }
            let _ =
                this.validate_notify_observer(req.notify_tab_id.as_deref(), Some(&workspace_id))?;
            let ws_cwd = {
                let guard = lock_unpoisoned(&this.state);
                guard
                    .workspaces
                    .get(&workspace_id)
                    .map(|w| w.dto.cwd.clone())
                    .ok_or_else(|| {
                        HrnError::NotFound(format!("unknown workspace `{workspace_id}`"))
                    })?
            };
            if req.cwd.trim().is_empty() {
                req.cwd = ws_cwd;
            }
            req.workspace_id = Some(workspace_id);
            req.is_conductor = false;
            req.role = TabRole::Session;
            this.create_tab_inner(req).await
        })
    }

    fn send_workspace_prompt(
        &self,
        workspace_id: String,
        tab_id: String,
        req: SendPromptRequest,
    ) -> BoxFuture<Result<SendPromptResponse>> {
        let this = Arc::clone(&self.0);
        this.ensure_prompt_queue_drainer();
        Box::pin(async move {
            this.ensure_tab_in_workspace(&workspace_id, &tab_id)?;
            let _ =
                this.validate_notify_observer(req.notify_tab_id.as_deref(), Some(&workspace_id))?;
            this.send_prompt_inner(tab_id, req).await
        })
    }

    fn rename_workspace_tab(
        &self,
        workspace_id: String,
        tab_id: String,
        title: String,
    ) -> BoxFuture<Result<TabDto>> {
        let res = self
            .0
            .ensure_tab_in_workspace(&workspace_id, &tab_id)
            .and_then(|()| self.0.rename_tab_inner(&tab_id, &title));
        Box::pin(async move { res })
    }

    fn close_workspace_tab(&self, workspace_id: String, tab_id: String) -> BoxFuture<Result<()>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move {
            this.ensure_tab_in_workspace(&workspace_id, &tab_id)?;
            this.close_tab_inner(
                tab_id,
                TabCloseReason::WorkspaceClose {
                    actor_workspace_id: workspace_id,
                },
            )
            .await
        })
    }

    fn restart_workspace_tab(
        &self,
        workspace_id: String,
        tab_id: String,
        req: RestartTabRequest,
    ) -> BoxFuture<Result<TabDto>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move {
            this.ensure_tab_in_workspace(&workspace_id, &tab_id)?;
            this.restart_tab_inner(tab_id, req).await
        })
    }

    fn restart_workspace_tabs(
        &self,
        workspace_id: String,
        req: RestartTabsRequest,
    ) -> BoxFuture<Result<RestartTabsResponse>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move { this.restart_tabs_inner(Some(workspace_id), req).await })
    }

    fn prune_workspace_tabs(&self, workspace_id: String) -> BoxFuture<Result<PruneTabsResponse>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move { this.prune_tabs_inner(Some(workspace_id)).await })
    }

    fn wait_workspace_tabs(
        &self,
        workspace_id: String,
        req: WaitTabsRequest,
    ) -> BoxFuture<Result<WaitTabsResponse>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move { this.wait_tabs_inner(Some(workspace_id), req).await })
    }

    fn workspace_pane_snapshot(
        &self,
        workspace_id: String,
        pane_id: String,
    ) -> BoxFuture<Result<PaneSnapshotDto>> {
        let res = self
            .0
            .workspace_pane_snapshot_inner(&workspace_id, &pane_id);
        Box::pin(async move { res })
    }

    fn is_virtual_pane(&self, pane_id: &str) -> bool {
        let guard = lock_unpoisoned(&self.0.state);
        guard.panes.get(pane_id).is_some_and(PaneHandle::is_virtual)
    }

    fn acp_register_bridge(
        &self,
        req: AcpBridgeRegister,
    ) -> BoxFuture<Result<AcpBridgeAttachment>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move { this.acp_register_bridge_inner(req).await })
    }

    fn acp_bridge_event(&self, tab_id: String, event: AcpBridgeEvent) -> BoxFuture<Result<()>> {
        let res = self.0.acp_bridge_event_inner(&tab_id, event);
        Box::pin(async move { res })
    }

    fn acp_bridge_disconnected(
        &self,
        tab_id: String,
        exit_code: Option<i32>,
    ) -> BoxFuture<Result<()>> {
        self.0.acp_bridge_disconnected_inner(&tab_id, exit_code);
        Box::pin(async { Ok(()) })
    }

    fn subscribe_tab_events(
        &self,
        tab_id: String,
        after_seq: u64,
    ) -> BoxFuture<Result<TabEventsAttachment>> {
        let res = self.0.subscribe_tab_events_inner(&tab_id, after_seq);
        Box::pin(async move { res })
    }

    fn upload_tab_attachment(
        &self,
        tab_id: String,
        bytes: Vec<u8>,
    ) -> BoxFuture<Result<hrn_edge_ipc::AttachmentDto>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move {
            if !lock_unpoisoned(&this.state).tabs.contains_key(&tab_id) {
                return Err(HrnError::NotFound(format!("unknown tab `{tab_id}`")));
            }
            let data_dir = this.data_dir.clone();
            tokio::task::spawn_blocking(move || {
                crate::attachments::store(&data_dir, &tab_id, &bytes)
            })
            .await
            .map_err(|e| HrnError::Internal(format!("attachment store task: {e}")))?
        })
    }

    fn read_tab_artifact(
        &self,
        tab_id: String,
        artifact_id: String,
    ) -> BoxFuture<Result<hrn_edge_ipc::TabArtifact>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move { this.read_tab_artifact_inner(&tab_id, &artifact_id).await })
    }

    fn approve_tab(&self, tab_id: String, req: TabApproveRequest) -> BoxFuture<Result<()>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move { this.approve_tab_inner(&tab_id, req).await })
    }

    fn answer_tab_ask(&self, tab_id: String, req: TabAskAnswerRequest) -> BoxFuture<Result<()>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move { this.answer_tab_ask_inner(&tab_id, req).await })
    }

    fn cancel_tab(&self, tab_id: String) -> BoxFuture<Result<()>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move { this.cancel_tab_inner(&tab_id).await })
    }

    fn approve_tab_once(
        &self,
        tab_id: String,
        req: TabApproveRequest,
    ) -> BoxFuture<Result<TabMutationOutcome>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move { this.approve_tab_once_inner(&tab_id, req).await })
    }

    fn answer_tab_ask_once(
        &self,
        tab_id: String,
        req: TabAskAnswerRequest,
    ) -> BoxFuture<Result<TabMutationOutcome>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move { this.answer_tab_ask_once_inner(&tab_id, req).await })
    }

    fn cancel_tab_turn(
        &self,
        tab_id: String,
        req: TabCancelRequest,
    ) -> BoxFuture<Result<TabMutationOutcome>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move { this.cancel_tab_turn_inner(&tab_id, req).await })
    }

    fn tab_session_action(
        &self,
        tab_id: String,
        req: TabSessionActionRequest,
    ) -> BoxFuture<Result<serde_json::Value>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move { this.tab_session_action_inner(&tab_id, req).await })
    }

    fn switch_tab_transport(
        &self,
        tab_id: String,
        req: SwitchTransportRequest,
    ) -> BoxFuture<Result<TabDto>> {
        let this = Arc::clone(&self.0);
        Box::pin(async move { this.switch_tab_transport_inner(tab_id, req).await })
    }
}

struct TabSpawnSpec<'a> {
    tab_id: &'a str,
    driver: AgentDriverKind,
    cwd: &'a Path,
    model: Option<String>,
    auto_approve: bool,
    resume_session_id: Option<String>,
    cols: u16,
    rows: u16,
    base_url: &'a str,
    hook_token: &'a str,
    tool_sock: Option<&'a str>,
    role: TabLaunchRole,
}

/// Key that interrupts a running turn in the driver's TUI. `hrn chat` and `agy` map Ctrl+C to
/// quit/exit instead of cancelling the active turn, so both interrupt cleanly on Esc.
const fn pty_interrupt_bytes(driver: AgentDriverKind) -> &'static [u8] {
    match driver {
        AgentDriverKind::Hrn | AgentDriverKind::Agy => b"\x1b",
        AgentDriverKind::Claude | AgentDriverKind::Codex | AgentDriverKind::Shell => b"\x03",
    }
}

fn tab_hook_url(base_url: &str, tab_id: &str) -> String {
    format!("{base_url}/api/hooks/{tab_id}")
}

fn spawn_tab_pane_and_job(
    spec: TabSpawnSpec<'_>,
) -> Result<(Arc<ProcessJob>, Arc<PtyPane>, Vec<CleanupGuard>)> {
    let job = Arc::new(ProcessJob::new()?);
    let launch = build_launch_spec(&TabLaunchContext {
        driver: spec.driver,
        cwd: spec.cwd.to_path_buf(),
        model: spec.model,
        auto_approve: spec.auto_approve,
        resume_session_id: spec.resume_session_id,
        cols: spec.cols,
        rows: spec.rows,
        hook_url: tab_hook_url(spec.base_url, spec.tab_id),
        hook_token: spec.hook_token.to_owned(),
        tool_sock: spec.tool_sock.map(str::to_owned),
        job: Arc::clone(&job),
        role: spec.role,
    })?;
    let pane = Arc::new(PtyPane::spawn(launch.pty_config)?);
    if spec.driver == AgentDriverKind::Claude {
        spawn_claude_trust_watcher(Arc::clone(&pane));
    }
    Ok((job, pane, launch.cleanup_guards))
}

enum ReadyWakeupTarget {
    Pty {
        cwd: PathBuf,
        pane: Arc<PtyPane>,
        cli_session_id: Option<String>,
        use_codex_queue: bool,
    },
    Structured {
        pane: Arc<VirtualPane>,
        runtime: Arc<StructuredTabRuntime>,
    },
}

struct ReadyWakeupDelivery {
    tab_id: String,
    driver: AgentDriverKind,
    target: ReadyWakeupTarget,
    prompt: String,
    updated_tab: TabDto,
    chat_entry: Option<ChatTurnEntry>,
}

struct WakeupRateLimitWarning {
    tab_id: String,
    entry: ChatTurnEntry,
    tab: TabDto,
}

struct DrainWakeupsOutput {
    deliveries: Vec<ReadyWakeupDelivery>,
    warnings: Vec<WakeupRateLimitWarning>,
    next_sleep: Option<Duration>,
}

fn notify_watchers_on_close_locked(
    state: &mut MuxState,
    tab: &TabEntry,
    reason: &TabCloseReason,
    notify_enabled: bool,
) -> bool {
    if matches!(
        reason,
        TabCloseReason::ExternalClose | TabCloseReason::Shutdown
    ) {
        return false;
    }
    if let TabCloseReason::WorkspaceClose { actor_workspace_id } = reason {
        for observer_id in tab.watchers.keys() {
            if let Some(observer) = state.tabs.get_mut(observer_id)
                && observer.dto.effective_role() == TabRole::Subdirector
                && observer.dto.workspace_id.as_deref() == Some(actor_workspace_id.as_str())
            {
                observer.inbox.cancel_tab(&tab.dto.id);
            }
        }
    }
    if !notify_enabled || tab.watchers.is_empty() {
        return false;
    }
    if matches!(tab.dto.status, TabStatus::Exited | TabStatus::Error) {
        return false;
    }
    let summary = match reason {
        TabCloseReason::WorkspaceClose { .. } => "[closed by workspace orchestrator]",
        TabCloseReason::LimitEviction => "[evicted by tab limit]",
        TabCloseReason::AcpTakeover => "[closed by ACP session takeover]",
        TabCloseReason::ExternalClose | TabCloseReason::Shutdown => return false,
    };
    let now = Instant::now();
    let mut enqueued = false;
    for observer_id in tab.watchers.keys() {
        let Some(observer) = state.tabs.get_mut(observer_id) else {
            continue;
        };
        if observer.dto.effective_role() == TabRole::Session {
            continue;
        }
        if let TabCloseReason::WorkspaceClose { actor_workspace_id } = reason
            && observer.dto.effective_role() == TabRole::Subdirector
            && observer.dto.workspace_id.as_deref() == Some(actor_workspace_id.as_str())
        {
            continue;
        }
        observer.inbox.enqueue(
            PendingOrchestratorNotice {
                source_tab_id: tab.dto.id.clone(),
                source_index: tab.dto.index,
                workspace_id: tab.dto.workspace_id.clone(),
                title: tab.dto.title.clone(),
                driver: tab.dto.driver,
                kind: NoticeKind::Exited,
                exit_code: tab.dto.exit_code,
                summary: Some(summary.to_owned()),
            },
            now,
        );
        enqueued = true;
    }
    enqueued
}

fn cancel_pending_notices_for_tab_locked(state: &mut MuxState, source_tab_id: &str) -> bool {
    let mut cancelled = false;
    for tab in state.tabs.values_mut() {
        if tab.inbox.cancel_tab(source_tab_id) {
            cancelled = true;
        }
    }
    cancelled
}

fn cancel_pending_turn_done_locked(state: &mut MuxState, source_tab_id: &str) -> bool {
    let mut cancelled = false;
    for tab in state.tabs.values_mut() {
        if tab.inbox.cancel_turn_done(source_tab_id) {
            cancelled = true;
        }
    }
    cancelled
}

fn on_tab_status_transition_locked(
    state: &mut MuxState,
    tab_id: &str,
    prev_status: TabStatus,
    turn_finished_hook: bool,
    notify_enabled: bool,
) -> bool {
    let now = Instant::now();
    let Some(tab) = state.tabs.get_mut(tab_id) else {
        return false;
    };
    let next_status = tab.dto.status;
    if next_status == TabStatus::Idle && prev_status != TabStatus::Idle {
        tab.inbox.mark_became_idle(now);
    }
    if !notify_enabled || tab.watchers.is_empty() {
        return false;
    }

    let has_running_subagents = tab
        .subagents
        .values()
        .any(|entry| !entry.dto.status.is_terminal());

    let mut fired = Vec::new();
    for (observer_id, watch) in &mut tab.watchers {
        if let Some(kind) = classify_transition_notice(
            prev_status,
            next_status,
            turn_finished_hook,
            has_running_subagents,
            watch,
        ) {
            fired.push((observer_id.clone(), kind));
        }
    }
    if fired.is_empty() {
        return false;
    }

    let source_index = tab.dto.index;
    let workspace_id = tab.dto.workspace_id.clone();
    let title = tab.dto.title.clone();
    let driver = tab.dto.driver;
    let exit_code = tab.dto.exit_code;
    let summary = tab.dto.last_message.clone();

    let mut enqueued = false;
    for (observer_id, kind) in fired {
        if let Some(observer) = state.tabs.get_mut(&observer_id)
            && observer.dto.effective_role() != TabRole::Session
        {
            observer.inbox.enqueue(
                PendingOrchestratorNotice {
                    source_tab_id: tab_id.to_owned(),
                    source_index,
                    workspace_id: workspace_id.clone(),
                    title: title.clone(),
                    driver,
                    kind,
                    exit_code,
                    summary: summary.clone(),
                },
                now,
            );
            enqueued = true;
        }
    }
    enqueued
}

async fn run_notification_dispatcher(weak: Weak<MuxManager>) {
    loop {
        let Some(mgr) = weak.upgrade() else {
            return;
        };
        if mgr.dispatcher_cancel.is_cancelled() {
            return;
        }
        let inbox_notify = Arc::clone(&mgr.inbox_notify);
        let cancel = mgr.dispatcher_cancel.clone();
        let notified = inbox_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let DrainWakeupsOutput {
            deliveries,
            warnings,
            next_sleep,
        } = mgr.drain_ready_orchestrator_deliveries();
        for warning in warnings {
            mgr.emit(MuxEvent::ChatMessage {
                tab_id: warning.tab_id,
                entry: warning.entry,
            });
            mgr.emit(MuxEvent::TabUpdated { tab: warning.tab });
        }
        if !deliveries.is_empty() {
            for delivery in deliveries {
                if cancel.is_cancelled() {
                    return;
                }
                mgr.deliver_orchestrator_wakeup(delivery).await;
            }
            continue;
        }
        drop(mgr);
        if cancel.is_cancelled() {
            return;
        }
        if let Some(delay) = next_sleep {
            let _ = tokio::time::timeout(delay, notified).await;
        } else {
            notified.await;
        }
    }
}

fn spawn_pane_exit_watcher(
    mgr: Arc<MuxManager>,
    tab_id: String,
    pane: Arc<PtyPane>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let exit = pane.wait().await;
        let (notify_enabled, _) = mgr.orchestrator_notify_config();
        let (updated, enqueued) = {
            let mut guard = lock_unpoisoned(&mgr.state);
            let Some(tab) = guard.tabs.get_mut(&tab_id) else {
                return;
            };
            let prev_status = tab.dto.status;
            tab.initial_prompt_pending = false;
            tab.agy_waiting_background = false;
            tab.pending_turn_done = None;
            tab.dto.exit_code = exit.exit_code;
            tab.dto.status = if exit.killed || exit.exit_code.unwrap_or(0) == 0 {
                TabStatus::Exited
            } else {
                TabStatus::Error
            };
            tab.dto.updated_at_ms = now_unix_ms();
            let dto = tab.snapshot_dto();
            record_tab_history_locked(&mut guard, &tab_id, false);
            let enqueued = on_tab_status_transition_locked(
                &mut guard,
                &tab_id,
                prev_status,
                false,
                notify_enabled,
            );
            (dto, enqueued)
        };
        mgr.emit(MuxEvent::TabUpdated { tab: updated });
        mgr.persist_live_sessions();
        mgr.tab_notify.notify_waiters();
        if enqueued {
            mgr.inbox_notify.notify_waiters();
        }
    })
}

async fn wait_for_tab_ready(mgr: &MuxManager, tab_id: &str) {
    let deadline = Instant::now() + INITIAL_PROMPT_SETTLE_MAX;
    while Instant::now() < deadline {
        let ready = {
            let guard = lock_unpoisoned(&mgr.state);
            guard
                .tabs
                .get(tab_id)
                .is_none_or(|t| !t.backing.is_alive() || t.dto.status == TabStatus::Idle)
        };
        if ready {
            tokio::time::sleep(Duration::from_millis(250)).await;
            return;
        }
        tokio::time::sleep(Duration::from_millis(120)).await;
    }
}

struct InitialTabDtoSpec<'a> {
    tab_id: &'a str,
    index: usize,
    workspace_id: Option<String>,
    title: Option<&'a str>,
    driver: AgentDriverKind,
    transport: TabTransport,
    cwd: &'a Path,
    pane_id: &'a str,
    role: TabRole,
    initial_status: TabStatus,
    model: Option<String>,
    cli_session_id: Option<String>,
    cols: u16,
    rows: u16,
}

fn build_initial_tab_dto(spec: InitialTabDtoSpec<'_>) -> TabDto {
    let now = now_unix_ms();
    TabDto {
        id: spec.tab_id.to_owned(),
        index: spec.index,
        workspace_id: spec.workspace_id,
        title: default_tab_title(spec.title, spec.driver, spec.role),
        driver: spec.driver,
        transport: spec.transport,
        cwd: spec.cwd.to_string_lossy().into_owned(),
        pane_id: spec.pane_id.to_owned(),
        is_conductor: spec.role == TabRole::Director,
        role: spec.role,
        status: spec.initial_status,
        model: spec.model,
        cli_session_id: spec.cli_session_id,
        transcript_path: None,
        last_message: None,
        chat_history: Vec::new(),
        cols: spec.cols,
        rows: spec.rows,
        created_at_ms: now,
        updated_at_ms: now,
        exit_code: None,
        turn_done_at_ms: None,
        subagents: Vec::new(),
        capabilities: None,
        last_seq: 0,
        pending_approvals: 0,
        attention: TabAttention::None,
        queued_prompts: Vec::new(),
    }
}

fn default_tab_title(explicit: Option<&str>, driver: AgentDriverKind, role: TabRole) -> String {
    if let Some(title) = explicit.map(str::trim).filter(|s| !s.is_empty()) {
        return title.to_owned();
    }
    match role {
        TabRole::Director => "Director".to_owned(),
        TabRole::Subdirector => "Sub-director".to_owned(),
        TabRole::Session => driver.as_str().to_owned(),
    }
}

fn default_workspace_name(cwd: &Path) -> String {
    cwd.file_name()
        .and_then(|n| n.to_str())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("workspace")
        .to_owned()
}

fn sanitize_workspace_id(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 48 {
        return None;
    }
    if trimmed
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        Some(trimmed.to_owned())
    } else {
        None
    }
}

fn slugify_workspace_id(raw: &str) -> String {
    let mut slug = String::new();
    let mut prev_sep = false;
    for ch in raw.chars() {
        if ch.is_ascii_alphanumeric() {
            slug.push(ch.to_ascii_lowercase());
            prev_sep = false;
        } else if !slug.is_empty() && !prev_sep {
            slug.push('_');
            prev_sep = true;
        }
        if slug.len() >= 36 {
            break;
        }
    }
    while slug.ends_with('_') {
        slug.pop();
    }
    slug
}

fn allocate_workspace_id(
    state: &MuxState,
    index: usize,
    name: &str,
    cwd: &Path,
    explicit_id: Option<&str>,
) -> String {
    if let Some(saved) = explicit_id.and_then(sanitize_workspace_id)
        && !state.workspaces.contains_key(&saved)
    {
        return saved;
    }
    let slug = {
        let from_name = slugify_workspace_id(name);
        if from_name.is_empty() {
            slugify_workspace_id(&default_workspace_name(cwd))
        } else {
            from_name
        }
    };
    if !slug.is_empty() {
        let base = format!("ws_{slug}");
        if !state.workspaces.contains_key(&base) {
            return base;
        }
        let mut suffix = 2usize;
        loop {
            let candidate = format!("{base}_{suffix}");
            if !state.workspaces.contains_key(&candidate) {
                return candidate;
            }
            suffix = suffix.saturating_add(1);
        }
    }
    let mut fallback_idx = index;
    loop {
        let candidate = format!("ws_{fallback_idx}");
        if !state.workspaces.contains_key(&candidate) {
            return candidate;
        }
        fallback_idx = fallback_idx.saturating_add(1);
    }
}

fn allocate_workspace_locked(
    state: &mut MuxState,
    cwd: &Path,
    explicit_name: Option<&str>,
    explicit_id: Option<&str>,
    git_branch: Option<String>,
) -> Result<WorkspaceDto> {
    let ws_token = generate_token()?;
    let index = state.next_workspace_index;
    state.next_workspace_index = index.saturating_add(1);
    let name = explicit_name
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map_or_else(|| default_workspace_name(cwd), ToOwned::to_owned);
    let id = allocate_workspace_id(state, index, &name, cwd, explicit_id);
    let now = now_unix_ms();
    let dto = WorkspaceDto {
        id: id.clone(),
        index,
        name,
        cwd: cwd.to_string_lossy().into_owned(),
        git_branch,
        created_at_ms: now,
        updated_at_ms: now,
    };
    state.workspaces.insert(
        id,
        WorkspaceEntry {
            dto: dto.clone(),
            ws_token,
            git_checked_at: Instant::now(),
        },
    );
    Ok(dto)
}

fn merge_saved_workspaces(
    live: &[WorkspaceDto],
    existing: &[SavedWorkspaceDto],
) -> Vec<SavedWorkspaceDto> {
    live.iter()
        .map(|ws| {
            let key = normalize_cwd_key(Path::new(&ws.cwd));
            let prev = existing
                .iter()
                .find(|s| s.id.as_deref() == Some(ws.id.as_str()))
                .or_else(|| {
                    existing
                        .iter()
                        .find(|s| normalize_cwd_key(Path::new(&s.cwd)) == key)
                });
            SavedWorkspaceDto {
                id: Some(ws.id.clone()),
                name: Some(ws.name.clone()),
                cwd: ws.cwd.clone(),
                subdirector_driver: prev.and_then(|p| p.subdirector_driver),
                subdirector_model: prev.and_then(|p| p.subdirector_model.clone()),
            }
        })
        .collect()
}

fn normalize_cwd_key(path: &Path) -> String {
    let resolved = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let raw = resolved.to_string_lossy();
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

/// Detect the current git branch (or 7-char detached HEAD sha) by reading `.git/HEAD` directly
/// without spawning a `git` subprocess.
fn detect_git_branch(cwd: &Path) -> Option<String> {
    let mut cur = Some(cwd);
    while let Some(dir) = cur {
        let dot_git = dir.join(".git");
        let head_path = if dot_git.is_dir() {
            Some(dot_git.join("HEAD"))
        } else if dot_git.is_file() {
            resolve_gitdir_head(dir, &dot_git)
        } else {
            None
        };
        if let Some(head) = head_path
            && let Ok(content) = std::fs::read_to_string(head)
        {
            return parse_git_head(&content);
        }
        cur = dir.parent();
    }
    None
}

fn resolve_gitdir_head(repo_dir: &Path, dot_git_file: &Path) -> Option<PathBuf> {
    let raw = std::fs::read_to_string(dot_git_file).ok()?;
    let gitdir = raw
        .lines()
        .find_map(|line| line.trim().strip_prefix("gitdir:"))?
        .trim();
    if gitdir.is_empty() {
        return None;
    }
    let path = PathBuf::from(gitdir);
    let full = if path.is_absolute() {
        path
    } else {
        repo_dir.join(path)
    };
    Some(full.join("HEAD"))
}

fn parse_git_head(content: &str) -> Option<String> {
    let trimmed = content.trim();
    if let Some(branch) = trimmed.strip_prefix("ref: refs/heads/") {
        let b = branch.trim();
        return (!b.is_empty()).then(|| b.to_owned());
    }
    if let Some(ref_name) = trimmed.strip_prefix("ref:") {
        let r = ref_name.trim();
        return (!r.is_empty()).then(|| r.to_owned());
    }
    if trimmed.len() >= 7 && trimmed.chars().all(|c| c.is_ascii_hexdigit()) {
        return Some(trimmed.chars().take(7).collect());
    }
    None
}

struct TabHookOutcome {
    tab: TabDto,
    chats: Vec<ChatTurnEntry>,
    passive: Vec<SubagentPaneDto>,
    enqueued_notice: bool,
    session_meta_changed: bool,
}

enum PreparedTabCreation {
    SpawnNew(Option<WorkspaceBinding>),
    ExistingAlive(Box<TabDto>),
    RestartDead(String),
}

struct RestartInstallSpec {
    tab_id: String,
    old_pane_id: String,
    new_pane_id: String,
    next_pane_gen: u64,
    effective_driver: AgentDriverKind,
    effective_model: Option<String>,
    resume_session_id: Option<String>,
    preserved_transcript_path: Option<String>,
    fresh: bool,
    cols: u16,
    rows: u16,
    hook_token: String,
    tab_token: String,
    new_job: Arc<ProcessJob>,
    new_pane: Arc<PtyPane>,
    new_cleanup_guards: Vec<CleanupGuard>,
    new_tool_publication: Option<TabToolPublication>,
}

fn resolve_restart_resume_spec(
    prepared: &PreparedTabRestart,
    effective_driver: AgentDriverKind,
    fresh: bool,
    explicit_resume: Option<&str>,
) -> (Option<String>, Option<String>) {
    if fresh {
        return (None, None);
    }
    if let Some(explicit) = normalize_resume_session_id(effective_driver, explicit_resume) {
        return (Some(explicit), None);
    }
    if effective_driver != prepared.old_driver {
        return (None, None);
    }
    if let Some(sid) = validate_resume_id(
        effective_driver,
        prepared.old_cli_session_id.as_deref(),
        prepared.old_transcript_path.as_deref(),
    ) {
        return (Some(sid), prepared.old_transcript_path.clone());
    }
    if let Some(fb) = prepared
        .fallback_history
        .as_ref()
        .filter(|r| r.driver == effective_driver)
        && let Some(sid) = validate_resume_id(
            effective_driver,
            fb.cli_session_id.as_deref(),
            fb.transcript_path.as_deref(),
        )
    {
        return (Some(sid), fb.transcript_path.clone());
    }
    (None, None)
}

struct PreparedTabRestart {
    role: TabRole,
    ws_binding: Option<WorkspaceBinding>,
    cwd: PathBuf,
    old_driver: AgentDriverKind,
    old_model: Option<String>,
    old_auto_approve: bool,
    old_cli_session_id: Option<String>,
    old_transcript_path: Option<String>,
    old_pane_id: String,
    old_pane: Arc<PtyPane>,
    old_job: Arc<ProcessJob>,
    old_cleanup_guards: Vec<CleanupGuard>,
    old_cols: u16,
    old_rows: u16,
    next_pane_gen: u64,
    isolations: Vec<(String, SharedIsolation, Option<String>)>,
    fallback_history: Option<PersistedTabRecord>,
}

struct SessionLeaseOwner {
    tab_id: String,
    role: TabRole,
    is_acp: bool,
}

fn find_live_session_id_owner(
    state: &MuxState,
    driver: AgentDriverKind,
    session_id: &str,
    exclude_tab_id: Option<&str>,
) -> Option<SessionLeaseOwner> {
    if driver == AgentDriverKind::Shell {
        return None;
    }
    let needle = session_id.trim();
    if needle.is_empty() {
        return None;
    }
    state.tabs.values().find_map(|tab| {
        if exclude_tab_id == Some(tab.dto.id.as_str()) {
            return None;
        }
        if tab.dto.driver != driver || !is_entry_alive(tab) {
            return None;
        }
        (tab.dto.cli_session_id.as_deref() == Some(needle)).then(|| SessionLeaseOwner {
            tab_id: tab.dto.id.clone(),
            role: tab.dto.effective_role(),
            is_acp: tab.backing.is_acp(),
        })
    })
}

fn session_lease_conflict_error(session_id: &str, owner: &SessionLeaseOwner) -> HrnError {
    let transport = if owner.is_acp { "ACP" } else { "PTY" };
    HrnError::Conflict(format!(
        "session `{session_id}` is already active in tab `{}` ({transport}); \
         close that tab before resuming here to avoid transcript corruption",
        owner.tab_id
    ))
}

fn virtual_pane_readonly_error(pane_id: &str) -> HrnError {
    HrnError::Config(format!(
        "pane `{pane_id}` is a read-only virtual ACP pane; use `hrn mux send <tab> <prompt>` instead"
    ))
}

fn acp_session_system_prompt() -> String {
    "You are a Main Agent (L1 Session) connected to an active `hrn-mux` daemon session. \
     You can fan out flat (depth = 1) Task subagents via `hrn sub`: \
     `hrn sub spawn --role <scout|implementer|reviewer|codex|claude|agy> --prompt \"...\" [--worktree]`, \
     `hrn sub batch --json '[...]' --wait`, `hrn sub list`, `hrn sub wait <id>`, `hrn sub result <id>`. \
     Always read full subagent outputs via `hrn sub result <id>` (do not assume raw artifact paths remain stable across daemon restarts). \
     Your session is strictly isolated from sibling sessions and other workspaces."
        .to_owned()
}

fn is_entry_alive(entry: &TabEntry) -> bool {
    entry.backing.is_alive() && !matches!(entry.dto.status, TabStatus::Exited | TabStatus::Error)
}

fn should_replace_orchestrator_history(
    existing: Option<&PersistedTabRecord>,
    candidate: &PersistedTabRecord,
) -> bool {
    if candidate.cli_session_id.is_some() {
        return true;
    }
    existing.is_none_or(|prev| prev.cli_session_id.is_none())
}

fn seed_history_from_persisted(state: &mut MuxState, saved: &PersistedMuxState) {
    if let Some(dir) = find_last_director(saved).cloned()
        && should_replace_orchestrator_history(state.last_director.as_ref(), &dir)
    {
        state.last_director = Some(dir);
    }
    for sd in saved
        .last_subdirectors
        .iter()
        .chain(saved.tabs.iter().filter(|r| r.role == TabRole::Subdirector))
    {
        let key = normalize_cwd_key(Path::new(
            sd.workspace_cwd.as_deref().unwrap_or(sd.cwd.as_str()),
        ));
        let existing = state.last_subdirectors.iter().find(|r| {
            record_matches_workspace(r, sd.workspace_id.as_deref(), &key, &normalize_cwd_key)
        });
        if should_replace_orchestrator_history(existing, sd) {
            upsert_subdirector_history(&mut state.last_subdirectors, sd.clone(), normalize_cwd_key);
        }
    }
    if state.recent_closed.is_empty() && !saved.recent_closed.is_empty() {
        state.recent_closed.clone_from(&saved.recent_closed);
    }
}

fn build_persisted_record_locked(state: &MuxState, tab_id: &str) -> Option<PersistedTabRecord> {
    let tab = state.tabs.get(tab_id)?;
    let (cols, rows) = tab.backing.size();
    let workspace_cwd = tab
        .dto
        .workspace_id
        .as_deref()
        .and_then(|ws_id| state.workspaces.get(ws_id))
        .map(|w| w.dto.cwd.clone());
    let cli_session_id = if tab.dto.driver == AgentDriverKind::Shell {
        tab.dto.cli_session_id.clone()
    } else {
        resolve_session_id(
            tab.dto.driver,
            tab.dto.cli_session_id.as_deref(),
            tab.dto.transcript_path.as_deref(),
        )
    };
    let watched_by_subdirector = tab.persisted_watch.subdirector
        || tab.watchers.keys().any(|obs_id| {
            state
                .tabs
                .get(obs_id)
                .is_some_and(|t| t.dto.effective_role() == TabRole::Subdirector)
        });
    let watched_by_director = tab.persisted_watch.director
        || tab.watchers.keys().any(|obs_id| {
            state
                .tabs
                .get(obs_id)
                .is_some_and(|t| t.dto.effective_role() == TabRole::Director)
        });
    Some(PersistedTabRecord {
        role: tab.dto.effective_role(),
        workspace_id: tab.dto.workspace_id.clone(),
        workspace_cwd,
        title: tab.dto.title.clone(),
        driver: tab.dto.driver,
        transport: tab.dto.transport.clone(),
        cwd: tab.dto.cwd.clone(),
        model: tab.dto.model.clone(),
        cli_session_id,
        transcript_path: tab.dto.transcript_path.clone(),
        cols,
        rows,
        watched_by_subdirector,
        watched_by_director,
    })
}

fn record_tab_history_locked(state: &mut MuxState, tab_id: &str, record_session_closed: bool) {
    let Some(record) = build_persisted_record_locked(state, tab_id) else {
        return;
    };
    match record.role {
        TabRole::Director => {
            if should_replace_orchestrator_history(state.last_director.as_ref(), &record) {
                state.last_director = Some(record);
            }
        }
        TabRole::Subdirector => {
            let key = normalize_cwd_key(Path::new(
                record
                    .workspace_cwd
                    .as_deref()
                    .unwrap_or(record.cwd.as_str()),
            ));
            let existing = state.last_subdirectors.iter().find(|r| {
                record_matches_workspace(
                    r,
                    record.workspace_id.as_deref(),
                    &key,
                    &normalize_cwd_key,
                )
            });
            if should_replace_orchestrator_history(existing, &record) {
                upsert_subdirector_history(&mut state.last_subdirectors, record, normalize_cwd_key);
            }
        }
        TabRole::Session => {
            if record_session_closed {
                push_recent_closed(&mut state.recent_closed, record);
            }
        }
    }
}

fn normalize_resume_session_id(driver: AgentDriverKind, raw: Option<&str>) -> Option<String> {
    raw.map(str::trim)
        .filter(|s| is_valid_session_id_for_driver(driver, s))
        .map(str::to_owned)
}

struct SubagentSlot {
    sub_id: String,
    tab_cwd: PathBuf,
    artifacts_dir: PathBuf,
    hook_token: String,
    tab_job: Arc<ProcessJob>,
}

fn resolve_hook_candidate_sid(
    state: &MuxState,
    tab_driver: AgentDriverKind,
    tab_id: &str,
    cli_session_id: Option<String>,
) -> Option<String> {
    cli_session_id
        .filter(|sid| {
            tab_driver == AgentDriverKind::Shell || is_valid_session_id_for_driver(tab_driver, sid)
        })
        .filter(|sid| find_live_session_id_owner(state, tab_driver, sid, Some(tab_id)).is_none())
}

fn resolve_hook_derived_sid(
    state: &MuxState,
    tab_driver: AgentDriverKind,
    tab_id: &str,
    transcript_path: Option<&str>,
) -> Option<String> {
    transcript_path
        .filter(|_| tab_driver != AgentDriverKind::Shell)
        .and_then(|tp| extract_session_id_from_transcript(tab_driver, tp))
        .filter(|sid| find_live_session_id_owner(state, tab_driver, sid, Some(tab_id)).is_none())
}

/// A hook from another conversation that inherited this tab's `HRN_MUX_TAB_ID` (a child agent,
/// a nested `claude -p`). Agy never changes its root conversation id mid-process; Claude/Codex
/// only do so on a root `SessionStart` (clear/compact/startup/resume).
fn is_foreign_session_hook(
    tab: &TabEntry,
    tab_driver: AgentDriverKind,
    action: &crate::hooks::ParsedHookAction,
) -> bool {
    if !matches!(
        tab_driver,
        AgentDriverKind::Agy | AgentDriverKind::Claude | AgentDriverKind::Codex
    ) {
        return false;
    }
    let Some(existing) = tab
        .dto
        .cli_session_id
        .as_deref()
        .map(str::trim)
        .filter(|sid| is_valid_session_id_for_driver(tab_driver, sid))
    else {
        return false;
    };
    let differs =
        |sid: &str| is_valid_session_id_for_driver(tab_driver, sid) && sid.trim() != existing;
    let foreign = action.cli_session_id.as_deref().is_some_and(differs)
        || action
            .transcript_path
            .as_deref()
            .and_then(|tp| extract_session_id_from_transcript(tab_driver, tp))
            .is_some_and(|sid| differs(&sid));
    foreign && (tab_driver == AgentDriverKind::Agy || !action.root_session_start)
}

fn apply_hook_session_metadata(
    tab: &mut TabEntry,
    tab_driver: AgentDriverKind,
    candidate_sid: Option<String>,
    transcript_path: Option<String>,
    derived_sid: Option<String>,
) -> bool {
    let mut changed = false;
    if let Some(sid) = candidate_sid
        && tab.dto.cli_session_id.as_deref() != Some(sid.as_str())
    {
        tab.dto.cli_session_id = Some(sid);
        changed = true;
    }
    if let Some(tp) = transcript_path {
        if tab.dto.transcript_path.as_deref() != Some(tp.as_str()) {
            tab.dto.transcript_path = Some(tp);
            changed = true;
        }
        if let Some(derived) = derived_sid {
            let needs_sync = tab
                .dto
                .cli_session_id
                .as_deref()
                .is_none_or(|cur| !is_valid_session_id_for_driver(tab_driver, cur));
            if needs_sync && tab.dto.cli_session_id.as_deref() != Some(derived.as_str()) {
                tab.dto.cli_session_id = Some(derived);
                changed = true;
            }
        }
    }
    changed
}

fn update_pending_turn_done(
    tab: &mut TabEntry,
    tab_driver: AgentDriverKind,
    prev_status: TabStatus,
    next_status: TabStatus,
    turn_finished: bool,
    now: u64,
) -> bool {
    let is_turn_candidate = prev_status == TabStatus::Working || turn_finished;
    let defer_notify = next_status == TabStatus::Idle
        && is_turn_candidate
        && tab.ready_watcher.is_some()
        && tab_driver == AgentDriverKind::Agy;
    if next_status == TabStatus::Idle && is_turn_candidate && tab.ready_watcher.is_some() {
        tab.pending_turn_done = Some(PendingTurnDone {
            idle_stamp: now,
            prev_status,
            turn_finished_hook: turn_finished,
            defer_notify,
        });
    } else if next_status != TabStatus::Idle {
        tab.pending_turn_done = None;
    }
    defer_notify
}

fn record_hook_chat_entries(
    tab: &mut TabEntry,
    now: u64,
    user_prompt: Option<String>,
    assistant_text: Option<String>,
    system_note: Option<String>,
) -> Vec<ChatTurnEntry> {
    let mut chats = Vec::new();
    if let Some(user_text) = user_prompt {
        let duplicate = tab
            .dto
            .chat_history
            .last()
            .is_some_and(|e| e.role == "user" && e.text == user_text);
        if !duplicate {
            let entry = ChatTurnEntry {
                role: "user".to_owned(),
                text: user_text,
                timestamp_ms: now,
            };
            push_chat_entry(&mut tab.dto.chat_history, entry.clone());
            chats.push(entry);
        }
    }
    if let Some(asst_text) = assistant_text {
        tab.dto.last_message = Some(preview_text(&asst_text, 400));
        let entry = ChatTurnEntry {
            role: "assistant".to_owned(),
            text: asst_text,
            timestamp_ms: now,
        };
        push_chat_entry(&mut tab.dto.chat_history, entry.clone());
        chats.push(entry);
    }
    if let Some(note) = system_note {
        tab.dto.last_message = Some(preview_text(&note, 300));
        let entry = ChatTurnEntry {
            role: "system".to_owned(),
            text: note,
            timestamp_ms: now,
        };
        push_chat_entry(&mut tab.dto.chat_history, entry.clone());
        chats.push(entry);
    }
    chats
}

fn record_passive_subagents(
    tab: &mut TabEntry,
    tab_id: &str,
    now: u64,
    start: Option<crate::hooks::PassiveSubagentInfo>,
    stop: Option<(String, Option<String>)>,
) -> Vec<SubagentPaneDto> {
    let mut passive = Vec::new();
    if let Some(info) = start {
        let key = format!("native_{}", info.id);
        let dto = initial_subagent_dto(InitialSubagentSpec {
            id: key.clone(),
            tab_id: tab_id.to_owned(),
            pane_id: None,
            role: info.role,
            runtime: "native".to_owned(),
            model: None,
            tier: SubagentTier::TierB,
            prompt: &info.prompt_preview,
        });
        if !tab.subagents.contains_key(&key) {
            tab.sub_order.push(key.clone());
        }
        tab.subagents.insert(
            key,
            SubagentEntry {
                dto: dto.clone(),
                cancel: CancelFlag::new(),
                ready_tx: None,
                done_tx: None,
                active_isolation: Arc::new(tokio::sync::Mutex::new(None)),
            },
        );
        passive.push(dto);
    }
    if let Some((agent_id, summary)) = stop {
        let key = format!("native_{agent_id}");
        if let Some(entry) = tab.subagents.get_mut(&key) {
            entry.dto.status = SubagentStatus::Completed;
            entry.dto.finished_at_ms = Some(now);
            if let Some(msg) = summary {
                entry.dto.summary = Some(preview_text(&msg, 400));
            }
            passive.push(entry.dto.clone());
        }
    }
    passive
}

fn transition_tab_to_idle(mgr: &MuxManager, tab_id: &str, expected: TabStatus) -> bool {
    let (notify_enabled, _) = mgr.orchestrator_notify_config();
    let (updated, enqueued) = {
        let mut guard = lock_unpoisoned(&mgr.state);
        let Some(tab) = guard.tabs.get_mut(tab_id) else {
            return false;
        };
        if tab.dto.status != expected {
            return false;
        }
        let now = now_unix_ms();
        tab.dto.status = TabStatus::Idle;
        tab.dto.updated_at_ms = now;
        let defer_notify = expected == TabStatus::Working
            && tab.ready_watcher.is_some()
            && tab.dto.driver == AgentDriverKind::Agy;
        if expected == TabStatus::Working && tab.ready_watcher.is_some() {
            tab.pending_turn_done = Some(PendingTurnDone {
                idle_stamp: now,
                prev_status: expected,
                turn_finished_hook: false,
                defer_notify,
            });
        }
        let dto = tab.snapshot_dto();
        let enqueued = if defer_notify {
            if let Some(t) = guard.tabs.get_mut(tab_id) {
                t.inbox.mark_became_idle(Instant::now());
            }
            false
        } else {
            on_tab_status_transition_locked(&mut guard, tab_id, expected, false, notify_enabled)
        };
        (dto, enqueued)
    };
    let is_orchestrator = updated.effective_role() != TabRole::Session;
    mgr.emit(MuxEvent::TabUpdated { tab: updated });
    mgr.tab_notify.notify_waiters();
    if enqueued || is_orchestrator {
        mgr.inbox_notify.notify_waiters();
    }
    true
}

/// Stamp `turn_done_at_ms` once an idle tab has held still and flush any deferred `TurnDone`
/// orchestrator notice; `idle_stamp` matches `PendingTurnDone::idle_stamp`, so any newer hook
/// (a new turn or `reopen_false_idle`) cancels the confirmation.
fn confirm_turn_done(mgr: &MuxManager, tab_id: &str, idle_stamp: u64) -> bool {
    let (notify_enabled, _) = mgr.orchestrator_notify_config();
    let (updated, enqueued) = {
        let mut guard = lock_unpoisoned(&mgr.state);
        let Some(tab) = guard.tabs.get_mut(tab_id) else {
            return false;
        };
        if tab.dto.status != TabStatus::Idle
            || tab
                .pending_turn_done
                .is_none_or(|p| p.idle_stamp != idle_stamp)
        {
            return false;
        }
        let pending = tab.pending_turn_done.take();
        let now = now_unix_ms();
        tab.dto.turn_done_at_ms = Some(now);
        tab.dto.updated_at_ms = now;
        let dto = tab.snapshot_dto();
        let enqueued = if let Some(p) = pending
            && p.defer_notify
        {
            on_tab_status_transition_locked(
                &mut guard,
                tab_id,
                p.prev_status,
                p.turn_finished_hook,
                notify_enabled,
            )
        } else {
            false
        };
        (dto, enqueued)
    };
    let is_orchestrator = updated.effective_role() != TabRole::Session;
    mgr.emit(MuxEvent::TabUpdated { tab: updated });
    mgr.tab_notify.notify_waiters();
    if enqueued || is_orchestrator {
        mgr.inbox_notify.notify_waiters();
    }
    true
}

/// agy reports `Stop` between steps of a turn that is still running; put such a tab back to
/// `Working` while its screen still shows the spinner and cancel any pending `TurnDone` wakeup.
fn reopen_false_idle(mgr: &MuxManager, tab_id: &str, idle_stamp: u64) -> bool {
    let (notify_enabled, _) = mgr.orchestrator_notify_config();
    let updated = {
        let mut guard = lock_unpoisoned(&mgr.state);
        let Some(tab) = guard.tabs.get_mut(tab_id) else {
            return false;
        };
        let stamp_matches = tab
            .pending_turn_done
            .is_some_and(|p| p.idle_stamp == idle_stamp)
            || tab.dto.updated_at_ms == idle_stamp;
        if tab.dto.status != TabStatus::Idle || !stamp_matches {
            return false;
        }
        tab.pending_turn_done = None;
        tab.dto.status = TabStatus::Working;
        tab.dto.updated_at_ms = now_unix_ms();
        let dto = tab.snapshot_dto();
        let _ = cancel_pending_turn_done_locked(&mut guard, tab_id);
        let _ = on_tab_status_transition_locked(
            &mut guard,
            tab_id,
            TabStatus::Idle,
            false,
            notify_enabled,
        );
        dto
    };
    mgr.emit(MuxEvent::TabUpdated { tab: updated });
    mgr.tab_notify.notify_waiters();
    true
}

/// How long an idle tab's output must stay quiet before its turn counts as finished.
const fn turn_done_quiet(driver: AgentDriverKind) -> Duration {
    match driver {
        AgentDriverKind::Agy => Duration::from_secs(3),
        _ => Duration::from_millis(1200),
    }
}

/// Quiet-settle and minimum-age thresholds before the screen-scrape fallback flips `Working -> Idle`.
/// Hook-active `agy` tabs keep a much longer safety-net window (12s of complete PTY silence with
/// zero spinner ticks) so normal multi-step turns rely on `Stop`, while a dropped `Stop` hook or
/// transient `reopen_false_idle` never wedges a finished tab in `Working` forever.
const fn working_idle_fallback_thresholds(
    driver: AgentDriverKind,
    seen_hook: bool,
) -> (Duration, u64) {
    if matches!(driver, AgentDriverKind::Agy) && seen_hook {
        (
            AGY_HOOK_IDLE_FALLBACK_SETTLE,
            AGY_HOOK_IDLE_FALLBACK_MIN_AGE_MS,
        )
    } else {
        (WORKING_IDLE_QUIET_SETTLE, WORKING_IDLE_MIN_AGE_MS)
    }
}

fn try_settle_pending_turn_done(
    mgr: &Arc<MuxManager>,
    tab_id: &str,
    driver: AgentDriverKind,
    pane: &PtyPane,
    pending: PendingTurnDone,
    last_output_at: Instant,
) -> bool {
    let quiet = turn_done_quiet(driver);
    let idle_elapsed = Duration::from_millis(now_unix_ms().saturating_sub(pending.idle_stamp));
    let quiet_ready = last_output_at.elapsed() >= quiet && idle_elapsed >= quiet;
    let max_wait_ready = idle_elapsed >= TURN_DONE_MAX_CONFIRM_WAIT;
    if !quiet_ready && !max_wait_ready {
        return false;
    }
    let screen = pane.screen_text();
    if screen_shows_work(&screen) {
        driver == AgentDriverKind::Agy && reopen_false_idle(mgr, tab_id, pending.idle_stamp)
    } else if quiet_ready || is_screen_idle_after_work(driver, &screen) {
        confirm_turn_done(mgr, tab_id, pending.idle_stamp)
    } else {
        false
    }
}

fn poll_working_tab(
    mgr: &Arc<MuxManager>,
    tab_id: &str,
    driver: AgentDriverKind,
    pane: &PtyPane,
    seen_hook: bool,
    updated_at_ms: u64,
    last_output_at: Instant,
) -> bool {
    let screen = pane.screen_text();
    if driver == AgentDriverKind::Agy
        && let Some(summary) = detect_agy_permission_prompt(&screen)
        && transition_agy_pty_to_waiting_input(mgr, tab_id, TabStatus::Working, &summary)
    {
        return true;
    }
    let (quiet_settle, min_age_ms) = working_idle_fallback_thresholds(driver, seen_hook);
    let age_ms = now_unix_ms().saturating_sub(updated_at_ms);
    last_output_at.elapsed() >= quiet_settle
        && age_ms >= min_age_ms
        && is_screen_idle_after_work(driver, &screen)
        && transition_tab_to_idle(mgr, tab_id, TabStatus::Working)
}

fn poll_agy_waiting_input(mgr: &MuxManager, tab_id: &str, pane: &PtyPane) -> bool {
    let screen = pane.screen_text();
    if detect_agy_permission_prompt(&screen).is_some() {
        return false;
    }
    if screen_shows_work(&screen) {
        return clear_agy_pty_waiting_input(mgr, tab_id, TabStatus::Working);
    }
    if is_screen_idle_after_work(AgentDriverKind::Agy, &screen) {
        return clear_agy_pty_waiting_input(mgr, tab_id, TabStatus::Idle);
    }
    false
}

fn spawn_tab_status_watcher(
    mgr: Arc<MuxManager>,
    tab_id: String,
    driver: AgentDriverKind,
    pane: Arc<PtyPane>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut activity = pane.output_activity();
        let started_at = Instant::now();
        let mut last_output_at = Instant::now();
        let mut last_working_stamp: Option<u64> = None;

        loop {
            if !pane.is_alive() {
                return;
            }
            let state_snap = {
                let guard = lock_unpoisoned(&mgr.state);
                guard.tabs.get(&tab_id).map(|t| {
                    (
                        t.dto.status,
                        t.dto.updated_at_ms,
                        t.seen_hook,
                        t.agy_waiting_background,
                        t.pending_turn_done,
                    )
                })
            };
            let Some((status, updated_at_ms, seen_hook, agy_waiting_bg, pending_turn_done)) =
                state_snap
            else {
                return;
            };

            if status == TabStatus::Idle
                && driver != AgentDriverKind::Shell
                && let Some(pending) = pending_turn_done
                && try_settle_pending_turn_done(
                    &mgr,
                    &tab_id,
                    driver,
                    &pane,
                    pending,
                    last_output_at,
                )
            {
                continue;
            }

            if status == TabStatus::Working {
                if last_working_stamp != Some(updated_at_ms) {
                    last_working_stamp = Some(updated_at_ms);
                    last_output_at = Instant::now();
                }
            } else {
                last_working_stamp = None;
            }

            let wait = match status {
                TabStatus::Starting => {
                    let screen = pane.screen_text();
                    if is_screen_interactive_ready(driver, &screen)
                        && transition_tab_to_idle(&mgr, &tab_id, TabStatus::Starting)
                    {
                        continue;
                    }
                    if started_at.elapsed() < STARTUP_READY_WATCH_TIMEOUT {
                        STARTUP_READY_POLL_FALLBACK
                    } else {
                        STATUS_WATCH_IDLE_POLL
                    }
                }
                TabStatus::Working
                    if driver != AgentDriverKind::Shell
                        && !(driver == AgentDriverKind::Agy && agy_waiting_bg) =>
                {
                    if poll_working_tab(
                        &mgr,
                        &tab_id,
                        driver,
                        &pane,
                        seen_hook,
                        updated_at_ms,
                        last_output_at,
                    ) {
                        continue;
                    }
                    STATUS_WATCH_IDLE_POLL
                }
                TabStatus::WaitingInput if driver == AgentDriverKind::Agy => {
                    if poll_agy_waiting_input(&mgr, &tab_id, &pane) {
                        continue;
                    }
                    STATUS_WATCH_IDLE_POLL
                }
                TabStatus::Exited | TabStatus::Error => return,
                TabStatus::Idle | TabStatus::WaitingInput | TabStatus::Working => {
                    STATUS_WATCH_IDLE_POLL
                }
            };

            match tokio::time::timeout(wait, activity.changed()).await {
                Ok(Err(_)) => return,
                Ok(Ok(())) => {
                    last_output_at = Instant::now();
                    // A streaming pane would otherwise wake this task once per PTY read.
                    tokio::time::sleep(STATUS_WATCH_OUTPUT_COALESCE).await;
                }
                Err(_) => {}
            }
        }
    })
}

fn bottom_non_empty_lines(screen: &str, max_lines: usize) -> Vec<&str> {
    let mut lines: Vec<&str> = screen
        .lines()
        .rev()
        .filter(|line| !line.trim().is_empty())
        .take(max_lines)
        .collect();
    lines.reverse();
    lines
}

fn is_box_rule(line: &str) -> bool {
    let trimmed = line.trim();
    trimmed.chars().count() >= 4 && trimmed.chars().all(|c| matches!(c, '─' | '━' | '═' | '-'))
}

/// Extract the live TUI activity region around the bottom input box so normal assistant prose
/// scrolled above the prompt cannot falsely trigger `screen_shows_work`.
fn activity_region<'a>(lines: &[&'a str]) -> Vec<&'a str> {
    let rules: Vec<usize> = lines
        .iter()
        .enumerate()
        .filter_map(|(i, line)| is_box_rule(line).then_some(i))
        .collect();
    if let [.., upper, lower] = rules.as_slice()
        && lower.saturating_sub(*upper) <= 4
    {
        let mut out = Vec::new();
        out.extend_from_slice(
            lines
                .get(upper.saturating_sub(2)..*upper)
                .unwrap_or_default(),
        );
        out.extend_from_slice(lines.get(lower.saturating_add(1)..).unwrap_or_default());
        return out;
    }
    if let Some(&rule) = rules.last() {
        return lines
            .get(rule.saturating_sub(2)..)
            .unwrap_or(lines)
            .to_vec();
    }
    let start = lines.len().saturating_sub(6);
    lines.get(start..).unwrap_or(lines).to_vec()
}

/// A spinner or "interrupt" hint in the live status region: the agent is mid-turn.
fn line_shows_work(line: &str) -> bool {
    let trimmed = line.trim_start();
    // agy (and other Ink TUIs) prefix the live status line with a braille spinner frame.
    let mut chars = trimmed.chars();
    if chars
        .next()
        .is_some_and(|c| ('\u{2801}'..='\u{28FF}').contains(&c))
        && chars.next().is_some_and(char::is_whitespace)
    {
        return true;
    }
    let lower = trimmed.to_ascii_lowercase();
    if lower.contains("esc to interrupt")
        || lower.contains("ctrl+c to interrupt")
        || lower.contains("tip: press ctrl+b")
    {
        return true;
    }
    // Strip leading TUI status glyph (`•`, `✽`, `✳`, `✶`, `✻`, `·`, `▸`) before matching status
    // prefixes so ordinary assistant prose or markdown bullets (`- Working (turn_done_at_ms=None)`)
    // never trip the detector.
    let status_body = lower.trim_start_matches(|c: char| {
        c.is_whitespace() || matches!(c, '•' | '✽' | '✳' | '✶' | '✻' | '·' | '▸')
    });
    status_body
        .strip_prefix("working (")
        .is_some_and(|rest| rest.as_bytes().first().is_some_and(u8::is_ascii_digit))
        || status_body.starts_with("running…")
        || status_body.starts_with("running...")
        || status_body.starts_with("thinking…")
        || status_body.starts_with("thinking...")
        || status_body.starts_with("compacting…")
        || status_body.starts_with("compacting...")
        || status_body.starts_with("generating...")
        || status_body.starts_with("generating…")
}

fn screen_shows_work(screen: &str) -> bool {
    let bottom = bottom_non_empty_lines(screen, 16);
    activity_region(&bottom)
        .iter()
        .any(|line| line_shows_work(line))
}

fn is_agy_permission_header(line: &str) -> bool {
    let trimmed = line.trim();
    if trimmed.is_empty() || trimmed.len() > 140 {
        return false;
    }
    let lower = trimmed.to_ascii_lowercase();
    // Require the prompt question to sit at the start of the line (after optional bullet/box glyph)
    // so prose, diffs, or code comments quoting the text never trigger a false positive.
    let body = lower.trim_start_matches(|c: char| {
        c.is_whitespace() || matches!(c, '?' | '│' | '┃' | '•' | '▸' | '›' | '>' | '❯')
    });
    body.starts_with("allow calling this tool?")
        || body.starts_with("allow this tool call?")
        || body.starts_with("allow running this command?")
}

fn is_menu_option_line(line: &str) -> Option<(u8, String)> {
    let body = line.trim_start_matches(|c: char| {
        c.is_whitespace() || matches!(c, '│' | '┃' | '›' | '>' | '❯' | '●' | '○')
    });
    let mut chars = body.chars();
    let digit = chars.next()?;
    if !('1'..='9').contains(&digit) {
        return None;
    }
    let sep = chars.next()?;
    if sep != '.' && sep != ')' {
        return None;
    }
    let rest = chars.as_str().trim();
    if rest.is_empty() {
        return None;
    }
    Some((digit as u8 - b'0', rest.to_ascii_lowercase()))
}

/// Detect AGY's live interactive tool permission prompt in the bottom viewport lines.
/// Returns a compact summary string when BOTH a prompt header and matching allow/deny menu
/// options appear below it, avoiding false positives from ordinary code or chat output.
fn detect_agy_permission_prompt(screen: &str) -> Option<String> {
    let bottom = bottom_non_empty_lines(screen, 14);
    let header_idx = bottom
        .iter()
        .rposition(|line| is_agy_permission_header(line))?;
    let after = bottom.get(header_idx + 1..)?;
    let mut has_allow = false;
    let mut has_deny = false;
    for line in after {
        let lower = if let Some((_, text)) = is_menu_option_line(line) {
            text
        } else {
            let trimmed = line
                .trim_start_matches(|c: char| {
                    c.is_whitespace() || matches!(c, '│' | '┃' | '›' | '>' | '❯')
                })
                .to_ascii_lowercase();
            // Non-numbered option lines are accepted only when they start cleanly with the label.
            if !(trimmed.starts_with("yes, allow")
                || trimmed.starts_with("allow once")
                || trimmed.starts_with("allow for this session")
                || trimmed.starts_with("allow always")
                || trimmed.starts_with("deny")
                || trimmed.starts_with("no, deny")
                || trimmed.starts_with("no, reject")
                || trimmed.starts_with("no, cancel"))
            {
                continue;
            }
            trimmed
        };
        if lower.contains("yes, allow")
            || lower.contains("allow once")
            || lower.contains("allow for this session")
            || lower.contains("allow always")
            || lower.contains("allow tool call")
        {
            has_allow = true;
        }
        if lower.starts_with("deny")
            || lower.starts_with("no")
            || lower.starts_with("reject")
            || lower.contains("deny")
        {
            has_deny = true;
        }
    }
    if !(has_allow && has_deny) {
        return None;
    }
    // Collect up to 2 short context lines immediately preceding the header (e.g. tool name / cmd).
    let ctx_start = header_idx.saturating_sub(2);
    let mut summary_parts = Vec::new();
    for line in bottom.get(ctx_start..header_idx).unwrap_or_default() {
        let trimmed = line
            .trim()
            .trim_matches(|c| matches!(c, '│' | '┃' | '─' | '━'));
        let trimmed = trimmed.trim();
        if !trimmed.is_empty() && !is_box_rule(trimmed) {
            summary_parts.push(trimmed);
        }
    }
    if summary_parts.is_empty() {
        Some(
            bottom
                .get(header_idx)
                .copied()
                .unwrap_or_default()
                .trim()
                .to_owned(),
        )
    } else {
        Some(preview_text(&summary_parts.join(" · "), 240))
    }
}

/// Map an [`ApprovalDecision`] to the PTY bytes for AGY's interactive permission menu, inspecting
/// the live numbered options on screen when available and falling back to `1\r` / `2\r` / `Esc`.
fn agy_pty_approval_bytes(screen: &str, decision: &ApprovalDecision) -> &'static [u8] {
    const DIGITS: [&[u8]; 9] = [
        b"1\r", b"2\r", b"3\r", b"4\r", b"5\r", b"6\r", b"7\r", b"8\r", b"9\r",
    ];
    let bottom = bottom_non_empty_lines(screen, 14);
    let options: Vec<(u8, String)> = bottom
        .iter()
        .rposition(|line| is_agy_permission_header(line))
        .and_then(|idx| bottom.get(idx + 1..))
        .map(|after| {
            after
                .iter()
                .filter_map(|line| is_menu_option_line(line))
                .collect()
        })
        .unwrap_or_default();

    let pick = |pred: &dyn Fn(&str) -> bool| -> Option<&'static [u8]> {
        options
            .iter()
            .find(|(_, text)| pred(text))
            .and_then(|(num, _)| DIGITS.get(usize::from(num.saturating_sub(1))).copied())
    };

    match decision {
        ApprovalDecision::Approve {
            scope: ApprovalGrantScope::Once,
        } => pick(&|t| {
            (t.contains("yes, allow") || t.contains("allow once") || t.contains("allow tool call"))
                && !t.contains("session")
                && !t.contains("always")
        })
        .unwrap_or(b"1\r"),
        ApprovalDecision::Approve { .. } => {
            pick(&|t| t.contains("session") || t.contains("always")).unwrap_or(b"2\r")
        }
        ApprovalDecision::Deny | ApprovalDecision::DenyAndSend { .. } => {
            pick(&|t| t.starts_with("deny") || t.starts_with("no") || t.starts_with("reject"))
                .unwrap_or(b"\x1b")
        }
    }
}

fn transition_agy_pty_to_waiting_input(
    mgr: &MuxManager,
    tab_id: &str,
    expected_from: TabStatus,
    summary: &str,
) -> bool {
    let (notify_enabled, _) = mgr.orchestrator_notify_config();
    let updated = {
        let mut guard = lock_unpoisoned(&mgr.state);
        let Some(tab) = guard.tabs.get_mut(tab_id) else {
            return false;
        };
        if tab.dto.status != expected_from || tab.pending_pty_approval_id.is_some() {
            return false;
        }
        let now = now_unix_ms();
        let req_id = format!("agy-pty-{tab_id}-{}", tab.dto.last_seq.saturating_add(1));
        tab.pending_pty_approval_id = Some(req_id.clone());
        tab.dto.status = TabStatus::WaitingInput;
        tab.dto.pending_approvals = 1;
        tab.dto.attention = TabAttention::Approval;
        tab.dto.updated_at_ms = now;
        let generation = tab.pane_gen;
        let dto = tab.snapshot_dto();
        let enqueued = on_tab_status_transition_locked(
            &mut guard,
            tab_id,
            expected_from,
            false,
            notify_enabled,
        );
        (req_id, generation, dto, enqueued)
    };
    let (req_id, generation, dto, enqueued) = updated;
    let request = ApprovalRequest {
        id: req_id,
        session_id: SessionId::from(tab_id.to_owned()),
        call_id: None,
        tool_name: "agy_tool".to_owned(),
        summary: summary.to_owned(),
        diff: None,
        reason: Some("AGY tool permission prompt".to_owned()),
        targets: Vec::new(),
        choices: vec![ApprovalGrantScope::Once, ApprovalGrantScope::ToolSession],
        tier: None,
        expires_at_ms: None,
    };
    mgr.publish_pty_event(tab_id, generation, TabEvent::ApprovalRequested { request });
    mgr.emit(MuxEvent::TabUpdated { tab: dto });
    mgr.tab_notify.notify_waiters();
    if enqueued {
        mgr.inbox_notify.notify_waiters();
    }
    true
}

fn clear_agy_pty_waiting_input(mgr: &MuxManager, tab_id: &str, next_status: TabStatus) -> bool {
    let (notify_enabled, _) = mgr.orchestrator_notify_config();
    let updated = {
        let mut guard = lock_unpoisoned(&mgr.state);
        let Some(tab) = guard.tabs.get_mut(tab_id) else {
            return false;
        };
        if tab.dto.status != TabStatus::WaitingInput {
            return false;
        }
        let resolved_id = tab.pending_pty_approval_id.take();
        tab.dto.pending_approvals = 0;
        if tab.dto.attention == TabAttention::Approval {
            tab.dto.attention = TabAttention::None;
        }
        tab.dto.status = next_status;
        tab.dto.updated_at_ms = now_unix_ms();
        let generation = tab.pane_gen;
        let dto = tab.snapshot_dto();
        let _ = on_tab_status_transition_locked(
            &mut guard,
            tab_id,
            TabStatus::WaitingInput,
            false,
            notify_enabled,
        );
        (resolved_id, generation, dto)
    };
    let (resolved_id, generation, dto) = updated;
    if let Some(id) = resolved_id {
        mgr.publish_pty_event(
            tab_id,
            generation,
            TabEvent::ApprovalResolved {
                id,
                decision: ApprovalDecision::once(),
                resolved_by: Some("pty".to_owned()),
            },
        );
    }
    mgr.emit(MuxEvent::TabUpdated { tab: dto });
    mgr.tab_notify.notify_waiters();
    true
}

fn has_active_busy_or_prompt_blocker(lines: &[&str]) -> bool {
    let busy = activity_region(lines)
        .iter()
        .any(|line| line_shows_work(line));
    if busy {
        return true;
    }
    let modal_start = lines.len().saturating_sub(12);
    lines
        .get(modal_start..)
        .unwrap_or(lines)
        .iter()
        .any(|line| {
            let lower = line.to_ascii_lowercase();
            lower.contains("esc to cancel")
                || lower.contains("ctrl+c to cancel")
                || lower.contains("no, exit")
                || lower.contains("yes, i trust")
                || lower.contains("do you want to proceed")
                || lower.contains("allow once")
                || lower.contains("yes, allow")
        })
}

fn is_screen_idle_after_work(driver: AgentDriverKind, screen: &str) -> bool {
    if driver == AgentDriverKind::Shell {
        return false;
    }
    let bottom = bottom_non_empty_lines(screen, 16);
    if bottom.is_empty() || has_active_busy_or_prompt_blocker(&bottom) {
        return false;
    }
    // Keep a 10-line tail window so wrapped 2-line AGY status bars on narrow terminals (60-80
    // cols) never push the empty `>` prompt out of view.
    let tail_start = bottom.len().saturating_sub(10);
    let tail = bottom.get(tail_start..).unwrap_or(&bottom);
    let has_prompt_prefix = |prefixes: &[&str]| {
        tail.iter().any(|line| {
            let trimmed = line.trim_start();
            prefixes.iter().any(|p| trimmed.starts_with(p)) || trimmed == ">" || trimmed == "❯"
        })
    };
    match driver {
        AgentDriverKind::Claude | AgentDriverKind::Hrn => has_prompt_prefix(&["❯", "> "]),
        AgentDriverKind::Codex => {
            has_prompt_prefix(&["›"])
                || tail
                    .iter()
                    .any(|line| line.contains("? for shortcuts") || line.contains("Ask Codex"))
        }
        AgentDriverKind::Agy => {
            has_prompt_prefix(&["> ", "❯"])
                || tail.iter().any(|line| line.contains("Type a message"))
        }
        AgentDriverKind::Shell => false,
    }
}

fn is_screen_interactive_ready(driver: AgentDriverKind, screen: &str) -> bool {
    match driver {
        AgentDriverKind::Codex => {
            screen.contains("Ask Codex")
                || (screen.contains("OpenAI Codex")
                    && (screen.contains("› ") || screen.contains("? for shortcuts")))
        }
        AgentDriverKind::Agy => {
            (screen.contains("Antigravity") || screen.contains("Auto mode"))
                && (screen.contains("> ")
                    || screen.contains("Type a message")
                    || screen.contains("? for shortcuts"))
        }
        AgentDriverKind::Claude => {
            !screen.contains("No, exit")
                && !screen.contains("Yes, I trust")
                && (screen.contains("Claude Code") || screen.contains("? for shortcuts"))
                && (screen.contains('❯') || screen.contains("> "))
        }
        AgentDriverKind::Hrn => {
            screen.contains("new session")
                || (screen.contains("hrn") && (screen.contains("❯") || screen.contains("> ")))
        }
        AgentDriverKind::Shell => !screen.trim().is_empty(),
    }
}

fn push_chat_entry(history: &mut Vec<ChatTurnEntry>, entry: ChatTurnEntry) {
    history.push(entry);
    if history.len() > MAX_CHAT_HISTORY {
        let excess = history.len() - MAX_CHAT_HISTORY;
        history.drain(..excess);
    }
}

struct PrunableCandidate {
    id: String,
    role: TabRole,
    status: TabStatus,
    alive: bool,
    updated_at_ms: u64,
    index: usize,
}

impl PrunableCandidate {
    fn from_entry(entry: &TabEntry) -> Self {
        Self {
            id: entry.dto.id.clone(),
            role: entry.dto.effective_role(),
            status: entry.dto.status,
            alive: entry.backing.is_alive(),
            updated_at_ms: entry.dto.updated_at_ms,
            index: entry.dto.index,
        }
    }
}

const fn prunable_priority(role: TabRole, status: TabStatus, alive: bool) -> Option<u8> {
    if !matches!(role, TabRole::Session) {
        return None;
    }
    match status {
        TabStatus::Exited => Some(0),
        TabStatus::Error => Some(1),
        _ if !alive => Some(2),
        _ => None,
    }
}

fn select_oldest_prunable_id(candidates: &[PrunableCandidate]) -> Option<String> {
    candidates
        .iter()
        .filter_map(|c| {
            let prio = prunable_priority(c.role, c.status, c.alive)?;
            Some(((prio, c.updated_at_ms, c.index), c.id.as_str()))
        })
        .min_by_key(|(key, _)| *key)
        .map(|(_, id)| id.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Bottom of a live agy 1.5.20 screen, captured behind `ConPTY` mid-turn and after it.
    const AGY_GENERATING: &str = "> list three primes\n⣽  Generating...\n────────\n>\n────────\nNeon (XHigh) │ ctx 0% │ ◎ Opus │ gem 5h 97%\n";
    const AGY_THINKING: &str = "> list three primes\n⣷  Identifying three prime numbers greater than 100...\n└ Tip: Press ctrl+b to send a long task to the background.\n────────\n>\n────────\nNeon (XHigh) │ ctx 0% │ ◎ Opus\n";
    const AGY_DONE: &str = "▸ Thought for 4s, 274 tokens\n  • 101 — The smallest three-digit prime.\n  • 107 — A safe prime.\n────────\n>\n────────\nNeon (XHigh) │ ctx 1% (9.4k/1.0M) │ call: 64 t/s │ ◎ Opus\nquota: gem 5h 97% (1h31m)\n";

    #[test]
    fn agy_spinner_counts_as_work_and_blocks_the_idle_settle() {
        assert!(screen_shows_work(AGY_GENERATING));
        assert!(screen_shows_work(AGY_THINKING));
        assert!(!screen_shows_work(AGY_DONE));
        assert!(!is_screen_idle_after_work(
            AgentDriverKind::Agy,
            AGY_THINKING
        ));
        assert!(is_screen_idle_after_work(AgentDriverKind::Agy, AGY_DONE));
        assert!(!screen_shows_work(
            "⠀  blank braille is not a spinner\n> \n"
        ));
    }

    #[test]
    fn agy_real_finished_snapshots_are_recognized_as_idle() {
        // Real anonymized AGY 1.5.25 finished screen (120 cols) with 2-line status + quota bar.
        let agy_wide = "\
────────────────────────────────────────────────────────────\n\
> Reply with just OK\n\
\n\
  OK\n\
\n\
────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n\
>\n\
────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────\n\
Neon (XHigh) │ ctx 1% (9.3k/1.0M) │ call: 8 t/s (22/2.9s) · avg 8 · 0% cache │ sess: 1c · 22 out │ ◎ Opus\n\
quota: gem 5h 92% (4h21m) · gem 7d 76% (5d15h) · 3p 7d 0% (2d21h)\n";
        assert!(!screen_shows_work(agy_wide));
        assert!(is_screen_idle_after_work(AgentDriverKind::Agy, agy_wide));

        // Narrow (60 cols) AGY 1.5.25 finished screen where the 2-line status bar wraps across
        // 5 rows below the prompt box, pushing `>` past the old 6-line tail window.
        let agy_narrow = "\
  Summary complete.\n\
────────────────────────────────────────────────────────────\n\
>\n\
────────────────────────────────────────────────────────────\n\
Neon (XHigh) │ ctx 14% (140k/1.0M) │ call: 42 t/s\n\
(310/7.3s) · avg 39 · 82% cache │ sess: 4c · 1.2k out\n\
│ ◎ Opus\n\
quota: gem 5h 88% (3h40m) · gem 7d 72% (5d10h)\n\
· 3p 7d 12% (2d18h)\n";
        assert!(!screen_shows_work(agy_narrow));
        assert!(is_screen_idle_after_work(AgentDriverKind::Agy, agy_narrow));

        // Finished AGY screen whose assistant reply right above the input box discusses stuck
        // Working/generating states in prose and markdown bullets must NOT trip `screen_shows_work`.
        let agy_prose = "\
  Root cause summary:\n\
  - Working (turn_done_at_ms=None) kept tabs wedged while generating...\n\
  • Working (still idle at prompt)\n\
────────────────────────────────────────────────────────────\n\
>\n\
────────────────────────────────────────────────────────────\n\
Neon (XHigh) │ ctx 4% (41k/1.0M) │ ◎ Opus\n\
quota: gem 5h 91% (4h10m)\n";
        assert!(!screen_shows_work(agy_prose));
        assert!(is_screen_idle_after_work(AgentDriverKind::Agy, agy_prose));

        // Real timed Codex busy status and AGY ctrl+b tip still count as active work.
        assert!(screen_shows_work("• Working (4s)\n› \n"));
        assert!(!is_screen_idle_after_work(
            AgentDriverKind::Codex,
            "• Working (4s)\n› \n"
        ));
        let agy_tip_only = "\
└ Tip: Press ctrl+b to send a long task to the background.\n\
────────\n\
>\n\
────────\n\
Neon (XHigh) │ ctx 2% │ ◎ Opus\n";
        assert!(screen_shows_work(agy_tip_only));
        assert!(!is_screen_idle_after_work(
            AgentDriverKind::Agy,
            agy_tip_only
        ));
    }

    #[test]
    fn startup_readiness_markers_detect_interactive_prompts_without_false_positives() {
        assert!(is_screen_interactive_ready(
            AgentDriverKind::Codex,
            "OpenAI Codex\n› Ask Codex to do anything\n"
        ));
        assert!(!is_screen_interactive_ready(
            AgentDriverKind::Codex,
            "Loading..."
        ));

        assert!(is_screen_interactive_ready(
            AgentDriverKind::Agy,
            "Antigravity CLI\n> Auto mode\n"
        ));
        assert!(!is_screen_interactive_ready(
            AgentDriverKind::Claude,
            "Claude Code\n❯ No, exit\n  Yes, I trust this folder\n"
        ));
        assert!(is_screen_interactive_ready(
            AgentDriverKind::Claude,
            "Claude Code v2.1\n❯ \n? for shortcuts\n"
        ));
        assert!(is_screen_interactive_ready(
            AgentDriverKind::Hrn,
            "hrn v0.1.0\nnew session\n> \n"
        ));
        assert!(is_screen_interactive_ready(
            AgentDriverKind::Shell,
            "PS C:\\Users\\dev> "
        ));
        assert!(!is_screen_interactive_ready(
            AgentDriverKind::Shell,
            "   \n"
        ));
    }

    #[test]
    fn tab_hook_url_matches_daemon_api_hooks_route() {
        assert_eq!(
            tab_hook_url("http://127.0.0.1:43123", "tab_7"),
            "http://127.0.0.1:43123/api/hooks/tab_7"
        );
    }

    #[test]
    fn working_idle_fallback_detects_finished_prompts_and_blocks_busy_or_permission_screens() {
        // Real finished Claude screen (e.g. after Stop hook failed to deliver)
        let claude_done = "\
All facts verified cleanly.\n\
\n\
✻ Brewed for 8m 20s · done 10:17 PM\n\
──────────────────────────────────────────────────\n\
❯ \n\
──────────────────────────────────────────────────\n\
? for shortcuts · bypass permissions on\n";
        assert!(is_screen_idle_after_work(
            AgentDriverKind::Claude,
            claude_done
        ));

        // Busy Claude screen still executing a turn (even with queued prompt box visible)
        let claude_busy = "\
● Bash(cargo test --workspace)\n\
✽ Pondering… (esc to interrupt · 14s)\n\
──────────────────────────────────────────────────\n\
❯ \n\
──────────────────────────────────────────────────\n";
        assert!(!is_screen_idle_after_work(
            AgentDriverKind::Claude,
            claude_busy
        ));

        // Claude permission confirmation modal must never flip to Idle
        let claude_perm = "\
Bash command: git push\n\
Do you want to proceed?\n\
❯ 1. Yes\n\
  2. No\n";
        assert!(!is_screen_idle_after_work(
            AgentDriverKind::Claude,
            claude_perm
        ));

        // Codex busy vs finished
        assert!(!is_screen_idle_after_work(
            AgentDriverKind::Codex,
            "• Working (12s • esc to interrupt)\n› \n"
        ));
        assert!(is_screen_idle_after_work(
            AgentDriverKind::Codex,
            "Done refactoring.\n› \n? for shortcuts\n"
        ));

        // Agy busy vs finished
        assert!(!is_screen_idle_after_work(
            AgentDriverKind::Agy,
            "Thinking…\nPress Esc to cancel\n> \n"
        ));
        assert!(is_screen_idle_after_work(
            AgentDriverKind::Agy,
            "All checks passed.\n> Type a message...\n"
        ));

        // Hrn busy vs finished
        assert!(!is_screen_idle_after_work(
            AgentDriverKind::Hrn,
            "Running… (esc to cancel)\n❯ \n"
        ));
        assert!(is_screen_idle_after_work(
            AgentDriverKind::Hrn,
            "Summary complete.\n❯ \n"
        ));

        // Shell never uses Working -> Idle fallback
        assert!(!is_screen_idle_after_work(
            AgentDriverKind::Shell,
            "PS C:\\Users\\dev> \n"
        ));
    }

    #[test]
    fn parse_git_head_extracts_branch_and_detached_sha() {
        assert_eq!(
            parse_git_head("ref: refs/heads/feat/hrn-mux\n").as_deref(),
            Some("feat/hrn-mux")
        );
        assert_eq!(
            parse_git_head("810e9c61234567890abcdef1234567890abcdef1\n").as_deref(),
            Some("810e9c6")
        );
        assert_eq!(parse_git_head("   "), None);
    }

    #[test]
    fn prunable_selection_prioritizes_oldest_exited_session_and_skips_orchestrators() {
        let mk = |id: &str,
                  role: TabRole,
                  status: TabStatus,
                  alive: bool,
                  updated_at_ms: u64,
                  index: usize| PrunableCandidate {
            id: id.to_owned(),
            role,
            status,
            alive,
            updated_at_ms,
            index,
        };
        let list = vec![
            mk("tab_0", TabRole::Director, TabStatus::Exited, false, 10, 0),
            mk(
                "tab_1",
                TabRole::Subdirector,
                TabStatus::Exited,
                false,
                20,
                1,
            ),
            mk("tab_2", TabRole::Session, TabStatus::Idle, true, 30, 2),
            mk("tab_3", TabRole::Session, TabStatus::Error, false, 40, 3),
            mk("tab_4", TabRole::Session, TabStatus::Exited, false, 90, 4),
            mk("tab_5", TabRole::Session, TabStatus::Exited, false, 50, 5),
        ];
        assert_eq!(select_oldest_prunable_id(&list).as_deref(), Some("tab_5"));

        // When no Exited session exists, fall back to oldest Error session.
        let no_exited = vec![
            mk("tab_0", TabRole::Director, TabStatus::Exited, false, 10, 0),
            mk("tab_2", TabRole::Session, TabStatus::Working, true, 30, 2),
            mk("tab_3", TabRole::Session, TabStatus::Error, false, 80, 3),
            mk("tab_4", TabRole::Session, TabStatus::Error, false, 40, 4),
        ];
        assert_eq!(
            select_oldest_prunable_id(&no_exited).as_deref(),
            Some("tab_4")
        );

        // When all sessions are live, return None (never evict live work).
        let all_live = vec![
            mk("tab_0", TabRole::Director, TabStatus::Exited, false, 10, 0),
            mk(
                "tab_1",
                TabRole::Subdirector,
                TabStatus::Error,
                false,
                20,
                1,
            ),
            mk("tab_2", TabRole::Session, TabStatus::Idle, true, 30, 2),
            mk("tab_3", TabRole::Session, TabStatus::Working, true, 40, 3),
        ];
        assert_eq!(select_oldest_prunable_id(&all_live), None);
    }

    #[test]
    fn detect_git_branch_reads_standard_and_worktree_git_dirs() {
        let base = std::env::temp_dir().join(format!("hrn-mux-git-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        let repo = base.join("repo");
        let nested = repo.join("crates").join("sub");
        std::fs::create_dir_all(repo.join(".git")).expect("mkdir .git");
        std::fs::create_dir_all(&nested).expect("mkdir nested");
        std::fs::write(repo.join(".git").join("HEAD"), "ref: refs/heads/main\n")
            .expect("write HEAD");
        assert_eq!(detect_git_branch(&nested).as_deref(), Some("main"));

        let wt_git = base.join("wt-git");
        let wt_dir = base.join("wt");
        std::fs::create_dir_all(&wt_git).expect("mkdir wt_git");
        std::fs::create_dir_all(&wt_dir).expect("mkdir wt");
        std::fs::write(wt_git.join("HEAD"), "ref: refs/heads/feat/workspaces\n")
            .expect("write wt HEAD");
        std::fs::write(
            wt_dir.join(".git"),
            format!("gitdir: {}\n", wt_git.display()),
        )
        .expect("write .git file");
        assert_eq!(
            detect_git_branch(&wt_dir).as_deref(),
            Some("feat/workspaces")
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    struct DummyLlm;

    impl hrn_kernel::LlmProvider for DummyLlm {
        fn stream_chat<'a>(
            &'a self,
            _request: &'a hrn_kernel::LlmRequest,
            _cancel: &'a CancelFlag,
            _sink: &'a dyn hrn_kernel::ChunkSink,
        ) -> hrn_kernel::ScopedFuture<'a, Result<hrn_kernel::LlmResponse>> {
            Box::pin(async { Err(HrnError::Internal("dummy llm".to_owned())) })
        }

        fn models(&self) -> Vec<hrn_kernel::ModelInfo> {
            Vec::new()
        }
    }

    pub(super) fn make_test_manager(tag: &str, cfg: MuxConfigDto) -> (Arc<MuxManager>, PathBuf) {
        let base = std::env::temp_dir().join(format!(
            "hrn-mux-mgr-acp-{tag}-{}-{}",
            std::process::id(),
            now_unix_ms()
        ));
        let _ = std::fs::remove_dir_all(&base);
        let data_dir = base.join("data");
        let work_dir = base.join("work");
        std::fs::create_dir_all(&data_dir).expect("mkdir data");
        std::fs::create_dir_all(&work_dir).expect("mkdir work");
        let store = Arc::new(hrn_edge_store::SqliteStore::open_in_memory().expect("mem store"));
        let runtime = AgentRuntime::new(
            Arc::new(DummyLlm),
            store,
            hrn_harness::ToolRegistry::new(),
            Arc::new(hrn_edge_tools::StdWorkspaceFs),
            hrn_harness::HarnessConfig::default(),
        );
        let mgr = Arc::new(MuxManager::new_with_config(
            Arc::new(RwLock::new(runtime)),
            data_dir,
            "admin-test-token".to_owned(),
            cfg,
            None,
            Arc::new(crate::host::NoopMuxHost),
        ));
        mgr.set_daemon_addr(SocketAddr::from(([127, 0, 0, 1], 49123)));
        (mgr, base)
    }

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "verifies full ACP bridge lifecycle, leases, guards, limits, and persistence together"
    )]
    async fn acp_bridge_lifecycle_leases_guards_limits_and_persistence() {
        let cfg = MuxConfigDto {
            persist_sessions: true,
            max_tabs_per_workspace: 1,
            max_total_tabs: 1,
            ..MuxConfigDto::default()
        };
        let (mgr, base) = make_test_manager("lifecycle", cfg);
        let work_dir = base.join("work");
        let handle = MuxBackendHandle(Arc::clone(&mgr));
        let sid = "11111111-2222-3333-4444-555555555555".to_owned();

        // 1. Register first ACP tab (driver = agy, client = zed).
        let mut att1 = handle
            .acp_register_bridge(AcpBridgeRegister {
                driver: AgentDriverKind::Agy,
                cwd: work_dir.to_string_lossy().into_owned(),
                workspace_id: None,
                title: Some("Zed Thread 1".to_owned()),
                model: Some("claude-opus-4-6".to_owned()),
                cli_session_id: Some(sid.clone()),
                transcript_path: None,
                client: Some("zed".to_owned()),
                takeover: false,
            })
            .await
            .expect("register acp 1");

        let tab1 = match &att1.registered {
            AcpDaemonMessage::Registered { tab, .. } => (**tab).clone(),
            other => panic!("expected Registered, got {other:?}"),
        };
        assert_eq!(tab1.display_badge(), "AGY·ZED");
        assert!(handle.is_virtual_pane(&tab1.pane_id));

        // 2. Server-side guards block raw PTY write, resize, and in-place restart.
        assert!(
            handle
                .pane_write_raw(tab1.pane_id.clone(), b"hi".to_vec())
                .await
                .is_err()
        );
        assert!(
            handle
                .pane_input(
                    tab1.pane_id.clone(),
                    PtyInputRequest {
                        text: Some("hi".to_owned()),
                        ..PtyInputRequest::default()
                    },
                )
                .await
                .is_err()
        );
        assert!(
            handle
                .pane_resize(tab1.pane_id.clone(), 80, 24)
                .await
                .is_err()
        );
        assert!(
            handle
                .restart_tab(tab1.id.clone(), RestartTabRequest::default())
                .await
                .is_err()
        );

        // 3. Exclusive `cli_session_id` lease blocks duplicate registration without takeover.
        let dup = handle
            .acp_register_bridge(AcpBridgeRegister {
                driver: AgentDriverKind::Agy,
                cwd: work_dir.to_string_lossy().into_owned(),
                workspace_id: None,
                title: Some("Duplicate".to_owned()),
                model: None,
                cli_session_id: Some(sid.clone()),
                transcript_path: None,
                client: Some("zed".to_owned()),
                takeover: false,
            })
            .await;
        assert!(dup.is_err(), "duplicate lease without takeover must fail");

        // 4. Epoch-unique sub_id for ACP tabs (`sub_<4-hex>_01`).
        let slot = mgr
            .allocate_subagent_slot(&tab1.id)
            .expect("alloc sub slot");
        assert!(
            slot.sub_id
                .starts_with(&format!("sub_{}_01", mgr.boot_epoch)),
            "unexpected ACP sub_id: {}",
            slot.sub_id
        );

        // 5. Bidirectional `send_prompt` delivers `SendPrompt` and `Stop` stamps `turn_done_at_ms`.
        handle
            .send_prompt(
                tab1.id.clone(),
                SendPromptRequest {
                    prompt: "check status".to_owned(),
                    notify_tab_id: None,
                    client_msg_id: None,
                    mode: hrn_edge_ipc::PromptMode::Queue,
                    attachments: Vec::new(),
                },
            )
            .await
            .expect("send prompt to ACP tab");
        let delivered = att1.outbound_rx.recv().await.expect("recv SendPrompt");
        assert!(
            matches!(delivered, AcpDaemonMessage::SendPrompt { ref prompt } if prompt == "check status")
        );
        let working_snap = handle.get_tab(tab1.id.clone()).await.expect("get working");
        assert_eq!(working_snap.status, TabStatus::Working);

        handle
            .acp_bridge_event(
                tab1.id.clone(),
                AcpBridgeEvent::ScreenChunk {
                    text: "All green!\n".to_owned(),
                },
            )
            .await
            .expect("screen chunk");
        handle
            .acp_bridge_event(
                tab1.id.clone(),
                AcpBridgeEvent::Hook {
                    body: HookIngestBody {
                        driver: "agy".to_owned(),
                        event: "Stop".to_owned(),
                        payload: serde_json::json!({ "last_assistant_message": "All green!" }),
                    },
                },
            )
            .await
            .expect("stop hook");
        let idle_snap = handle.get_tab(tab1.id.clone()).await.expect("get idle");
        assert_eq!(idle_snap.status, TabStatus::Idle);
        assert!(idle_snap.turn_done_at_ms.is_some());
        assert_eq!(idle_snap.last_message.as_deref(), Some("All green!"));
        let pane_snap = handle
            .pane_snapshot(tab1.pane_id.clone())
            .await
            .expect("virtual pane snapshot");
        assert!(pane_snap.screen_text.contains("All green!"));

        // 6. ACP tabs are excluded from tab limits (registering 2nd ACP tab succeeds with cap = 1)
        //    and excluded from `mux-sessions.json` `saved.tabs`.
        let att2 = handle
            .acp_register_bridge(AcpBridgeRegister {
                driver: AgentDriverKind::Hrn,
                cwd: work_dir.to_string_lossy().into_owned(),
                workspace_id: None,
                title: Some("Zed HRN".to_owned()),
                model: None,
                cli_session_id: Some("sess_hrn_test_2".to_owned()),
                transcript_path: None,
                client: Some("zed".to_owned()),
                takeover: false,
            })
            .await
            .expect("register acp 2 bypassing limits");
        mgr.persist_live_sessions_flush().await;
        let saved = load_persisted_sessions(&mgr.data_dir);
        assert!(
            saved.tabs.is_empty(),
            "live ACP tabs must never enter saved.tabs"
        );

        // 7. Takeover closes prior owner and transfers lease cleanly.
        let att3 = handle
            .acp_register_bridge(AcpBridgeRegister {
                driver: AgentDriverKind::Agy,
                cwd: work_dir.to_string_lossy().into_owned(),
                workspace_id: None,
                title: Some("Zed Reconnected".to_owned()),
                model: None,
                cli_session_id: Some(sid.clone()),
                transcript_path: None,
                client: Some("zed".to_owned()),
                takeover: true,
            })
            .await
            .expect("takeover lease");
        assert!(handle.get_tab(tab1.id.clone()).await.is_err());

        // 8. Disconnect flips ACP tab to `Exited` and saves `cli_session_id` into `recent_closed`.
        handle
            .acp_bridge_disconnected(att3.tab_id.clone(), Some(0))
            .await
            .expect("disconnect acp 3");
        let exited = handle
            .get_tab(att3.tab_id.clone())
            .await
            .expect("get exited");
        assert_eq!(exited.status, TabStatus::Exited);
        mgr.flush_persisted_sessions().await;
        let saved_after = load_persisted_sessions(&mgr.data_dir);
        assert!(
            saved_after
                .recent_closed
                .iter()
                .any(|r| r.cli_session_id.as_deref() == Some(sid.as_str())),
            "closed ACP session should be retained in recent_closed for --resume"
        );

        let _ = handle.close_tab(att2.tab_id).await;
        let _ = handle.close_tab(att3.tab_id).await;
        let _ = std::fs::remove_dir_all(&base);
    }

    pub(super) fn insert_virtual_tab(
        mgr: &MuxManager,
        tab_id: &str,
        index: usize,
        workspace_id: Option<String>,
        role: TabRole,
        driver: AgentDriverKind,
        cwd: &Path,
    ) {
        let pane_id = format!("pane_{tab_id}");
        let pane = Arc::new(VirtualPane::new(120, 36));
        let sub_job = Arc::new(ProcessJob::new().expect("sub job"));
        let (control_tx, _control_rx) = mpsc::unbounded_channel();
        let dto = build_initial_tab_dto(InitialTabDtoSpec {
            tab_id,
            index,
            workspace_id,
            title: Some(tab_id),
            driver,
            transport: TabTransport::Acp { client: None },
            cwd,
            pane_id: &pane_id,
            role,
            initial_status: TabStatus::Idle,
            model: None,
            cli_session_id: None,
            cols: 120,
            rows: 36,
        });
        let entry = TabEntry {
            dto,
            cwd: cwd.to_path_buf(),
            backing: TabBacking::ExternalAcp {
                pane: Arc::clone(&pane),
                sub_job,
                control_tx,
            },
            pane_gen: 1,
            hook_token: "hook_tok".to_owned(),
            tab_token: "tab_tok".to_owned(),
            artifacts_dir: mgr.data_dir.join("mux-artifacts").join(tab_id),
            cleanup_guards: Vec::new(),
            tool_publication: None,
            exit_watcher: None,
            ready_watcher: None,
            prompt_count: 0,
            initial_prompt_pending: false,
            seen_hook: false,
            agy_waiting_background: false,
            pending_turn_done: None,
            auto_approve: false,
            pending_pty_approval_id: None,
            queued_notify: HashMap::new(),
            watchers: HashMap::new(),
            persisted_watch: PersistedWatchRoles::default(),
            inbox: OrchestratorInbox::default(),
            sub_seq: 0,
            subagents: HashMap::new(),
            sub_order: Vec::new(),
        };
        let mut guard = lock_unpoisoned(&mgr.state);
        guard.panes.insert(pane_id, PaneHandle::Virtual(pane));
        guard.tabs.insert(tab_id.to_owned(), entry);
    }

    fn set_deferred_agy_idle(mgr: &MuxManager, tab_id: &str, idle_stamp: u64) {
        let mut guard = lock_unpoisoned(&mgr.state);
        let tab = guard.tabs.get_mut(tab_id).expect("tab");
        tab.dto.status = TabStatus::Idle;
        tab.dto.updated_at_ms = idle_stamp;
        tab.pending_turn_done = Some(PendingTurnDone {
            idle_stamp,
            prev_status: TabStatus::Working,
            turn_finished_hook: true,
            defer_notify: true,
        });
    }

    #[tokio::test]
    async fn agy_deferred_turn_done_cancels_on_reopen_and_flushes_on_confirm() {
        let (mgr, base) = make_test_manager("agy-defer", MuxConfigDto::default());
        let work_dir = base.join("work");
        let ws = mgr
            .create_workspace_inner(&CreateWorkspaceRequest {
                cwd: work_dir.to_string_lossy().into_owned(),
                name: Some("ecosystem".to_owned()),
            })
            .expect("create ws");
        insert_virtual_tab(
            &mgr,
            "tab_1",
            1,
            Some(ws.id.clone()),
            TabRole::Subdirector,
            AgentDriverKind::Claude,
            &work_dir,
        );
        insert_virtual_tab(
            &mgr,
            "tab_2",
            2,
            Some(ws.id.clone()),
            TabRole::Session,
            AgentDriverKind::Agy,
            &work_dir,
        );
        {
            let mut guard = lock_unpoisoned(&mgr.state);
            let tab = guard.tabs.get_mut("tab_2").expect("tab_2");
            register_tab_watch(&mut tab.watchers, "tab_2", "tab_1", true);
            tab.dto.status = TabStatus::Working;
        }

        // 1. Proto3 Stop with `terminationReason` and omitted `fullyIdle` keeps tab Working.
        mgr.ingest_hook_inner(
            "tab_2",
            None,
            &HookIngestBody {
                driver: "agy".to_owned(),
                event: "Stop".to_owned(),
                payload: serde_json::json!({
                    "terminationReason": "NO_TOOL_CALL",
                    "executionNum": 1
                }),
            },
        )
        .expect("proto3 stop");
        {
            let guard = lock_unpoisoned(&mgr.state);
            assert_eq!(guard.tabs["tab_2"].dto.status, TabStatus::Working);
            assert!(guard.tabs["tab_1"].inbox.is_empty());
        }

        // 2. Deferred AGY Idle holds TurnDone; reopen_false_idle cancels any queued TurnDone.
        let idle_stamp = now_unix_ms();
        set_deferred_agy_idle(&mgr, "tab_2", idle_stamp);
        {
            let mut guard = lock_unpoisoned(&mgr.state);
            guard.tabs.get_mut("tab_1").expect("tab_1").inbox.enqueue(
                PendingOrchestratorNotice {
                    source_tab_id: "tab_2".to_owned(),
                    source_index: 2,
                    workspace_id: Some(ws.id.clone()),
                    title: "tab_2".to_owned(),
                    driver: AgentDriverKind::Agy,
                    kind: NoticeKind::TurnDone,
                    exit_code: None,
                    summary: None,
                },
                Instant::now(),
            );
        }
        assert!(reopen_false_idle(&mgr, "tab_2", idle_stamp));
        {
            let guard = lock_unpoisoned(&mgr.state);
            assert_eq!(guard.tabs["tab_2"].dto.status, TabStatus::Working);
            assert!(guard.tabs["tab_2"].pending_turn_done.is_none());
            assert!(guard.tabs["tab_1"].inbox.is_empty());
        }

        // 3. Genuine finish: confirm_turn_done stamps turn_done_at_ms and flushes TurnDone.
        let idle_stamp_2 = idle_stamp.saturating_add(500);
        set_deferred_agy_idle(&mgr, "tab_2", idle_stamp_2);
        assert!(confirm_turn_done(&mgr, "tab_2", idle_stamp_2));
        {
            let guard = lock_unpoisoned(&mgr.state);
            assert!(guard.tabs["tab_2"].dto.turn_done_at_ms.is_some());
            assert!(guard.tabs["tab_2"].pending_turn_done.is_none());
            assert!(!guard.tabs["tab_1"].inbox.is_empty());
        }

        let _ = std::fs::remove_dir_all(&base);
    }

    fn hook_tab_fixture(
        tag: &str,
        driver: AgentDriverKind,
        sid: &str,
        transcript: &str,
    ) -> (Arc<MuxManager>, PathBuf) {
        let (mgr, base) = make_test_manager(tag, MuxConfigDto::default());
        let work_dir = base.join("work");
        let ws = mgr
            .create_workspace_inner(&CreateWorkspaceRequest {
                cwd: work_dir.to_string_lossy().into_owned(),
                name: Some("ecosystem".to_owned()),
            })
            .expect("create ws");
        insert_virtual_tab(
            &mgr,
            "tab_1",
            1,
            Some(ws.id.clone()),
            TabRole::Director,
            AgentDriverKind::Claude,
            &work_dir,
        );
        insert_virtual_tab(
            &mgr,
            "tab_2",
            2,
            Some(ws.id),
            TabRole::Session,
            driver,
            &work_dir,
        );
        {
            let mut guard = lock_unpoisoned(&mgr.state);
            let tab = guard.tabs.get_mut("tab_2").expect("tab_2");
            register_tab_watch(&mut tab.watchers, "tab_2", "tab_1", true);
            tab.dto.status = TabStatus::Working;
            tab.dto.cli_session_id = Some(sid.to_owned());
            tab.dto.transcript_path = Some(transcript.to_owned());
        }
        (mgr, base)
    }

    fn send_tab_hook(mgr: &MuxManager, driver: &str, event: &str, payload: serde_json::Value) {
        mgr.ingest_hook_inner(
            "tab_2",
            None,
            &HookIngestBody {
                driver: driver.to_owned(),
                event: event.to_owned(),
                payload,
            },
        )
        .expect("ingest hook");
    }

    fn assert_tab_untouched(mgr: &MuxManager, sid: &str, transcript: &str) {
        let guard = lock_unpoisoned(&mgr.state);
        let tab = &guard.tabs["tab_2"];
        assert_eq!(tab.dto.cli_session_id.as_deref(), Some(sid));
        assert_eq!(tab.dto.transcript_path.as_deref(), Some(transcript));
        assert_eq!(tab.dto.status, TabStatus::Working);
        assert!(
            tab.dto.chat_history.is_empty(),
            "{:?}",
            tab.dto.chat_history
        );
        assert!(tab.dto.last_message.is_none());
        assert!(guard.tabs["tab_1"].inbox.is_empty());
    }

    #[tokio::test]
    async fn agy_child_conversation_hook_does_not_hijack_parent_tab() {
        let root = "9ae141a5-0000-4000-8000-000000000001";
        let child = "45cfa9be-0000-4000-8000-000000000002";
        let brain = |id: &str| {
            format!(
                "C:\\Users\\dev\\.gemini\\antigravity-cli\\brain\\{id}\\.system_generated\\logs\\transcript.jsonl"
            )
        };
        let root_tp = brain(root);
        let (mgr, base) = hook_tab_fixture("agy-hijack", AgentDriverKind::Agy, root, &root_tp);

        send_tab_hook(
            &mgr,
            "agy",
            "PreInvocation",
            serde_json::json!({ "conversationId": child, "lastUserInput": "child prompt" }),
        );
        send_tab_hook(
            &mgr,
            "agy",
            "Stop",
            serde_json::json!({
                "conversationId": child,
                "transcript_path": brain(child),
                "fullyIdle": true,
                "last_assistant_message": "child done"
            }),
        );
        // Only the transcript path identifies the child here.
        send_tab_hook(
            &mgr,
            "agy",
            "Stop",
            serde_json::json!({ "transcript_path": brain(child), "fullyIdle": true }),
        );
        send_tab_hook(
            &mgr,
            "agy",
            "SessionStart",
            serde_json::json!({ "conversationId": child }),
        );
        assert_tab_untouched(&mgr, root, &root_tp);

        send_tab_hook(
            &mgr,
            "agy",
            "Stop",
            serde_json::json!({
                "conversationId": root,
                "transcript_path": root_tp,
                "fullyIdle": true,
                "last_assistant_message": "root done"
            }),
        );
        {
            let guard = lock_unpoisoned(&mgr.state);
            let tab = &guard.tabs["tab_2"];
            assert_eq!(tab.dto.cli_session_id.as_deref(), Some(root));
            assert_eq!(tab.dto.status, TabStatus::Idle);
            assert_eq!(tab.dto.last_message.as_deref(), Some("root done"));
            assert!(!guard.tabs["tab_1"].inbox.is_empty());
        }

        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn claude_and_codex_replace_session_id_only_on_root_session_start() {
        let root = "aaaaaaaa-0000-4000-8000-000000000001";
        let other = "bbbbbbbb-0000-4000-8000-000000000002";
        let claude_tp = |id: &str| format!("/tmp/projects/demo/{id}.jsonl");
        let root_tp = claude_tp(root);
        let (mgr, base) =
            hook_tab_fixture("claude-hijack", AgentDriverKind::Claude, root, &root_tp);

        for (event, payload) in [
            (
                "Stop",
                serde_json::json!({
                    "session_id": other,
                    "transcript_path": claude_tp(other),
                    "last_assistant_message": "nested reply"
                }),
            ),
            ("PreToolUse", serde_json::json!({ "session_id": other })),
            (
                "PostToolUse",
                serde_json::json!({ "transcript_path": claude_tp(other) }),
            ),
            (
                "UserPromptSubmit",
                serde_json::json!({ "session_id": other, "prompt": "nested prompt" }),
            ),
            (
                "SessionStart",
                serde_json::json!({ "session_id": other, "source": "startup", "agent_id": "a1" }),
            ),
            (
                "SessionStart",
                serde_json::json!({ "session_id": other, "source": "startup", "subagent_type": "Explore" }),
            ),
            ("SessionStart", serde_json::json!({ "session_id": other })),
            (
                "SessionStart",
                serde_json::json!({ "session_id": other, "source": "other" }),
            ),
        ] {
            send_tab_hook(&mgr, "claude", event, payload);
        }
        assert_tab_untouched(&mgr, root, &root_tp);

        send_tab_hook(
            &mgr,
            "claude",
            "SessionStart",
            serde_json::json!({
                "session_id": other,
                "transcript_path": claude_tp(other),
                "source": "clear"
            }),
        );
        {
            let guard = lock_unpoisoned(&mgr.state);
            let tab = &guard.tabs["tab_2"];
            assert_eq!(tab.dto.cli_session_id.as_deref(), Some(other));
            assert_eq!(
                tab.dto.transcript_path.as_deref(),
                Some(claude_tp(other).as_str())
            );
            assert_eq!(tab.dto.status, TabStatus::Idle);
        }
        let _ = std::fs::remove_dir_all(&base);

        let codex_tp = |id: &str| format!("/tmp/sessions/rollout-2026-12-14T00-00-00-{id}.jsonl");
        let root_tp = codex_tp(root);
        let (mgr, base) = hook_tab_fixture("codex-hijack", AgentDriverKind::Codex, root, &root_tp);
        send_tab_hook(
            &mgr,
            "codex",
            "Stop",
            serde_json::json!({ "session_id": other, "last_assistant_message": "nested" }),
        );
        assert_tab_untouched(&mgr, root, &root_tp);
        send_tab_hook(
            &mgr,
            "codex",
            "SessionStart",
            serde_json::json!({ "session_id": other, "transcript_path": codex_tp(other), "source": "resume" }),
        );
        assert_eq!(
            lock_unpoisoned(&mgr.state).tabs["tab_2"]
                .dto
                .cli_session_id
                .as_deref(),
            Some(other)
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn agy_synchronous_stop_and_background_hold_transitions() {
        let (mgr, base) = make_test_manager("agy-sync-stop", MuxConfigDto::default());
        let work_dir = base.join("work");
        let ws = mgr
            .create_workspace_inner(&CreateWorkspaceRequest {
                cwd: work_dir.to_string_lossy().into_owned(),
                name: Some("ecosystem".to_owned()),
            })
            .expect("create ws");
        insert_virtual_tab(
            &mgr,
            "tab_1",
            1,
            Some(ws.id.clone()),
            TabRole::Director,
            AgentDriverKind::Claude,
            &work_dir,
        );
        insert_virtual_tab(
            &mgr,
            "tab_2",
            2,
            Some(ws.id.clone()),
            TabRole::Session,
            AgentDriverKind::Agy,
            &work_dir,
        );
        {
            let mut guard = lock_unpoisoned(&mgr.state);
            let tab = guard.tabs.get_mut("tab_2").expect("tab_2");
            register_tab_watch(&mut tab.watchers, "tab_2", "tab_1", true);
            tab.dto.status = TabStatus::Working;
            // Simulate a live PTY tab with an active watcher so `update_pending_turn_done`
            // arms deferred confirmation just like production AGY tabs.
            tab.ready_watcher = Some(tokio::spawn(async {}));
        }
        let send_hook = |event: &str, payload: serde_json::Value| {
            mgr.ingest_hook_inner(
                "tab_2",
                None,
                &HookIngestBody {
                    driver: "agy".to_owned(),
                    event: event.to_owned(),
                    payload,
                },
            )
            .expect("ingest agy hook");
        };

        // 1. Explicit `Stop(fullyIdle: false)` suspends fallback and keeps Working; unknown events keep the hold.
        send_hook(
            "Stop",
            serde_json::json!({ "hookEventName": "Stop", "fullyIdle": false, "continuationActive": true }),
        );
        send_hook("UnknownTelemetry", serde_json::json!({}));
        {
            let guard = lock_unpoisoned(&mgr.state);
            let tab = &guard.tabs["tab_2"];
            assert_eq!(tab.dto.status, TabStatus::Working);
            assert!(tab.agy_waiting_background);
            assert!(tab.pending_turn_done.is_none());
        }

        // 2. `PreInvocation` clears the background hold when a new turn starts.
        send_hook(
            "PreInvocation",
            serde_json::json!({ "lastUserInput": "Check status" }),
        );
        assert!(!lock_unpoisoned(&mgr.state).tabs["tab_2"].agy_waiting_background);

        // 3. `Stop(fullyIdle: true)` enters deferred `Idle` + `PendingTurnDone`, then confirms cleanly.
        send_hook(
            "Stop",
            serde_json::json!({
                "hookEventName": "Stop",
                "fullyIdle": true,
                "continuationActive": false,
                "terminationReason": "NO_TOOL_CALL"
            }),
        );
        let idle_stamp = {
            let guard = lock_unpoisoned(&mgr.state);
            let tab = &guard.tabs["tab_2"];
            assert_eq!(tab.dto.status, TabStatus::Idle);
            assert!(!tab.agy_waiting_background);
            let pending = tab.pending_turn_done.expect("deferred turn done");
            assert!(pending.defer_notify && pending.turn_finished_hook);
            assert!(guard.tabs["tab_1"].inbox.is_empty());
            pending.idle_stamp
        };
        assert!(confirm_turn_done(&mgr, "tab_2", idle_stamp));
        {
            let guard = lock_unpoisoned(&mgr.state);
            let tab = &guard.tabs["tab_2"];
            assert_eq!(tab.dto.status, TabStatus::Idle);
            assert!(tab.dto.turn_done_at_ms.is_some());
            assert!(tab.pending_turn_done.is_none());
            assert!(!guard.tabs["tab_1"].inbox.is_empty());
        }

        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn agy_hook_fallback_uses_conservative_safety_net_thresholds() {
        assert_eq!(
            working_idle_fallback_thresholds(AgentDriverKind::Agy, true),
            (
                AGY_HOOK_IDLE_FALLBACK_SETTLE,
                AGY_HOOK_IDLE_FALLBACK_MIN_AGE_MS
            )
        );
        assert_eq!(
            working_idle_fallback_thresholds(AgentDriverKind::Agy, false),
            (WORKING_IDLE_QUIET_SETTLE, WORKING_IDLE_MIN_AGE_MS)
        );
        assert_eq!(
            working_idle_fallback_thresholds(AgentDriverKind::Claude, true),
            (WORKING_IDLE_QUIET_SETTLE, WORKING_IDLE_MIN_AGE_MS)
        );
    }

    struct JsonConfigMuxHost;
    impl MuxHost for JsonConfigMuxHost {
        fn save_mux_config(&self, config_path: &Path, cfg: &MuxConfigDto) -> Result<()> {
            let raw = serde_json::to_string_pretty(cfg)?;
            std::fs::write(config_path, raw)
                .map_err(|e| HrnError::Io(format!("write test mux config: {e}")))
        }
    }

    #[test]
    fn new_tab_ids_skip_ids_with_persisted_events() {
        let data_dir = std::env::temp_dir().join(format!(
            "hrn-mux-tab-id-reuse-{}-{}",
            std::process::id(),
            now_unix_ms()
        ));
        let _ = std::fs::remove_dir_all(&data_dir);
        {
            let store = TabEventStore::open(&data_dir).expect("open store");
            store
                .append(
                    "tab_3",
                    EventMeta {
                        generation: 1,
                        turn_id: None,
                        step_id: None,
                        sub_id: None,
                    },
                    TabEvent::TurnStart {
                        turn_id: "t1".to_owned(),
                        user_text: "old tab".to_owned(),
                        client_msg_id: None,
                    },
                )
                .expect("append");
        }
        let store = Arc::new(hrn_edge_store::SqliteStore::open_in_memory().expect("mem store"));
        let runtime = AgentRuntime::new(
            Arc::new(DummyLlm),
            store,
            hrn_harness::ToolRegistry::new(),
            Arc::new(hrn_edge_tools::StdWorkspaceFs),
            hrn_harness::HarnessConfig::default(),
        );
        let mgr = MuxManager::new_with_config(
            Arc::new(RwLock::new(runtime)),
            data_dir.clone(),
            "admin-test-token".to_owned(),
            MuxConfigDto::default(),
            None,
            Arc::new(JsonConfigMuxHost),
        );
        assert_eq!(mgr.allocate_tab_slot(false), ("tab_4".to_owned(), 4));
        drop(mgr);
        let _ = std::fs::remove_dir_all(&data_dir);
    }

    #[tokio::test]
    async fn workspace_ids_persist_stably_across_close_and_daemon_restart() {
        let base = std::env::temp_dir().join(format!(
            "hrn-mux-ws-stable-{}-{}",
            std::process::id(),
            now_unix_ms()
        ));
        let _ = std::fs::remove_dir_all(&base);
        let data_dir = base.join("data");
        let cfg_path = base.join("mux-config.json");
        let dir_a = base.join("alpha");
        let dir_eco = base.join("Ecosystem");
        let dir_dup = base.join("other").join("Ecosystem");
        for d in [&data_dir, &dir_a, &dir_eco, &dir_dup] {
            std::fs::create_dir_all(d).expect("mkdir");
        }

        let mk_mgr = |cfg: MuxConfigDto| {
            let store = Arc::new(hrn_edge_store::SqliteStore::open_in_memory().expect("mem store"));
            let runtime = AgentRuntime::new(
                Arc::new(DummyLlm),
                store,
                hrn_harness::ToolRegistry::new(),
                Arc::new(hrn_edge_tools::StdWorkspaceFs),
                hrn_harness::HarnessConfig::default(),
            );
            Arc::new(MuxManager::new_with_config(
                Arc::new(RwLock::new(runtime)),
                data_dir.clone(),
                "admin-test-token".to_owned(),
                cfg,
                Some(cfg_path.clone()),
                Arc::new(JsonConfigMuxHost),
            ))
        };

        let mgr1 = mk_mgr(MuxConfigDto::default());
        let ws_a = mgr1
            .create_workspace_inner(&CreateWorkspaceRequest {
                cwd: dir_a.to_string_lossy().into_owned(),
                name: Some("alpha".to_owned()),
            })
            .expect("create alpha");
        let ws_eco = mgr1
            .create_workspace_inner(&CreateWorkspaceRequest {
                cwd: dir_eco.to_string_lossy().into_owned(),
                name: Some("Ecosystem".to_owned()),
            })
            .expect("create ecosystem");
        let ws_dup = mgr1
            .create_workspace_inner(&CreateWorkspaceRequest {
                cwd: dir_dup.to_string_lossy().into_owned(),
                name: Some("Ecosystem".to_owned()),
            })
            .expect("create dup ecosystem");
        assert_eq!(ws_a.id, "ws_alpha");
        assert_eq!(ws_eco.id, "ws_ecosystem");
        assert_eq!(ws_dup.id, "ws_ecosystem_2");

        // Close the first workspace (`ws_alpha`), then restart daemon from persisted config.
        Arc::clone(&mgr1)
            .close_workspace_inner(ws_a.id.clone())
            .await
            .expect("close alpha");

        let raw_cfg = std::fs::read_to_string(&cfg_path).expect("read saved config");
        let parsed: MuxConfigDto = serde_json::from_str(&raw_cfg).expect("parse saved config");
        let mgr2 = mk_mgr(parsed);
        mgr2.restore_saved_workspaces();
        let restored = mgr2.list_workspaces_inner();
        let ids: Vec<&str> = restored.iter().map(|w| w.id.as_str()).collect();
        assert_eq!(
            ids,
            vec!["ws_ecosystem", "ws_ecosystem_2"],
            "remaining workspaces must keep their exact persisted IDs after restart"
        );

        // Legacy explicit ID (`ws_4`) is also preserved verbatim on restore.
        let mut legacy_cfg = MuxConfigDto::default();
        legacy_cfg.workspaces.push(SavedWorkspaceDto {
            id: Some("ws_4".to_owned()),
            name: Some("Legacy".to_owned()),
            cwd: dir_a.to_string_lossy().into_owned(),
            subdirector_driver: None,
            subdirector_model: None,
        });
        let mgr3 = mk_mgr(legacy_cfg);
        mgr3.restore_saved_workspaces();
        let restored3 = mgr3.list_workspaces_inner();
        assert_eq!(
            restored3.first().map(|w| w.id.as_str()),
            Some("ws_4"),
            "explicit saved id must be preserved verbatim"
        );

        let _ = std::fs::remove_dir_all(&base);
    }

    fn seed_watched_close_fixture(mgr: &MuxManager, work_dir: &Path) -> WorkspaceDto {
        let ws = mgr
            .create_workspace_inner(&CreateWorkspaceRequest {
                cwd: work_dir.to_string_lossy().into_owned(),
                name: Some("harness".to_owned()),
            })
            .expect("create ws");
        insert_virtual_tab(
            mgr,
            "tab_0",
            0,
            None,
            TabRole::Director,
            AgentDriverKind::Claude,
            work_dir,
        );
        insert_virtual_tab(
            mgr,
            "tab_1",
            1,
            Some(ws.id.clone()),
            TabRole::Subdirector,
            AgentDriverKind::Claude,
            work_dir,
        );
        insert_virtual_tab(
            mgr,
            "tab_2",
            2,
            Some(ws.id.clone()),
            TabRole::Session,
            AgentDriverKind::Agy,
            work_dir,
        );
        insert_virtual_tab(
            mgr,
            "tab_3",
            3,
            Some(ws.id.clone()),
            TabRole::Session,
            AgentDriverKind::Agy,
            work_dir,
        );
        let mut guard = lock_unpoisoned(&mgr.state);
        register_tab_watch(
            &mut guard.tabs.get_mut("tab_2").expect("t2").watchers,
            "tab_2",
            "tab_1",
            true,
        );
        register_tab_watch(
            &mut guard.tabs.get_mut("tab_3").expect("t3").watchers,
            "tab_3",
            "tab_1",
            true,
        );
        register_tab_watch(
            &mut guard.tabs.get_mut("tab_3").expect("t3").watchers,
            "tab_3",
            "tab_0",
            true,
        );
        ws
    }

    fn test_turn_done_notice(
        source_tab_id: &str,
        source_index: usize,
        ws_id: &str,
        title: &str,
    ) -> PendingOrchestratorNotice {
        PendingOrchestratorNotice {
            source_tab_id: source_tab_id.to_owned(),
            source_index,
            workspace_id: Some(ws_id.to_owned()),
            title: title.to_owned(),
            driver: AgentDriverKind::Agy,
            kind: NoticeKind::TurnDone,
            exit_code: None,
            summary: Some("pending update".to_owned()),
        }
    }

    #[tokio::test]
    async fn close_tab_and_restore_failure_notify_watching_orchestrators() {
        let (mgr, base) = make_test_manager("close-notify", MuxConfigDto::default());
        let work_dir = base.join("work");
        let ws = seed_watched_close_fixture(&mgr, &work_dir);
        {
            let guard = lock_unpoisoned(&mgr.state);
            let rec = build_persisted_record_locked(&guard, "tab_3").expect("persisted t3");
            assert_eq!(rec.workspace_id.as_deref(), Some(ws.id.as_str()));
            assert!(rec.watched_by_subdirector);
            assert!(rec.watched_by_director);
        }

        // 1. External close suppresses self-close wakeup noise and prunes stale pending notices
        //    for that tab without disturbing notices for other tabs.
        {
            let now = Instant::now();
            let mut guard = lock_unpoisoned(&mgr.state);
            let sub = guard.tabs.get_mut("tab_1").expect("sub");
            sub.inbox
                .enqueue(test_turn_done_notice("tab_2", 2, &ws.id, "stale"), now);
            sub.inbox
                .enqueue(test_turn_done_notice("tab_3", 3, &ws.id, "keep"), now);
        }
        mgr.close_tab_inner("tab_2".to_owned(), TabCloseReason::ExternalClose)
            .await
            .expect("close tab_2");
        {
            let mut guard = lock_unpoisoned(&mgr.state);
            let (_, batch) = guard
                .tabs
                .get_mut("tab_1")
                .expect("sub")
                .inbox
                .take_batch(Instant::now());
            assert_eq!(batch.len(), 1);
            assert_eq!(
                batch.first().map(|n| n.source_tab_id.as_str()),
                Some("tab_3")
            );
        }

        // 2. WorkspaceClose by Sub-director skips self-bounce (and prunes stale notice for that
        //    tab in the Sub-director inbox), while still notifying Director.
        {
            let mut guard = lock_unpoisoned(&mgr.state);
            guard.tabs.get_mut("tab_1").expect("sub").inbox.enqueue(
                test_turn_done_notice("tab_3", 3, &ws.id, "stale-t3"),
                Instant::now(),
            );
        }
        mgr.close_tab_inner(
            "tab_3".to_owned(),
            TabCloseReason::WorkspaceClose {
                actor_workspace_id: ws.id.clone(),
            },
        )
        .await
        .expect("close tab_3");
        {
            let mut guard = lock_unpoisoned(&mgr.state);
            assert!(guard.tabs["tab_1"].inbox.is_empty());
            let (_, dir_batch) = guard
                .tabs
                .get_mut("tab_0")
                .expect("dir")
                .inbox
                .take_batch(Instant::now());
            assert_eq!(dir_batch.len(), 1);
            assert_eq!(
                dir_batch.first().map(|n| n.source_tab_id.as_str()),
                Some("tab_3")
            );
        }

        // 3. Session restore failure writes a system note + Error wakeup to the workspace Sub-director.
        let missing = PersistedTabRecord {
            role: TabRole::Session,
            workspace_id: Some(ws.id.clone()),
            workspace_cwd: Some(work_dir.to_string_lossy().into_owned()),
            title: "Harness".to_owned(),
            driver: AgentDriverKind::Agy,
            transport: TabTransport::Pty,
            cwd: base.join("deleted-dir").to_string_lossy().into_owned(),
            model: None,
            cli_session_id: None,
            transcript_path: None,
            cols: 120,
            rows: 36,
            watched_by_subdirector: true,
            watched_by_director: false,
        };
        mgr.report_restore_failure(Some(&ws.id), &missing, "directory missing");
        {
            let mut guard = lock_unpoisoned(&mgr.state);
            let sub = guard.tabs.get_mut("tab_1").expect("sub");
            assert!(
                sub.dto
                    .chat_history
                    .iter()
                    .any(|e| e.role == "system" && e.text.contains("failed to restore session"))
            );
            let (_, batch) = sub.inbox.take_batch(Instant::now());
            assert_eq!(batch.len(), 1);
            assert_eq!(batch.first().map(|n| n.kind), Some(NoticeKind::Error));
        }

        let _ = std::fs::remove_dir_all(&base);
    }

    fn init_salvage_repo(repo: &Path) {
        std::fs::create_dir_all(repo).expect("mkdir repo");
        for args in [
            &["init"][..],
            &["config", "user.name", "tester"][..],
            &["config", "user.email", "tester@local"][..],
            &["config", "core.autocrlf", "false"][..],
        ] {
            let status = std::process::Command::new("git")
                .args(args)
                .current_dir(repo)
                .status()
                .expect("spawn git");
            assert!(status.success(), "git {args:?} failed");
        }
        std::fs::write(repo.join("a.txt"), "base\n").expect("write base");
        for args in [&["add", "a.txt"][..], &["commit", "-m", "initial"][..]] {
            let status = std::process::Command::new("git")
                .args(args)
                .current_dir(repo)
                .status()
                .expect("spawn git");
            assert!(status.success(), "git {args:?} failed");
        }
    }

    struct TestGitIsolator {
        fallback: Arc<hrn_harness::ArtifactStore>,
    }

    impl hrn_harness::WorktreeIsolator for TestGitIsolator {
        fn prepare(
            &self,
            repo_cwd: &Path,
            agent_id: &str,
        ) -> BoxFuture<Result<hrn_harness::IsolatedWorktree>> {
            let repo = repo_cwd.to_path_buf();
            let clean = hrn_edge_proc::sanitize_worktree_slug(agent_id, "agent");
            let slug = format!("task-{clean}");
            let branch = format!("hrn/task/{clean}");
            Box::pin(async move {
                let info =
                    hrn_edge_proc::add_worktree_on_branch(&repo, &slug, &branch, Some("HEAD"))
                        .await?;
                Ok(hrn_harness::IsolatedWorktree {
                    path: info.path,
                    branch,
                    repo_cwd: repo,
                })
            })
        }

        fn finalize(
            &self,
            worktree: &hrn_harness::IsolatedWorktree,
            req: hrn_harness::IsolationFinalize,
        ) -> BoxFuture<Result<hrn_harness::IsolationOutcome>> {
            let wt = worktree.clone();
            let fallback = Arc::clone(&self.fallback);
            Box::pin(async move {
                let patch = hrn_edge_proc::capture_patch(&wt.path).await?;
                let mut outcome = hrn_harness::IsolationOutcome::default();
                if !patch.trim().is_empty() {
                    let store = req.artifacts.as_deref().unwrap_or(&fallback);
                    outcome.patch_path =
                        Some(store.write_patch(&req.root_session_id, &req.agent_id, &patch)?);
                    if req.config.merge == "branch" {
                        let _ = hrn_edge_proc::commit_worktree_branch(
                            &wt.path,
                            &format!("salvage {}", req.agent_id),
                        )
                        .await?;
                        outcome.branch = Some(wt.branch.clone());
                    }
                }
                Ok(outcome)
            })
        }

        fn cleanup(&self, worktree: &hrn_harness::IsolatedWorktree) -> BoxFuture<Result<()>> {
            let repo = worktree.repo_cwd.clone();
            let target = worktree.path.to_string_lossy().into_owned();
            Box::pin(async move { remove_worktree(&repo, &target, true).await })
        }
    }

    #[tokio::test]
    async fn closing_tab_salvages_subagent_worktree_patch_and_branch_outside_artifacts_dir() {
        let (mgr, base) = make_test_manager("close-salvage", MuxConfigDto::default());
        let repo = base.join("repo");
        init_salvage_repo(&repo);

        let artifacts_store = Arc::new(hrn_harness::ArtifactStore::new(mgr.data_dir.clone()));
        let isolator: Arc<dyn hrn_harness::WorktreeIsolator> = Arc::new(TestGitIsolator {
            fallback: Arc::clone(&artifacts_store),
        });
        let wt = isolator
            .prepare(&repo, "tab_1-sub_01")
            .await
            .expect("prepare wt");
        std::fs::write(wt.path.join("a.txt"), "unsaved worker change\n").expect("dirty wt");

        let shared_iso: SharedIsolation =
            Arc::new(tokio::sync::Mutex::new(Some(hrn_harness::JobIsolation {
                isolator: Arc::clone(&isolator),
                worktree: wt.clone(),
                allowed_paths: Vec::new(),
                denied_paths: Vec::new(),
                config: hrn_harness::TaskIsolationConfig {
                    enabled: true,
                    merge: "branch".into(),
                    apply: false,
                },
                checks: Vec::new(),
            })));
        let ws = mgr
            .create_workspace_inner(&CreateWorkspaceRequest {
                cwd: repo.to_string_lossy().into_owned(),
                name: Some("Salvage".to_owned()),
            })
            .expect("ws");
        insert_virtual_tab(
            &mgr,
            "tab_1",
            1,
            Some(ws.id.clone()),
            TabRole::Session,
            AgentDriverKind::Hrn,
            &repo,
        );
        let mut sub_dto = initial_subagent_dto(InitialSubagentSpec {
            id: "sub_01".to_owned(),
            tab_id: "tab_1".to_owned(),
            pane_id: None,
            role: "implementer".to_owned(),
            runtime: "hrn".to_owned(),
            model: None,
            tier: SubagentTier::TierA,
            prompt: "edit a.txt",
        });
        sub_dto.worktree_path = Some(wt.path.to_string_lossy().into_owned());
        mgr.insert_subagent(
            "tab_1",
            "sub_01",
            sub_dto,
            CancelFlag::new(),
            None,
            None,
            shared_iso,
        )
        .expect("insert subagent");

        // Closing the tab must finalize (saving patch in ArtifactStore + committing branch)
        // BEFORE removing worktree checkout and `artifacts_dir`.
        mgr.close_tab_inner("tab_1".to_owned(), TabCloseReason::ExternalClose)
            .await
            .expect("close tab_1");

        assert!(!wt.path.exists(), "worktree checkout dir cleaned up");
        let saved_patch = artifacts_store
            .read_patch("mux-tab_1", "sub_01")
            .expect("read patch")
            .expect("patch must survive tab close outside artifacts_dir");
        assert!(
            saved_patch.contains("unsaved worker change"),
            "{saved_patch}"
        );
        let log = std::process::Command::new("git")
            .args(["show", &format!("{}:a.txt", wt.branch)])
            .current_dir(&repo)
            .output()
            .expect("git show branch");
        assert!(log.status.success(), "branch {} must exist", wt.branch);
        assert_eq!(
            String::from_utf8_lossy(&log.stdout),
            "unsaved worker change\n"
        );
        assert_eq!(
            std::fs::read_to_string(repo.join("a.txt")).expect("read base"),
            "base\n"
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn unclamped_wait_timeouts_never_panic_on_huge_values() {
        let now = Instant::now();
        let clamped = compute_wait_deadline(now, Some(u64::MAX), DEFAULT_WAIT_TIMEOUT_SECS);
        assert_eq!(
            clamped.saturating_duration_since(now),
            Duration::from_secs(MAX_WAIT_TIMEOUT_SECS)
        );
        let zero = compute_wait_deadline(now, Some(0), DEFAULT_WAIT_TIMEOUT_SECS);
        assert_eq!(zero, now);

        let (mgr, base) = make_test_manager("huge-timeout", MuxConfigDto::default());
        let work_dir = base.join("work");
        insert_virtual_tab(
            &mgr,
            "tab_1",
            1,
            None,
            TabRole::Session,
            AgentDriverKind::Agy,
            &work_dir,
        );
        {
            let mut guard = lock_unpoisoned(&mgr.state);
            guard.tabs.get_mut("tab_1").expect("tab_1").dto.status = TabStatus::Idle;
        }

        // `sub_wait_inner` with `timeout_secs = Some(u64::MAX)` must not overflow/panic.
        let subs = mgr
            .sub_wait_inner(
                "tab_1".to_owned(),
                SubWaitRequest {
                    ids: Vec::new(),
                    timeout_secs: Some(u64::MAX),
                },
            )
            .await
            .expect("sub_wait with u64::MAX");
        assert!(subs.is_empty(), "{subs:?}");

        // `wait_tabs_inner` with `timeout_secs = Some(u64::MAX)` must not overflow/panic.
        let wait_res = mgr
            .wait_tabs_inner(
                None,
                WaitTabsRequest {
                    tab_ids: vec!["tab_1".to_owned()],
                    any: false,
                    mode: hrn_edge_ipc::WaitTabsMode::Idle,
                    timeout_secs: Some(u64::MAX),
                },
            )
            .await
            .expect("wait_tabs with u64::MAX");
        assert_eq!(wait_res.matched_tab_ids, vec!["tab_1".to_owned()]);

        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn sub_result_reads_artifact_outside_state_mutex() {
        let (mgr, base) = make_test_manager("sub-result-io", MuxConfigDto::default());
        let work_dir = base.join("work");
        insert_virtual_tab(
            &mgr,
            "tab_1",
            1,
            None,
            TabRole::Session,
            AgentDriverKind::Claude,
            &work_dir,
        );
        let artifact = base.join("sub_01.md");
        std::fs::write(&artifact, "artifact payload\n").expect("write artifact");
        let mut sub_dto = initial_subagent_dto(InitialSubagentSpec {
            id: "sub_01".to_owned(),
            tab_id: "tab_1".to_owned(),
            pane_id: None,
            role: "scout".to_owned(),
            runtime: "hrn".to_owned(),
            model: None,
            tier: SubagentTier::TierA,
            prompt: "inspect",
        });
        sub_dto.status = SubagentStatus::Completed;
        sub_dto.artifact_path = Some(artifact.to_string_lossy().into_owned());
        mgr.insert_subagent(
            "tab_1",
            "sub_01",
            sub_dto,
            CancelFlag::new(),
            None,
            None,
            Arc::new(tokio::sync::Mutex::new(None)),
        )
        .expect("insert sub");

        let handle = MuxBackendHandle(Arc::clone(&mgr));
        let fut = handle.sub_result("tab_1".to_owned(), "sub_01".to_owned());
        // Mutex is already released before the returned future is polled.
        let guard = lock_unpoisoned(&mgr.state);
        drop(guard);
        let res = fut.await.expect("sub_result");
        assert_eq!(res.artifact_content.as_deref(), Some("artifact payload\n"));

        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn persist_queue_ignores_stale_out_of_order_snapshots() {
        let base = std::env::temp_dir().join(format!(
            "hrn-mux-persist-order-{}-{}",
            std::process::id(),
            now_unix_ms()
        ));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).expect("mkdir");

        let make_state = |title: &str| PersistedMuxState {
            tabs: vec![PersistedTabRecord {
                driver: AgentDriverKind::Shell,
                transport: TabTransport::Pty,
                role: TabRole::Session,
                cwd: base.to_string_lossy().into_owned(),
                workspace_id: None,
                workspace_cwd: None,
                title: title.to_owned(),
                model: None,
                cli_session_id: None,
                transcript_path: None,
                cols: 120,
                rows: 36,
                watched_by_director: false,
                watched_by_subdirector: false,
            }],
            ..PersistedMuxState::default()
        };

        let queue = PersistQueue::new();
        // Out-of-order enqueue: newer seq=2 arrives before stale seq=1.
        queue.enqueue(2, make_state("newer-2"));
        queue.enqueue(1, make_state("stale-1"));
        queue.drain_blocking(&base);
        assert_eq!(load_persisted_sessions(&base).tabs[0].title, "newer-2");

        // Even after draining seq=2, a delayed seq=2 or seq=1 cannot overwrite disk.
        queue.enqueue(1, make_state("late-stale-1"));
        queue.enqueue(2, make_state("late-dup-2"));
        queue.drain_blocking(&base);
        assert_eq!(load_persisted_sessions(&base).tabs[0].title, "newer-2");

        // Newer seq=3 advances cleanly.
        queue.enqueue(3, make_state("newest-3"));
        queue.drain_blocking(&base);
        assert_eq!(load_persisted_sessions(&base).tabs[0].title, "newest-3");

        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sub_wait_inner_never_loses_wakeup_on_concurrent_completion() {
        let (mgr, base) = make_test_manager("sub-wait-wakeup", MuxConfigDto::default());
        let work_dir = base.join("work");
        insert_virtual_tab(
            &mgr,
            "tab_1",
            1,
            None,
            TabRole::Session,
            AgentDriverKind::Claude,
            &work_dir,
        );

        // Hammer the exact race window between state inspection and `.await` across 40 rounds;
        // without `notified.as_mut().enable()` before locking `state`, a concurrent `finish_subagent`
        // loses the wakeup and stalls until `timeout_secs` (15s).
        for round in 0..40usize {
            let sub_id = format!("sub_{round:02}");
            let sub_dto = initial_subagent_dto(InitialSubagentSpec {
                id: sub_id.clone(),
                tab_id: "tab_1".to_owned(),
                pane_id: None,
                role: "scout".to_owned(),
                runtime: "hrn".to_owned(),
                model: None,
                tier: SubagentTier::TierA,
                prompt: "quick",
            });
            mgr.insert_subagent(
                "tab_1",
                &sub_id,
                sub_dto,
                CancelFlag::new(),
                None,
                None,
                Arc::new(tokio::sync::Mutex::new(None)),
            )
            .expect("insert sub");

            let mgr_finish = Arc::clone(&mgr);
            let sub_finish = sub_id.clone();
            let finisher = tokio::spawn(async move {
                tokio::task::yield_now().await;
                mgr_finish.finish_subagent(
                    "tab_1",
                    &sub_finish,
                    None,
                    LeafOutcome {
                        status: SubagentStatus::Completed,
                        summary: Some("ok".to_owned()),
                        artifact_path: None,
                        worktree_path: None,
                        patch_path: None,
                        branch: None,
                        error: None,
                    },
                );
            });

            let waited = tokio::time::timeout(
                Duration::from_secs(3),
                mgr.sub_wait_inner(
                    "tab_1".to_owned(),
                    SubWaitRequest {
                        ids: vec![sub_id.clone()],
                        timeout_secs: Some(15),
                    },
                ),
            )
            .await
            .expect("sub_wait_inner must wake promptly without lost wakeup")
            .expect("sub_wait ok");
            finisher.await.expect("finisher join");
            assert_eq!(waited.len(), 1);
            assert_eq!(waited[0].status, SubagentStatus::Completed);
        }

        let _ = std::fs::remove_dir_all(&base);
    }

    pub(super) struct MockStructuredSession {
        protocol: StructuredProtocol,
        caps: hrn_edge_ipc::BackendCaps,
        pub(super) prompts: Mutex<Vec<(String, Option<String>)>>,
        pub(super) cancels: std::sync::atomic::AtomicUsize,
        pub(super) approvals: Mutex<Vec<(String, ApprovalDecision)>>,
        updates_tx: mpsc::UnboundedSender<AgentSessionUpdate>,
    }

    impl hrn_agents::AgentSession for MockStructuredSession {
        fn protocol(&self) -> StructuredProtocol {
            self.protocol
        }

        fn capabilities(&self) -> hrn_edge_ipc::BackendCaps {
            self.caps.clone()
        }

        fn cli_session_id(&self) -> Option<String> {
            Some("sess-mock-1".to_owned())
        }

        fn model(&self) -> Option<String> {
            Some("mock-model".to_owned())
        }

        fn send_prompt(
            &self,
            prompt: String,
            client_msg_id: Option<String>,
        ) -> BoxFuture<Result<()>> {
            lock_unpoisoned(&self.prompts).push((prompt.clone(), client_msg_id.clone()));
            let _ = self.updates_tx.send(AgentSessionUpdate::Event {
                turn_id: Some("turn-1".to_owned()),
                step_id: None,
                sub_id: None,
                event: TabEvent::TurnStart {
                    turn_id: "turn-1".to_owned(),
                    user_text: prompt,
                    client_msg_id,
                },
                replaying: false,
            });
            Box::pin(async { Ok(()) })
        }

        fn cancel(&self) -> BoxFuture<Result<()>> {
            self.cancels.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }

        fn resolve_approval(
            &self,
            id: String,
            decision: ApprovalDecision,
        ) -> BoxFuture<Result<()>> {
            lock_unpoisoned(&self.approvals).push((id.clone(), decision.clone()));
            let _ = self.updates_tx.send(AgentSessionUpdate::Event {
                turn_id: Some("turn-1".to_owned()),
                step_id: None,
                sub_id: None,
                event: TabEvent::ApprovalResolved {
                    id,
                    decision,
                    resolved_by: Some("user".to_owned()),
                },
                replaying: false,
            });
            Box::pin(async { Ok(()) })
        }

        fn resolve_ask(
            &self,
            _id: String,
            _answers: Option<serde_json::Value>,
        ) -> BoxFuture<Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn session_action(
            &self,
            _req: TabSessionActionRequest,
        ) -> BoxFuture<Result<serde_json::Value>> {
            Box::pin(async { Ok(serde_json::json!({ "ok": true })) })
        }

        fn shutdown(&self) -> BoxFuture<Result<()>> {
            Box::pin(async { Ok(()) })
        }
    }

    pub(super) fn insert_mock_structured_tab(
        mgr: &Arc<MuxManager>,
        tab_id: &str,
        index: usize,
        role: TabRole,
        cwd: &Path,
    ) -> (
        Arc<MockStructuredSession>,
        mpsc::UnboundedSender<AgentSessionUpdate>,
    ) {
        let (tx, rx) = mpsc::unbounded_channel();
        let mock = Arc::new(MockStructuredSession {
            protocol: StructuredProtocol::HrnAcp,
            caps: hrn_edge_ipc::BackendCaps {
                structured: true,
                streaming_thinking: true,
                tool_approvals: true,
                fork: true,
                rewind: true,
                compact: true,
                ..hrn_edge_ipc::BackendCaps::default()
            },
            prompts: Mutex::new(Vec::new()),
            cancels: std::sync::atomic::AtomicUsize::new(0),
            approvals: Mutex::new(Vec::new()),
            updates_tx: tx.clone(),
        });
        let pane_id = format!("pane_{tab_id}");
        let pane = Arc::new(VirtualPane::new(120, 36));
        let job = Arc::new(ProcessJob::new().expect("job"));
        let runtime = Arc::new(StructuredTabRuntime::new(
            Arc::clone(&mock) as Arc<dyn hrn_agents::AgentSession>,
            1,
        ));
        let mut dto = build_initial_tab_dto(InitialTabDtoSpec {
            tab_id,
            index,
            workspace_id: None,
            title: Some(tab_id),
            driver: AgentDriverKind::Hrn,
            transport: TabTransport::Structured {
                protocol: StructuredProtocol::HrnAcp,
            },
            cwd,
            pane_id: &pane_id,
            role,
            initial_status: TabStatus::Idle,
            model: Some("mock-model".to_owned()),
            cli_session_id: Some("sess-mock-1".to_owned()),
            cols: 120,
            rows: 36,
        });
        dto.capabilities = Some(mock.caps.clone());
        let artifacts_dir = mgr.data_dir.join("mux-artifacts").join(tab_id);
        let loop_handle = tokio::spawn(run_structured_tab_loop(
            Arc::clone(mgr),
            tab_id.to_owned(),
            Arc::clone(&runtime),
            Arc::clone(&pane),
            artifacts_dir.clone(),
            rx,
        ));
        let entry = TabEntry {
            dto,
            cwd: cwd.to_path_buf(),
            backing: TabBacking::Structured {
                pane: Arc::clone(&pane),
                job,
                runtime,
            },
            pane_gen: 1,
            hook_token: "hook_tok".to_owned(),
            tab_token: "tab_tok".to_owned(),
            artifacts_dir,
            cleanup_guards: Vec::new(),
            tool_publication: None,
            exit_watcher: Some(loop_handle),
            ready_watcher: None,
            prompt_count: 0,
            initial_prompt_pending: false,
            seen_hook: false,
            agy_waiting_background: false,
            pending_turn_done: None,
            auto_approve: false,
            pending_pty_approval_id: None,
            queued_notify: HashMap::new(),
            watchers: HashMap::new(),
            persisted_watch: PersistedWatchRoles::default(),
            inbox: OrchestratorInbox::default(),
            sub_seq: 0,
            subagents: HashMap::new(),
            sub_order: Vec::new(),
        };
        let mut guard = lock_unpoisoned(&mgr.state);
        guard.panes.insert(pane_id, PaneHandle::Virtual(pane));
        guard.tabs.insert(tab_id.to_owned(), entry);
        (mock, tx)
    }

    #[test]
    fn pty_cancel_sends_the_driver_interrupt_key() {
        for driver in [AgentDriverKind::Hrn, AgentDriverKind::Agy] {
            assert_eq!(pty_interrupt_bytes(driver), b"\x1b", "{driver:?}");
        }
        for driver in [
            AgentDriverKind::Claude,
            AgentDriverKind::Codex,
            AgentDriverKind::Shell,
        ] {
            assert_eq!(pty_interrupt_bytes(driver), b"\x03", "{driver:?}");
        }
    }

    #[test]
    fn agy_permission_prompt_detector_positive_and_negative() {
        let prompt = "\
Running command: git status
Allow calling this tool?
❯ 1. Yes, allow tool call
  2. Yes, allow for this session
  3. Deny
";
        let detected = detect_agy_permission_prompt(prompt).expect("must detect prompt");
        assert!(detected.contains("git status"), "{detected}");
        assert_eq!(
            agy_pty_approval_bytes(prompt, &ApprovalDecision::once()),
            b"1\r"
        );
        assert_eq!(
            agy_pty_approval_bytes(prompt, &ApprovalDecision::tool_session()),
            b"2\r"
        );
        assert_eq!(
            agy_pty_approval_bytes(prompt, &ApprovalDecision::Deny),
            b"3\r"
        );

        // Prompt where Deny is option 4 (e.g. extra allow scope).
        let four_opt = "\
Allow calling this tool?
  1. Yes, allow once
  2. Yes, allow for this session
  3. Yes, allow always
  4. No, deny
";
        assert!(detect_agy_permission_prompt(four_opt).is_some());
        assert_eq!(
            agy_pty_approval_bytes(four_opt, &ApprovalDecision::Deny),
            b"4\r"
        );

        // Negative: ordinary prose / code output mentioning the phrase without live menu options.
        let prose = "\
// Check if the terminal prints \"Allow calling this tool?\"
fn test() {
    assert!(line.contains(\"1. Yes, allow tool call\"));
}
> ";
        assert!(detect_agy_permission_prompt(prose).is_none());

        // Negative: header scrolled above more than 14 lines of output.
        let mut scrolled = String::from("Allow calling this tool?\n1. Yes, allow\n2. Deny\n");
        for i in 0..16 {
            use std::fmt::Write as _;
            let _ = writeln!(scrolled, "output line {i}");
        }
        assert!(detect_agy_permission_prompt(&scrolled).is_none());

        // Negative: header with only one option / no deny option.
        let partial = "Allow calling this tool?\n1. Yes, allow tool call\n";
        assert!(detect_agy_permission_prompt(partial).is_none());
    }

    #[test]
    fn failed_event_append_is_not_numbered_in_the_durable_seq_space() {
        let (mgr, base) = make_test_manager("append-fail", MuxConfigDto::default());
        let ev = || TabEvent::Diagnostic {
            severity: DiagnosticSeverity::Info,
            message: "x".to_owned(),
            artifact: None,
        };
        let first = mgr.append_tab_event("tab_1", EventMeta::default(), ev());
        assert_eq!(first.seq, 1);
        let db = base
            .join("data")
            .join(crate::event_store::TAB_EVENTS_FILENAME);
        rusqlite::Connection::open(&db)
            .expect("open db")
            .execute_batch("DROP TABLE tab_events;")
            .expect("drop");
        let failed = mgr.append_tab_event("tab_1", EventMeta::default(), ev());
        assert_eq!(failed.seq, 0, "a non-durable event must carry seq 0");
        let other = mgr.append_tab_event("tab_2", EventMeta::default(), ev());
        assert_eq!(other.seq, 0);
        drop(mgr);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn tab_limit_counts_creations_still_in_flight() {
        let cfg = MuxConfigDto {
            max_total_tabs: 1,
            ..MuxConfigDto::default()
        };
        let (mgr, base) = make_test_manager("limit-inflight", cfg);
        let first = mgr.enforce_tab_limits(TabRole::Session, None).await;
        let second = mgr.enforce_tab_limits(TabRole::Session, None).await;
        assert!(first.is_ok());
        assert!(
            second.is_err(),
            "the last free slot was already taken by a creation in flight"
        );
        drop(first);
        assert!(mgr.enforce_tab_limits(TabRole::Session, None).await.is_ok());
        drop(mgr);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn replay_bounds_to_latest_events_and_reaches_tail() {
        let (mgr, base) = make_test_manager("replay-bounded", MuxConfigDto::default());
        let work_dir = base.join("work");
        insert_virtual_tab(
            &mgr,
            "tab_1",
            1,
            None,
            TabRole::Session,
            AgentDriverKind::Shell,
            &work_dir,
        );
        let total = DEFAULT_REPLAY_LIMIT as u64 + 300;
        for _ in 0..total {
            mgr.append_tab_event(
                "tab_1",
                EventMeta::default(),
                TabEvent::Diagnostic {
                    severity: DiagnosticSeverity::Info,
                    message: "x".to_owned(),
                    artifact: None,
                },
            );
        }
        let replay = MuxBackendHandle(Arc::clone(&mgr))
            .subscribe_tab_events("tab_1".to_owned(), 0)
            .await
            .expect("subscribe")
            .replay;
        assert_eq!(replay.len(), DEFAULT_REPLAY_LIMIT);
        assert_eq!(
            replay.first().map(|e| e.seq),
            Some(total - DEFAULT_REPLAY_LIMIT as u64 + 1)
        );
        assert_eq!(replay.last().map(|e| e.seq), Some(total));

        // Incremental cursor reconnect returns the exact suffix and next append stays monotonic.
        let suffix = MuxBackendHandle(Arc::clone(&mgr))
            .subscribe_tab_events("tab_1".to_owned(), total - 2)
            .await
            .expect("subscribe suffix")
            .replay;
        assert_eq!(
            suffix.iter().map(|e| e.seq).collect::<Vec<_>>(),
            vec![total - 1, total]
        );
        let next = mgr.append_tab_event(
            "tab_1",
            EventMeta::default(),
            TabEvent::Diagnostic {
                severity: DiagnosticSeverity::Info,
                message: "next".to_owned(),
                artifact: None,
            },
        );
        assert_eq!(next.seq, total + 1);
        drop(mgr);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn close_tab_prunes_events_and_startup_prune_preserves_active_tabs() {
        let (mgr, base) = make_test_manager("prune-orphans", MuxConfigDto::default());
        let work_dir = base.join("work");
        insert_virtual_tab(
            &mgr,
            "tab_0",
            0,
            None,
            TabRole::Director,
            AgentDriverKind::Shell,
            &work_dir,
        );
        insert_virtual_tab(
            &mgr,
            "tab_1",
            1,
            None,
            TabRole::Session,
            AgentDriverKind::Shell,
            &work_dir,
        );
        let diag = || TabEvent::Diagnostic {
            severity: DiagnosticSeverity::Info,
            message: "m".to_owned(),
            artifact: None,
        };
        for tab in ["tab_0", "tab_1", "tab_orphan_99"] {
            mgr.append_tab_event(tab, EventMeta::default(), diag());
        }
        assert_eq!(mgr.last_tab_event_seq("tab_0"), 1);
        assert_eq!(mgr.last_tab_event_seq("tab_1"), 1);
        assert_eq!(mgr.last_tab_event_seq("tab_orphan_99"), 1);

        // Startup orphan prune drops dead tabs while preserving live/restored tabs.
        mgr.prune_and_compact_event_store();
        assert_eq!(mgr.last_tab_event_seq("tab_0"), 1);
        assert_eq!(mgr.last_tab_event_seq("tab_1"), 1);
        assert_eq!(mgr.last_tab_event_seq("tab_orphan_99"), 0);

        // Explicit close deletes the closed tab's persisted events.
        mgr.close_tab_inner("tab_1".to_owned(), TabCloseReason::ExternalClose)
            .await
            .expect("close tab_1");
        assert_eq!(mgr.last_tab_event_seq("tab_1"), 0);
        assert_eq!(mgr.last_tab_event_seq("tab_0"), 1);

        // Shutdown preserves Director's persisted events for the next daemon boot.
        mgr.shutting_down.store(true, Ordering::Release);
        mgr.close_tab_inner("tab_0".to_owned(), TabCloseReason::Shutdown)
            .await
            .expect("shutdown tab_0");
        assert_eq!(mgr.last_tab_event_seq("tab_0"), 1);

        drop(mgr);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn rejected_structured_restart_leaves_tab_usable() {
        let (mgr, base) = make_test_manager("structured-restart-reject", MuxConfigDto::default());
        let work_dir = base.join("work");
        std::fs::create_dir_all(&work_dir).expect("work dir");
        let (mock, _tx) = insert_mock_structured_tab(&mgr, "tab_1", 1, TabRole::Session, &work_dir);

        for _ in 0..2 {
            let err = mgr
                .prepare_tab_restart("tab_1")
                .err()
                .expect("structured tab restart must be rejected");
            assert!(
                err.to_string().contains("not backed by a local PTY"),
                "{err}"
            );
        }
        {
            let guard = lock_unpoisoned(&mgr.state);
            assert!(!guard.restarting_tabs.contains("tab_1"));
            let tab = &guard.tabs["tab_1"];
            assert!(
                tab.exit_watcher.as_ref().is_some_and(|w| !w.is_finished()),
                "the structured event loop must keep running"
            );
        }
        let targets = mgr
            .select_restart_targets(None, &RestartTabsRequest::default())
            .expect("targets");
        assert!(targets.is_empty(), "bulk restart must skip structured tabs");

        MuxBackendHandle(Arc::clone(&mgr))
            .send_prompt(
                "tab_1".to_owned(),
                SendPromptRequest {
                    prompt: "still alive".to_owned(),
                    notify_tab_id: None,
                    client_msg_id: None,
                    mode: hrn_edge_ipc::PromptMode::Queue,
                    attachments: Vec::new(),
                },
            )
            .await
            .expect("send_prompt after rejected restart");
        assert_eq!(lock_unpoisoned(&mock.prompts).len(), 1);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "end-to-end structured tab test exercising replay, idempotency, approvals, and wakeup"
    )]
    async fn structured_tab_events_replay_idempotency_and_wakeup() {
        let (mgr, base) = make_test_manager("structured-tab-flow", MuxConfigDto::default());
        let work_dir = base.join("work");
        let (dir_mock, _dir_tx) =
            insert_mock_structured_tab(&mgr, "tab_0", 0, TabRole::Director, &work_dir);
        let (child_mock, child_tx) =
            insert_mock_structured_tab(&mgr, "tab_1", 1, TabRole::Session, &work_dir);
        let handle = MuxBackendHandle(Arc::clone(&mgr));

        // 1. Optimistic client_msg_id idempotency: second duplicate send is ignored.
        for _ in 0..2 {
            handle
                .send_prompt(
                    "tab_1".to_owned(),
                    SendPromptRequest {
                        prompt: "run tests".to_owned(),
                        notify_tab_id: Some("tab_0".to_owned()),
                        client_msg_id: Some("cmsg-1".to_owned()),
                        mode: hrn_edge_ipc::PromptMode::Queue,
                        attachments: Vec::new(),
                    },
                )
                .await
                .expect("send_prompt ok");
        }
        assert_eq!(
            lock_unpoisoned(&child_mock.prompts).len(),
            1,
            "duplicate client_msg_id must not dispatch twice"
        );

        // 2. Emit ephemeral TextDelta + ApprovalRequested -> verify TabDto summary fields.
        let _ = child_tx.send(AgentSessionUpdate::Event {
            turn_id: Some("turn-1".to_owned()),
            step_id: None,
            sub_id: None,
            event: TabEvent::TextDelta {
                delta: "Checking cargo".to_owned(),
                block_id: Some("b1".to_owned()),
            },
            replaying: false,
        });
        let _ = child_tx.send(AgentSessionUpdate::Event {
            turn_id: Some("turn-1".to_owned()),
            step_id: None,
            sub_id: None,
            event: TabEvent::ApprovalRequested {
                request: hrn_kernel::ApprovalRequest {
                    id: "appr-1".to_owned(),
                    session_id: "sess-mock-1".to_owned(),
                    call_id: Some("call-1".to_owned()),
                    tool_name: "bash".to_owned(),
                    summary: "cargo test".to_owned(),
                    diff: None,
                    reason: None,
                    targets: Vec::new(),
                    choices: Vec::new(),
                    tier: None,
                    expires_at_ms: None,
                },
            },
            replaying: false,
        });

        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let dto = handle.get_tab("tab_1".to_owned()).await.expect("get_tab");
            if dto.attention == TabAttention::Approval {
                assert_eq!(dto.pending_approvals, 1);
                assert!(
                    dto.chat_history.is_empty(),
                    "Structured TabDto omits chat_history"
                );
                assert!(dto.last_seq >= 2);
                break;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for Approval attention"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // 3. Resolve approval and finish turn -> child becomes Idle and Director receives wakeup.
        handle
            .approve_tab(
                "tab_1".to_owned(),
                TabApproveRequest {
                    id: "appr-1".to_owned(),
                    decision: ApprovalDecision::Approve {
                        scope: hrn_kernel::ApprovalGrantScope::Once,
                    },
                },
            )
            .await
            .expect("approve_tab");
        let _ = child_tx.send(AgentSessionUpdate::Event {
            turn_id: Some("turn-1".to_owned()),
            step_id: None,
            sub_id: None,
            event: TabEvent::TurnDone {
                turn_id: "turn-1".to_owned(),
                model: Some("mock-model".to_owned()),
                text: String::new(),
                usage: None,
                context_window: None,
                context_used: None,
            },
            replaying: false,
        });

        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let dto = handle.get_tab("tab_1".to_owned()).await.expect("get_tab");
            if dto.status == TabStatus::Idle && dto.turn_done_at_ms.is_some() {
                assert_eq!(dto.pending_approvals, 0);
                assert_eq!(dto.attention, TabAttention::None);
                assert_eq!(dto.last_message.as_deref(), Some("Checking cargo"));
                break;
            }
            assert!(Instant::now() < deadline, "timed out waiting for TurnDone");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        // 4. Verify SQLite replay (`after_seq=0`) contains TurnStart, ApprovalRequested,
        //    ApprovalResolved, flushed AssistantMessage, TurnDone (NO ephemeral TextDelta!).
        let att = handle
            .subscribe_tab_events("tab_1".to_owned(), 0)
            .await
            .expect("subscribe_tab_events");
        let kinds: Vec<&str> = att.replay.iter().map(|e| e.event.kind_tag()).collect();
        assert!(
            kinds.contains(&"turn_start"),
            "missing turn_start: {kinds:?}"
        );
        assert!(
            kinds.contains(&"approval_requested"),
            "missing approval_requested: {kinds:?}"
        );
        assert!(
            kinds.contains(&"approval_resolved"),
            "missing approval_resolved: {kinds:?}"
        );
        assert!(
            kinds.contains(&"assistant_message"),
            "missing flushed assistant_message: {kinds:?}"
        );
        assert!(kinds.contains(&"turn_done"), "missing turn_done: {kinds:?}");
        assert!(
            !kinds.contains(&"text_delta"),
            "ephemeral delta must not persist: {kinds:?}"
        );

        // 5. Structured Director receives unified wakeup via `deliver_orchestrator_wakeup`!
        let (event_seq, drained) = {
            let mut guard = lock_unpoisoned(&mgr.state);
            let dir = guard.tabs.get_mut("tab_0").expect("tab_0");
            assert!(
                !dir.inbox.is_empty(),
                "Director inbox should hold child TurnDone notice"
            );
            drop(guard);
            // Force debounce window elapsed so drain delivers immediately.
            let mut guard = lock_unpoisoned(&mgr.state);
            let dir = guard.tabs.get_mut("tab_0").expect("tab_0");
            dir.inbox.mark_became_idle(
                Instant::now()
                    .checked_sub(Duration::from_mins(1))
                    .unwrap_or_else(Instant::now),
            );
            let (seq, batch) = dir
                .inbox
                .take_batch(Instant::now() + Duration::from_mins(1));
            assert_eq!(batch.len(), 1);
            (seq, batch)
        };
        let prompt = format_wakeup_prompt(event_seq, &drained);
        assert!(prompt.starts_with(&format!("[hrn-event #{event_seq} | 1 update]")));
        assert!(prompt.contains("tab_1"));
        assert!(prompt.contains("Checking cargo"));
        hrn_agents::AgentSession::send_prompt(dir_mock.as_ref(), prompt, None)
            .await
            .expect("structured director wakeup");
        assert_eq!(lock_unpoisoned(&dir_mock.prompts).len(), 1);

        let _ = std::fs::remove_dir_all(&base);
    }

    fn send_mock_event(tx: &mpsc::UnboundedSender<AgentSessionUpdate>, event: TabEvent) {
        let _ = tx.send(AgentSessionUpdate::Event {
            turn_id: Some("turn-1".to_owned()),
            step_id: None,
            sub_id: None,
            event,
            replaying: false,
        });
    }

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "end-to-end structured tool event enrichment through the event store"
    )]
    async fn structured_tool_events_get_daemon_duration_counts_and_persist_tool_update() {
        use hrn_edge_ipc::{DiffState, ToolStatus};
        let (mgr, base) = make_test_manager("structured-tool-enrich", MuxConfigDto::default());
        let work_dir = base.join("work");
        let (_mock, tx) = insert_mock_structured_tab(&mgr, "tab_0", 0, TabRole::Session, &work_dir);
        let handle = MuxBackendHandle(Arc::clone(&mgr));

        send_mock_event(
            &tx,
            TabEvent::ToolStart {
                call_id: "c1".to_owned(),
                name: "Edit".to_owned(),
                arguments: "{}".to_owned(),
            },
        );
        send_mock_event(
            &tx,
            TabEvent::ToolUpdate {
                call_id: "c1".to_owned(),
                status: ToolStatus::Running,
                title: None,
                kind: None,
            },
        );
        send_mock_event(
            &tx,
            TabEvent::ToolStart {
                call_id: "c2".to_owned(),
                name: "shell".to_owned(),
                arguments: "{}".to_owned(),
            },
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
        send_mock_event(
            &tx,
            TabEvent::FileDiff {
                call_id: "c1".to_owned(),
                path: "src/a.rs".to_owned(),
                unified_diff: "--- a/src/a.rs\n+++ b/src/a.rs\n@@ -1,2 +1,3 @@\n x\n-a\n+b\n+c\n"
                    .to_owned(),
                state: DiffState::Applied,
                artifact: None,
                added: None,
                removed: None,
            },
        );
        send_mock_event(
            &tx,
            TabEvent::ToolDone {
                call_id: "c1".to_owned(),
                name: "Edit".to_owned(),
                output: "ok".to_owned(),
                is_error: false,
                duration_ms: None,
                exit_code: None,
                artifact: None,
            },
        );
        send_mock_event(
            &tx,
            TabEvent::ToolDone {
                call_id: "c2".to_owned(),
                name: "shell".to_owned(),
                output: "ok".to_owned(),
                is_error: false,
                duration_ms: Some(7),
                exit_code: Some(0),
                artifact: None,
            },
        );
        send_mock_event(
            &tx,
            TabEvent::ToolStart {
                call_id: "c3".to_owned(),
                name: "never_done".to_owned(),
                arguments: "{}".to_owned(),
            },
        );

        let runtime = {
            let guard = lock_unpoisoned(&mgr.state);
            Arc::clone(
                guard
                    .tabs
                    .get("tab_0")
                    .and_then(|t| t.backing.as_structured())
                    .expect("structured runtime"),
            )
        };
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let replay = handle
                .subscribe_tab_events("tab_0".to_owned(), 0)
                .await
                .expect("subscribe")
                .replay;
            if replay.len() >= 7 {
                break;
            }
            assert!(Instant::now() < deadline, "timed out: {replay:?}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(runtime.tracked_tool_timer_count(), 1);

        send_mock_event(
            &tx,
            TabEvent::TurnDone {
                turn_id: "turn-1".to_owned(),
                model: None,
                text: String::new(),
                usage: None,
                context_window: None,
                context_used: None,
            },
        );
        let deadline = Instant::now() + Duration::from_secs(3);
        while runtime.tracked_tool_timer_count() != 0 {
            assert!(Instant::now() < deadline, "turn end must drop tool timers");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let replay = handle
            .subscribe_tab_events("tab_0".to_owned(), 0)
            .await
            .expect("subscribe")
            .replay;
        let kinds: Vec<&str> = replay.iter().map(|e| e.event.kind_tag()).collect();
        assert_eq!(
            kinds,
            [
                "tool_start",
                "tool_update",
                "tool_start",
                "file_diff",
                "tool_done",
                "tool_done",
                "tool_start",
                "turn_done"
            ]
        );
        assert!(matches!(
            &replay[1].event,
            TabEvent::ToolUpdate { status: ToolStatus::Running, call_id, .. } if call_id == "c1"
        ));
        assert!(matches!(
            &replay[3].event,
            TabEvent::FileDiff {
                added: Some(2),
                removed: Some(1),
                ..
            }
        ));
        assert!(matches!(
            &replay[4].event,
            TabEvent::ToolDone { duration_ms: Some(ms), .. } if *ms >= 25
        ));
        assert!(matches!(
            &replay[5].event,
            TabEvent::ToolDone {
                duration_ms: Some(7),
                ..
            }
        ));

        for i in 0..300 {
            send_mock_event(
                &tx,
                TabEvent::ToolStart {
                    call_id: format!("flood-{i}"),
                    name: "t".to_owned(),
                    arguments: String::new(),
                },
            );
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let last = handle
                .subscribe_tab_events("tab_0".to_owned(), 0)
                .await
                .expect("subscribe")
                .replay
                .len();
            if last >= 8 + 300 {
                break;
            }
            assert!(Instant::now() < deadline, "timed out waiting for flood");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(runtime.tracked_tool_timer_count(), 256);

        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn structured_turn_done_takes_context_used_from_last_llm_call_of_turn() {
        let (mgr, base) = make_test_manager("structured-context-used", MuxConfigDto::default());
        let work_dir = base.join("work");
        let (_mock, tx) = insert_mock_structured_tab(&mgr, "tab_0", 0, TabRole::Session, &work_dir);
        let handle = MuxBackendHandle(Arc::clone(&mgr));
        let llm = |context_used: Option<u64>| TabEvent::LlmCall {
            model: "gpt-5".to_owned(),
            first_token_ms: None,
            duration_ms: 1,
            finish_reason: hrn_kernel::FinishReason::Stop,
            usage: None,
            context_window: Some(128_000),
            context_used,
        };
        let start = || TabEvent::TurnStart {
            turn_id: "turn-1".to_owned(),
            user_text: "go".to_owned(),
            client_msg_id: None,
        };
        let done = |context_used: Option<u64>| TabEvent::TurnDone {
            turn_id: "turn-1".to_owned(),
            model: Some("gpt-5".to_owned()),
            text: String::new(),
            usage: None,
            context_window: None,
            context_used,
        };
        send_mock_event(&tx, start());
        send_mock_event(&tx, llm(Some(10_000)));
        send_mock_event(&tx, llm(Some(12_000)));
        send_mock_event(&tx, llm(None));
        send_mock_event(&tx, done(None));
        send_mock_event(&tx, start());
        send_mock_event(&tx, done(None));
        send_mock_event(&tx, start());
        send_mock_event(&tx, llm(Some(5)));
        send_mock_event(&tx, done(Some(7)));

        let deadline = Instant::now() + Duration::from_secs(3);
        let replay = loop {
            let replay = handle
                .subscribe_tab_events("tab_0".to_owned(), 0)
                .await
                .expect("subscribe")
                .replay;
            if replay.len() >= 10 {
                break replay;
            }
            assert!(Instant::now() < deadline, "timed out: {replay:?}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        let used: Vec<Option<u64>> = replay
            .iter()
            .filter_map(|env| match &env.event {
                TabEvent::TurnDone { context_used, .. } => Some(*context_used),
                _ => None,
            })
            .collect();
        assert_eq!(used, [Some(12_000), None, Some(7)]);

        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn structured_tab_fills_missing_context_window_from_reported_then_table() {
        let (mgr, base) = make_test_manager("structured-context-window", MuxConfigDto::default());
        let work_dir = base.join("work");
        let (_mock, tx) = insert_mock_structured_tab(&mgr, "tab_0", 0, TabRole::Session, &work_dir);
        let handle = MuxBackendHandle(Arc::clone(&mgr));
        let llm = |model: &str, context_window: Option<u64>| TabEvent::LlmCall {
            model: model.to_owned(),
            first_token_ms: None,
            duration_ms: 1,
            finish_reason: hrn_kernel::FinishReason::Stop,
            usage: None,
            context_window,
            context_used: None,
        };
        let done = |model: Option<&str>| TabEvent::TurnDone {
            turn_id: "turn-1".to_owned(),
            model: model.map(str::to_owned),
            text: String::new(),
            usage: None,
            context_window: None,
            context_used: None,
        };
        send_mock_event(&tx, llm("gpt-5", Some(128_000)));
        send_mock_event(&tx, llm("gpt-5", None));
        send_mock_event(&tx, done(Some("gpt-5")));
        send_mock_event(&tx, done(Some("gemini-3-pro")));
        send_mock_event(&tx, done(None));
        send_mock_event(&tx, llm("claude-opus-4-6[1m]", None));

        let deadline = Instant::now() + Duration::from_secs(3);
        let replay = loop {
            let replay = handle
                .subscribe_tab_events("tab_0".to_owned(), 0)
                .await
                .expect("subscribe")
                .replay;
            if replay.len() >= 6 {
                break replay;
            }
            assert!(Instant::now() < deadline, "timed out: {replay:?}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        let windows: Vec<Option<u64>> = replay
            .iter()
            .map(|env| match &env.event {
                TabEvent::LlmCall { context_window, .. }
                | TabEvent::TurnDone { context_window, .. } => *context_window,
                other => panic!("unexpected {other:?}"),
            })
            .collect();
        // done(None) resolves to the session model `mock-model`, which no table knows.
        assert_eq!(
            windows,
            [
                Some(128_000),
                Some(128_000),
                Some(128_000),
                Some(1_048_576),
                None,
                Some(1_000_000)
            ]
        );

        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn structured_tab_deduplicates_native_claude_hooks() {
        let (mgr, base) = make_test_manager("structured-hook-dedup", MuxConfigDto::default());
        let work_dir = base.join("work");
        let _ = insert_mock_structured_tab(&mgr, "tab_0", 0, TabRole::Director, &work_dir);
        let _ = insert_mock_structured_tab(&mgr, "tab_1", 1, TabRole::Session, &work_dir);
        {
            let mut guard = lock_unpoisoned(&mgr.state);
            let tab = guard.tabs.get_mut("tab_1").expect("tab_1");
            tab.dto.driver = AgentDriverKind::Claude;
            tab.dto.cli_session_id = Some("11111111-2222-3333-4444-555555555555".to_owned());
            tab.dto.status = TabStatus::Working;
            register_tab_watch(&mut tab.watchers, "tab_1", "tab_0", true);
        }

        // Fire native Claude `UserPromptSubmit` + `Stop` hooks against the Structured tab:
        // status must stay unchanged, zero chat entries recorded, zero wakeup notices enqueued.
        let stop_body = HookIngestBody {
            driver: "claude".to_owned(),
            event: "Stop".to_owned(),
            payload: serde_json::json!({
                "session_id": "11111111-2222-3333-4444-555555555555",
                "last_assistant_message": "hook copy"
            }),
        };
        let action = parse_hook_event(&stop_body);
        let outcome = mgr
            .apply_tab_hook("tab_1", action)
            .expect("apply_tab_hook ok")
            .expect("hook applied");
        assert!(
            outcome.chats.is_empty(),
            "structured tab must suppress duplicate hook chat entries"
        );
        assert!(
            !outcome.enqueued_notice,
            "structured tab must not fire duplicate hook wakeups"
        );
        assert_eq!(
            outcome.tab.status,
            TabStatus::Working,
            "hook must not clobber structured status"
        );
        assert!(
            outcome.tab.chat_history.is_empty(),
            "{:?}",
            outcome.tab.chat_history
        );

        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn restart_reports_a_busy_tab_as_conflict_and_a_structured_one_as_invalid_state() {
        let (mgr, base) = make_test_manager("restart-kinds", MuxConfigDto::default());
        let work_dir = base.join("work");
        let _tab = insert_mock_structured_tab(&mgr, "tab_1", 1, TabRole::Session, &work_dir);

        let not_pty = mgr
            .prepare_tab_restart("tab_1")
            .err()
            .expect("not a PTY tab");
        assert!(matches!(not_pty, HrnError::InvalidState(_)), "{not_pty:?}");
        let missing = mgr.prepare_tab_restart("tab_9").err().expect("no such tab");
        assert!(matches!(missing, HrnError::NotFound(_)), "{missing:?}");

        lock_unpoisoned(&mgr.state)
            .restarting_tabs
            .insert("tab_1".to_owned());
        let busy = mgr
            .prepare_tab_restart("tab_1")
            .err()
            .expect("already restarting");
        assert!(matches!(busy, HrnError::Conflict(_)), "{busy:?}");
        let switching = mgr
            .prepare_transport_switch(
                "tab_1",
                &SwitchTransportRequest {
                    transport: TabTransport::Pty,
                    force: true,
                },
            )
            .err()
            .expect("restart in flight");
        assert!(matches!(switching, HrnError::Conflict(_)), "{switching:?}");

        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn switch_transport_enforces_409_conflict_and_switch_to_pty_capability() {
        let (mgr, base) = make_test_manager("switch-transport-guards", MuxConfigDto::default());
        let work_dir = base.join("work");
        let (mock, _tx) = insert_mock_structured_tab(&mgr, "tab_1", 1, TabRole::Session, &work_dir);
        let _ = mock;

        // 1. `switch_to_pty == false` (like AgyAcp or HrnAcp without PTY resume) is rejected.
        let err = mgr
            .prepare_transport_switch(
                "tab_1",
                &SwitchTransportRequest {
                    transport: TabTransport::Pty,
                    force: false,
                },
            )
            .err()
            .expect("must reject switch_to_pty=false");
        assert!(
            err.to_string().contains("switch_to_pty=false"),
            "unexpected error: {err}"
        );

        // 2. Replace backing with switch_to_pty=true (like ClaudeStreamJson) and mark Working:
        //    `force=false` must return `HrnError::Conflict` (HTTP 409).
        let (tx2, rx2) = mpsc::unbounded_channel();
        let claude_mock = Arc::new(MockStructuredSession {
            protocol: StructuredProtocol::ClaudeStreamJson,
            caps: hrn_agents::claude_caps(),
            prompts: Mutex::new(Vec::new()),
            cancels: std::sync::atomic::AtomicUsize::new(0),
            approvals: Mutex::new(Vec::new()),
            updates_tx: tx2,
        });
        drop(rx2);
        {
            let mut guard = lock_unpoisoned(&mgr.state);
            let tab = guard.tabs.get_mut("tab_1").expect("tab_1");
            tab.dto.driver = AgentDriverKind::Claude;
            tab.dto.transport = TabTransport::Structured {
                protocol: StructuredProtocol::ClaudeStreamJson,
            };
            tab.dto.status = TabStatus::Working;
            let pane = Arc::new(VirtualPane::new(120, 36));
            let job = Arc::new(ProcessJob::new().expect("job"));
            let runtime = Arc::new(StructuredTabRuntime::new(
                claude_mock as Arc<dyn hrn_agents::AgentSession>,
                1,
            ));
            tab.backing = TabBacking::Structured { pane, job, runtime };
        }
        let conflict = mgr
            .prepare_transport_switch(
                "tab_1",
                &SwitchTransportRequest {
                    transport: TabTransport::Pty,
                    force: false,
                },
            )
            .err()
            .expect("Working without force must conflict");
        assert!(
            matches!(conflict, HrnError::Conflict(_)),
            "expected a conflict, got: {conflict}"
        );

        // 3. Missing `cli_session_id` is rejected cleanly.
        {
            let mut guard = lock_unpoisoned(&mgr.state);
            let tab = guard.tabs.get_mut("tab_1").expect("tab_1");
            tab.dto.status = TabStatus::Idle;
            tab.dto.cli_session_id = None;
        }
        let no_sid = mgr
            .prepare_transport_switch(
                "tab_1",
                &SwitchTransportRequest {
                    transport: TabTransport::Pty,
                    force: false,
                },
            )
            .err()
            .expect("missing cli_session_id must fail");
        assert!(
            no_sid.to_string().contains("cli_session_id"),
            "unexpected error: {no_sid}"
        );

        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn switch_transport_rotates_tokens_and_preserves_monotonic_seq() {
        let (mgr, base) = make_test_manager("switch-transport-rotate", MuxConfigDto::default());
        let work_dir = base.join("work");
        let _ = insert_mock_structured_tab(&mgr, "tab_1", 1, TabRole::Session, &work_dir);
        let handle = MuxBackendHandle(Arc::clone(&mgr));

        // Seed a generation-1 durable event first.
        let ev1 = mgr.append_tab_event(
            "tab_1",
            EventMeta {
                generation: 1,
                ..EventMeta::default()
            },
            TabEvent::TurnStart {
                turn_id: "t1".to_owned(),
                user_text: "hello".to_owned(),
                client_msg_id: None,
            },
        );
        assert_eq!(ev1.seq, 1);
        assert!(handle.verify_tab_token("tab_1", "tab_tok"));
        assert!(handle.verify_hook_token("tab_1", "hook_tok"));

        // Rotate credentials during transport switch -> old tokens immediately rejected!
        let next_gen = {
            let mut guard = lock_unpoisoned(&mgr.state);
            let tab = guard.tabs.get_mut("tab_1").expect("tab_1");
            rotate_tab_credentials_locked(
                tab,
                "hook_tok_gen2".to_owned(),
                "tab_tok_gen2".to_owned(),
            )
        };
        assert_eq!(next_gen, 2);
        assert!(!handle.verify_tab_token("tab_1", "tab_tok"));
        assert!(!handle.verify_hook_token("tab_1", "hook_tok"));
        assert!(handle.verify_tab_token("tab_1", "tab_tok_gen2"));
        assert!(handle.verify_hook_token("tab_1", "hook_tok_gen2"));

        // Emit TransportSwitched at generation=2 -> seq continues monotonically (seq=2).
        let ev2 = mgr.append_tab_event(
            "tab_1",
            EventMeta {
                generation: next_gen,
                ..EventMeta::default()
            },
            TabEvent::TransportSwitched {
                from: TabTransport::Structured {
                    protocol: StructuredProtocol::ClaudeStreamJson,
                },
                to: TabTransport::Pty,
                generation: next_gen,
            },
        );
        assert_eq!(ev2.seq, 2);
        assert_eq!(ev2.generation, 2);
        let replayed = mgr.read_tab_events_after("tab_1", 0).expect("replay");
        assert_eq!(replayed.len(), 2);
        assert_eq!(replayed[0].seq, 1);
        assert_eq!(replayed[1].seq, 2);
        assert_eq!(replayed[1].generation, 2);

        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn mux_only_blocks_native_hrn_tab_but_allows_external_drivers() {
        let (mgr, base) = make_test_manager("mux-only-hrn-guard", MuxConfigDto::default());
        let err = mgr
            .ensure_native_hrn_model_configured(AgentDriverKind::Hrn, None)
            .expect_err("native hrn tab must fail without [roles].default");
        assert!(
            err.to_string().contains("missing [roles].default"),
            "unexpected error: {err}"
        );
        assert!(
            mgr.ensure_native_hrn_model_configured(AgentDriverKind::Hrn, Some("custom"))
                .is_err(),
            "native hrn tab with explicit model must still fail when no models are configured"
        );
        for driver in [
            AgentDriverKind::Agy,
            AgentDriverKind::Claude,
            AgentDriverKind::Codex,
            AgentDriverKind::Shell,
        ] {
            mgr.ensure_native_hrn_model_configured(driver, None)
                .unwrap_or_else(|e| panic!("{driver:?} must work in mux-only mode: {e}"));
        }
        let _ = std::fs::remove_dir_all(&base);
    }
}
