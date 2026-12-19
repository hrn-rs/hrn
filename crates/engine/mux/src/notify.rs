//! Delegated orchestrator wakeup inbox, coalescing/rate-limit policy, and `wait` evaluation.
//!
//! Keeps Directors (L3) and Workspace Sub-directors (L2) asleep at 0 API tokens between turns,
//! waking them with a single compact `[hrn-event #N | K updates]` digest only when a delegated
//! L1 session finishes its turn, asks for input, or exits — bounded by debounce, human-typing
//! quiet gap, and a rolling hourly delivery budget.

use crate::subagents::preview_text;
use hrn_edge_ipc::{AgentDriverKind, TabDto, TabRole, TabStatus, WaitTabsMode};
use std::collections::{HashMap, VecDeque};
use std::fmt::Write as _;
use std::time::{Duration, Instant};

/// Coalesce rapid parallel completions into a single wakeup prompt.
pub(crate) const NOTIFY_DEBOUNCE: Duration = Duration::from_millis(1200);
/// Minimum spacing between consecutive wakeup deliveries to the same orchestrator.
pub(crate) const NOTIFY_MIN_GAP: Duration = Duration::from_secs(3);
/// Pause wakeup injection while a human is actively typing in the orchestrator PTY.
pub(crate) const HUMAN_QUIET_GAP: Duration = Duration::from_secs(3);
/// Short settle pause after an orchestrator flips `Working -> Idle` before injecting a new prompt.
pub(crate) const IDLE_SETTLE_GAP: Duration = Duration::from_millis(400);
/// Rolling budget window for `notify_max_per_hour`.
pub(crate) const RATE_WINDOW: Duration = Duration::from_hours(1);
/// Default sleep window for `hrn mux wait` (kept safely under CLI Bash tool 10-minute timeouts).
pub(crate) const DEFAULT_TAB_WAIT_TIMEOUT_SECS: u64 = 300;
/// Maximum preview characters per session inside a `[hrn-event]` digest.
const MAX_NOTICE_SUMMARY_CHARS: usize = 180;

/// Per-observer watch registration attached to a delegated L1 session tab.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TabWatch {
    /// Fire when the watched tab completes a delegated turn (`Working -> Idle` or explicit
    /// `turn_finished` hook) with no child subagents still running. Stays armed across autonomous
    /// multi-turn follow-ups (such as background subagent callbacks or background shell tasks)
    /// until the tab exits/errors or a human submits a manual prompt into the idle session PTY.
    pub(crate) arm_turn_done: bool,
}

/// Lifecycle transition class reported to a watching orchestrator.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NoticeKind {
    /// A delegated agent turn completed and returned to `Idle`.
    TurnDone,
    /// The watched tab requested permission or interactive user input.
    WaitingInput,
    /// The watched tab's child process exited cleanly.
    Exited,
    /// The watched tab exited with a non-zero exit code or error.
    Error,
}

impl NoticeKind {
    /// Short machine-distinct label included in `[hrn-event]` digests.
    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::TurnDone => "turn_done",
            Self::WaitingInput => "waiting_input",
            Self::Exited => "exited",
            Self::Error => "error",
        }
    }
}

/// Coalesced per-source-tab update queued inside an orchestrator's wakeup inbox.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PendingOrchestratorNotice {
    pub(crate) source_tab_id: String,
    pub(crate) source_index: usize,
    pub(crate) workspace_id: Option<String>,
    pub(crate) title: String,
    pub(crate) driver: AgentDriverKind,
    pub(crate) kind: NoticeKind,
    pub(crate) exit_code: Option<i32>,
    pub(crate) summary: Option<String>,
}

/// Readiness outcome for an orchestrator's pending wakeup inbox.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InboxReadiness {
    /// Nothing queued.
    Empty,
    /// Pending notices must wait until debounce / min-gap / quiet-gap expires.
    Wait(Duration),
    /// Ready to drain and inject into the idle orchestrator PTY now.
    Ready,
    /// Rolling hourly wakeup budget is exhausted.
    RateLimited {
        /// Approximate time until the oldest delivery falls outside the 1-hour window.
        retry_after: Duration,
        /// `true` once per saturated window so the daemon can emit a zero-token system note.
        should_warn: bool,
    },
}

/// Per-orchestrator coalescing inbox + anti-spam / rate-limit state.
#[derive(Debug, Default)]
pub(crate) struct OrchestratorInbox {
    pending: Vec<PendingOrchestratorNotice>,
    dirty_since: Option<Instant>,
    last_delivered_at: Option<Instant>,
    sent_timestamps: VecDeque<Instant>,
    event_seq: u64,
    rate_limit_warned: bool,
    last_human_input_at: Option<Instant>,
    became_idle_at: Option<Instant>,
}

impl OrchestratorInbox {
    /// Whether any un-delivered session notices are queued.
    pub(crate) fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    /// Clear queued notices (for example when `orchestrator_notify` is disabled live).
    pub(crate) fn clear_pending(&mut self) {
        self.pending.clear();
        self.dirty_since = None;
    }

    /// Drop any queued-but-undelivered `TurnDone` notice for `source_tab_id` (for example when
    /// a tab resumes work or `reopen_false_idle` catches an active spinner before delivery).
    /// Non-turn-done notices (`Exited`, `Error`, `WaitingInput`) are preserved.
    pub(crate) fn cancel_turn_done(&mut self, source_tab_id: &str) -> bool {
        let before = self.pending.len();
        self.pending.retain(|item| {
            !(item.source_tab_id == source_tab_id && item.kind == NoticeKind::TurnDone)
        });
        if self.pending.is_empty() {
            self.dirty_since = None;
        }
        self.pending.len() != before
    }

    /// Drop any queued-but-undelivered notice for `source_tab_id` (for example when a tab is
    /// explicitly closed before a pending wakeup is delivered).
    pub(crate) fn cancel_tab(&mut self, source_tab_id: &str) -> bool {
        let before = self.pending.len();
        self.pending
            .retain(|item| item.source_tab_id != source_tab_id);
        if self.pending.is_empty() {
            self.dirty_since = None;
        }
        self.pending.len() != before
    }

    /// Record direct human PTY input so automated wakeups yield while the user is typing.
    pub(crate) fn mark_human_input(&mut self, now: Instant) {
        self.last_human_input_at = Some(now);
    }

    /// Record the instant an orchestrator became `Idle` so prompt injection waits for CLI redraw.
    pub(crate) fn mark_became_idle(&mut self, now: Instant) {
        self.became_idle_at = Some(now);
    }

    /// Queue (or coalesce in-place by `source_tab_id`) a notice for this orchestrator.
    pub(crate) fn enqueue(&mut self, notice: PendingOrchestratorNotice, now: Instant) {
        if let Some(existing) = self
            .pending
            .iter_mut()
            .find(|item| item.source_tab_id == notice.source_tab_id)
        {
            *existing = notice;
        } else {
            self.pending.push(notice);
        }
        if self.dirty_since.is_none() {
            self.dirty_since = Some(now);
        }
    }

    /// Evaluate whether queued notices can be delivered right now or how long to sleep.
    pub(crate) fn readiness(&mut self, now: Instant, max_per_hour: usize) -> InboxReadiness {
        if self.pending.is_empty() {
            return InboxReadiness::Empty;
        }
        self.prune_rate_window(now);
        if max_per_hour > 0 && self.sent_timestamps.len() >= max_per_hour {
            let retry_after =
                self.sent_timestamps
                    .front()
                    .map_or(Duration::from_mins(1), |oldest| {
                        RATE_WINDOW
                            .saturating_sub(now.saturating_duration_since(*oldest))
                            .max(Duration::from_secs(1))
                    });
            let should_warn = !self.rate_limit_warned;
            if should_warn {
                self.rate_limit_warned = true;
            }
            return InboxReadiness::RateLimited {
                retry_after,
                should_warn,
            };
        }
        self.rate_limit_warned = false;

        let mut wait = Duration::ZERO;
        if let Some(since) = self.dirty_since {
            wait = wait.max(NOTIFY_DEBOUNCE.saturating_sub(now.saturating_duration_since(since)));
        }
        if let Some(last) = self.last_delivered_at {
            wait = wait.max(NOTIFY_MIN_GAP.saturating_sub(now.saturating_duration_since(last)));
        }
        if let Some(human) = self.last_human_input_at {
            wait = wait.max(HUMAN_QUIET_GAP.saturating_sub(now.saturating_duration_since(human)));
        }
        if let Some(idle_at) = self.became_idle_at {
            wait = wait.max(IDLE_SETTLE_GAP.saturating_sub(now.saturating_duration_since(idle_at)));
        }
        if wait.is_zero() {
            InboxReadiness::Ready
        } else {
            InboxReadiness::Wait(wait)
        }
    }

    /// Drain all coalesced notices, advance the monotonic wakeup event sequence, and record this
    /// delivery against the rolling hourly cap when at least one notice was pending.
    pub(crate) fn take_batch(&mut self, now: Instant) -> (u64, Vec<PendingOrchestratorNotice>) {
        self.dirty_since = None;
        let batch = std::mem::take(&mut self.pending);
        if batch.is_empty() {
            return (self.event_seq, batch);
        }
        self.last_delivered_at = Some(now);
        self.sent_timestamps.push_back(now);
        self.event_seq = self.event_seq.saturating_add(1);
        (self.event_seq, batch)
    }

    fn prune_rate_window(&mut self, now: Instant) {
        while let Some(&front) = self.sent_timestamps.front() {
            if now.saturating_duration_since(front) >= RATE_WINDOW {
                let _ = self.sent_timestamps.pop_front();
            } else {
                break;
            }
        }
    }
}

/// Register or arm a watcher on a target tab, ignoring self-watches.
pub(crate) fn register_tab_watch(
    watchers: &mut HashMap<String, TabWatch>,
    source_tab_id: &str,
    observer_tab_id: &str,
    arm_turn_done: bool,
) {
    let observer = observer_tab_id.trim();
    if observer.is_empty() || observer == source_tab_id {
        return;
    }
    let entry = watchers
        .entry(observer.to_owned())
        .or_insert(TabWatch { arm_turn_done });
    if arm_turn_done {
        entry.arm_turn_done = true;
    }
}

/// Decide whether interactive human PTY input represents taking over an idle delegated session
/// (disarming further `TurnDone` wakeups) rather than approving a permission prompt, scrolling,
/// or poking a session whose background subagents are still running.
pub(crate) const fn should_disarm_watchers_on_human_input(
    role: TabRole,
    status: TabStatus,
    initial_prompt_pending: bool,
    has_running_subagents: bool,
    submits_line: bool,
) -> bool {
    submits_line
        && matches!(role, TabRole::Session)
        && matches!(status, TabStatus::Idle)
        && !initial_prompt_pending
        && !has_running_subagents
}

/// Disarm delegated turn-completion watches after a human manually submits a new prompt into
/// an `Idle` session tab so later purely human turns do not spam the orchestrator.
pub(crate) fn disarm_watchers_on_human_takeover(watchers: &mut HashMap<String, TabWatch>) {
    for watch in watchers.values_mut() {
        watch.arm_turn_done = false;
    }
}

/// Decide whether a tab status transition should notify a watcher and update its arm flag.
pub(crate) const fn classify_transition_notice(
    prev: TabStatus,
    next: TabStatus,
    turn_finished_hook: bool,
    has_running_subagents: bool,
    watch: &mut TabWatch,
) -> Option<NoticeKind> {
    match next {
        TabStatus::Exited if !matches!(prev, TabStatus::Exited) => {
            watch.arm_turn_done = false;
            Some(NoticeKind::Exited)
        }
        TabStatus::Error if !matches!(prev, TabStatus::Error) => {
            watch.arm_turn_done = false;
            Some(NoticeKind::Error)
        }
        TabStatus::WaitingInput if !matches!(prev, TabStatus::WaitingInput) => {
            Some(NoticeKind::WaitingInput)
        }
        TabStatus::Idle => {
            // Startup readiness (`Starting -> Idle`) must never fire a delegated completion notice.
            if matches!(prev, TabStatus::Starting) {
                return None;
            }
            // Drivers like Claude emit an intermediate `Stop` while waiting for a background
            // subagent to report back and then resume automatically. Hold the completion notice
            // until all child subagents reach a terminal state.
            if has_running_subagents {
                return None;
            }
            if watch.arm_turn_done && (matches!(prev, TabStatus::Working) || turn_finished_hook) {
                Some(NoticeKind::TurnDone)
            } else {
                None
            }
        }
        TabStatus::Starting
        | TabStatus::Working
        | TabStatus::WaitingInput
        | TabStatus::Exited
        | TabStatus::Error => None,
    }
}

/// Format a compact, machine-distinct single-line `[hrn-event #N | K updates]` digest injected
/// into an idle orchestrator. Omits repetitive footer guidance (kept in driver system prompts)
/// and em-dashes so long transcripts do not mimic trailing notification templates before EOS.
pub(crate) fn format_wakeup_prompt(
    event_seq: u64,
    notices: &[PendingOrchestratorNotice],
) -> String {
    let noun = if notices.len() == 1 {
        "update"
    } else {
        "updates"
    };
    let mut out = format!("[hrn-event #{event_seq} | {} {noun}]", notices.len());
    for (idx, notice) in notices.iter().enumerate() {
        out.push_str(if idx == 0 { " " } else { " ; " });
        let _ = write!(out, "tab={} #{}", notice.source_tab_id, notice.source_index);
        if let Some(ws) = notice.workspace_id.as_deref() {
            let _ = write!(out, " ws={ws}");
        }
        let _ = write!(
            out,
            " driver={} title=\"{}\" state={}",
            notice.driver.as_str(),
            collapse_whitespace(&notice.title),
            notice.kind.label()
        );
        if matches!(notice.kind, NoticeKind::Exited | NoticeKind::Error)
            && let Some(code) = notice.exit_code
        {
            let _ = write!(out, " code={code}");
        }
        if let Some(summary) = notice
            .summary
            .as_deref()
            .map(collapse_whitespace)
            .filter(|s| !s.is_empty())
        {
            let clipped = preview_text(&summary, MAX_NOTICE_SUMMARY_CHARS);
            let _ = write!(out, " msg=\"{clipped}\"");
        }
    }
    out
}

/// Build the one-time zero-token system notice emitted when an orchestrator hits its hourly cap.
pub(crate) fn format_rate_limit_warning(max_per_hour: usize) -> String {
    format!(
        "[hrn-event rate-limit] auto wakeups paused at {max_per_hour}/hr; \
         raise via `hrn mux config --notify-max-per-hour <N>` or wait for window reset"
    )
}

/// Evaluate whether a live tab snapshot satisfies a `hrn mux wait` condition.
pub(crate) fn tab_matches_wait_mode(
    mode: WaitTabsMode,
    dto: &TabDto,
    alive: bool,
    initial_prompt_pending: bool,
    initial_status: Option<TabStatus>,
) -> bool {
    match mode {
        WaitTabsMode::Idle => {
            let has_running_subagents = dto.subagents.iter().any(|s| !s.status.is_terminal());
            if (initial_prompt_pending || has_running_subagents)
                && alive
                && !matches!(dto.status, TabStatus::Exited | TabStatus::Error)
            {
                return false;
            }
            !alive
                || matches!(
                    dto.status,
                    TabStatus::Idle
                        | TabStatus::WaitingInput
                        | TabStatus::Exited
                        | TabStatus::Error
                )
        }
        WaitTabsMode::Exit => !alive || matches!(dto.status, TabStatus::Exited | TabStatus::Error),
        WaitTabsMode::Change => !alive || initial_status.is_some_and(|orig| orig != dto.status),
    }
}

fn collapse_whitespace(raw: &str) -> String {
    raw.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use hrn_edge_ipc::TabRole;

    fn sample_notice(tab_id: &str, kind: NoticeKind) -> PendingOrchestratorNotice {
        PendingOrchestratorNotice {
            source_tab_id: tab_id.to_owned(),
            source_index: 2,
            workspace_id: Some("ws_1".to_owned()),
            title: "worker".to_owned(),
            driver: AgentDriverKind::Claude,
            kind,
            exit_code: matches!(kind, NoticeKind::Exited).then_some(0),
            summary: Some("All tests passed.\nReady.".to_owned()),
        }
    }

    fn sample_tab_dto(status: TabStatus) -> TabDto {
        TabDto {
            id: "tab_2".to_owned(),
            index: 2,
            workspace_id: Some("ws_1".to_owned()),
            title: "worker".to_owned(),
            driver: AgentDriverKind::Claude,
            transport: hrn_edge_ipc::TabTransport::Pty,
            cwd: ".".to_owned(),
            pane_id: "pane_tab_2".to_owned(),
            is_conductor: false,
            role: TabRole::Session,
            status,
            model: None,
            cli_session_id: None,
            transcript_path: None,
            last_message: None,
            chat_history: Vec::new(),
            capabilities: None,
            last_seq: 0,
            pending_approvals: 0,
            attention: hrn_edge_ipc::TabAttention::None,
            cols: 120,
            rows: 36,
            created_at_ms: 0,
            updated_at_ms: 0,
            exit_code: None,
            turn_done_at_ms: None,
            subagents: Vec::new(),
            queued_prompts: Vec::new(),
        }
    }

    #[test]
    fn transition_classifier_holds_while_subagents_run_and_disarms_on_human_takeover() {
        let mut watch = TabWatch {
            arm_turn_done: true,
        };
        // Boot readiness (`Starting -> Idle`) must NOT notify and must keep arm_turn_done armed.
        assert_eq!(
            classify_transition_notice(
                TabStatus::Starting,
                TabStatus::Idle,
                false,
                false,
                &mut watch
            ),
            None
        );
        assert!(watch.arm_turn_done);

        // WaitingInput notifies without disarming turn completion.
        assert_eq!(
            classify_transition_notice(
                TabStatus::Working,
                TabStatus::WaitingInput,
                false,
                false,
                &mut watch
            ),
            Some(NoticeKind::WaitingInput)
        );
        assert!(watch.arm_turn_done);

        // Intermediate Stop while a background subagent is still running must stay silent and armed.
        assert_eq!(
            classify_transition_notice(TabStatus::Working, TabStatus::Idle, true, true, &mut watch),
            None
        );
        assert!(watch.arm_turn_done);

        // Once subagents finish and Claude emits its final Stop (even from Idle without UserPromptSubmit),
        // TurnDone fires cleanly and stays armed for autonomous follow-up turns.
        assert_eq!(
            classify_transition_notice(TabStatus::Idle, TabStatus::Idle, true, false, &mut watch),
            Some(NoticeKind::TurnDone)
        );
        assert!(watch.arm_turn_done);

        // Autonomous background follow-up (e.g. background bash completion -> Stop) also wakes observer.
        assert_eq!(
            classify_transition_notice(
                TabStatus::Working,
                TabStatus::Idle,
                true,
                false,
                &mut watch
            ),
            Some(NoticeKind::TurnDone)
        );
        assert!(watch.arm_turn_done);

        // Explicit human takeover disarms subsequent manual turns until the orchestrator re-arms.
        let mut watchers = HashMap::from([("tab_2".to_owned(), watch)]);
        disarm_watchers_on_human_takeover(&mut watchers);
        let mut disarmed = watchers["tab_2"];
        assert!(!disarmed.arm_turn_done);
        assert_eq!(
            classify_transition_notice(
                TabStatus::Working,
                TabStatus::Idle,
                true,
                false,
                &mut disarmed
            ),
            None
        );

        // Terminal exit still notifies once.
        assert_eq!(
            classify_transition_notice(
                TabStatus::Idle,
                TabStatus::Exited,
                false,
                false,
                &mut disarmed
            ),
            Some(NoticeKind::Exited)
        );
        assert_eq!(
            classify_transition_notice(
                TabStatus::Exited,
                TabStatus::Exited,
                false,
                false,
                &mut disarmed
            ),
            None
        );
    }

    #[test]
    fn human_takeover_disarms_only_idle_session_line_submission() {
        assert!(should_disarm_watchers_on_human_input(
            TabRole::Session,
            TabStatus::Idle,
            false,
            false,
            true
        ));
        // Permission approval (WaitingInput), scrolling (no newline), active work,
        // pending initial prompt, running subagents, or orchestrator tabs must NOT disarm.
        assert!(!should_disarm_watchers_on_human_input(
            TabRole::Session,
            TabStatus::WaitingInput,
            false,
            false,
            true
        ));
        assert!(!should_disarm_watchers_on_human_input(
            TabRole::Session,
            TabStatus::Working,
            false,
            false,
            true
        ));
        assert!(!should_disarm_watchers_on_human_input(
            TabRole::Session,
            TabStatus::Idle,
            false,
            false,
            false
        ));
        assert!(!should_disarm_watchers_on_human_input(
            TabRole::Session,
            TabStatus::Idle,
            false,
            true,
            true
        ));
        assert!(!should_disarm_watchers_on_human_input(
            TabRole::Session,
            TabStatus::Idle,
            true,
            false,
            true
        ));
        assert!(!should_disarm_watchers_on_human_input(
            TabRole::Subdirector,
            TabStatus::Idle,
            false,
            false,
            true
        ));
    }

    #[test]
    fn inbox_coalesces_by_tab_respects_debounce_human_gap_and_hourly_budget() {
        let t0 = Instant::now();
        let mut inbox = OrchestratorInbox::default();
        assert_eq!(inbox.readiness(t0, 2), InboxReadiness::Empty);

        // Two notices for same tab coalesce in place; second tab appends.
        inbox.enqueue(sample_notice("tab_2", NoticeKind::TurnDone), t0);
        inbox.enqueue(
            sample_notice("tab_2", NoticeKind::Exited),
            t0 + Duration::from_millis(200),
        );
        inbox.enqueue(
            sample_notice("tab_3", NoticeKind::TurnDone),
            t0 + Duration::from_millis(300),
        );

        // Still inside debounce window.
        assert!(matches!(
            inbox.readiness(t0 + Duration::from_millis(500), 2),
            InboxReadiness::Wait(_)
        ));
        // Human typing pushes readiness back by HUMAN_QUIET_GAP.
        inbox.mark_human_input(t0 + Duration::from_secs(1));
        assert!(matches!(
            inbox.readiness(t0 + Duration::from_secs(2), 2),
            InboxReadiness::Wait(_)
        ));
        // After quiet gap + debounce -> Ready!
        let t_deliver_1 = t0 + Duration::from_secs(5);
        assert_eq!(inbox.readiness(t_deliver_1, 2), InboxReadiness::Ready);
        let (seq_1, batch) = inbox.take_batch(t_deliver_1);
        assert_eq!(seq_1, 1);
        assert_eq!(batch.len(), 2);
        assert_eq!(
            batch.first().map(|n| (n.source_tab_id.as_str(), n.kind)),
            Some(("tab_2", NoticeKind::Exited))
        );
        assert_eq!(
            batch.get(1).map(|n| n.source_tab_id.as_str()),
            Some("tab_3")
        );

        // Second delivery after min-gap consumes remaining hourly budget (2/2) and bumps seq.
        let t_deliver_2 = t_deliver_1 + NOTIFY_MIN_GAP + NOTIFY_DEBOUNCE;
        inbox.enqueue(sample_notice("tab_4", NoticeKind::TurnDone), t_deliver_1);
        assert_eq!(inbox.readiness(t_deliver_2, 2), InboxReadiness::Ready);
        let (seq_2, _) = inbox.take_batch(t_deliver_2);
        assert_eq!(seq_2, 2);

        // Third delivery inside 1-hour window is rate-limited; warning fires once.
        let t_blocked = t_deliver_2 + Duration::from_secs(10);
        inbox.enqueue(sample_notice("tab_5", NoticeKind::TurnDone), t_deliver_2);
        assert!(matches!(
            inbox.readiness(t_blocked, 2),
            InboxReadiness::RateLimited {
                should_warn: true,
                ..
            }
        ));
        assert!(matches!(
            inbox.readiness(t_blocked + Duration::from_secs(5), 2),
            InboxReadiness::RateLimited {
                should_warn: false,
                ..
            }
        ));

        // Unlimited (`max_per_hour = 0`) allows immediate delivery once gaps pass.
        assert_eq!(
            inbox.readiness(t_blocked + Duration::from_secs(5), 0),
            InboxReadiness::Ready
        );
    }

    #[test]
    fn inbox_cancel_turn_done_removes_only_matching_turn_done() {
        let t0 = Instant::now();
        let mut inbox = OrchestratorInbox::default();
        inbox.enqueue(sample_notice("tab_2", NoticeKind::TurnDone), t0);
        inbox.enqueue(sample_notice("tab_3", NoticeKind::Exited), t0);
        inbox.enqueue(sample_notice("tab_4", NoticeKind::WaitingInput), t0);

        assert!(inbox.cancel_turn_done("tab_2"));
        assert!(!inbox.cancel_turn_done("tab_2"));
        assert!(!inbox.cancel_turn_done("tab_3"));
        assert!(!inbox.cancel_turn_done("tab_4"));

        let (seq, batch) = inbox.take_batch(t0 + Duration::from_secs(5));
        assert_eq!(seq, 1);
        assert_eq!(batch.len(), 2);
        assert!(batch.iter().all(|n| n.source_tab_id != "tab_2"));

        // Cancelling the sole queued TurnDone leaves inbox empty.
        inbox.enqueue(sample_notice("tab_5", NoticeKind::TurnDone), t0);
        assert!(inbox.cancel_turn_done("tab_5"));
        assert!(inbox.is_empty());
        assert_eq!(inbox.readiness(t0, 10), InboxReadiness::Empty);

        // cancel_tab removes any pending notice kind for that tab.
        inbox.enqueue(sample_notice("tab_6", NoticeKind::Error), t0);
        inbox.enqueue(sample_notice("tab_7", NoticeKind::Exited), t0);
        assert!(inbox.cancel_tab("tab_6"));
        assert!(!inbox.cancel_tab("tab_6"));
        assert!(inbox.cancel_tab("tab_7"));
        assert!(inbox.is_empty());
        assert_eq!(inbox.readiness(t0, 10), InboxReadiness::Empty);
        // Empty take_batch must not advance event_seq.
        let (empty_seq, empty_batch) = inbox.take_batch(t0);
        assert_eq!(empty_seq, 1);
        assert_eq!(empty_batch, []);
    }

    #[test]
    fn wakeup_prompt_formats_compact_single_line_summaries() {
        let msg = format_wakeup_prompt(1, &[sample_notice("tab_2", NoticeKind::TurnDone)]);
        assert_eq!(
            msg,
            "[hrn-event #1 | 1 update] tab=tab_2 #2 ws=ws_1 driver=claude title=\"worker\" state=turn_done msg=\"All tests passed. Ready.\""
        );
        assert!(!msg.contains('\n'));
        assert!(!msg.contains('—'));
        assert!(!msg.contains("[hrn-notify]"));
        assert!(!msg.contains("0-token sleep"));

        let multi = format_wakeup_prompt(
            7,
            &[
                sample_notice("tab_2", NoticeKind::Exited),
                PendingOrchestratorNotice {
                    source_tab_id: "tab_3".to_owned(),
                    source_index: 3,
                    workspace_id: None,
                    title: "builder".to_owned(),
                    driver: AgentDriverKind::Codex,
                    kind: NoticeKind::Error,
                    exit_code: Some(1),
                    summary: None,
                },
            ],
        );
        assert_eq!(
            multi,
            "[hrn-event #7 | 2 updates] tab=tab_2 #2 ws=ws_1 driver=claude title=\"worker\" state=exited code=0 msg=\"All tests passed. Ready.\" ; tab=tab_3 #3 driver=codex title=\"builder\" state=error code=1"
        );
        assert!(!multi.contains('\n'));
        assert!(!multi.contains('—'));
        assert!(!multi.contains("[hrn-notify]"));

        let warn = format_rate_limit_warning(12);
        assert!(warn.starts_with("[hrn-event rate-limit]"));
        assert!(!warn.contains("[hrn-notify]"));
    }

    #[test]
    fn wait_mode_guards_initial_prompt_pending_and_matches_exit_and_change() {
        let idle = sample_tab_dto(TabStatus::Idle);
        let working = sample_tab_dto(TabStatus::Working);
        let exited = sample_tab_dto(TabStatus::Exited);

        // Pending initial prompt prevents premature `idle` match while tab is still booting/submitting.
        assert!(!tab_matches_wait_mode(
            WaitTabsMode::Idle,
            &idle,
            true,
            true,
            Some(TabStatus::Starting)
        ));
        assert!(tab_matches_wait_mode(
            WaitTabsMode::Idle,
            &idle,
            true,
            false,
            Some(TabStatus::Working)
        ));
        assert!(!tab_matches_wait_mode(
            WaitTabsMode::Idle,
            &working,
            true,
            false,
            Some(TabStatus::Working)
        ));

        // Exit mode only matches Exited/Error or dead pane.
        assert!(!tab_matches_wait_mode(
            WaitTabsMode::Exit,
            &idle,
            true,
            false,
            Some(TabStatus::Idle)
        ));
        assert!(tab_matches_wait_mode(
            WaitTabsMode::Exit,
            &exited,
            false,
            false,
            Some(TabStatus::Working)
        ));

        // Change mode matches any status transition from initial snapshot.
        assert!(!tab_matches_wait_mode(
            WaitTabsMode::Change,
            &working,
            true,
            false,
            Some(TabStatus::Working)
        ));
        assert!(tab_matches_wait_mode(
            WaitTabsMode::Change,
            &idle,
            true,
            false,
            Some(TabStatus::Working)
        ));

        // Idle wait stays pending while any child subagent is still running, then resolves once completed.
        let mut idle_with_sub = sample_tab_dto(TabStatus::Idle);
        idle_with_sub.subagents.push(hrn_edge_ipc::SubagentPaneDto {
            id: "native_a1".to_owned(),
            tab_id: "tab_2".to_owned(),
            pane_id: None,
            role: "reviewer".to_owned(),
            runtime: "native".to_owned(),
            model: None,
            tier: hrn_edge_ipc::SubagentTier::TierB,
            status: hrn_edge_ipc::SubagentStatus::Running,
            prompt_preview: "Review diff".to_owned(),
            summary: None,
            artifact_path: None,
            worktree_path: None,
            patch_path: None,
            branch: None,
            started_at_ms: 0,
            finished_at_ms: None,
            error: None,
        });
        assert!(!tab_matches_wait_mode(
            WaitTabsMode::Idle,
            &idle_with_sub,
            true,
            false,
            Some(TabStatus::Working)
        ));
        if let Some(sub) = idle_with_sub.subagents.first_mut() {
            sub.status = hrn_edge_ipc::SubagentStatus::Completed;
        }
        assert!(tab_matches_wait_mode(
            WaitTabsMode::Idle,
            &idle_with_sub,
            true,
            false,
            Some(TabStatus::Working)
        ));
    }
}
