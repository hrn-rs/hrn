//! The `wait` tool and reusable multi-agent wait helper [`wait_for_records`].

use crate::agents::{AgentRecord, AgentRegistry, JobStatus};
use hrn_kernel::{
    BoxFuture, CancelFlag, HrnError, Inbox, ProcTable, Result, Tool, ToolApproval, ToolContext,
    ToolEffect, ToolOutput, ToolSpec, format_inbox,
};
use serde::Serialize;
use serde_json::{Value, json};
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

/// Default wall-clock timeout for the `wait` tool (10 minutes) so an agent never hangs forever
/// waiting on a wedged background job or subagent.
const DEFAULT_WAIT_TOOL_TIMEOUT_SECS: u64 = 600;
/// Maximum configurable timeout for one `wait` tool call (1 hour).
const MAX_WAIT_TOOL_TIMEOUT_SECS: u64 = 3600;

/// The `wait` description, as data.
const DESCRIPTION: &str = include_str!("../prompts/tools/wait.md");

/// Blocks the calling agent on its own background work (agents and `bash` jobs).
pub struct WaitTool {
    procs: Arc<ProcTable>,
    agents: Option<Arc<AgentRegistry>>,
}

impl WaitTool {
    /// A `wait` tool over `procs`.
    pub fn new(procs: Arc<ProcTable>) -> Self {
        Self {
            procs,
            agents: None,
        }
    }

    /// A `wait` tool backed by `agents` so a defensive default timeout prevents indefinite waits.
    pub fn with_agents(procs: Arc<ProcTable>, agents: Arc<AgentRegistry>) -> Self {
        Self {
            procs,
            agents: Some(agents),
        }
    }
}

impl Tool for WaitTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "wait".to_owned(),
            description: DESCRIPTION.to_owned(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "timeout_secs": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": MAX_WAIT_TOOL_TIMEOUT_SECS,
                        "description": "Maximum seconds to wait before returning control (default 600)."
                    }
                }
            }),
        }
    }

    fn effect(&self) -> ToolEffect {
        ToolEffect::ReadOnly
    }

    fn approval(&self, _args: &Value) -> ToolApproval {
        ToolApproval::read()
    }

    fn summarize_call(&self, _args: &Value) -> String {
        "wait for background work".to_owned()
    }

    fn execute(&self, ctx: &ToolContext, args: Value) -> BoxFuture<Result<ToolOutput>> {
        let procs = Arc::clone(&self.procs);
        let agents = self.agents.clone();
        let inbox = Arc::clone(&ctx.inbox);
        let owner = ctx.session_id.clone();
        let cancel = ctx.cancel.clone();
        let timeout_secs = args
            .get("timeout_secs")
            .and_then(Value::as_u64)
            .unwrap_or(DEFAULT_WAIT_TOOL_TIMEOUT_SECS)
            .clamp(1, MAX_WAIT_TOOL_TIMEOUT_SECS);
        Box::pin(async move {
            let timeout_flag = agents.as_ref().map(|reg| {
                let flag = CancelFlag::new();
                reg.cancel_after(flag.clone(), Duration::from_secs(timeout_secs));
                flag
            });
            let initial_steer = inbox.steer_version(&owner);
            loop {
                let seen = inbox.version();
                if inbox.steer_version(&owner) != initial_steer {
                    return Ok(ToolOutput::ok("Wait interrupted by user steering message."));
                }
                let mine = procs.owned(&owner);
                let mut settled: Vec<_> =
                    mine.iter().filter(|e| e.waitable && !e.running).collect();
                settled.sort_by_key(|e| e.finished_ms);
                for entry in settled {
                    // Consuming the delivery keeps the result from arriving a second time.
                    if let Some(item) = inbox.take_source(&owner, &entry.id) {
                        let mut text = item.text;
                        let running = mine
                            .iter()
                            .filter(|e| e.waitable && e.running)
                            .map(|e| e.id.as_str())
                            .collect::<Vec<_>>();
                        if !running.is_empty() {
                            text = format!("{text}\n\nStill running: {}", running.join(", "));
                        }
                        return Ok(ToolOutput::ok(text));
                    }
                }
                let messages = inbox.take(&owner);
                if !messages.is_empty() {
                    return Ok(ToolOutput::ok(format!(
                        "Wait interrupted by message.\n\n{}",
                        format_inbox(&messages)
                    )));
                }
                let running: Vec<&str> = mine
                    .iter()
                    .filter(|e| e.waitable && e.running)
                    .map(|e| e.id.as_str())
                    .collect();
                if running.is_empty() {
                    return Ok(ToolOutput::ok(
                        "Nothing to wait for: none of your background work is pending.",
                    ));
                }
                if timeout_flag.as_ref().is_some_and(CancelFlag::is_cancelled) {
                    return Ok(ToolOutput::ok(format!(
                        "Wait timed out after {timeout_secs}s with background work still running: {}. \
                         Inspect their status/output or call `wait` again.",
                        running.join(", ")
                    )));
                }
                if wait_change_or_timeout(&inbox, seen, &cancel, timeout_flag.as_ref()).await {
                    return Err(HrnError::Cancelled);
                }
            }
        })
    }
}

/// Outcome snapshot for one agent handle returned by [`wait_for_records`].
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct WaitRecordOutcome {
    /// Agent handle identifier within the session tree.
    pub id: String,
    /// Human-readable display name of the agent.
    pub name: String,
    /// Subagent profile name.
    pub profile: String,
    /// Lifecycle status string (`"running"`, `"idle"`, `"completed"`, `"failed"`, ...).
    pub status: &'static str,
    /// Last recorded text output of the agent.
    pub output: String,
    /// Structured JSON yielded by the agent, if any.
    pub yield_json: Option<Value>,
    /// Total turn steps executed by the agent so far.
    pub steps: usize,
    /// `true` once the agent is no longer [`JobStatus::Running`].
    pub done: bool,
    /// `true` when waiting timed out while this agent was still [`JobStatus::Running`].
    pub timed_out: bool,
}

/// Wait until every handle in `records` leaves [`JobStatus::Running`], `timeout_ms` elapses,
/// or `cancel` trips.
///
/// For each settled handle, consumes its pending inbox delivery for `owner_session_id` so the
/// caller does not receive the same completion twice; unwaited handles remain in the inbox.
///
/// # Errors
/// Returns [`HrnError::Cancelled`] when `cancel` trips before the wait finishes.
pub async fn wait_for_records(
    agents: &AgentRegistry,
    records: &[Arc<AgentRecord>],
    owner_session_id: &str,
    timeout_ms: Option<u64>,
    cancel: &CancelFlag,
) -> Result<Vec<WaitRecordOutcome>> {
    let inbox = agents.inbox();
    let timeout_flag = match timeout_ms {
        Some(ms) if ms > 0 => {
            let flag = CancelFlag::new();
            agents.cancel_after(flag.clone(), Duration::from_millis(ms));
            Some(flag)
        }
        _ => None,
    };
    loop {
        let seen = inbox.version();
        let all_done = records
            .iter()
            .all(|rec| rec.snapshot().status != JobStatus::Running);
        let expired =
            timeout_ms == Some(0) || timeout_flag.as_ref().is_some_and(CancelFlag::is_cancelled);
        if all_done || expired {
            let mut results = Vec::with_capacity(records.len());
            for rec in records {
                let snap = rec.snapshot();
                let running = snap.status == JobStatus::Running;
                if !running {
                    // Consuming the inbox delivery prevents double delivery for waited handles;
                    // unwaited handles stay in the inbox and auto-deliver to the session.
                    let _ = inbox.take_source(owner_session_id, &rec.id);
                }
                results.push(WaitRecordOutcome {
                    id: rec.id.clone(),
                    name: rec.name.clone(),
                    profile: rec.profile.clone(),
                    status: snap.status.as_str(),
                    output: snap.output,
                    yield_json: snap.yield_json,
                    steps: snap.steps,
                    done: !running,
                    timed_out: running && expired,
                });
            }
            return Ok(results);
        }
        if wait_change_or_timeout(inbox, seen, cancel, timeout_flag.as_ref()).await {
            return Err(HrnError::Cancelled);
        }
    }
}

/// Wait until `inbox` advances past `seen`, `timeout` fires, or `cancel` trips (`true` = cancelled).
async fn wait_change_or_timeout(
    inbox: &Inbox,
    seen: u64,
    cancel: &CancelFlag,
    timeout: Option<&CancelFlag>,
) -> bool {
    let mut changed = inbox.changed(seen);
    let mut cancelled = cancel.cancelled();
    let mut timed_out = timeout.map(CancelFlag::cancelled);
    std::future::poll_fn(|cx| {
        if Pin::new(&mut cancelled).poll(cx).is_ready() {
            Poll::Ready(true)
        } else if timed_out
            .as_mut()
            .is_some_and(|fut| Pin::new(fut).poll(cx).is_ready())
            || Pin::new(&mut changed).poll(cx).is_ready()
        {
            Poll::Ready(false)
        } else {
            Poll::Pending
        }
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agents::{NewAgent, Spawn};
    use std::task::{Context, Wake, Waker};
    use std::thread::{self, Thread};

    struct ThreadWaker(Thread);

    impl Wake for ThreadWaker {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }

    fn block_on_park<F: Future>(fut: F) -> F::Output {
        let mut fut = std::pin::pin!(fut);
        let waker = Waker::from(Arc::new(ThreadWaker(thread::current())));
        let mut cx = Context::from_waker(&waker);
        loop {
            match fut.as_mut().poll(&mut cx) {
                Poll::Ready(val) => return val,
                Poll::Pending => thread::park(),
            }
        }
    }

    struct TimerSpawn;

    impl Spawn for TimerSpawn {
        fn spawn(&self, _task: BoxFuture<()>) -> Result {
            Ok(())
        }

        fn cancel_after(&self, flag: CancelFlag, delay: Duration) {
            thread::spawn(move || {
                thread::sleep(delay);
                flag.cancel();
            });
        }
    }

    fn new_agent(name: &str, owner: &str) -> NewAgent {
        NewAgent {
            name: Some(name.to_owned()),
            profile: "scout".to_owned(),
            owner: owner.to_owned(),
            root: owner.to_owned(),
            parent: None,
            task: format!("work for {name}"),
            cancel: CancelFlag::new(),
        }
    }

    #[test]
    fn wait_for_records_consumes_waited_inbox_and_keeps_unwaited() {
        let agents = Arc::new(AgentRegistry::new(Arc::new(TimerSpawn)));
        let waited_guard = agents
            .register(new_agent("alpha", "root-1"), 4)
            .expect("register alpha");
        let unwaited_guard = agents
            .register(new_agent("beta", "root-1"), 4)
            .expect("register beta");
        let waited_rec = Arc::clone(waited_guard.record());
        let unwaited_id = unwaited_guard.record().id.clone();

        waited_guard.finish(
            JobStatus::Idle,
            "alpha done".to_owned(),
            Some(json!({"ok": true})),
            None,
        );
        unwaited_guard.finish(JobStatus::Idle, "beta done".to_owned(), None, None);

        let outcomes = block_on_park(wait_for_records(
            &agents,
            &[Arc::clone(&waited_rec)],
            "root-1",
            None,
            &CancelFlag::new(),
        ))
        .expect("wait succeeds");

        assert_eq!(outcomes.len(), 1);
        let first = outcomes.first().expect("one outcome");
        assert_eq!(first.id, waited_rec.id);
        assert_eq!(first.name, "alpha");
        assert_eq!(first.profile, "scout");
        assert_eq!(first.status, "idle");
        assert_eq!(first.output, "alpha done");
        assert_eq!(first.yield_json, Some(json!({"ok": true})));
        assert!(first.done);
        assert!(!first.timed_out);

        // Waited delivery was consumed; unwaited delivery remains for auto-delivery.
        let remaining = agents.inbox().take("root-1");
        assert_eq!(remaining.len(), 1);
        assert_eq!(
            remaining.first().map(|item| item.source.as_str()),
            Some(unwaited_id.as_str())
        );
    }

    #[test]
    fn wait_for_records_zero_timeout_polls_without_blocking() {
        let agents = Arc::new(AgentRegistry::new(Arc::new(TimerSpawn)));
        let guard = agents
            .register(new_agent("slow", "root-2"), 4)
            .expect("register slow");
        let rec = Arc::clone(guard.record());

        let outcomes = block_on_park(wait_for_records(
            &agents,
            &[Arc::clone(&rec)],
            "root-2",
            Some(0),
            &CancelFlag::new(),
        ))
        .expect("zero timeout returns snapshot");

        let first = outcomes.first().expect("one outcome");
        assert_eq!(first.id, rec.id);
        assert_eq!(first.status, "running");
        assert!(!first.done);
        assert!(first.timed_out);

        guard.discard("test cleanup".to_owned());
    }

    #[test]
    fn wait_for_records_wakes_on_settlement_and_handles_timeout_and_cancel() {
        let agents = Arc::new(AgentRegistry::new(Arc::new(TimerSpawn)));

        // 1. Wakes asynchronously when a running agent settles.
        let guard = agents
            .register(new_agent("async-ok", "root-3"), 4)
            .expect("register async-ok");
        let rec = Arc::clone(guard.record());
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(15));
            guard.finish(JobStatus::Idle, "settled".to_owned(), None, None);
        });
        let outcomes = block_on_park(wait_for_records(
            &agents,
            &[Arc::clone(&rec)],
            "root-3",
            Some(2_000),
            &CancelFlag::new(),
        ))
        .expect("woke on settlement");
        let settled = outcomes.first().expect("one outcome");
        assert!(settled.done);
        assert!(!settled.timed_out);
        assert_eq!(settled.output, "settled");

        // 2. Non-zero timeout fires via Spawn::cancel_after while agent is still running.
        let slow_guard = agents
            .register(new_agent("slow-timeout", "root-3"), 4)
            .expect("register slow-timeout");
        let slow_rec = Arc::clone(slow_guard.record());
        let timed_out = block_on_park(wait_for_records(
            &agents,
            &[Arc::clone(&slow_rec)],
            "root-3",
            Some(25),
            &CancelFlag::new(),
        ))
        .expect("returns timed-out snapshot");
        let first_timeout = timed_out.first().expect("one outcome");
        assert!(!first_timeout.done);
        assert!(first_timeout.timed_out);

        // 3. Cancellation returns HrnError::Cancelled.
        let cancel = CancelFlag::new();
        let cancel_trigger = cancel.clone();
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(15));
            cancel_trigger.cancel();
        });
        let err = block_on_park(wait_for_records(
            &agents,
            &[slow_rec],
            "root-3",
            Some(5_000),
            &cancel,
        ))
        .expect_err("cancel must return error");
        assert!(matches!(err, HrnError::Cancelled));

        slow_guard.discard("test cleanup".to_owned());
    }

    #[test]
    fn wait_tool_times_out_cleanly_when_background_work_stalls() {
        let agents = Arc::new(AgentRegistry::new(Arc::new(TimerSpawn)));
        let guard = agents
            .register(new_agent("stuck-worker", "sess-wait"), 4)
            .expect("register stuck-worker");
        let procs = Arc::new(ProcTable::new(vec![
            Arc::clone(&agents) as Arc<dyn hrn_kernel::ProcSource>
        ]));
        let tool = WaitTool::with_agents(procs, Arc::clone(&agents));
        let ctx = ToolContext {
            session_id: "sess-wait".to_owned(),
            turn_id: "t".to_owned(),
            call_id: "c".to_owned(),
            cwd: std::path::PathBuf::from("."),
            permission_mode: hrn_kernel::PermissionMode::Yolo,
            cancel: CancelFlag::new(),
            events: Arc::new(crate::testutil::VecEvents::default()),
            ask: None,
            approval: None,
            urls: Arc::default(),
            root_session_id: "sess-wait".to_owned(),
            inbox: Arc::clone(agents.inbox()),
            caller: None,
            todos: Arc::default(),
            yield_data: Arc::default(),
            is_subagent: false,
        };
        let out = block_on_park(tool.execute(&ctx, json!({ "timeout_secs": 1 })))
            .expect("wait should return timeout notice, not hang");
        assert!(
            out.content.contains("timed out after 1s"),
            "{}",
            out.content
        );
        assert!(out.content.contains(&guard.record().id), "{}", out.content);
        guard.discard("test cleanup".to_owned());
    }
}
