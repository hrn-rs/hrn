//! Unified [`AgentSession`] trait and shared ACP/structured event mapping helpers.

use hrn_edge_ipc::{
    BackendCaps, DiffState, StructuredProtocol, TabEvent, TabSessionActionRequest, TabStatus,
};
use hrn_kernel::{
    ApprovalDecision, BoxFuture, FinishReason, Result, TodoItem, TodoPhase, TodoStatus, Usage,
};
use serde_json::Value;

/// Asynchronous update emitted by a running [`AgentSession`] into `hrn-mux`.
#[derive(Clone, Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "stream updates are overwhelmingly Event; boxing TabEvent would allocate on every token delta"
)]
pub enum AgentSessionUpdate {
    /// Typed event emitted by the backend (`replaying = true` suppresses durable writes to
    /// `tab_events.sqlite` during `session/load` or `thread/resume`).
    Event {
        /// Owning turn identifier, if known.
        turn_id: Option<String>,
        /// Owning step identifier, if known.
        step_id: Option<String>,
        /// Child subagent identifier, if any.
        sub_id: Option<String>,
        /// Typed event payload.
        event: TabEvent,
        /// `true` while replaying historical messages during session load/resume.
        replaying: bool,
    },
    /// Updated session metadata discovered from the protocol stream.
    Metadata {
        /// Updated session title.
        title: Option<String>,
        /// Updated active model identifier.
        model: Option<String>,
        /// Updated native vendor session/thread identifier.
        cli_session_id: Option<String>,
        /// Updated dynamic capability flags.
        capabilities: Option<BackendCaps>,
    },
    /// Lifecycle status transition (`Starting`, `Idle`, `Working`, `WaitingInput`, `Exited`, `Error`).
    Status(TabStatus),
    /// Underlying worker process exited.
    Exited {
        /// OS exit code, if available.
        code: Option<i32>,
    },
}

/// Unified control interface for every daemon-managed structured agent backend (`HrnAcp`,
/// `CodexAppServer`, `ClaudeStreamJson`, `AgyAcp`).
pub trait AgentSession: Send + Sync + 'static {
    /// Wire protocol implemented by this session.
    fn protocol(&self) -> StructuredProtocol;

    /// Dynamic capabilities currently supported by this backend instance.
    fn capabilities(&self) -> BackendCaps;

    /// Native session/thread UUID if known (used for resume and `switch-transport`).
    fn cli_session_id(&self) -> Option<String>;

    /// Active model identifier if known.
    fn model(&self) -> Option<String>;

    /// Submit a prompt to the running structured session (used by both UI and orchestrator wakeups).
    fn send_prompt(&self, prompt: String, client_msg_id: Option<String>) -> BoxFuture<Result<()>>;

    /// Cancel/interrupt the active turn without terminating the session process.
    fn cancel(&self) -> BoxFuture<Result<()>>;

    /// Deliver a user decision for a pending [`TabEvent::ApprovalRequested`].
    fn resolve_approval(&self, id: String, decision: ApprovalDecision) -> BoxFuture<Result<()>>;

    /// Deliver submitted answers (or `None` to cancel) for a pending [`TabEvent::AskRequested`].
    fn resolve_ask(&self, id: String, answers: Option<Value>) -> BoxFuture<Result<()>>;

    /// Execute a session control command (`fork`, `rewind`, `compact`, `set_model`, `set_mode`).
    fn session_action(&self, req: TabSessionActionRequest) -> BoxFuture<Result<Value>>;

    /// Latest sampled worker RSS in bytes, if available.
    fn rss_bytes(&self) -> Option<u64> {
        None
    }

    /// Shut down the backend process cleanly.
    fn shutdown(&self) -> BoxFuture<Result<()>>;
}

/// Translated output of one ACP `session/update` notification.
#[derive(Default)]
pub struct MappedAcpUpdate {
    /// Zero or more [`TabEvent`]s to emit.
    pub events: Vec<TabEvent>,
    /// Optional updated title discovered in `session_info_update`.
    pub title: Option<String>,
    /// Optional updated model discovered in `config_option_update`.
    pub model: Option<String>,
}

/// Translate a standard ACP `session/update` notification `params` payload into canonical
/// [`TabEvent`]s (shared by both `HrnAcp` and `AgyAcp`).
#[must_use]
pub fn map_acp_session_update(params: &Value) -> MappedAcpUpdate {
    let mut out = MappedAcpUpdate::default();
    let Some(update) = params.get("update").and_then(Value::as_object) else {
        return out;
    };
    let kind = update
        .get("sessionUpdate")
        .and_then(Value::as_str)
        .unwrap_or("");
    match kind {
        "agent_thought_chunk" => {
            if let Some(text) = extract_content_text(update.get("content"))
                && !text.is_empty()
            {
                out.events.push(TabEvent::ThinkingDelta {
                    delta: text,
                    block_id: update
                        .get("messageId")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                });
            }
        }
        "agent_message_chunk" => {
            if let Some(text) = extract_content_text(update.get("content"))
                && !text.is_empty()
            {
                out.events.push(TabEvent::TextDelta {
                    delta: text,
                    block_id: update
                        .get("messageId")
                        .and_then(Value::as_str)
                        .map(str::to_owned),
                });
            }
        }
        "tool_call" => {
            let call_id = update
                .get("toolCallId")
                .and_then(Value::as_str)
                .unwrap_or("call")
                .to_owned();
            let name = update
                .get("title")
                .and_then(Value::as_str)
                .unwrap_or("tool")
                .to_owned();
            let arguments = update
                .get("rawInput")
                .map(|v| serde_json::to_string(v).unwrap_or_default())
                .unwrap_or_default();
            out.events.push(TabEvent::ToolStart {
                call_id,
                name,
                arguments,
            });
        }
        "tool_call_update" => map_acp_tool_call_update(update, &mut out.events),
        "plan" => {
            if let Some(phases) = parse_acp_plan_entries(update.get("entries")) {
                out.events.push(TabEvent::TodosUpdated { phases });
            }
        }
        "_hrn_llm_call" => {
            if let Some(ev) = parse_hrn_llm_call_update(update) {
                out.events.push(ev);
            }
        }
        "session_info_update" => {
            out.title = update
                .get("title")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
        }
        "config_option_update" => {
            out.model = crate::acp_client::extract_model_from_session_result(&Value::Object(
                update.clone(),
            ));
        }
        _ => {}
    }
    out
}

fn extract_content_text(content: Option<&Value>) -> Option<String> {
    let val = content?;
    if let Some(text) = val.get("text").and_then(Value::as_str) {
        return Some(text.to_owned());
    }
    if let Some(arr) = val.as_array() {
        let mut joined = String::new();
        for item in arr {
            let piece = item
                .get("content")
                .and_then(|c| c.get("text"))
                .and_then(Value::as_str)
                .or_else(|| item.get("text").and_then(Value::as_str));
            if let Some(t) = piece {
                joined.push_str(t);
            }
        }
        if !joined.is_empty() {
            return Some(joined);
        }
    }
    None
}

fn map_acp_tool_call_update(update: &serde_json::Map<String, Value>, events: &mut Vec<TabEvent>) {
    let call_id = update
        .get("toolCallId")
        .and_then(Value::as_str)
        .unwrap_or("call")
        .to_owned();
    let status = update.get("status").and_then(Value::as_str).unwrap_or("");
    if matches!(status, "completed" | "failed") {
        let name = update
            .get("title")
            .and_then(Value::as_str)
            .unwrap_or("tool")
            .to_owned();
        let raw_out = update.get("rawOutput");
        let output = raw_out
            .and_then(|r| r.get("output"))
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or_else(|| extract_content_text(update.get("content")))
            .unwrap_or_default();
        let is_error = status == "failed"
            || raw_out
                .and_then(|r| r.get("isError"))
                .and_then(Value::as_bool)
                .unwrap_or(false);
        let duration_ms = raw_out
            .and_then(|r| r.get("durationMs"))
            .and_then(Value::as_u64);
        let exit_code = raw_out
            .and_then(|r| r.get("exitCode"))
            .and_then(Value::as_i64)
            .and_then(|v| i32::try_from(v).ok());
        if let Some(diff) = raw_out
            .and_then(|r| r.get("diff"))
            .and_then(Value::as_str)
            .filter(|d| !d.trim().is_empty())
        {
            events.push(TabEvent::FileDiff {
                call_id: call_id.clone(),
                path: name.clone(),
                unified_diff: diff.to_owned(),
                state: if is_error {
                    DiffState::Rejected
                } else {
                    DiffState::Applied
                },
                artifact: None,
            });
        }
        events.push(TabEvent::ToolDone {
            call_id,
            name,
            output,
            is_error,
            duration_ms,
            exit_code,
            artifact: None,
        });
    } else if let Some(delta) = extract_content_text(update.get("content"))
        && !delta.is_empty()
    {
        events.push(TabEvent::ToolDelta {
            call_id,
            delta,
            block_id: None,
        });
    }
}

fn parse_acp_plan_entries(entries: Option<&Value>) -> Option<Vec<TodoPhase>> {
    let arr = entries?.as_array()?;
    let mut tasks = Vec::with_capacity(arr.len());
    for entry in arr {
        let content = entry
            .get("content")
            .or_else(|| entry.get("step"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())?;
        let raw_status = entry
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("pending");
        let status = match raw_status {
            "in_progress" | "inProgress" => TodoStatus::InProgress,
            "completed" | "done" => TodoStatus::Completed,
            "abandoned" | "cancelled" => TodoStatus::Abandoned,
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

fn parse_hrn_llm_call_update(update: &serde_json::Map<String, Value>) -> Option<TabEvent> {
    let model = update.get("model")?.as_str()?.to_owned();
    let duration_ms = update
        .get("durationMs")
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let first_token_ms = update.get("firstTokenMs").and_then(Value::as_u64);
    let finish_reason = update
        .get("finishReason")
        .and_then(|v| serde_json::from_value::<FinishReason>(v.clone()).ok())
        .unwrap_or(FinishReason::Stop);
    let usage = update
        .get("usage")
        .and_then(|v| serde_json::from_value::<Usage>(v.clone()).ok());
    let context_window = update.get("contextWindow").and_then(Value::as_u64);
    Some(TabEvent::LlmCall {
        model,
        first_token_ms,
        duration_ms,
        finish_reason,
        usage,
        context_window,
    })
}

/// Convert an ACP `session/request_permission` reverse request into a canonical
/// [`hrn_kernel::ApprovalRequest`].
#[must_use]
pub fn parse_acp_permission_request(
    session_id: &str,
    prompt_id: String,
    params: Option<&Value>,
) -> hrn_kernel::ApprovalRequest {
    let tc = params.and_then(|p| p.get("toolCall"));
    let call_id = tc
        .and_then(|t| t.get("toolCallId"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let title = tc
        .and_then(|t| t.get("title"))
        .and_then(Value::as_str)
        .unwrap_or("tool")
        .to_owned();
    let summary = tc.and_then(|t| t.get("rawInput")).map_or_else(
        || title.clone(),
        |v| {
            let s = v.to_string();
            if s.len() > 200 {
                format!("{}...", s.chars().take(200).collect::<String>())
            } else {
                s
            }
        },
    );
    hrn_kernel::ApprovalRequest {
        id: prompt_id,
        session_id: session_id.to_owned(),
        call_id,
        tool_name: title,
        summary,
        diff: None,
        reason: None,
        targets: Vec::new(),
        choices: vec![
            hrn_kernel::ApprovalGrantScope::Once,
            hrn_kernel::ApprovalGrantScope::ToolSession,
        ],
        tier: None,
        expires_at_ms: None,
    }
}

/// Convert an [`ApprovalDecision`] into an ACP `session/request_permission` response payload.
#[must_use]
pub fn acp_permission_response(decision: &ApprovalDecision) -> Value {
    let option_id = match decision {
        ApprovalDecision::Approve {
            scope: hrn_kernel::ApprovalGrantScope::Once,
        } => "allow_once",
        ApprovalDecision::Approve { .. } => "allow_always",
        ApprovalDecision::Deny | ApprovalDecision::DenyAndSend { .. } => "reject_once",
    };
    serde_json::json!({
        "outcome": {
            "outcome": "selected",
            "optionId": option_id,
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn map_acp_session_update_maps_plan_deltas_tools_and_llm_call() {
        let plan = map_acp_session_update(&json!({
            "update": {
                "sessionUpdate": "plan",
                "entries": [
                    { "content": "Read spec", "status": "completed" },
                    { "content": "Write tests", "status": "in_progress" }
                ]
            }
        }));
        assert_eq!(plan.events.len(), 1);
        assert!(matches!(
            &plan.events[0],
            TabEvent::TodosUpdated { phases } if phases[0].tasks.len() == 2
                && phases[0].tasks[0].status == TodoStatus::Completed
                && phases[0].tasks[1].status == TodoStatus::InProgress
        ));

        let tool_done = map_acp_session_update(&json!({
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "c1",
                "title": "edit",
                "status": "completed",
                "rawOutput": {
                    "output": "ok",
                    "isError": false,
                    "durationMs": 42,
                    "exitCode": 0,
                    "diff": "@@ -1 +1 @@\n-a\n+b\n"
                }
            }
        }));
        assert_eq!(tool_done.events.len(), 2);
        assert!(matches!(
            &tool_done.events[0],
            TabEvent::FileDiff { call_id, state: DiffState::Applied, .. } if call_id == "c1"
        ));
        assert!(matches!(
            &tool_done.events[1],
            TabEvent::ToolDone {
                duration_ms: Some(42),
                exit_code: Some(0),
                ..
            }
        ));
    }
}
