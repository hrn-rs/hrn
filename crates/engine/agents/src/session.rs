//! Unified [`AgentSession`] trait and shared ACP/structured event mapping helpers.

use crate::diff::{path_from_diff_header, synth_unified_diff};
use hrn_edge_ipc::{
    BackendCaps, DiffState, PromptImage, StructuredProtocol, TabEvent, TabSessionActionRequest,
    TabStatus, ToolStatus, model_context_window, prompt_with_image_markers,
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

    /// Submit a prompt with stored image attachments. The default appends `[image: <path>]`
    /// lines so the agent opens the files with its own tools.
    fn send_prompt_with_images(
        &self,
        prompt: String,
        client_msg_id: Option<String>,
        images: Vec<PromptImage>,
    ) -> BoxFuture<Result<()>> {
        self.send_prompt(prompt_with_image_markers(&prompt, &images), client_msg_id)
    }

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

/// Prompt content blocks for `prompt` and `images`, plus the text the transcript shows.
///
/// `inline` turns an image into a block or returns `None`; those images become marker lines in
/// the text block. The transcript text always lists every image as a marker line.
pub fn image_prompt_blocks(
    prompt: &str,
    images: &[PromptImage],
    mut inline: impl FnMut(&PromptImage) -> Option<Value>,
) -> (String, Vec<Value>) {
    let mut by_path = Vec::new();
    let mut blocks = Vec::new();
    for img in images {
        match inline(img) {
            Some(block) => blocks.push(block),
            None => by_path.push(img.clone()),
        }
    }
    let text = prompt_with_image_markers(prompt, &by_path);
    if !text.is_empty() {
        blocks.insert(0, serde_json::json!({ "type": "text", "text": text }));
    }
    (prompt_with_image_markers(prompt, images), blocks)
}

/// Claude stream-json `image` block (base64 source), or `None` past `max_bytes`.
#[must_use]
pub fn claude_image_block(img: &PromptImage, max_bytes: u64) -> Option<Value> {
    img.base64_up_to(max_bytes).map(|data| {
        serde_json::json!({
            "type": "image",
            "source": { "type": "base64", "media_type": img.mime, "data": data },
        })
    })
}

/// ACP `image` content block, or `None` past `max_bytes`.
#[must_use]
pub fn acp_image_block(img: &PromptImage, max_bytes: u64) -> Option<Value> {
    img.base64_up_to(max_bytes)
        .map(|data| serde_json::json!({ "type": "image", "mimeType": img.mime, "data": data }))
}

/// Codex app-server `localImage` input item.
#[must_use]
pub fn codex_image_item(img: &PromptImage) -> Value {
    serde_json::json!({ "type": "localImage", "path": img.path.display().to_string() })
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
                call_id: call_id.clone(),
                name,
                arguments,
            });
            let raw_status = update.get("status").and_then(Value::as_str);
            if let Some(status) = raw_status.and_then(map_acp_tool_status) {
                out.events.push(TabEvent::ToolUpdate {
                    call_id: call_id.clone(),
                    status,
                    title: None,
                    kind: str_field(update, "kind"),
                });
            }
            push_acp_content_diffs(
                update,
                &call_id,
                acp_diff_state(raw_status.unwrap_or("")),
                &mut out.events,
            );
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

/// Map an ACP `ToolCallStatus` (`pending` / `in_progress` / `completed` / `failed`).
fn map_acp_tool_status(raw: &str) -> Option<ToolStatus> {
    match raw {
        "pending" => Some(ToolStatus::Pending),
        "in_progress" | "inProgress" => Some(ToolStatus::Running),
        "completed" => Some(ToolStatus::Ok),
        "failed" => Some(ToolStatus::Error),
        _ => None,
    }
}

fn acp_diff_state(raw_status: &str) -> DiffState {
    match raw_status {
        "completed" => DiffState::Applied,
        "failed" => DiffState::Rejected,
        _ => DiffState::Proposed,
    }
}

fn str_field(map: &serde_json::Map<String, Value>, key: &str) -> Option<String> {
    map.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn acp_diff_blocks(update: &serde_json::Map<String, Value>) -> impl Iterator<Item = &Value> {
    update
        .get("content")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|item| item.get("type").and_then(Value::as_str) == Some("diff"))
}

/// Best-effort real file path for a tool call: diff header, ACP `diff` content block,
/// `locations[].path`, then common `rawInput` / `rawOutput` path keys.
fn resolve_acp_tool_path(
    update: &serde_json::Map<String, Value>,
    unified_diff: Option<&str>,
) -> Option<String> {
    let non_empty = |v: Option<&Value>| {
        v.and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    };
    unified_diff
        .and_then(path_from_diff_header)
        .or_else(|| acp_diff_blocks(update).find_map(|b| non_empty(b.get("path"))))
        .or_else(|| {
            update
                .get("locations")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .find_map(|loc| non_empty(loc.get("path")))
        })
        .or_else(|| {
            ["rawInput", "rawOutput"].iter().find_map(|key| {
                let raw = update.get(*key)?;
                ["path", "file_path", "filePath"]
                    .iter()
                    .find_map(|k| non_empty(raw.get(*k)))
            })
        })
}

/// Emit one [`TabEvent::FileDiff`] per standard ACP `{"type":"diff","path","oldText","newText"}`
/// content block.
fn push_acp_content_diffs(
    update: &serde_json::Map<String, Value>,
    call_id: &str,
    state: DiffState,
    events: &mut Vec<TabEvent>,
) {
    let fallback_path = resolve_acp_tool_path(update, None);
    for block in acp_diff_blocks(update) {
        let Some(path) = block
            .get("path")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|p| !p.is_empty())
            .map(str::to_owned)
            .or_else(|| fallback_path.clone())
        else {
            continue;
        };
        let old_text = block.get("oldText").and_then(Value::as_str).unwrap_or("");
        let Some(new_text) = block.get("newText").and_then(Value::as_str) else {
            continue;
        };
        let unified_diff = synth_unified_diff(&path, old_text, new_text);
        if unified_diff.is_empty() {
            continue;
        }
        events.push(TabEvent::FileDiff {
            call_id: call_id.to_owned(),
            path,
            unified_diff,
            state,
            artifact: None,
            added: None,
            removed: None,
        });
    }
}

fn map_acp_tool_call_update(update: &serde_json::Map<String, Value>, events: &mut Vec<TabEvent>) {
    let call_id = update
        .get("toolCallId")
        .and_then(Value::as_str)
        .unwrap_or("call")
        .to_owned();
    let raw_status = update.get("status").and_then(Value::as_str).unwrap_or("");
    let status = map_acp_tool_status(raw_status);
    let title = str_field(update, "title");
    let kind = str_field(update, "kind");
    if matches!(raw_status, "completed" | "failed") {
        let name = title.clone().unwrap_or_else(|| "tool".to_owned());
        let raw_out = update.get("rawOutput");
        let output = raw_out
            .and_then(|r| r.get("output"))
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or_else(|| extract_content_text(update.get("content")))
            .unwrap_or_default();
        let is_error = raw_status == "failed"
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
        events.push(TabEvent::ToolUpdate {
            call_id: call_id.clone(),
            status: if is_error {
                ToolStatus::Error
            } else {
                ToolStatus::Ok
            },
            title,
            kind,
        });
        let state = if is_error {
            DiffState::Rejected
        } else {
            DiffState::Applied
        };
        if let Some(diff) = raw_out
            .and_then(|r| r.get("diff"))
            .and_then(Value::as_str)
            .filter(|d| !d.trim().is_empty())
        {
            events.push(TabEvent::FileDiff {
                call_id: call_id.clone(),
                path: resolve_acp_tool_path(update, Some(diff)).unwrap_or_else(|| name.clone()),
                unified_diff: diff.to_owned(),
                state,
                artifact: None,
                added: None,
                removed: None,
            });
        } else {
            push_acp_content_diffs(update, &call_id, state, events);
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
        return;
    }
    push_acp_content_diffs(update, &call_id, DiffState::Proposed, events);
    if let Some(delta) = extract_content_text(update.get("content"))
        && !delta.is_empty()
    {
        events.push(TabEvent::ToolDelta {
            call_id,
            delta,
            block_id: None,
        });
    } else if let Some(status) = status {
        // Streaming chunks repeat `in_progress`; only bare status changes become ToolUpdate.
        events.push(TabEvent::ToolUpdate {
            call_id,
            status,
            title,
            kind,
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
    let context_window = update
        .get("contextWindow")
        .and_then(Value::as_u64)
        .or_else(|| model_context_window(&model));
    // One `_hrn_llm_call` is one request, and `Usage.prompt_tokens` includes cached tokens.
    let context_used = update
        .get("contextUsed")
        .and_then(Value::as_u64)
        .or_else(|| usage.as_ref().map(|u| u.prompt_tokens));
    Some(TabEvent::LlmCall {
        model,
        first_token_ms,
        duration_ms,
        finish_reason,
        usage,
        context_window,
        context_used,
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

/// One entry of the `options` an agent offers in `session/request_permission`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcpPermissionOption {
    /// Agent-defined id to echo back as `optionId`.
    pub option_id: String,
    /// ACP option kind (`allow_once`, `allow_always`, `reject_once`, `reject_always`).
    pub kind: String,
}

/// A `session/request_permission` reverse request awaiting the user's decision.
#[derive(Clone, Debug)]
pub(crate) struct PendingPermission {
    pub(crate) rpc_id: Value,
    pub(crate) options: Vec<AcpPermissionOption>,
}

/// Read the `options` of a `session/request_permission` request.
#[must_use]
pub fn parse_acp_permission_options(params: Option<&Value>) -> Vec<AcpPermissionOption> {
    params
        .and_then(|p| p.get("options"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|o| {
            Some(AcpPermissionOption {
                option_id: o.get("optionId")?.as_str()?.to_owned(),
                kind: o.get("kind")?.as_str()?.to_owned(),
            })
        })
        .collect()
}

/// Convert an [`ApprovalDecision`] into an ACP `session/request_permission` response payload.
/// The `optionId` is taken from the offered option of the matching kind; agents such as
/// Antigravity use their own ids and read an unknown id as a rejection.
#[must_use]
pub fn acp_permission_response(
    decision: &ApprovalDecision,
    options: &[AcpPermissionOption],
) -> Value {
    let (preferred, fallback) = match decision {
        ApprovalDecision::Approve {
            scope: hrn_kernel::ApprovalGrantScope::Once,
        } => ("allow_once", "allow_always"),
        ApprovalDecision::Approve { .. } => ("allow_always", "allow_once"),
        ApprovalDecision::Deny | ApprovalDecision::DenyAndSend { .. } => {
            ("reject_once", "reject_always")
        }
    };
    let offered = [preferred, fallback]
        .iter()
        .find_map(|k| options.iter().find(|o| o.kind == *k))
        .map(|o| o.option_id.as_str());
    let option_id = match offered {
        Some(id) => id,
        None if options.is_empty() => preferred,
        None => return serde_json::json!({ "outcome": { "outcome": "cancelled" } }),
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
    fn permission_response_echoes_offered_option_ids() {
        let params = json!({
            "toolCall": { "toolCallId": "c1", "title": "echo hi" },
            "options": [
                { "optionId": "proceed_once", "name": "Allow", "kind": "allow_once" },
                { "optionId": "proceed_always", "name": "Always", "kind": "allow_always" },
                { "optionId": "cancel", "name": "Deny", "kind": "reject_once" },
                { "name": "broken entry" }
            ]
        });
        let options = parse_acp_permission_options(Some(&params));
        assert_eq!(options.len(), 3);
        let picked = |d: &ApprovalDecision| acp_permission_response(d, &options)["outcome"].clone();
        assert_eq!(
            picked(&ApprovalDecision::once())["optionId"],
            "proceed_once"
        );
        assert_eq!(
            picked(&ApprovalDecision::tool_session())["optionId"],
            "proceed_always"
        );
        assert_eq!(picked(&ApprovalDecision::Deny)["optionId"], "cancel");

        let only_always = [AcpPermissionOption {
            option_id: "yes".to_owned(),
            kind: "allow_always".to_owned(),
        }];
        assert_eq!(
            acp_permission_response(&ApprovalDecision::Deny, &only_always)["outcome"]["outcome"],
            "cancelled"
        );
        assert_eq!(
            acp_permission_response(&ApprovalDecision::once(), &[])["outcome"]["optionId"],
            "allow_once"
        );
    }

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
        assert_eq!(tool_done.events.len(), 3);
        assert!(matches!(
            &tool_done.events[0],
            TabEvent::ToolUpdate {
                status: ToolStatus::Ok,
                ..
            }
        ));
        assert!(matches!(
            &tool_done.events[1],
            TabEvent::FileDiff { call_id, state: DiffState::Applied, .. } if call_id == "c1"
        ));
        assert!(matches!(
            &tool_done.events[2],
            TabEvent::ToolDone {
                duration_ms: Some(42),
                exit_code: Some(0),
                ..
            }
        ));
    }

    fn diffs(events: &[TabEvent]) -> Vec<(&str, &str, DiffState)> {
        events
            .iter()
            .filter_map(|e| match e {
                TabEvent::FileDiff {
                    path,
                    unified_diff,
                    state,
                    ..
                } => Some((path.as_str(), unified_diff.as_str(), *state)),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn hrn_raw_output_diff_uses_real_path_not_title() {
        let from_header = map_acp_session_update(&json!({
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "c1",
                "title": "edit",
                "status": "completed",
                "rawOutput": { "output": "ok", "diff": "--- a/src/x.rs\n+++ b/src/x.rs\n@@ -1 +1 @@\n-a\n+b\n" }
            }
        }));
        assert_eq!(diffs(&from_header.events)[0].0, "src/x.rs");

        let from_locations = map_acp_session_update(&json!({
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "c2",
                "title": "edit",
                "status": "failed",
                "locations": [{ "path": "/w/y.rs", "line": 3 }],
                "rawOutput": { "diff": "@@ -1 +1 @@\n-a\n+b\n" }
            }
        }));
        assert_eq!(
            diffs(&from_locations.events),
            [("/w/y.rs", "@@ -1 +1 @@\n-a\n+b\n", DiffState::Rejected)]
        );

        let from_raw_input = map_acp_session_update(&json!({
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "c3",
                "title": "edit",
                "status": "completed",
                "rawInput": { "path": "z.rs" },
                "rawOutput": { "diff": "@@ -1 +1 @@\n-a\n+b\n" }
            }
        }));
        assert_eq!(diffs(&from_raw_input.events)[0].0, "z.rs");
    }

    #[test]
    fn acp_diff_content_blocks_map_to_file_diffs_by_status() {
        let proposed = map_acp_session_update(&json!({
            "update": {
                "sessionUpdate": "tool_call",
                "toolCallId": "e1",
                "title": "Edit src/a.rs",
                "kind": "edit",
                "status": "pending",
                "content": [
                    { "type": "diff", "path": "/w/src/a.rs", "oldText": "one\ntwo\n", "newText": "one\n2\n" },
                    { "type": "diff", "path": "/w/new.rs", "oldText": null, "newText": "fn main() {}\n" }
                ]
            }
        }));
        let kinds: Vec<_> = proposed.events.iter().map(TabEvent::kind_tag).collect();
        assert_eq!(
            kinds,
            ["tool_start", "tool_update", "file_diff", "file_diff"]
        );
        assert!(matches!(
            &proposed.events[1],
            TabEvent::ToolUpdate { status: ToolStatus::Pending, kind: Some(k), .. } if k == "edit"
        ));
        let d = diffs(&proposed.events);
        assert_eq!(d[0].0, "/w/src/a.rs");
        assert_eq!(d[0].2, DiffState::Proposed);
        assert!(d[0].1.contains("-two\n+2\n"));
        assert_eq!(d[1].0, "/w/new.rs");
        assert!(d[1].1.starts_with("--- /dev/null\n"));

        let applied = map_acp_session_update(&json!({
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "e1",
                "status": "completed",
                "content": [{ "type": "diff", "path": "/w/src/a.rs", "oldText": "a\n", "newText": "b\n" }]
            }
        }));
        let kinds: Vec<_> = applied.events.iter().map(TabEvent::kind_tag).collect();
        assert_eq!(kinds, ["tool_update", "file_diff", "tool_done"]);
        assert_eq!(diffs(&applied.events)[0].2, DiffState::Applied);

        let no_path = map_acp_session_update(&json!({
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "e2",
                "status": "in_progress",
                "locations": [{ "path": "/w/loc.rs" }],
                "content": [{ "type": "diff", "oldText": "a\n", "newText": "b\n" }]
            }
        }));
        assert_eq!(diffs(&no_path.events)[0].0, "/w/loc.rs");
    }

    #[test]
    fn acp_status_updates_map_to_tool_update_not_tool_delta() {
        for (raw, expected) in [
            ("pending", ToolStatus::Pending),
            ("in_progress", ToolStatus::Running),
        ] {
            let mapped = map_acp_session_update(&json!({
                "update": {
                    "sessionUpdate": "tool_call_update",
                    "toolCallId": "s1",
                    "status": raw,
                    "title": "Running cargo test"
                }
            }));
            assert_eq!(mapped.events.len(), 1);
            assert!(matches!(
                &mapped.events[0],
                TabEvent::ToolUpdate { call_id, status, title: Some(t), .. }
                    if call_id == "s1" && *status == expected && t == "Running cargo test"
            ));
        }

        let failed = map_acp_session_update(&json!({
            "update": { "sessionUpdate": "tool_call_update", "toolCallId": "s1", "status": "failed" }
        }));
        assert!(matches!(
            &failed.events[0],
            TabEvent::ToolUpdate {
                status: ToolStatus::Error,
                ..
            }
        ));
        assert!(matches!(
            &failed.events[1],
            TabEvent::ToolDone { is_error: true, .. }
        ));

        let chunk = map_acp_session_update(&json!({
            "update": {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "s1",
                "status": "in_progress",
                "content": [{ "type": "content", "content": { "type": "text", "text": "line\n" } }]
            }
        }));
        assert_eq!(chunk.events.len(), 1);
        assert!(matches!(&chunk.events[0], TabEvent::ToolDelta { delta, .. } if delta == "line\n"));
    }

    #[test]
    fn acp_llm_call_context_window_reported_then_table() {
        let window = |update: Value| match map_acp_session_update(&json!({ "update": update }))
            .events
            .pop()
        {
            Some(TabEvent::LlmCall { context_window, .. }) => context_window,
            other => panic!("expected LlmCall, got {other:?}"),
        };
        assert_eq!(
            window(
                json!({ "sessionUpdate": "_hrn_llm_call", "model": "gpt-5", "contextWindow": 128_000 })
            ),
            Some(128_000)
        );
        assert_eq!(
            window(json!({ "sessionUpdate": "_hrn_llm_call", "model": "gemini-3-pro" })),
            Some(1_048_576)
        );
        assert_eq!(
            window(json!({ "sessionUpdate": "_hrn_llm_call", "model": "gpt-5" })),
            None
        );
    }

    #[test]
    fn acp_llm_call_context_used_is_request_prompt_tokens() {
        let mapped = map_acp_session_update(&json!({ "update": {
            "sessionUpdate": "_hrn_llm_call", "model": "gpt-5",
            "usage": { "prompt_tokens": 12_345, "completion_tokens": 10, "total_tokens": 12_355,
                       "cache_read_tokens": 12_000 }
        }}));
        assert!(matches!(
            mapped.events.as_slice(),
            [TabEvent::LlmCall {
                context_used: Some(12_345),
                ..
            }]
        ));
        let no_usage = map_acp_session_update(&json!({ "update": {
            "sessionUpdate": "_hrn_llm_call", "model": "gpt-5"
        }}));
        assert!(matches!(
            no_usage.events.as_slice(),
            [TabEvent::LlmCall {
                context_used: None,
                ..
            }]
        ));
    }
}

#[cfg(test)]
mod image_prompt_tests {
    use super::*;
    use serde_json::json;

    fn img(dir: &std::path::Path, id: &str, bytes: &[u8]) -> PromptImage {
        let path = dir.join(format!("{id}.png"));
        std::fs::write(&path, bytes).expect("write");
        PromptImage {
            id: id.to_owned(),
            mime: "image/png".to_owned(),
            path,
        }
    }

    fn scratch() -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "hrn-img-blocks-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        std::fs::create_dir_all(&dir).expect("mkdir");
        dir
    }

    const PNG_B64: &str = "iVBORw0KGgoAAAANSUhEUgAAAAMAAAACCAIAAAASFvFNAAAAFElEQVR4nGM8ISfHAAZMEIqBgQEAEy4BCM4gtFgAAAAASUVORK5CYII=";

    #[test]
    fn claude_acp_and_codex_blocks_have_each_wire_shape() {
        let dir = scratch();
        let a = img(&dir, "att_a", hrn_edge_ipc::test_images::PNG_3X2);
        assert_eq!(
            claude_image_block(&a, 1024),
            Some(json!({
                "type": "image",
                "source": { "type": "base64", "media_type": "image/png", "data": PNG_B64 },
            }))
        );
        assert_eq!(
            acp_image_block(&a, 1024),
            Some(json!({ "type": "image", "mimeType": "image/png", "data": PNG_B64 }))
        );
        assert_eq!(
            codex_image_item(&a),
            json!({ "type": "localImage", "path": a.path.display().to_string() })
        );
        assert_eq!(claude_image_block(&a, 4), None);
        assert_eq!(acp_image_block(&a, 4), None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn images_that_cannot_inline_become_marker_lines_in_the_text_block() {
        let dir = scratch();
        let small = img(&dir, "att_s", hrn_edge_ipc::test_images::PNG_3X2);
        let big = img(&dir, "att_b", &[0u8; 64]);
        let cut = img(&dir, "att_c", &hrn_edge_ipc::test_images::PNG_3X2[..70]);
        let (shown, blocks) = image_prompt_blocks(
            "what is this",
            &[small.clone(), big.clone(), cut.clone()],
            |i| acp_image_block(i, 100),
        );
        assert_eq!(
            shown,
            format!(
                "what is this\n{}\n{}\n{}",
                small.marker(),
                big.marker(),
                cut.marker()
            )
        );
        assert_eq!(blocks.len(), 2);
        assert_eq!(
            blocks[0],
            json!({ "type": "text", "text": format!("what is this\n{}\n{}", big.marker(), cut.marker()) })
        );
        assert_eq!(blocks[1]["type"], "image");

        let (_, only_images) = image_prompt_blocks("", std::slice::from_ref(&small), |i| {
            acp_image_block(i, 100)
        });
        assert_eq!(only_images.len(), 1, "no empty text block");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
