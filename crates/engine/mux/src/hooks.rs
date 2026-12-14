//! Normalized hook-event parsing and read-only JSONL transcript fallback for `claude`, `codex`,
//! `agy`, and `hrn` tabs and Tier C child panes.

use crate::session_store::extract_session_id_from_transcript;
use hrn_edge_ipc::{AgentDriverKind, HookIngestBody, TabStatus};
use hrn_edge_store::{JsonlTailer, TailEventKind, TailSource, TranscriptTailParser};
use serde_json::Value;
use std::path::{Path, PathBuf};

/// Passively observed native subagent reported by Claude Code (`SubagentStart` hook).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PassiveSubagentInfo {
    pub(crate) id: String,
    pub(crate) role: String,
    pub(crate) prompt_preview: String,
}

/// Normalized state updates extracted from one authenticated [`HookIngestBody`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ParsedHookAction {
    pub(crate) status: Option<TabStatus>,
    pub(crate) cli_session_id: Option<String>,
    pub(crate) transcript_path: Option<String>,
    pub(crate) user_prompt: Option<String>,
    pub(crate) assistant_text: Option<String>,
    pub(crate) system_note: Option<String>,
    pub(crate) passive_subagent_start: Option<PassiveSubagentInfo>,
    pub(crate) passive_subagent_stop: Option<(String, Option<String>)>,
    pub(crate) turn_finished: bool,
    /// `true` when an Antigravity `Stop` hook explicitly indicated background work/subagents are
    /// still running (`fullyIdle: false` or omitted proto3 default), so screen-scrape idle
    /// fallback must stay suspended until `fullyIdle: true` or a new turn begins.
    pub(crate) agy_busy_stop: bool,
    /// Claude/Codex `SessionStart` from the root agent (`source` is clear/compact/startup/resume,
    /// no `agent_id`/`subagent_type`); the only hook allowed to replace an established session id.
    pub(crate) root_session_start: bool,
}

/// Normalize one incoming `claude`, `codex`, `agy`, or `hrn` hook payload into tab state updates.
pub(crate) fn parse_hook_event(body: &HookIngestBody) -> ParsedHookAction {
    let driver = body.driver.trim().to_ascii_lowercase();
    let event = body.event.trim();
    let payload = &body.payload;

    match driver.as_str() {
        "claude" | "claude-code" => parse_claude_hook(event, payload),
        "codex" => parse_codex_hook(event, payload),
        "agy" | "antigravity" => parse_agy_hook(event, payload),
        _ => parse_hrn_hook(event, payload),
    }
}

fn parse_claude_hook(event: &str, payload: &Value) -> ParsedHookAction {
    let transcript_path = str_field(payload, &["transcript_path", "transcriptPath"]);
    let cli_session_id = str_field(payload, &["session_id", "sessionId"]).or_else(|| {
        transcript_path
            .as_deref()
            .and_then(|tp| extract_session_id_from_transcript(AgentDriverKind::Claude, tp))
    });
    let mut act = ParsedHookAction {
        cli_session_id,
        transcript_path,
        root_session_start: is_root_session_start(event, payload),
        ..ParsedHookAction::default()
    };
    match event {
        "SessionStart" => act.status = Some(TabStatus::Idle),
        "UserPromptSubmit" => {
            act.status = Some(TabStatus::Working);
            act.user_prompt = str_field(payload, &["prompt", "user_prompt", "message"]);
        }
        "Stop" => {
            act.status = Some(TabStatus::Idle);
            act.turn_finished = true;
            act.assistant_text = str_field(
                payload,
                &[
                    "last_assistant_message",
                    "final_text",
                    "message",
                    "response",
                ],
            );
        }
        "Notification" => {
            let notif_type = str_field(payload, &["notification_type", "notificationType"])
                .map(|s| s.to_ascii_lowercase());
            let message = str_field(payload, &["message", "title"]);
            match notif_type.as_deref() {
                Some("idle_prompt") => {
                    // Claude Code fires `idle_prompt` ~60s after `Stop` when sitting idle at
                    // the prompt. Keep the tab `Idle` (without clobbering `last_message`) so
                    // orchestrator wakeups still recognize it as eligible for delivery.
                    act.status = Some(TabStatus::Idle);
                }
                Some("auth_success") => {
                    // Informational login notice; leave tab status and last_message untouched.
                }
                Some("permission_prompt" | "elicitation_dialog") => {
                    act.status = Some(TabStatus::WaitingInput);
                    act.system_note = message.or(notif_type);
                }
                _ => {
                    let is_idle_notice = message
                        .as_deref()
                        .is_some_and(|m| m.to_ascii_lowercase().contains("waiting for your input"));
                    if is_idle_notice {
                        act.status = Some(TabStatus::Idle);
                    } else {
                        act.status = Some(TabStatus::WaitingInput);
                        act.system_note = message.or(notif_type);
                    }
                }
            }
        }
        "SubagentStart" => {
            let id = str_field(payload, &["agent_id", "subagent_id", "id"])
                .unwrap_or_else(|| "claude_sub".to_owned());
            let role = str_field(payload, &["agent_type", "subagent_type", "role"])
                .unwrap_or_else(|| "task".to_owned());
            let prompt_preview = str_field(payload, &["description", "prompt"])
                .unwrap_or_else(|| format!("Claude {role}"));
            act.passive_subagent_start = Some(PassiveSubagentInfo {
                id,
                role,
                prompt_preview,
            });
        }
        "SubagentStop" => {
            if let Some(id) = str_field(payload, &["agent_id", "subagent_id", "id"]) {
                let msg = str_field(
                    payload,
                    &["last_assistant_message", "summary", "result", "message"],
                );
                act.passive_subagent_stop = Some((id, msg));
            }
        }
        _ => {}
    }
    act
}

fn parse_codex_hook(event: &str, payload: &Value) -> ParsedHookAction {
    let transcript_path = str_field(payload, &["transcript_path", "transcriptPath"]);
    let cli_session_id =
        str_field(payload, &["session_id", "thread_id", "sessionId"]).or_else(|| {
            transcript_path
                .as_deref()
                .and_then(|tp| extract_session_id_from_transcript(AgentDriverKind::Codex, tp))
        });
    let mut act = ParsedHookAction {
        cli_session_id,
        transcript_path,
        root_session_start: is_root_session_start(event, payload),
        ..ParsedHookAction::default()
    };
    match event {
        "SessionStart" => act.status = Some(TabStatus::Idle),
        "UserPromptSubmit" => {
            act.status = Some(TabStatus::Working);
            act.user_prompt = str_field(payload, &["prompt", "message"]);
        }
        "Stop" => {
            act.status = Some(TabStatus::Idle);
            act.turn_finished = true;
            act.assistant_text = str_field(
                payload,
                &["last_assistant_message", "final_text", "message"],
            );
        }
        _ => {}
    }
    act
}

fn parse_agy_hook(event: &str, payload: &Value) -> ParsedHookAction {
    let transcript_path = str_field(payload, &["transcript_path", "transcriptPath"]);
    let cli_session_id = str_field(
        payload,
        &[
            "session_id",
            "conversation_id",
            "conversationId",
            "sessionId",
        ],
    )
    .or_else(|| {
        transcript_path
            .as_deref()
            .and_then(|tp| extract_session_id_from_transcript(AgentDriverKind::Agy, tp))
    });
    let mut act = ParsedHookAction {
        cli_session_id,
        transcript_path,
        ..ParsedHookAction::default()
    };
    match event {
        "SessionStart" => act.status = Some(TabStatus::Idle),
        "PreInvocation" => {
            act.status = Some(TabStatus::Working);
            act.user_prompt = str_field(
                payload,
                &["lastUserInput", "prompt", "user_prompt", "message"],
            );
        }
        "PostInvocation" | "PreToolUse" | "PostToolUse" => {
            act.status = Some(TabStatus::Working);
        }
        "Notification" => {
            act.status = Some(TabStatus::WaitingInput);
            act.system_note = str_field(payload, &["message", "title", "notification_type"]);
        }
        "Stop" => {
            let fully_idle = payload
                .get("fullyIdle")
                .or_else(|| payload.get("fully_idle"))
                .and_then(Value::as_bool);
            // Antigravity encodes hook payloads via protojson (proto3), where default
            // boolean values (`fullyIdle: false`) may be omitted. When structured proto
            // stop fields are present without `fullyIdle: true`, keep the tab `Working`
            // until background tasks and subagents finish.
            let has_proto_stop_fields = payload.get("terminationReason").is_some()
                || payload.get("termination_reason").is_some()
                || payload.get("executionNum").is_some()
                || payload.get("execution_num").is_some()
                || payload.get("hookEventName").is_some()
                || payload.get("continuationActive").is_some()
                || payload.get("continuation_active").is_some();
            let still_busy = match fully_idle {
                Some(false) => true,
                Some(true) => false,
                None => has_proto_stop_fields,
            };
            if still_busy {
                act.status = Some(TabStatus::Working);
                act.turn_finished = false;
                act.agy_busy_stop = true;
            } else {
                act.status = Some(TabStatus::Idle);
                act.turn_finished = true;
                act.assistant_text = str_field(
                    payload,
                    &[
                        "last_assistant_message",
                        "final_text",
                        "response",
                        "message",
                    ],
                );
            }
        }
        _ => {}
    }
    act
}

fn parse_hrn_hook(event: &str, payload: &Value) -> ParsedHookAction {
    let data = payload.get("data").unwrap_or(payload);
    let effective_event = payload
        .get("event")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(event);
    let mut act = ParsedHookAction {
        cli_session_id: str_field(payload, &["session_id", "sessionId"])
            .or_else(|| str_field(data, &["session_id", "sessionId"])),
        transcript_path: str_field(payload, &["transcript_path", "transcriptPath"]),
        ..ParsedHookAction::default()
    };
    match effective_event {
        "session_start" | "SessionStart" => act.status = Some(TabStatus::Idle),
        "user_prompt" | "UserPromptSubmit" => {
            act.status = Some(TabStatus::Working);
            act.user_prompt = str_field(data, &["prompt", "text", "message"])
                .or_else(|| str_field(payload, &["prompt", "text"]));
        }
        "pre_tool" | "post_tool" => {
            act.status = Some(TabStatus::Working);
        }
        "Notification" | "waiting_input" => {
            act.status = Some(TabStatus::WaitingInput);
            act.system_note = str_field(data, &["message", "title", "notification_type"])
                .or_else(|| str_field(payload, &["message", "title", "notification_type"]));
        }
        "turn_end" | "Stop" => {
            act.status = Some(TabStatus::Idle);
            act.turn_finished = true;
            act.assistant_text = str_field(data, &["final_text", "last_assistant_message", "text"])
                .or_else(|| str_field(payload, &["final_text", "last_assistant_message"]));
            if let Some(err_msg) =
                str_field(data, &["error"]).or_else(|| str_field(payload, &["error"]))
            {
                act.system_note = Some(err_msg);
            }
        }
        _ => {}
    }
    act
}

/// Read the most recent assistant message from a native CLI JSONL transcript via
/// `hrn_edge_store::{JsonlTailer, TranscriptTailParser}` (used especially for `agy`, whose `Stop`
/// hook omits the assistant text and supplies `transcript_path` instead).
pub(crate) fn read_last_assistant_from_transcript(driver: &str, path: &Path) -> Option<String> {
    let source = TailSource::parse(driver)?;
    let mut tailer = JsonlTailer::new(PathBuf::from(path));
    let mut parser = TranscriptTailParser::new(source);
    let events = tailer.poll_events(&mut parser).ok()?;
    let mut last: Option<String> = None;
    for ev in events {
        if let TailEventKind::AssistantText { text } = ev.kind {
            let trimmed = text.trim();
            if !trimmed.is_empty() {
                last = Some(trimmed.to_owned());
            }
        }
    }
    last
}

fn is_root_session_start(event: &str, payload: &Value) -> bool {
    event == "SessionStart"
        && str_field(payload, &["source"])
            .is_some_and(|s| matches!(s.as_str(), "clear" | "compact" | "startup" | "resume"))
        && str_field(
            payload,
            &["agent_id", "subagent_id", "subagent_type", "agent_type"],
        )
        .is_none()
}

fn str_field(obj: &Value, keys: &[&str]) -> Option<String> {
    for key in keys {
        if let Some(s) = obj
            .get(*key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(s.to_owned());
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn agy_stop_respects_fully_idle_flag() {
        let busy = parse_hook_event(&HookIngestBody {
            driver: "agy".to_owned(),
            event: "Stop".to_owned(),
            payload: json!({"fullyIdle": false, "transcript_path": "/tmp/t.jsonl"}),
        });
        assert_eq!(busy.status, Some(TabStatus::Working));
        assert!(!busy.turn_finished);
        assert!(busy.agy_busy_stop);

        let idle = parse_hook_event(&HookIngestBody {
            driver: "agy".to_owned(),
            event: "Stop".to_owned(),
            payload: json!({"fullyIdle": true, "transcript_path": "/tmp/t.jsonl"}),
        });
        assert_eq!(idle.status, Some(TabStatus::Idle));
        assert!(idle.turn_finished);
        assert!(!idle.agy_busy_stop);
        assert_eq!(idle.transcript_path.as_deref(), Some("/tmp/t.jsonl"));

        // Proto3 Stop payload omitting `fullyIdle` (default `false`) while `terminationReason`
        // is present must stay `Working` so background subagents/tasks do not fire false idle.
        let proto_omitted = parse_hook_event(&HookIngestBody {
            driver: "agy".to_owned(),
            event: "Stop".to_owned(),
            payload: json!({
                "terminationReason": "NO_TOOL_CALL",
                "executionNum": 1,
                "transcript_path": "/tmp/t.jsonl"
            }),
        });
        assert_eq!(proto_omitted.status, Some(TabStatus::Working));
        assert!(!proto_omitted.turn_finished);

        let proto_idle = parse_hook_event(&HookIngestBody {
            driver: "agy".to_owned(),
            event: "Stop".to_owned(),
            payload: json!({
                "terminationReason": "NO_TOOL_CALL",
                "executionNum": 1,
                "fullyIdle": true,
                "last_assistant_message": "done"
            }),
        });
        assert_eq!(proto_idle.status, Some(TabStatus::Idle));
        assert!(proto_idle.turn_finished);
        assert_eq!(proto_idle.assistant_text.as_deref(), Some("done"));

        for ev in ["PreToolUse", "PostToolUse"] {
            let tool_ev = parse_hook_event(&HookIngestBody {
                driver: "agy".to_owned(),
                event: ev.to_owned(),
                payload: json!({}),
            });
            assert_eq!(tool_ev.status, Some(TabStatus::Working));
        }
    }

    #[test]
    fn hrn_native_mux_sink_turn_end_extracts_final_text() {
        let act = parse_hook_event(&HookIngestBody {
            driver: "hrn".to_owned(),
            event: "turn_end".to_owned(),
            payload: json!({
                "tab_id": "tab_1",
                "event": "turn_end",
                "session_id": "sess_1",
                "data": {"final_text": "All tests pass"}
            }),
        });
        assert_eq!(act.status, Some(TabStatus::Idle));
        assert!(act.turn_finished);
        assert_eq!(act.assistant_text.as_deref(), Some("All tests pass"));
    }

    #[test]
    fn agy_pre_invocation_extracts_last_user_input_and_hrn_prefers_payload_event() {
        let agy = parse_hook_event(&HookIngestBody {
            driver: "agy".to_owned(),
            event: "PreInvocation".to_owned(),
            payload: json!({"lastUserInput": "check tests", "conversationId": "c-1"}),
        });
        assert_eq!(agy.status, Some(TabStatus::Working));
        assert_eq!(agy.user_prompt.as_deref(), Some("check tests"));
        assert_eq!(agy.cli_session_id.as_deref(), Some("c-1"));

        let hrn = parse_hook_event(&HookIngestBody {
            driver: "hrn".to_owned(),
            event: "turn_end".to_owned(),
            payload: json!({"event": "session_start", "session_id": "s-2"}),
        });
        assert_eq!(hrn.status, Some(TabStatus::Idle));
        assert!(!hrn.turn_finished);
    }

    #[test]
    fn claude_subagent_start_and_stop_parse_passive_tier_b() {
        let start = parse_hook_event(&HookIngestBody {
            driver: "claude".to_owned(),
            event: "SubagentStart".to_owned(),
            payload: json!({"agent_id": "a1", "agent_type": "Explore", "description": "Find routes"}),
        });
        let info = start.passive_subagent_start.expect("passive start");
        assert_eq!(info.id, "a1");
        assert_eq!(info.role, "Explore");

        let stop = parse_hook_event(&HookIngestBody {
            driver: "claude".to_owned(),
            event: "SubagentStop".to_owned(),
            payload: json!({"agent_id": "a1", "last_assistant_message": "Found 3 routes"}),
        });
        assert_eq!(
            stop.passive_subagent_stop,
            Some(("a1".to_owned(), Some("Found 3 routes".to_owned())))
        );
    }

    #[test]
    fn read_last_assistant_from_agy_transcript_uses_jsonl_tailer() {
        let path = std::env::temp_dir().join(format!(
            "hrn-mux-agy-transcript-{}.jsonl",
            std::process::id()
        ));
        let lines = concat!(
            r#"{"type":"user","text":"hello"}"#,
            "\n",
            r#"{"type":"assistant","text":"first reply"}"#,
            "\n",
            r#"{"type":"assistant","text":"final answer 42"}"#,
            "\n"
        );
        std::fs::write(&path, lines).expect("write transcript");
        let text = read_last_assistant_from_transcript("agy", &path);
        let _ = std::fs::remove_file(&path);
        assert_eq!(text.as_deref(), Some("final answer 42"));
    }

    #[test]
    fn claude_notification_classifies_idle_prompt_vs_actionable_prompts() {
        let idle = parse_hook_event(&HookIngestBody {
            driver: "claude".to_owned(),
            event: "Notification".to_owned(),
            payload: json!({
                "session_id": "sess-idle",
                "notification_type": "idle_prompt",
                "message": "Claude is waiting for your input"
            }),
        });
        assert_eq!(idle.status, Some(TabStatus::Idle));
        assert_eq!(idle.system_note, None);
        assert!(!idle.turn_finished);
        assert_eq!(idle.cli_session_id.as_deref(), Some("sess-idle"));

        let auth = parse_hook_event(&HookIngestBody {
            driver: "claude".to_owned(),
            event: "Notification".to_owned(),
            payload: json!({
                "notification_type": "auth_success",
                "message": "Authenticated"
            }),
        });
        assert_eq!(auth.status, None);
        assert_eq!(auth.system_note, None);

        let perm = parse_hook_event(&HookIngestBody {
            driver: "claude".to_owned(),
            event: "Notification".to_owned(),
            payload: json!({
                "notification_type": "permission_prompt",
                "message": "Claude needs your permission to use Bash"
            }),
        });
        assert_eq!(perm.status, Some(TabStatus::WaitingInput));
        assert_eq!(
            perm.system_note.as_deref(),
            Some("Claude needs your permission to use Bash")
        );

        let elicit = parse_hook_event(&HookIngestBody {
            driver: "claude".to_owned(),
            event: "Notification".to_owned(),
            payload: json!({
                "notification_type": "elicitation_dialog",
                "title": "Select workspace"
            }),
        });
        assert_eq!(elicit.status, Some(TabStatus::WaitingInput));
        assert_eq!(elicit.system_note.as_deref(), Some("Select workspace"));

        let legacy_idle = parse_hook_event(&HookIngestBody {
            driver: "claude".to_owned(),
            event: "Notification".to_owned(),
            payload: json!({
                "message": "Claude is waiting for your input"
            }),
        });
        assert_eq!(legacy_idle.status, Some(TabStatus::Idle));
        assert_eq!(legacy_idle.system_note, None);

        let generic = parse_hook_event(&HookIngestBody {
            driver: "claude".to_owned(),
            event: "Notification".to_owned(),
            payload: json!({
                "message": "Manual confirmation required"
            }),
        });
        assert_eq!(generic.status, Some(TabStatus::WaitingInput));
        assert_eq!(
            generic.system_note.as_deref(),
            Some("Manual confirmation required")
        );
    }

    #[test]
    fn hooks_extract_session_uuid_from_transcript_path_when_id_missing() {
        let agy_uuid = "11111111-2222-3333-4444-555555555555";
        let agy = parse_hook_event(&HookIngestBody {
            driver: "agy".to_owned(),
            event: "AfterAgent".to_owned(),
            payload: json!({
                "transcript_path": format!("C:\\Users\\dev\\.gemini\\antigravity-cli\\brain\\{agy_uuid}\\.system_generated\\logs\\transcript.jsonl")
            }),
        });
        assert_eq!(agy.cli_session_id.as_deref(), Some(agy_uuid));

        let claude_uuid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
        let claude = parse_hook_event(&HookIngestBody {
            driver: "claude".to_owned(),
            event: "Stop".to_owned(),
            payload: json!({
                "transcript_path": format!("/tmp/projects/demo/{claude_uuid}.jsonl")
            }),
        });
        assert_eq!(claude.cli_session_id.as_deref(), Some(claude_uuid));
    }
}
