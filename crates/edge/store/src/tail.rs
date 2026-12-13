//! Read-only incremental transcript tailing for external CLI sessions (Channel 2).
//!
//! Provides:
//! - [`readonly_immutable_uri`]: builds a strictly read-only, immutable `SQLite` URI
//!   (`?mode=ro&immutable=1`) shared across read-only store inspection and Codex discovery.
//! - Incremental line-by-line JSONL parsers ([`ClaudeTailParser`], [`CodexTailParser`],
//!   [`AgyTailParser`], and unified [`TranscriptTailParser`]) emitting normalized [`TailEvent`]s
//!   while reusing the shared Claude and Codex parsing primitives in [`crate::import`].
//! - [`JsonlTailer`]: lightweight, read-only byte-offset file tailer that handles partial
//!   trailing lines across polls and file truncation without locking or mutating source files.

use crate::import::claude_parse::{
    extract_tool_result_content, extract_user_text, is_assistant_entry, is_skipped, is_user_entry,
    map_stop_reason, parse_assistant_content, parse_claude_usage,
};
use crate::import::codex::{
    extract_codex_text, extract_reasoning_text, parse_codex_usage, str_field,
};
use crate::import::io::parse_timestamp_ms;
use hrn_kernel::{FinishReason, HrnError, Result, Usage};
use serde_json::Value;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::{self, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

/// Default per-line byte ceiling enforced by [`JsonlTailer`] (8 MiB).
pub const DEFAULT_MAX_TAIL_LINE_BYTES: usize = 8 * 1024 * 1024;
/// Bounded read chunk size per poll loop iteration (64 KiB).
const READ_CHUNK_BYTES: usize = 64 * 1024;
/// Bytes before the read offset kept to notice a file rewritten in place to a longer length.
const REWRITE_PROBE_BYTES: usize = 64;

/// Build a strictly read-only + immutable `SQLite` URI (`?mode=ro&immutable=1`) so opening an
/// external or dry-run database never creates `-wal`/`-shm` sidecars or touches file timestamps.
#[must_use]
pub fn readonly_immutable_uri(path: &Path) -> String {
    let raw = path.to_string_lossy();
    let stripped = raw.strip_prefix(r"\\?\").unwrap_or(&raw);
    let slashes = stripped.replace('\\', "/");
    let mut encoded = String::with_capacity(slashes.len() + 32);
    if slashes.starts_with('/') {
        encoded.push_str("file:");
    } else {
        encoded.push_str("file:///");
    }
    for byte in slashes.bytes() {
        match byte {
            b'%' | b'?' | b'#' | b' ' | 0x00..=0x1F | 0x7F..=0xFF => {
                let _ = write!(encoded, "%{byte:02X}");
            }
            _ => encoded.push(char::from(byte)),
        }
    }
    encoded.push_str("?mode=ro&immutable=1");
    encoded
}

/// External CLI transcript dialect supported for incremental Channel 2 tailing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TailSource {
    /// Claude Code session JSONL (`<uuid>.jsonl`).
    Claude,
    /// OpenAI Codex CLI rollout JSONL (`rollout-*.jsonl`).
    Codex,
    /// Antigravity (`agy`) transcript JSONL (`transcript_full.jsonl` / `transcript.jsonl`).
    Agy,
}

impl TailSource {
    /// Lowercase canonical identifier (`"claude"`, `"codex"`, or `"agy"`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Codex => "codex",
            Self::Agy => "agy",
        }
    }

    /// Parse a tail source identifier (case-insensitive).
    #[must_use]
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "claude" | "claude-code" => Some(Self::Claude),
            "codex" => Some(Self::Codex),
            "agy" | "antigravity" => Some(Self::Agy),
            _ => None,
        }
    }
}

/// One normalized event extracted incrementally from a transcript JSONL line.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TailEvent {
    /// Transcript source dialect that emitted this event.
    pub source: TailSource,
    /// Optional Unix millisecond timestamp parsed from the record.
    pub timestamp_ms: Option<i64>,
    /// Normalized event payload.
    pub kind: TailEventKind,
}

/// Normalized event payload emitted by transcript tail parsers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TailEventKind {
    /// User prompt or follow-up message.
    UserPrompt {
        /// Prompt text.
        text: String,
    },
    /// Assistant textual response or streamed text block.
    AssistantText {
        /// Assistant response text.
        text: String,
    },
    /// Model reasoning / thinking text.
    Thinking {
        /// Thinking or reasoning summary text.
        text: String,
    },
    /// Non-conversational progress, status, or compaction notice.
    Status {
        /// Human-readable status text.
        message: String,
    },
    /// Tool invocation requested by the model.
    ToolCallStart {
        /// Tool call correlation identifier (empty if omitted by source).
        id: String,
        /// Tool name.
        name: String,
        /// Serialized JSON or raw argument string.
        arguments: String,
    },
    /// Tool execution output returned to the model.
    ToolCallResult {
        /// Tool call correlation identifier.
        id: String,
        /// Tool name (resolved from prior [`Self::ToolCallStart`] when omitted by source).
        name: Option<String>,
        /// Serialized or textual tool output.
        output: String,
        /// Whether the tool call ended in an error state.
        is_error: bool,
    },
    /// Token usage sample for a turn or step.
    Usage {
        /// Model identifier associated with this usage sample, if known.
        model: Option<String>,
        /// Normalized token usage counts.
        usage: Usage,
    },
    /// Turn lifecycle or finish-reason telemetry.
    TurnTelemetry {
        /// Normalized finish/stop reason, if present.
        finish_reason: Option<FinishReason>,
        /// Active model identifier, if present.
        model: Option<String>,
        /// Source-specific status/event tag (e.g. `"task_complete"`, `"turn_aborted"`).
        status: Option<String>,
        /// Optional turn identifier.
        turn_id: Option<String>,
        /// Optional turn duration in milliseconds.
        duration_ms: Option<u64>,
    },
}

/// Unified incremental JSONL parser dispatching across [`TailSource`] formats.
#[derive(Debug)]
pub enum TranscriptTailParser {
    /// Claude Code JSONL tail parser.
    Claude(ClaudeTailParser),
    /// Codex CLI rollout JSONL tail parser.
    Codex(CodexTailParser),
    /// Antigravity (`agy`) JSONL tail parser.
    Agy(AgyTailParser),
}

impl TranscriptTailParser {
    /// Create a new parser for `source`.
    #[must_use]
    pub fn new(source: TailSource) -> Self {
        match source {
            TailSource::Claude => Self::Claude(ClaudeTailParser::new()),
            TailSource::Codex => Self::Codex(CodexTailParser::new()),
            TailSource::Agy => Self::Agy(AgyTailParser::new()),
        }
    }

    /// Return the configured [`TailSource`].
    #[must_use]
    pub const fn source(&self) -> TailSource {
        match self {
            Self::Claude(_) => TailSource::Claude,
            Self::Codex(_) => TailSource::Codex,
            Self::Agy(_) => TailSource::Agy,
        }
    }

    /// Parse one raw JSONL line into zero or more normalized [`TailEvent`]s.
    /// Blank, non-JSON, non-object, and unrecognized lines are gracefully ignored.
    pub fn parse_line(&mut self, line: &str) -> Vec<TailEvent> {
        match self {
            Self::Claude(p) => p.parse_line(line),
            Self::Codex(p) => p.parse_line(line),
            Self::Agy(p) => p.parse_line(line),
        }
    }

    /// Parse one already-decoded JSON object into zero or more normalized [`TailEvent`]s.
    pub fn parse_value(&mut self, val: &Value) -> Vec<TailEvent> {
        match self {
            Self::Claude(p) => p.parse_value(val),
            Self::Codex(p) => p.parse_value(val),
            Self::Agy(p) => p.parse_value(val),
        }
    }
}

/// Incremental JSONL parser for Claude Code transcripts, backed by the internal `claude_parse` helper.
#[derive(Debug, Default)]
pub struct ClaudeTailParser {
    tool_names: HashMap<String, String>,
}

impl ClaudeTailParser {
    /// Create a fresh Claude Code tail parser.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Parse one Claude Code JSONL line into normalized [`TailEvent`]s.
    pub fn parse_line(&mut self, line: &str) -> Vec<TailEvent> {
        let Some(val) = parse_json_object(line) else {
            return Vec::new();
        };
        self.parse_value(&val)
    }

    /// Parse one decoded Claude Code JSON record into normalized [`TailEvent`]s.
    pub fn parse_value(&mut self, val: &Value) -> Vec<TailEvent> {
        if !val.is_object() || is_skipped(val) {
            return Vec::new();
        }
        let ts = val.get("timestamp").and_then(parse_timestamp_ms);
        let mut events = Vec::new();

        if is_user_entry(val) {
            self.parse_user_record(val, ts, &mut events);
            return events;
        }
        if is_assistant_entry(val) {
            self.parse_assistant_record(val, ts, &mut events);
            return events;
        }
        if matches!(
            val.get("type").and_then(Value::as_str),
            Some("progress" | "system")
        ) && let Some(msg) = extract_status_text(val)
        {
            events.push(make_event(
                TailSource::Claude,
                ts,
                TailEventKind::Status { message: msg },
            ));
        }
        events
    }

    fn parse_user_record(&self, val: &Value, ts: Option<i64>, events: &mut Vec<TailEvent>) {
        let text = extract_user_text(val);
        if !text.trim().is_empty() {
            events.push(make_event(
                TailSource::Claude,
                ts,
                TailEventKind::UserPrompt { text },
            ));
        }
        if let Some(blocks) = val
            .get("message")
            .and_then(|m| m.get("content"))
            .and_then(Value::as_array)
        {
            for block in blocks {
                if block.get("type").and_then(Value::as_str) != Some("tool_result") {
                    continue;
                }
                let id = block
                    .get("tool_use_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                let name = self.tool_names.get(&id).cloned();
                let output = extract_tool_result_content(block.get("content"));
                let is_error = block
                    .get("is_error")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                events.push(make_event(
                    TailSource::Claude,
                    ts,
                    TailEventKind::ToolCallResult {
                        id,
                        name,
                        output,
                        is_error,
                    },
                ));
            }
        }
    }

    fn parse_assistant_record(
        &mut self,
        val: &Value,
        ts: Option<i64>,
        events: &mut Vec<TailEvent>,
    ) {
        let msg = val.get("message");
        let model = msg
            .and_then(|m| m.get("model"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let model_ref = model.as_deref().unwrap_or("claude");
        let (text, reasoning, _blocks, calls) = parse_assistant_content(
            msg.and_then(|m| m.get("content")),
            model_ref,
            &mut self.tool_names,
        );
        if let Some(thought) = reasoning
            && !thought.is_empty()
        {
            events.push(make_event(
                TailSource::Claude,
                ts,
                TailEventKind::Thinking { text: thought },
            ));
        }
        if !text.is_empty() {
            events.push(make_event(
                TailSource::Claude,
                ts,
                TailEventKind::AssistantText { text },
            ));
        }
        for call in calls {
            events.push(make_event(
                TailSource::Claude,
                ts,
                TailEventKind::ToolCallStart {
                    id: call.id,
                    name: call.name,
                    arguments: call.arguments,
                },
            ));
        }
        if let Some(usage) = parse_claude_usage(msg.and_then(|m| m.get("usage"))) {
            events.push(make_event(
                TailSource::Claude,
                ts,
                TailEventKind::Usage {
                    model: model.clone(),
                    usage,
                },
            ));
        }
        if let Some(stop_raw) = msg
            .and_then(|m| m.get("stop_reason"))
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
        {
            events.push(make_event(
                TailSource::Claude,
                ts,
                TailEventKind::TurnTelemetry {
                    finish_reason: Some(map_stop_reason(stop_raw)),
                    model,
                    status: Some(stop_raw.to_owned()),
                    turn_id: str_field(val, "requestId")
                        .or_else(|| msg.and_then(|m| str_field(m, "id"))),
                    duration_ms: val.get("durationMs").and_then(Value::as_u64),
                },
            ));
        }
    }
}

/// Incremental JSONL parser for Codex CLI rollout transcripts, backed by the internal `codex` parser.
#[derive(Debug, Default)]
pub struct CodexTailParser {
    current_model: Option<String>,
    tool_names: HashMap<String, String>,
    call_seq: usize,
}

impl CodexTailParser {
    /// Create a fresh Codex rollout tail parser.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Parse one Codex rollout JSONL line into normalized [`TailEvent`]s.
    pub fn parse_line(&mut self, line: &str) -> Vec<TailEvent> {
        let Some(val) = parse_json_object(line) else {
            return Vec::new();
        };
        self.parse_value(&val)
    }

    /// Parse one decoded Codex JSON record into normalized [`TailEvent`]s.
    pub fn parse_value(&mut self, val: &Value) -> Vec<TailEvent> {
        if !val.is_object() {
            return Vec::new();
        }
        let ts = val.get("timestamp").and_then(parse_timestamp_ms);
        let kind = val.get("type").and_then(Value::as_str).unwrap_or("");
        let payload = val.get("payload").unwrap_or(val);
        let mut events = Vec::new();

        match kind {
            "session_meta" => {
                if self.current_model.is_none() {
                    self.current_model = str_field(payload, "model");
                }
            }
            "turn_context" => {
                if let Some(model) = str_field(payload, "model") {
                    self.current_model = Some(model);
                }
                events.push(make_event(
                    TailSource::Codex,
                    ts,
                    TailEventKind::TurnTelemetry {
                        finish_reason: None,
                        model: self.current_model.clone(),
                        status: Some("turn_context".to_owned()),
                        turn_id: str_field(payload, "turn_id"),
                        duration_ms: None,
                    },
                ));
            }
            "compacted" => {
                let message = str_field(payload, "message")
                    .or_else(|| str_field(payload, "summary"))
                    .unwrap_or_else(|| "context compacted".to_owned());
                events.push(make_event(
                    TailSource::Codex,
                    ts,
                    TailEventKind::Status { message },
                ));
            }
            "response_item" => self.parse_response_item(payload, ts, &mut events),
            "event_msg" => self.parse_event_msg(payload, ts, &mut events),
            _ => {}
        }
        events
    }

    fn parse_response_item(
        &mut self,
        payload: &Value,
        ts: Option<i64>,
        events: &mut Vec<TailEvent>,
    ) {
        match payload.get("type").and_then(Value::as_str).unwrap_or("") {
            "message" => {
                let role = payload.get("role").and_then(Value::as_str).unwrap_or("");
                let text = extract_codex_text(payload.get("content"));
                if text.trim().is_empty() {
                    return;
                }
                match role {
                    "user" => events.push(make_event(
                        TailSource::Codex,
                        ts,
                        TailEventKind::UserPrompt { text },
                    )),
                    "assistant" => events.push(make_event(
                        TailSource::Codex,
                        ts,
                        TailEventKind::AssistantText { text },
                    )),
                    _ => {}
                }
            }
            "reasoning" => {
                let text = extract_reasoning_text(payload);
                if !text.is_empty() {
                    events.push(make_event(
                        TailSource::Codex,
                        ts,
                        TailEventKind::Thinking { text },
                    ));
                }
            }
            "function_call" | "custom_tool_call" => {
                self.call_seq += 1;
                let id = str_field(payload, "call_id")
                    .or_else(|| str_field(payload, "id"))
                    .unwrap_or_else(|| format!("call_{}", self.call_seq));
                let name = str_field(payload, "name").unwrap_or_else(|| "tool".to_owned());
                let arguments =
                    encode_args(payload.get("arguments").or_else(|| payload.get("input")));
                self.tool_names.insert(id.clone(), name.clone());
                events.push(make_event(
                    TailSource::Codex,
                    ts,
                    TailEventKind::ToolCallStart {
                        id,
                        name,
                        arguments,
                    },
                ));
            }
            "function_call_output" | "custom_tool_call_output" => {
                let id = str_field(payload, "call_id")
                    .or_else(|| str_field(payload, "id"))
                    .unwrap_or_default();
                let name = self.tool_names.get(&id).cloned();
                let output = encode_output(payload.get("output"));
                let is_error = payload
                    .get("is_error")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                events.push(make_event(
                    TailSource::Codex,
                    ts,
                    TailEventKind::ToolCallResult {
                        id,
                        name,
                        output,
                        is_error,
                    },
                ));
            }
            _ => {}
        }
    }

    fn parse_event_msg(&mut self, payload: &Value, ts: Option<i64>, events: &mut Vec<TailEvent>) {
        match payload.get("type").and_then(Value::as_str).unwrap_or("") {
            "user_message" => {
                if let Some(text) = str_field(payload, "message") {
                    events.push(make_event(
                        TailSource::Codex,
                        ts,
                        TailEventKind::UserPrompt { text },
                    ));
                }
            }
            "agent_message" => {
                if let Some(text) = str_field(payload, "message") {
                    events.push(make_event(
                        TailSource::Codex,
                        ts,
                        TailEventKind::AssistantText { text },
                    ));
                }
            }
            "agent_reasoning" => {
                if let Some(text) =
                    str_field(payload, "text").or_else(|| str_field(payload, "message"))
                {
                    events.push(make_event(
                        TailSource::Codex,
                        ts,
                        TailEventKind::Thinking { text },
                    ));
                }
            }
            "token_count" => {
                if let Some(usage) = parse_codex_usage(payload) {
                    events.push(make_event(
                        TailSource::Codex,
                        ts,
                        TailEventKind::Usage {
                            model: self.current_model.clone(),
                            usage,
                        },
                    ));
                }
            }
            "context_compacted" => {
                let message =
                    str_field(payload, "message").unwrap_or_else(|| "context compacted".to_owned());
                events.push(make_event(
                    TailSource::Codex,
                    ts,
                    TailEventKind::Status { message },
                ));
            }
            status @ ("task_started" | "task_complete" | "turn_aborted") => {
                let finish_reason = match status {
                    "task_complete" => Some(FinishReason::Stop),
                    "turn_aborted" => Some(FinishReason::Aborted),
                    _ => None,
                };
                events.push(make_event(
                    TailSource::Codex,
                    ts,
                    TailEventKind::TurnTelemetry {
                        finish_reason,
                        model: self.current_model.clone(),
                        status: Some(status.to_owned()),
                        turn_id: str_field(payload, "turn_id"),
                        duration_ms: payload.get("duration_ms").and_then(Value::as_u64),
                    },
                ));
            }
            _ => {}
        }
    }
}

/// Incremental JSONL parser for Antigravity (`agy`) transcripts (`transcript_full.jsonl` and
/// compact `transcript.jsonl`). Gracefully ignores unknown fields and unrecognized lines.
#[derive(Debug, Default)]
pub struct AgyTailParser {
    current_model: Option<String>,
    tool_names: HashMap<String, String>,
    call_seq: usize,
}

impl AgyTailParser {
    /// Create a fresh Antigravity (`agy`) transcript tail parser.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Parse one Antigravity JSONL line into normalized [`TailEvent`]s.
    pub fn parse_line(&mut self, line: &str) -> Vec<TailEvent> {
        let Some(val) = parse_json_object(line) else {
            return Vec::new();
        };
        self.parse_value(&val)
    }

    /// Parse one decoded Antigravity JSON record into normalized [`TailEvent`]s.
    pub fn parse_value(&mut self, val: &Value) -> Vec<TailEvent> {
        if !val.is_object() {
            return Vec::new();
        }
        let ts = extract_agy_timestamp(val);
        let body = val
            .get("payload")
            .or_else(|| val.get("data"))
            .or_else(|| val.get("message"))
            .filter(|v| v.is_object())
            .unwrap_or(val);
        if let Some(model) = extract_agy_model(val).or_else(|| extract_agy_model(body)) {
            self.current_model = Some(model);
        }

        let tag = agy_record_tag(val, body);
        let mut events = Vec::new();
        match tag.as_deref() {
            Some("user" | "user_message" | "user_input" | "prompt") => {
                self.parse_agy_user(val, body, ts, &mut events);
            }
            Some(
                "assistant" | "assistant_message" | "model" | "model_response" | "planner_response"
                | "response",
            ) => {
                self.parse_agy_assistant(val, body, ts, &mut events);
            }
            Some("thinking" | "thought" | "reasoning") => {
                if let Some(text) = extract_agy_text(body).or_else(|| extract_agy_text(val)) {
                    events.push(make_event(
                        TailSource::Agy,
                        ts,
                        TailEventKind::Thinking { text },
                    ));
                }
            }
            Some("status" | "planner_status" | "progress" | "system" | "notify" | "step") => {
                if let Some(message) =
                    extract_status_text(body).or_else(|| extract_status_text(val))
                {
                    events.push(make_event(
                        TailSource::Agy,
                        ts,
                        TailEventKind::Status { message },
                    ));
                }
            }
            Some("tool_call" | "tool_use" | "tool_call_start" | "function_call") => {
                self.push_agy_tool_call(body, ts, &mut events);
            }
            Some(
                "tool_result" | "tool_response" | "tool_call_result" | "function_response" | "tool",
            ) => {
                self.push_agy_tool_result(body, ts, &mut events);
            }
            Some(
                "usage" | "token_usage" | "telemetry" | "turn_complete" | "turn_end" | "turn_start"
                | "turn_telemetry" | "metrics",
            ) => {
                self.push_agy_usage_and_telemetry(val, body, tag.as_deref(), ts, &mut events);
            }
            _ => {
                // Fallback: emit usage/telemetry if an unknown record still carries token or turn
                // metadata; otherwise gracefully ignore it.
                self.push_agy_usage_and_telemetry(val, body, None, ts, &mut events);
            }
        }
        events
    }

    fn parse_agy_user(
        &mut self,
        outer: &Value,
        body: &Value,
        ts: Option<i64>,
        events: &mut Vec<TailEvent>,
    ) {
        if let Some(parts) = body
            .get("parts")
            .or_else(|| body.get("content"))
            .and_then(Value::as_array)
        {
            self.parse_agy_parts(parts, true, ts, events);
            return;
        }
        if let Some(text) = extract_agy_text(body).or_else(|| extract_agy_text(outer)) {
            events.push(make_event(
                TailSource::Agy,
                ts,
                TailEventKind::UserPrompt { text },
            ));
        }
    }

    fn parse_agy_assistant(
        &mut self,
        outer: &Value,
        body: &Value,
        ts: Option<i64>,
        events: &mut Vec<TailEvent>,
    ) {
        if let Some(thought) = str_field(body, "thinking")
            .or_else(|| str_field(body, "reasoning"))
            .or_else(|| str_field(body, "thought"))
        {
            events.push(make_event(
                TailSource::Agy,
                ts,
                TailEventKind::Thinking { text: thought },
            ));
        }
        if let Some(parts) = body
            .get("parts")
            .or_else(|| body.get("blocks"))
            .or_else(|| body.get("content"))
            .and_then(Value::as_array)
        {
            self.parse_agy_parts(parts, false, ts, events);
        } else if let Some(text) = extract_agy_text(body).or_else(|| extract_agy_text(outer)) {
            events.push(make_event(
                TailSource::Agy,
                ts,
                TailEventKind::AssistantText { text },
            ));
        }
        if let Some(calls) = body
            .get("tool_calls")
            .or_else(|| body.get("toolCalls"))
            .or_else(|| outer.get("tool_calls"))
            .or_else(|| outer.get("toolCalls"))
            .and_then(Value::as_array)
        {
            for call in calls {
                self.push_agy_tool_call(call, ts, events);
            }
        }
        self.push_agy_usage_and_telemetry(outer, body, None, ts, events);
    }

    fn parse_agy_parts(
        &mut self,
        parts: &[Value],
        is_user: bool,
        ts: Option<i64>,
        events: &mut Vec<TailEvent>,
    ) {
        let mut texts = Vec::new();
        let mut thoughts = Vec::new();
        for part in parts {
            if let Some(s) = part.as_str() {
                if !s.trim().is_empty() {
                    texts.push(s.to_owned());
                }
                continue;
            }
            if let Some(fc) = part
                .get("functionCall")
                .or_else(|| part.get("function_call"))
            {
                self.push_agy_tool_call(fc, ts, events);
                continue;
            }
            if let Some(fr) = part
                .get("functionResponse")
                .or_else(|| part.get("function_response"))
            {
                self.push_agy_tool_result(fr, ts, events);
                continue;
            }
            let part_kind = part
                .get("type")
                .and_then(Value::as_str)
                .map(str::to_ascii_lowercase);
            match part_kind.as_deref() {
                Some("thinking" | "thought" | "reasoning") => {
                    if let Some(t) = str_field(part, "thinking")
                        .or_else(|| str_field(part, "thought"))
                        .or_else(|| str_field(part, "text"))
                    {
                        thoughts.push(t);
                    }
                }
                Some("tool_use" | "tool_call" | "function_call") => {
                    self.push_agy_tool_call(part, ts, events);
                }
                Some("tool_result" | "tool_response" | "function_response") => {
                    self.push_agy_tool_result(part, ts, events);
                }
                Some("status") => {
                    if let Some(m) = extract_status_text(part) {
                        events.push(make_event(
                            TailSource::Agy,
                            ts,
                            TailEventKind::Status { message: m },
                        ));
                    }
                }
                _ => {
                    let is_thought = part
                        .get("thought")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    if let Some(t) = str_field(part, "text") {
                        if is_thought {
                            thoughts.push(t);
                        } else {
                            texts.push(t);
                        }
                    }
                }
            }
        }
        if !thoughts.is_empty() {
            events.push(make_event(
                TailSource::Agy,
                ts,
                TailEventKind::Thinking {
                    text: thoughts.join("\n"),
                },
            ));
        }
        if !texts.is_empty() {
            let joined = texts.join("\n");
            let kind = if is_user {
                TailEventKind::UserPrompt { text: joined }
            } else {
                TailEventKind::AssistantText { text: joined }
            };
            events.push(make_event(TailSource::Agy, ts, kind));
        }
    }

    fn push_agy_tool_call(&mut self, obj: &Value, ts: Option<i64>, events: &mut Vec<TailEvent>) {
        let inner = obj.get("function").filter(|v| v.is_object()).unwrap_or(obj);
        self.call_seq += 1;
        let id = str_field(obj, "id")
            .or_else(|| str_field(obj, "call_id"))
            .or_else(|| str_field(obj, "callId"))
            .or_else(|| str_field(obj, "tool_call_id"))
            .unwrap_or_else(|| format!("agy_call_{}", self.call_seq));
        let name = str_field(inner, "name")
            .or_else(|| str_field(obj, "tool"))
            .or_else(|| str_field(obj, "tool_name"))
            .unwrap_or_else(|| "tool".to_owned());
        let arguments = encode_args(
            inner
                .get("args")
                .or_else(|| inner.get("arguments"))
                .or_else(|| inner.get("input"))
                .or_else(|| obj.get("args"))
                .or_else(|| obj.get("arguments"))
                .or_else(|| obj.get("input")),
        );
        self.tool_names.insert(id.clone(), name.clone());
        events.push(make_event(
            TailSource::Agy,
            ts,
            TailEventKind::ToolCallStart {
                id,
                name,
                arguments,
            },
        ));
    }

    fn push_agy_tool_result(&self, obj: &Value, ts: Option<i64>, events: &mut Vec<TailEvent>) {
        let id = str_field(obj, "tool_call_id")
            .or_else(|| str_field(obj, "tool_use_id"))
            .or_else(|| str_field(obj, "call_id"))
            .or_else(|| str_field(obj, "callId"))
            .or_else(|| str_field(obj, "id"))
            .unwrap_or_default();
        let name = str_field(obj, "name")
            .or_else(|| str_field(obj, "tool"))
            .or_else(|| str_field(obj, "tool_name"))
            .or_else(|| self.tool_names.get(&id).cloned());
        let output = encode_output(
            obj.get("output")
                .or_else(|| obj.get("response"))
                .or_else(|| obj.get("result"))
                .or_else(|| obj.get("content")),
        );
        let is_error = obj
            .get("is_error")
            .or_else(|| obj.get("isError"))
            .and_then(Value::as_bool)
            .unwrap_or_else(|| {
                obj.get("error").is_some_and(|e| match e {
                    Value::Null | Value::Bool(false) => false,
                    Value::String(s) => !s.trim().is_empty(),
                    _ => true,
                })
            });
        events.push(make_event(
            TailSource::Agy,
            ts,
            TailEventKind::ToolCallResult {
                id,
                name,
                output,
                is_error,
            },
        ));
    }

    fn push_agy_usage_and_telemetry(
        &self,
        outer: &Value,
        body: &Value,
        tag: Option<&str>,
        ts: Option<i64>,
        events: &mut Vec<TailEvent>,
    ) {
        if let Some(usage) = parse_agy_usage(body).or_else(|| parse_agy_usage(outer)) {
            events.push(make_event(
                TailSource::Agy,
                ts,
                TailEventKind::Usage {
                    model: self.current_model.clone(),
                    usage,
                },
            ));
        }
        let finish_raw = str_field(body, "finish_reason")
            .or_else(|| str_field(body, "finishReason"))
            .or_else(|| str_field(body, "stop_reason"))
            .or_else(|| str_field(outer, "finish_reason"))
            .or_else(|| str_field(outer, "finishReason"));
        let finish_reason = finish_raw.as_deref().map(FinishReason::from_wire);
        let turn_id = str_field(body, "turn_id")
            .or_else(|| str_field(body, "turnId"))
            .or_else(|| str_field(outer, "turn_id"))
            .or_else(|| str_field(outer, "turnId"));
        let duration_ms = body
            .get("duration_ms")
            .or_else(|| body.get("durationMs"))
            .or_else(|| outer.get("duration_ms"))
            .or_else(|| outer.get("durationMs"))
            .and_then(Value::as_u64);
        let status = str_field(body, "status")
            .or_else(|| str_field(outer, "status"))
            .or_else(|| tag.map(str::to_owned));

        if finish_reason.is_some()
            || duration_ms.is_some()
            || (tag.is_some() && (turn_id.is_some() || status.is_some()))
        {
            events.push(make_event(
                TailSource::Agy,
                ts,
                TailEventKind::TurnTelemetry {
                    finish_reason,
                    model: self.current_model.clone(),
                    status,
                    turn_id,
                    duration_ms,
                },
            ));
        }
    }
}

/// Lightweight read-only JSONL file tailer tracking byte offsets and incomplete trailing lines
/// across polls without locking, mutating, or truncating the source file.
#[derive(Debug)]
pub struct JsonlTailer {
    path: PathBuf,
    offset: u64,
    partial: Vec<u8>,
    discarding_overlong: bool,
    max_line_bytes: usize,
    /// Last bytes read, ending at `offset`.
    probe: Vec<u8>,
}

impl JsonlTailer {
    /// Create a tailer for `path` starting at byte offset `0`.
    #[must_use]
    pub fn new(path: PathBuf) -> Self {
        Self {
            path,
            offset: 0,
            partial: Vec::new(),
            discarding_overlong: false,
            max_line_bytes: DEFAULT_MAX_TAIL_LINE_BYTES,
            probe: Vec::new(),
        }
    }

    /// Create a tailer for `path` resuming at byte `offset`, which should sit on a line boundary
    /// (as returned by [`Self::committed_offset`]).
    #[must_use]
    pub fn with_offset(path: PathBuf, offset: u64) -> Self {
        Self {
            offset,
            ..Self::new(path)
        }
    }

    /// Byte offset just past the last complete line returned so far (excludes a buffered partial
    /// trailing line), suitable for persisting and passing back to [`Self::with_offset`].
    #[must_use]
    pub fn committed_offset(&self) -> u64 {
        if self.discarding_overlong {
            return self.offset;
        }
        self.offset
            .saturating_sub(u64::try_from(self.partial.len()).unwrap_or(u64::MAX))
    }

    /// Override the maximum buffered byte length for a single line.
    #[must_use]
    pub const fn with_max_line_bytes(mut self, max_line_bytes: usize) -> Self {
        self.max_line_bytes = max_line_bytes;
        self
    }

    /// Path being tailed.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Current read byte offset in the file.
    #[must_use]
    pub const fn offset(&self) -> u64 {
        self.offset
    }

    /// Returns `true` if a partial line (not yet terminated by `\n`) is currently buffered.
    #[must_use]
    pub fn has_partial(&self) -> bool {
        !self.partial.is_empty()
    }

    /// Reset the cursor back to byte offset `0` and clear any buffered partial line.
    pub fn reset(&mut self) {
        self.offset = 0;
        self.partial.clear();
        self.discarding_overlong = false;
        self.probe.clear();
    }

    /// Poll for newly appended complete lines since the previous call.
    ///
    /// - Returns `Ok(Vec::new())` if the file does not yet exist or has no new bytes.
    /// - Resets automatically to offset `0` if the file shrank (rotation/truncation), or grew but
    ///   no longer holds the bytes last read just before the offset (rewritten in place).
    /// - Buffers incomplete trailing lines without `\n` until a subsequent poll completes them.
    ///
    /// # Errors
    /// Returns an error if `path` targets a forbidden credential file, is a symlink or non-regular
    /// file, or cannot be opened/read.
    pub fn poll_lines(&mut self) -> Result<Vec<String>> {
        if is_credential_file(&self.path) {
            return Err(HrnError::Store(format!(
                "refused to tail credential file `{}`",
                self.path.display()
            )));
        }
        let meta = match fs::symlink_metadata(&self.path) {
            Ok(meta) => meta,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => {
                return Err(HrnError::Io(format!("stat `{}`: {e}", self.path.display())));
            }
        };
        if meta.file_type().is_symlink() || !meta.file_type().is_file() {
            return Err(HrnError::Store(format!(
                "refused to tail symlink or non-regular file `{}`",
                self.path.display()
            )));
        }

        let mut file = match File::open(&self.path) {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => {
                return Err(HrnError::Io(format!("open `{}`: {e}", self.path.display())));
            }
        };
        let len = file
            .metadata()
            .map_err(|e| HrnError::Io(format!("metadata `{}`: {e}", self.path.display())))?
            .len();
        if len < self.offset || (len > self.offset && !self.probe_still_matches(&mut file)) {
            self.reset();
        }
        if len == self.offset {
            return Ok(Vec::new());
        }

        file.seek(SeekFrom::Start(self.offset))
            .map_err(|e| HrnError::Io(format!("seek `{}`: {e}", self.path.display())))?;

        let mut lines = Vec::new();
        let mut buf = vec![0u8; READ_CHUNK_BYTES];
        loop {
            let n = file
                .read(&mut buf)
                .map_err(|e| HrnError::Io(format!("read `{}`: {e}", self.path.display())))?;
            if n == 0 {
                break;
            }
            self.offset = self.offset.saturating_add(u64::try_from(n).unwrap_or(0));
            if let Some(chunk) = buf.get(..n) {
                self.remember_probe(chunk);
                self.ingest_chunk(chunk, &mut lines);
            }
        }
        Ok(lines)
    }

    /// Read errors count as a match: a spurious reset would replay the whole file.
    fn probe_still_matches(&self, file: &mut File) -> bool {
        let Ok(probe_len) = u64::try_from(self.probe.len()) else {
            return true;
        };
        if probe_len == 0 || probe_len > self.offset {
            return true;
        }
        let mut current = vec![0u8; self.probe.len()];
        if file.seek(SeekFrom::Start(self.offset - probe_len)).is_err()
            || file.read_exact(&mut current).is_err()
        {
            return true;
        }
        current == self.probe
    }

    fn remember_probe(&mut self, chunk: &[u8]) {
        if chunk.len() >= REWRITE_PROBE_BYTES {
            self.probe.clear();
            self.probe.extend_from_slice(
                chunk
                    .get(chunk.len() - REWRITE_PROBE_BYTES..)
                    .unwrap_or_default(),
            );
        } else {
            self.probe.extend_from_slice(chunk);
            let excess = self.probe.len().saturating_sub(REWRITE_PROBE_BYTES);
            self.probe.drain(..excess);
        }
    }

    /// Poll newly completed lines and feed them incrementally through `parser`.
    ///
    /// # Errors
    /// Propagates any security or I/O error from [`Self::poll_lines`].
    pub fn poll_events(&mut self, parser: &mut TranscriptTailParser) -> Result<Vec<TailEvent>> {
        let lines = self.poll_lines()?;
        let mut events = Vec::new();
        for line in &lines {
            events.extend(parser.parse_line(line));
        }
        Ok(events)
    }

    fn ingest_chunk(&mut self, mut chunk: &[u8], out: &mut Vec<String>) {
        while !chunk.is_empty() {
            if self.discarding_overlong {
                if let Some(pos) = chunk.iter().position(|&b| b == b'\n') {
                    self.discarding_overlong = false;
                    chunk = chunk.get(pos + 1..).unwrap_or_default();
                } else {
                    return;
                }
                continue;
            }

            if let Some(pos) = chunk.iter().position(|&b| b == b'\n') {
                let seg = chunk.get(..pos).unwrap_or_default();
                chunk = chunk.get(pos + 1..).unwrap_or_default();
                if self.partial.len().saturating_add(seg.len()) > self.max_line_bytes {
                    self.partial.clear();
                    continue;
                }
                self.partial.extend_from_slice(seg);
                if self.partial.last() == Some(&b'\r') {
                    self.partial.pop();
                }
                let text = String::from_utf8_lossy(&self.partial).into_owned();
                self.partial.clear();
                if !text.trim().is_empty() {
                    out.push(text);
                }
            } else {
                if self.partial.len().saturating_add(chunk.len()) > self.max_line_bytes {
                    self.partial.clear();
                    self.discarding_overlong = true;
                } else {
                    self.partial.extend_from_slice(chunk);
                }
                return;
            }
        }
    }
}

fn is_credential_file(path: &Path) -> bool {
    let Some(file_name) = path.file_name().and_then(|s| s.to_str()) else {
        return false;
    };
    let low = file_name.to_ascii_lowercase();
    matches!(
        low.as_str(),
        ".credentials.json"
            | "credentials.json"
            | "auth.json"
            | "token.json"
            | "tokens.json"
            | ".env"
    ) || path
        .extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("key") || ext.eq_ignore_ascii_case("pem"))
}

fn make_event(source: TailSource, timestamp_ms: Option<i64>, kind: TailEventKind) -> TailEvent {
    TailEvent {
        source,
        timestamp_ms,
        kind,
    }
}

fn parse_json_object(line: &str) -> Option<Value> {
    let trimmed = line.trim_start_matches('\u{FEFF}').trim();
    if trimmed.is_empty() {
        return None;
    }
    let val = serde_json::from_str::<Value>(trimmed).ok()?;
    val.is_object().then_some(val)
}

fn encode_args(val: Option<&Value>) -> String {
    match val {
        Some(Value::String(s)) => s.clone(),
        Some(v) => serde_json::to_string(v).unwrap_or_else(|_| "{}".to_owned()),
        None => "{}".to_owned(),
    }
}

fn encode_output(val: Option<&Value>) -> String {
    match val {
        Some(Value::String(s)) => s.clone(),
        Some(v) => serde_json::to_string(v).unwrap_or_default(),
        None => String::new(),
    }
}

fn extract_status_text(val: &Value) -> Option<String> {
    str_field(val, "status_text")
        .or_else(|| str_field(val, "message"))
        .or_else(|| str_field(val, "summary"))
        .or_else(|| str_field(val, "text"))
        .or_else(|| str_field(val, "content"))
        .or_else(|| str_field(val, "status"))
        .or_else(|| str_field(val, "subtype"))
}

fn extract_agy_timestamp(val: &Value) -> Option<i64> {
    val.get("timestamp")
        .or_else(|| val.get("timestamp_ms"))
        .or_else(|| val.get("timestampMs"))
        .or_else(|| val.get("created_at"))
        .or_else(|| val.get("createdAt"))
        .or_else(|| val.get("time"))
        .and_then(parse_timestamp_ms)
}

fn extract_agy_model(val: &Value) -> Option<String> {
    str_field(val, "model")
        .or_else(|| str_field(val, "model_id"))
        .or_else(|| str_field(val, "modelVersion"))
}

fn agy_record_tag(outer: &Value, body: &Value) -> Option<String> {
    str_field(outer, "type")
        .or_else(|| str_field(outer, "kind"))
        .or_else(|| str_field(outer, "event"))
        .or_else(|| str_field(body, "type"))
        .or_else(|| str_field(body, "kind"))
        .or_else(|| str_field(outer, "role"))
        .or_else(|| str_field(body, "role"))
        .map(|s| s.to_ascii_lowercase())
}

fn extract_agy_text(val: &Value) -> Option<String> {
    str_field(val, "text")
        .or_else(|| str_field(val, "content"))
        .or_else(|| str_field(val, "message"))
        .or_else(|| str_field(val, "prompt"))
}

fn parse_agy_usage(val: &Value) -> Option<Usage> {
    let raw = val
        .get("usage")
        .or_else(|| val.get("usageMetadata"))
        .or_else(|| val.get("token_usage"))
        .or_else(|| val.get("tokens"))
        .filter(|v| v.is_object())
        .or_else(|| {
            (val.get("prompt_tokens").is_some()
                || val.get("promptTokenCount").is_some()
                || val.get("input_tokens").is_some())
            .then_some(val)
        })?;
    let completion_tokens = raw
        .get("completion_tokens")
        .or_else(|| raw.get("candidatesTokenCount"))
        .or_else(|| raw.get("output_tokens"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let cache_read_tokens = raw
        .get("cache_read_tokens")
        .or_else(|| raw.get("cachedContentTokenCount"))
        .or_else(|| raw.get("cache_read_input_tokens"))
        .and_then(Value::as_u64);
    let cache_write_tokens = raw
        .get("cache_write_tokens")
        .or_else(|| raw.get("cache_creation_input_tokens"))
        .and_then(Value::as_u64);
    // `prompt_tokens` / Gemini `promptTokenCount` already include cached tokens; AGY planner
    // `input_tokens` does not, and `Usage.prompt_tokens` must.
    let prompt_tokens = raw
        .get("prompt_tokens")
        .or_else(|| raw.get("promptTokenCount"))
        .and_then(Value::as_u64)
        .or_else(|| {
            raw.get("input_tokens")
                .and_then(Value::as_u64)
                .map(|input| {
                    input
                        .saturating_add(cache_read_tokens.unwrap_or(0))
                        .saturating_add(cache_write_tokens.unwrap_or(0))
                })
        })
        .unwrap_or(0);
    let reasoning_tokens = raw
        .get("reasoning_tokens")
        .or_else(|| raw.get("thoughtsTokenCount"))
        .and_then(Value::as_u64);
    let total_tokens = raw
        .get("total_tokens")
        .or_else(|| raw.get("totalTokenCount"))
        .and_then(Value::as_u64)
        .unwrap_or_else(|| prompt_tokens.saturating_add(completion_tokens));
    if total_tokens == 0
        && cache_read_tokens.is_none()
        && cache_write_tokens.is_none()
        && reasoning_tokens.is_none()
    {
        return None;
    }
    Some(Usage {
        prompt_tokens,
        completion_tokens,
        total_tokens,
        cache_read_tokens,
        cache_write_tokens,
        reasoning_tokens,
        cost_micros: raw.get("cost_micros").and_then(Value::as_u64),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::sync::atomic::{AtomicU64, Ordering};

    static SEQ: AtomicU64 = AtomicU64::new(0);

    fn temp_path(name: &str) -> PathBuf {
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!("hrn-tail-{}-{n}-{name}", std::process::id()))
    }

    #[test]
    fn readonly_uri_encodes_unix_and_windows_paths() {
        let unix = readonly_immutable_uri(Path::new("/tmp/a b/state#1.sqlite"));
        assert_eq!(unix, "file:/tmp/a%20b/state%231.sqlite?mode=ro&immutable=1");

        let win = readonly_immutable_uri(Path::new(r"\\?\D:\work dir\state_5.sqlite"));
        assert_eq!(
            win,
            "file:///D:/work%20dir/state_5.sqlite?mode=ro&immutable=1"
        );
    }

    #[test]
    fn claude_tail_parser_handles_conversation_tools_usage_and_skips() {
        let mut parser = ClaudeTailParser::new();

        // Sidechain and malformed lines are ignored.
        let events = parser.parse_line("not json");
        assert!(events.is_empty(), "{events:?}");
        let events = parser.parse_line(
            r#"{"type":"user","isSidechain":true,"message":{"role":"user","content":"hidden"}}"#,
        );
        assert!(events.is_empty(), "{events:?}");

        let user_ev = parser.parse_line(
            r#"{"type":"user","timestamp":"2026-04-01T10:00:00Z","message":{"role":"user","content":"Check tests"}}"#,
        );
        assert_eq!(user_ev.len(), 1);
        assert_eq!(
            user_ev[0].kind,
            TailEventKind::UserPrompt {
                text: "Check tests".to_owned()
            }
        );
        assert!(user_ev[0].timestamp_ms.is_some());

        let asst_ev = parser.parse_line(
            r#"{"type":"assistant","timestamp":"2026-04-01T10:00:01Z","requestId":"req_1","message":{"model":"claude-sonnet","stop_reason":"tool_use","usage":{"input_tokens":100,"output_tokens":40,"cache_read_input_tokens":50},"content":[{"type":"thinking","thinking":"Inspecting repo"},{"type":"text","text":"Running search"},{"type":"tool_use","id":"tu_1","name":"grep","input":{"q":"foo"}}]}}"#,
        );
        assert_eq!(asst_ev.len(), 5);
        assert_eq!(
            asst_ev[0].kind,
            TailEventKind::Thinking {
                text: "Inspecting repo".to_owned()
            }
        );
        assert_eq!(
            asst_ev[1].kind,
            TailEventKind::AssistantText {
                text: "Running search".to_owned()
            }
        );
        assert_eq!(
            asst_ev[2].kind,
            TailEventKind::ToolCallStart {
                id: "tu_1".to_owned(),
                name: "grep".to_owned(),
                arguments: r#"{"q":"foo"}"#.to_owned(),
            }
        );
        assert!(matches!(
            &asst_ev[3].kind,
            TailEventKind::Usage { model: Some(m), usage }
                if m == "claude-sonnet" && usage.prompt_tokens == 150 && usage.completion_tokens == 40
        ));
        assert!(matches!(
            &asst_ev[4].kind,
            TailEventKind::TurnTelemetry {
                finish_reason: Some(FinishReason::ToolCalls),
                turn_id: Some(id),
                ..
            } if id == "req_1"
        ));

        let res_ev = parser.parse_line(
            r#"{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu_1","content":"src/lib.rs:1","is_error":false}]}}"#,
        );
        assert_eq!(
            res_ev[0].kind,
            TailEventKind::ToolCallResult {
                id: "tu_1".to_owned(),
                name: Some("grep".to_owned()),
                output: "src/lib.rs:1".to_owned(),
                is_error: false,
            }
        );
    }

    #[test]
    fn codex_tail_parser_handles_rollout_events() {
        let mut parser = CodexTailParser::new();

        let ctx = parser.parse_line(
            r#"{"type":"turn_context","timestamp":"2026-04-01T12:00:00Z","payload":{"model":"o4-mini","turn_id":"t1"}}"#,
        );
        assert!(matches!(
            &ctx[0].kind,
            TailEventKind::TurnTelemetry {
                model: Some(m),
                turn_id: Some(t),
                ..
            } if m == "o4-mini" && t == "t1"
        ));

        let user = parser.parse_line(
            r#"{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"Fix bug"}]}}"#,
        );
        assert_eq!(
            user[0].kind,
            TailEventKind::UserPrompt {
                text: "Fix bug".to_owned()
            }
        );

        let thought = parser.parse_line(
            r#"{"type":"response_item","payload":{"type":"reasoning","summary":[{"text":"Checking root cause"}]}}"#,
        );
        assert_eq!(
            thought[0].kind,
            TailEventKind::Thinking {
                text: "Checking root cause".to_owned()
            }
        );

        let call = parser.parse_line(
            r#"{"type":"response_item","payload":{"type":"function_call","call_id":"c1","name":"shell","arguments":"{\"cmd\":\"cargo test\"}"}}"#,
        );
        assert_eq!(
            call[0].kind,
            TailEventKind::ToolCallStart {
                id: "c1".to_owned(),
                name: "shell".to_owned(),
                arguments: r#"{"cmd":"cargo test"}"#.to_owned(),
            }
        );

        let out = parser.parse_line(
            r#"{"type":"response_item","payload":{"type":"function_call_output","call_id":"c1","output":"ok","is_error":false}}"#,
        );
        assert_eq!(
            out[0].kind,
            TailEventKind::ToolCallResult {
                id: "c1".to_owned(),
                name: Some("shell".to_owned()),
                output: "ok".to_owned(),
                is_error: false,
            }
        );

        let tok = parser.parse_line(
            r#"{"type":"event_msg","payload":{"type":"token_count","info":{"last_token_usage":{"input_tokens":500,"output_tokens":120,"cached_input_tokens":200,"reasoning_output_tokens":30,"total_tokens":620}}}}"#,
        );
        assert!(matches!(
            &tok[0].kind,
            TailEventKind::Usage { model: Some(m), usage }
                if m == "o4-mini" && usage.total_tokens == 620 && usage.reasoning_tokens == Some(30)
        ));
        let events = parser.parse_line(r#"{"type":"unknown_event"}"#);
        assert!(events.is_empty(), "{events:?}");
    }

    #[test]
    fn agy_tail_parser_handles_full_transcript_and_ignores_unknowns() {
        let mut parser = AgyTailParser::new();

        let events = parser.parse_line("corrupt {");
        assert!(events.is_empty(), "{events:?}");
        let events = parser.parse_line(r#"{"type":"debug_ping","x":1}"#);
        assert!(events.is_empty(), "{events:?}");

        let user = parser.parse_line(
            r#"{"type":"user","timestamp":"2026-04-02T08:00:00Z","content":"Summarize diff"}"#,
        );
        assert_eq!(
            user[0].kind,
            TailEventKind::UserPrompt {
                text: "Summarize diff".to_owned()
            }
        );

        let status =
            parser.parse_line(r#"{"type":"planner_status","message":"Scanning repository"}"#);
        assert_eq!(
            status[0].kind,
            TailEventKind::Status {
                message: "Scanning repository".to_owned()
            }
        );

        let asst = parser.parse_line(
            r#"{"role":"model","model":"gemini-2.5-pro","parts":[{"thought":true,"text":"Planning call"},{"text":"Checking git status"},{"functionCall":{"id":"fc_1","name":"run_command","args":{"cmd":"git status"}}}],"usageMetadata":{"promptTokenCount":300,"candidatesTokenCount":50,"thoughtsTokenCount":20,"totalTokenCount":370},"finishReason":"STOP"}"#,
        );
        assert_eq!(asst.len(), 5);
        assert_eq!(
            asst[0].kind,
            TailEventKind::ToolCallStart {
                id: "fc_1".to_owned(),
                name: "run_command".to_owned(),
                arguments: r#"{"cmd":"git status"}"#.to_owned(),
            }
        );
        assert_eq!(
            asst[1].kind,
            TailEventKind::Thinking {
                text: "Planning call".to_owned()
            }
        );
        assert_eq!(
            asst[2].kind,
            TailEventKind::AssistantText {
                text: "Checking git status".to_owned()
            }
        );
        assert!(matches!(
            &asst[3].kind,
            TailEventKind::Usage { model: Some(m), usage }
                if m == "gemini-2.5-pro" && usage.total_tokens == 370 && usage.reasoning_tokens == Some(20)
        ));
        assert!(matches!(
            &asst[4].kind,
            TailEventKind::TurnTelemetry {
                finish_reason: Some(FinishReason::Stop),
                ..
            }
        ));

        let res = parser.parse_line(
            r#"{"type":"tool_result","call_id":"fc_1","output":"clean","is_error":false}"#,
        );
        assert_eq!(
            res[0].kind,
            TailEventKind::ToolCallResult {
                id: "fc_1".to_owned(),
                name: Some("run_command".to_owned()),
                output: "clean".to_owned(),
                is_error: false,
            }
        );
    }

    #[test]
    fn parsers_accept_a_utf8_bom_on_the_first_line() {
        let line = "\u{FEFF}{\"type\":\"user\",\"text\":\"hello\"}";
        let mut parser = TranscriptTailParser::new(TailSource::Agy);
        assert_eq!(
            parser.parse_line(line).first().map(|e| e.kind.clone()),
            Some(TailEventKind::UserPrompt {
                text: "hello".to_owned()
            })
        );
    }

    #[test]
    fn jsonl_tailer_restarts_when_the_file_is_rewritten_longer() {
        let path = temp_path("transcript_rewrite.jsonl");
        let mut tailer = JsonlTailer::new(path.clone());
        fs::write(&path, b"{\"n\":1}\n{\"n\":2,\"pad\":\"xxxxxxxxxxxxxxxx").unwrap();
        assert_eq!(tailer.poll_lines().unwrap(), vec![r#"{"n":1}"#.to_owned()]);
        assert!(tailer.has_partial());

        let rewritten =
            "{\"m\":1,\"pad\":\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"}\n{\"m\":2}\n";
        fs::write(&path, rewritten).unwrap();
        assert_eq!(
            tailer.poll_lines().unwrap(),
            vec![
                r#"{"m":1,"pad":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}"#.to_owned(),
                r#"{"m":2}"#.to_owned()
            ]
        );

        let longer = format!("{{\"k\":1}}\n{rewritten}{{\"k\":2}}\n");
        fs::write(&path, &longer).unwrap();
        assert_eq!(tailer.poll_lines().unwrap().len(), 4);

        let mut f = fs::OpenOptions::new().append(true).open(&path).unwrap();
        f.write_all(b"{\"k\":3}\n").unwrap();
        drop(f);
        assert_eq!(tailer.poll_lines().unwrap(), vec![r#"{"k":3}"#.to_owned()]);
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn jsonl_tailer_handles_partial_lines_truncation_and_credential_fence() {
        for forbidden in [".credentials.json", "auth.json", "secret.pem"] {
            let cred = std::env::temp_dir().join(forbidden);
            let mut cred_tailer = JsonlTailer::new(cred);
            assert!(
                cred_tailer.poll_lines().is_err(),
                "expected credential fence to reject {forbidden}"
            );
        }

        let path = temp_path("transcript_full.jsonl");
        let mut tailer = JsonlTailer::new(path.clone());
        let mut parser = TranscriptTailParser::new(TailSource::Agy);

        // Missing file returns empty cleanly.
        let events = tailer.poll_events(&mut parser).unwrap();
        assert!(events.is_empty(), "{events:?}");

        // Write one complete line + half of a second line.
        {
            let mut f = File::create(&path).unwrap();
            f.write_all(br#"{"type":"user","text":"hello"}"#).unwrap();
            f.write_all(b"\n").unwrap();
            f.write_all(br#"{"type":"assistant","text":"wor"#).unwrap();
            f.flush().unwrap();
        }
        let first = tailer.poll_events(&mut parser).unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(
            first[0].kind,
            TailEventKind::UserPrompt {
                text: "hello".to_owned()
            }
        );
        assert!(tailer.has_partial());
        let events = tailer.poll_events(&mut parser).unwrap();
        assert!(events.is_empty(), "{events:?}");

        // Append the rest of the second line + newline.
        {
            let mut f = fs::OpenOptions::new().append(true).open(&path).unwrap();
            f.write_all(br#"ld"}"#).unwrap();
            f.write_all(b"\n").unwrap();
            f.flush().unwrap();
        }
        let second = tailer.poll_events(&mut parser).unwrap();
        assert_eq!(second.len(), 1);
        assert_eq!(
            second[0].kind,
            TailEventKind::AssistantText {
                text: "world".to_owned()
            }
        );
        assert!(!tailer.has_partial());

        // Truncating/rotating the file resets offset to 0 automatically.
        {
            let mut f = File::create(&path).unwrap();
            f.write_all(br#"{"type":"status","message":"rotated"}"#)
                .unwrap();
            f.write_all(b"\n").unwrap();
        }
        let rotated = tailer.poll_events(&mut parser).unwrap();
        assert_eq!(rotated.len(), 1);
        assert_eq!(
            rotated[0].kind,
            TailEventKind::Status {
                message: "rotated".to_owned()
            }
        );

        let _ = fs::remove_file(&path);
    }

    #[test]
    fn agy_planner_response_extracts_assistant_text_and_usage() {
        let mut parser = AgyTailParser::new();
        let line = r#"{"step_index":1,"source":"MODEL","type":"PLANNER_RESPONSE","status":"DONE","created_at":"2026-12-07T14:59:54Z","model":"gemini-4-neon-xhigh","input_tokens":2057,"cache_read_tokens":7251,"output_tokens":23,"content":"Done cleanly."}"#;
        let events = parser.parse_line(line);
        assert!(events.iter().any(|ev| {
            ev.kind
                == TailEventKind::AssistantText {
                    text: "Done cleanly.".to_owned(),
                }
        }));
        assert!(events.iter().any(|ev| matches!(
            &ev.kind,
            TailEventKind::Usage { usage, .. }
                if usage.prompt_tokens == 2057 + 7251 && usage.cache_read_tokens == Some(7251)
        )));
    }
}
