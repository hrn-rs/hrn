//! Structured [`TabEvent`] stream for interactive PTY tabs, tailed from the native CLI JSONL
//! transcript (Claude Code `<session>.jsonl`, Antigravity `transcript.jsonl`).
//!
//! Lines are decoded by the shared `hrn_edge_store` transcript parsers and mapped onto the same
//! events the structured Claude backend emits. Each poll commits its events together with the
//! byte cursor and mapper state in one `tab_events.sqlite` transaction; entries carrying a
//! `uuid` are deduplicated per tab, which also covers `--resume` copying history into a new file.

use crate::event_store::{TabEventStore, TranscriptCursor, TranscriptEntry, apply_artifact_spills};
use hrn_agents::parse_claude_todo_write;
use hrn_edge_ipc::{AgentDriverKind, TabEvent, TabEventEnvelope, launch_aware_context_window};
use hrn_edge_store::{JsonlTailer, TailEvent, TailEventKind, TailSource, TranscriptTailParser};
use hrn_kernel::{FinishReason, Result, Usage, turn_error_code};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

/// Interval between transcript polls for all eligible tabs.
pub(crate) const TRANSCRIPT_POLL_INTERVAL: Duration = Duration::from_millis(500);

/// Transcript dialect tailed for `driver` when its tab is not on a structured transport.
pub(crate) const fn transcript_source(driver: AgentDriverKind) -> Option<TailSource> {
    match driver {
        AgentDriverKind::Claude => Some(TailSource::Claude),
        AgentDriverKind::Agy => Some(TailSource::Agy),
        _ => None,
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct PendingTool {
    name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    started_ms: Option<i64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct MapperState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    turn_id: Option<String>,
    #[serde(default)]
    turn_open: bool,
    #[serde(default)]
    turn_seq: u64,
    #[serde(default)]
    last_text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    usage: Option<Usage>,
    #[serde(default)]
    tools: HashMap<String, PendingTool>,
}

/// Stateful transcript-line to [`TabEvent`] mapper; its state survives restarts via
/// [`Self::state_json`].
pub(crate) struct TranscriptMapper {
    parser: TranscriptTailParser,
    state: MapperState,
    launch_model: Option<String>,
}

impl TranscriptMapper {
    pub(crate) fn new(source: TailSource, state_json: &str) -> Self {
        Self {
            parser: TranscriptTailParser::new(source),
            state: serde_json::from_str(state_json).unwrap_or_default(),
            launch_model: None,
        }
    }

    pub(crate) fn with_launch_model(mut self, launch_model: Option<String>) -> Self {
        self.launch_model = launch_model;
        self
    }

    pub(crate) fn state_json(&self) -> String {
        serde_json::to_string(&self.state).unwrap_or_default()
    }

    /// Map one raw JSONL line; `None` when it yields no events.
    pub(crate) fn map_line(&mut self, line: &str) -> Option<TranscriptEntry> {
        let val: Value = serde_json::from_str(line.trim()).ok()?;
        if !val.is_object() {
            return None;
        }
        let uuid = val
            .get("uuid")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let mut out: Vec<(Option<String>, TabEvent)> = Vec::new();

        // Claude Code marks the end of an interactive turn with this record rather than a
        // `stop_reason` on the last assistant entry.
        if val.get("type").and_then(Value::as_str) == Some("system")
            && val.get("subtype").and_then(Value::as_str) == Some("turn_duration")
        {
            self.close_turn(&mut out);
            return finish(uuid, out);
        }

        let mut thinking: Option<String> = None;
        for ev in self.parser.parse_value(&val) {
            self.map_event(ev, uuid.as_deref(), &mut thinking, &mut out);
        }
        self.flush_thinking(&mut thinking, &mut out);
        finish(uuid, out)
    }

    fn map_event(
        &mut self,
        ev: TailEvent,
        uuid: Option<&str>,
        thinking: &mut Option<String>,
        out: &mut Vec<(Option<String>, TabEvent)>,
    ) {
        let ts = ev.timestamp_ms;
        match ev.kind {
            TailEventKind::UserPrompt { text } => {
                self.flush_thinking(thinking, out);
                self.close_turn(out);
                self.open_turn(uuid, text, out);
            }
            TailEventKind::Thinking { text } => {
                let slot = thinking.get_or_insert_with(String::new);
                if !slot.is_empty() {
                    slot.push('\n');
                }
                slot.push_str(&text);
            }
            TailEventKind::AssistantText { text } => {
                text.clone_into(&mut self.state.last_text);
                out.push((
                    self.state.turn_id.clone(),
                    TabEvent::AssistantMessage {
                        text,
                        thinking: thinking.take(),
                    },
                ));
            }
            TailEventKind::ToolCallStart {
                id,
                name,
                arguments,
            } => {
                self.flush_thinking(thinking, out);
                self.tool_start(id, name, arguments, ts, out);
            }
            TailEventKind::ToolCallResult {
                id,
                name,
                output,
                is_error,
            } => self.tool_done(id, name, output, is_error, ts, out),
            TailEventKind::Usage { model, usage } => {
                if model.is_some() {
                    self.state.model = model;
                }
                self.state.usage = Some(usage);
            }
            TailEventKind::TurnTelemetry {
                finish_reason,
                model,
                ..
            } => {
                if model.is_some() {
                    self.state.model = model;
                }
                match finish_reason {
                    Some(FinishReason::Stop) => {
                        self.flush_thinking(thinking, out);
                        self.close_turn(out);
                    }
                    Some(FinishReason::Aborted) => {
                        self.fail_turn(turn_error_code::CANCELLED, "turn aborted", out);
                    }
                    Some(FinishReason::Error) => {
                        self.fail_turn(turn_error_code::BACKEND, "turn failed", out);
                    }
                    _ => {}
                }
            }
            TailEventKind::Status { .. } => {}
        }
    }

    fn open_turn(
        &mut self,
        uuid: Option<&str>,
        user_text: String,
        out: &mut Vec<(Option<String>, TabEvent)>,
    ) {
        self.state.turn_seq = self.state.turn_seq.saturating_add(1);
        let turn_id = uuid.map_or_else(
            || format!("pty_turn_{}", self.state.turn_seq),
            str::to_owned,
        );
        self.state.turn_id = Some(turn_id.clone());
        self.state.turn_open = true;
        self.state.last_text.clear();
        self.state.usage = None;
        out.push((
            Some(turn_id.clone()),
            TabEvent::TurnStart {
                turn_id,
                user_text,
                client_msg_id: None,
            },
        ));
    }

    fn tool_start(
        &mut self,
        call_id: String,
        name: String,
        arguments: String,
        ts: Option<i64>,
        out: &mut Vec<(Option<String>, TabEvent)>,
    ) {
        if name == "TodoWrite"
            && let Some(phases) = serde_json::from_str::<Value>(&arguments)
                .ok()
                .as_ref()
                .and_then(parse_claude_todo_write)
        {
            out.push((
                self.state.turn_id.clone(),
                TabEvent::TodosUpdated { phases },
            ));
        }
        self.state.tools.insert(
            call_id.clone(),
            PendingTool {
                name: name.clone(),
                started_ms: ts,
            },
        );
        out.push((
            self.state.turn_id.clone(),
            TabEvent::ToolStart {
                call_id,
                name,
                arguments,
            },
        ));
    }

    fn tool_done(
        &mut self,
        call_id: String,
        name: Option<String>,
        output: String,
        is_error: bool,
        ts: Option<i64>,
        out: &mut Vec<(Option<String>, TabEvent)>,
    ) {
        let pending = self.state.tools.remove(&call_id);
        let duration_ms = match (pending.as_ref().and_then(|p| p.started_ms), ts) {
            (Some(start), Some(end)) if end >= start => u64::try_from(end - start).ok(),
            _ => None,
        };
        let name = name
            .or_else(|| pending.map(|p| p.name))
            .unwrap_or_else(|| "tool".to_owned());
        out.push((
            self.state.turn_id.clone(),
            TabEvent::ToolDone {
                call_id,
                name,
                output,
                is_error,
                duration_ms,
                exit_code: None,
                artifact: None,
            },
        ));
    }

    fn flush_thinking(
        &self,
        thinking: &mut Option<String>,
        out: &mut Vec<(Option<String>, TabEvent)>,
    ) {
        if let Some(text) = thinking.take().filter(|t| !t.trim().is_empty()) {
            out.push((
                self.state.turn_id.clone(),
                TabEvent::AssistantMessage {
                    text: String::new(),
                    thinking: Some(text),
                },
            ));
        }
    }

    fn close_turn(&mut self, out: &mut Vec<(Option<String>, TabEvent)>) {
        if !self.state.turn_open {
            return;
        }
        self.state.turn_open = false;
        let turn_id = self.state.turn_id.clone().unwrap_or_default();
        let usage = self.state.usage.take();
        // Transcript usage is per message, so the last sample is the last request's prompt.
        let context_used = usage.as_ref().map(|u| u.prompt_tokens);
        let context_window = launch_aware_context_window(
            self.state.model.as_deref(),
            self.launch_model.as_deref(),
            context_used.unwrap_or(0),
        );
        out.push((
            Some(turn_id.clone()),
            TabEvent::TurnDone {
                turn_id,
                model: self.state.model.clone(),
                text: std::mem::take(&mut self.state.last_text),
                usage,
                context_window,
                context_used,
            },
        ));
    }

    fn fail_turn(&mut self, code: &str, message: &str, out: &mut Vec<(Option<String>, TabEvent)>) {
        if !self.state.turn_open {
            return;
        }
        self.state.turn_open = false;
        self.state.last_text.clear();
        self.state.usage = None;
        let turn_id = self.state.turn_id.clone().unwrap_or_default();
        out.push((
            Some(turn_id.clone()),
            TabEvent::TurnError {
                turn_id,
                code: code.to_owned(),
                message: message.to_owned(),
            },
        ));
    }
}

fn finish(
    uuid: Option<String>,
    events: Vec<(Option<String>, TabEvent)>,
) -> Option<TranscriptEntry> {
    (!events.is_empty()).then_some(TranscriptEntry { uuid, events })
}

/// A tab whose transcript should be tailed this tick (snapshotted under the state lock).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TailTarget {
    pub(crate) tab_id: String,
    pub(crate) source: TailSource,
    pub(crate) path: PathBuf,
    pub(crate) generation: u64,
    pub(crate) artifacts_dir: PathBuf,
    /// Model the tab was launched with (`--model`), if any.
    pub(crate) launch_model: Option<String>,
    pub(crate) cwd: PathBuf,
}

/// In-memory tail state for one tab (rebuilt from the persisted cursor when absent).
pub(crate) struct TabTranscriptTail {
    path: PathBuf,
    generation: u64,
    tailer: JsonlTailer,
    mapper: TranscriptMapper,
}

impl TabTranscriptTail {
    fn open(store: &TabEventStore, target: &TailTarget) -> Result<Self> {
        let path_str = target.path.to_string_lossy().into_owned();
        let eof = || std::fs::metadata(&target.path).map_or(0, |m| m.len());
        let (offset, state_json, fresh) = match store.load_transcript_cursor(&target.tab_id) {
            Some(c) if c.path == path_str && c.generation == target.generation => {
                (c.offset, c.state_json, false)
            }
            // Rotation within the same transport generation: read the new file from the start;
            // per-uuid dedupe drops history a resumed session copied over.
            Some(c) if c.generation == target.generation => (0, c.state_json, true),
            // Transport switch: whatever is already in the file was streamed by the previous
            // backend, so only follow what gets appended from now on.
            Some(_) => (eof(), String::new(), true),
            None if store.last_seq(&target.tab_id) > 0 => (eof(), String::new(), true),
            None => (0, String::new(), true),
        };
        let tail = Self {
            path: target.path.clone(),
            generation: target.generation,
            tailer: JsonlTailer::with_offset(target.path.clone(), offset),
            mapper: TranscriptMapper::new(target.source, &state_json)
                .with_launch_model(launch_model_for(target)),
        };
        if fresh {
            store.commit_transcript_batch(&target.tab_id, Vec::new(), &tail.cursor())?;
        }
        Ok(tail)
    }

    fn cursor(&self) -> TranscriptCursor {
        TranscriptCursor {
            path: self.path.to_string_lossy().into_owned(),
            offset: self.tailer.committed_offset(),
            generation: self.generation,
            state_json: self.mapper.state_json(),
        }
    }
}

fn launch_model_for(target: &TailTarget) -> Option<String> {
    target.launch_model.clone().or_else(|| {
        (target.source == TailSource::Claude)
            .then(|| crate::drivers::claude_settings_model(&target.cwd))
            .flatten()
    })
}

/// Run one blocking poll for `target`, committing newly mapped events and returning them for
/// live broadcast. Must not be called while holding the mux state lock.
pub(crate) fn poll_transcript(
    store: &TabEventStore,
    slot: &mut Option<TabTranscriptTail>,
    target: &TailTarget,
) -> Result<Vec<TabEventEnvelope>> {
    if slot
        .as_ref()
        .is_none_or(|t| t.path != target.path || t.generation != target.generation)
    {
        *slot = None;
        *slot = Some(TabTranscriptTail::open(store, target)?);
    }
    let Some(tail) = slot.as_mut() else {
        return Ok(Vec::new());
    };
    let lines = match tail.tailer.poll_lines() {
        Ok(lines) => lines,
        Err(e) => {
            *slot = None;
            return Err(e);
        }
    };
    if lines.is_empty() {
        return Ok(Vec::new());
    }
    let mut entries = Vec::new();
    for line in &lines {
        if let Some(mut entry) = tail.mapper.map_line(line) {
            for (_, ev) in &mut entry.events {
                let taken = std::mem::replace(ev, TabEvent::Unknown);
                *ev = apply_artifact_spills(&target.artifacts_dir, taken);
            }
            entries.push(entry);
        }
    }
    let cursor = tail.cursor();
    match store.commit_transcript_batch(&target.tab_id, entries, &cursor) {
        Ok(envs) => Ok(envs),
        Err(e) => {
            // Re-read from the last persisted cursor next tick.
            *slot = None;
            Err(e)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event_store::{ARTIFACT_SPILL_THRESHOLD_BYTES, DEFAULT_REPLAY_LIMIT};
    use hrn_edge_ipc::auth::now_unix_ms;
    use serde_json::json;
    use std::io::Write as _;
    use std::path::Path;

    fn temp_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "hrn-pty-transcript-{tag}-{}-{}",
            std::process::id(),
            now_unix_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("mkdir");
        dir
    }

    fn user(uuid: &str, ts: &str, text: &str) -> String {
        json!({
            "type": "user", "uuid": uuid, "timestamp": ts, "sessionId": "s1",
            "message": {"role": "user", "content": text}
        })
        .to_string()
    }

    fn assistant(uuid: &str, ts: &str, content: &Value, stop: Option<&str>) -> String {
        json!({
            "type": "assistant", "uuid": uuid, "timestamp": ts, "sessionId": "s1",
            "message": {
                "role": "assistant", "model": "claude-opus-5-5", "content": content,
                "stop_reason": stop,
                "usage": {"input_tokens": 10, "output_tokens": 5}
            }
        })
        .to_string()
    }

    fn tool_result(uuid: &str, ts: &str, call_id: &str, output: &str) -> String {
        json!({
            "type": "user", "uuid": uuid, "timestamp": ts, "sessionId": "s1",
            "message": {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": call_id, "content": output}
            ]}
        })
        .to_string()
    }

    fn sample_lines() -> Vec<String> {
        vec![
            user("u1", "2026-01-01T00:00:00.000Z", "fix the bug"),
            assistant(
                "a1",
                "2026-01-01T00:00:01.000Z",
                &json!([{"type": "thinking", "thinking": "let me look"}]),
                None,
            ),
            assistant(
                "a2",
                "2026-01-01T00:00:02.000Z",
                &json!([{"type": "tool_use", "id": "toolu_1", "name": "Bash",
                         "input": {"command": "ls"}}]),
                Some("tool_use"),
            ),
            tool_result("u2", "2026-01-01T00:00:04.500Z", "toolu_1", "a.txt"),
            assistant(
                "a3",
                "2026-01-01T00:00:05.000Z",
                &json!([{"type": "tool_use", "id": "toolu_2", "name": "TodoWrite",
                         "input": {"todos": [{"content": "step one", "status": "in_progress"}]}}]),
                None,
            ),
            assistant(
                "a4",
                "2026-01-01T00:00:06.000Z",
                &json!([{"type": "text", "text": "Fixed."}]),
                None,
            ),
            json!({"type": "system", "subtype": "turn_duration", "uuid": "sys1",
                   "durationMs": 6000})
            .to_string(),
        ]
    }

    fn kinds(envs: &[TabEventEnvelope]) -> Vec<&'static str> {
        envs.iter().map(|e| e.event.kind_tag()).collect()
    }

    fn append_lines(path: &Path, lines: &[String]) {
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .expect("open transcript");
        for l in lines {
            writeln!(f, "{l}").expect("write line");
        }
    }

    fn target(dir: &Path, file: &str, generation: u64) -> TailTarget {
        TailTarget {
            tab_id: "tab_7".to_owned(),
            source: TailSource::Claude,
            path: dir.join(file),
            generation,
            artifacts_dir: dir.join("artifacts"),
            launch_model: None,
            cwd: dir.to_path_buf(),
        }
    }

    #[test]
    fn maps_claude_transcript_entries_to_tab_events() {
        let mut mapper = TranscriptMapper::new(TailSource::Claude, "");
        let mut events = Vec::new();
        for line in sample_lines() {
            if let Some(entry) = mapper.map_line(&line) {
                events.extend(entry.events);
            }
        }
        let tags: Vec<&str> = events.iter().map(|(_, e)| e.kind_tag()).collect();
        assert_eq!(
            tags,
            vec![
                "turn_start",
                "assistant_message",
                "tool_start",
                "tool_done",
                "todos_updated",
                "tool_start",
                "assistant_message",
                "turn_done"
            ]
        );
        assert!(events.iter().all(|(t, _)| t.as_deref() == Some("u1")));
        match &events[1].1 {
            TabEvent::AssistantMessage { text, thinking } => {
                assert!(text.is_empty());
                assert_eq!(thinking.as_deref(), Some("let me look"));
            }
            other => panic!("expected thinking block, got {other:?}"),
        }
        match &events[3].1 {
            TabEvent::ToolDone {
                call_id,
                name,
                output,
                duration_ms,
                is_error,
                ..
            } => {
                assert_eq!(call_id, "toolu_1");
                assert_eq!(name, "Bash");
                assert_eq!(output, "a.txt");
                assert_eq!(*duration_ms, Some(2500));
                assert!(!is_error);
            }
            other => panic!("expected ToolDone, got {other:?}"),
        }
        match &events[7].1 {
            TabEvent::TurnDone {
                turn_id,
                text,
                model,
                usage,
                context_window,
                context_used,
            } => {
                assert_eq!(turn_id, "u1");
                assert_eq!(text, "Fixed.");
                assert_eq!(model.as_deref(), Some("claude-opus-5-5"));
                assert!(usage.is_some());
                assert_eq!(*context_window, Some(200_000));
                assert_eq!(*context_used, Some(10));
            }
            other => panic!("expected TurnDone, got {other:?}"),
        }
    }

    #[test]
    fn turn_done_context_window_uses_last_message_usage_and_model() {
        let big = json!({
            "type": "assistant", "uuid": "a1", "timestamp": "2026-01-01T00:00:01.000Z",
            "message": {
                "role": "assistant", "model": "claude-opus-5-5",
                "content": [{"type": "text", "text": "done"}],
                "usage": {"input_tokens": 5, "cache_read_input_tokens": 240_000,
                          "cache_creation_input_tokens": 1_000, "output_tokens": 50}
            }
        })
        .to_string();
        let lines = [
            user("u1", "2026-01-01T00:00:00.000Z", "go"),
            big,
            json!({"type": "system", "subtype": "turn_duration", "uuid": "sys1"}).to_string(),
        ];
        let mut mapper = TranscriptMapper::new(TailSource::Claude, "");
        let done = lines
            .iter()
            .filter_map(|l| mapper.map_line(l))
            .flat_map(|e| e.events)
            .find_map(|(_, e)| match e {
                TabEvent::TurnDone {
                    usage,
                    context_window,
                    ..
                } => Some((usage, context_window)),
                _ => None,
            })
            .expect("turn_done");
        let usage = done.0.expect("usage");
        assert_eq!(usage.prompt_tokens, 241_005);
        assert_eq!(done.1, Some(1_000_000));
    }

    #[test]
    fn turn_done_context_used_is_last_message_and_launch_1m_applies_immediately() {
        let msg = |uuid: &str, input: u64, read: u64| {
            json!({
                "type": "assistant", "uuid": uuid, "timestamp": "2026-01-01T00:00:01.000Z",
                "message": {
                    "role": "assistant", "model": "claude-opus-4-6",
                    "content": [{"type": "text", "text": "x"}],
                    "usage": {"input_tokens": input, "cache_read_input_tokens": read,
                              "output_tokens": 3}
                }
            })
            .to_string()
        };
        let lines = [
            user("u1", "2026-01-01T00:00:00.000Z", "go"),
            msg("a1", 4, 30_000),
            msg("a2", 6, 31_000),
            json!({"type": "system", "subtype": "turn_duration", "uuid": "sys1"}).to_string(),
        ];
        let run = |launch: Option<&str>| {
            let mut mapper = TranscriptMapper::new(TailSource::Claude, "")
                .with_launch_model(launch.map(str::to_owned));
            lines
                .iter()
                .filter_map(|l| mapper.map_line(l))
                .flat_map(|e| e.events)
                .find_map(|(_, e)| match e {
                    TabEvent::TurnDone {
                        context_used,
                        context_window,
                        ..
                    } => Some((context_used, context_window)),
                    _ => None,
                })
                .expect("turn_done")
        };
        assert_eq!(run(None), (Some(31_006), Some(200_000)));
        assert_eq!(run(Some("opus[1m]")), (Some(31_006), Some(1_000_000)));
        assert_eq!(run(Some("haiku[1m]")), (Some(31_006), Some(200_000)));
    }

    #[test]
    fn next_prompt_closes_an_open_turn_and_state_round_trips() {
        let mut mapper = TranscriptMapper::new(TailSource::Claude, "");
        let _ = mapper.map_line(&user("u1", "2026-01-01T00:00:00Z", "one"));
        let _ = mapper.map_line(&assistant(
            "a1",
            "2026-01-01T00:00:01Z",
            &json!([{"type": "tool_use", "id": "t1", "name": "Read", "input": {}}]),
            None,
        ));
        let saved = mapper.state_json();
        let mut restored = TranscriptMapper::new(TailSource::Claude, &saved);
        let done = restored
            .map_line(&tool_result("u2", "2026-01-01T00:00:03Z", "t1", "ok"))
            .expect("tool result maps");
        assert!(matches!(
            &done.events[0].1,
            TabEvent::ToolDone { name, duration_ms: Some(2000), .. } if name == "Read"
        ));
        let next = restored
            .map_line(&user("u3", "2026-01-01T00:00:04Z", "two"))
            .expect("prompt maps");
        let tags: Vec<&str> = next.events.iter().map(|(_, e)| e.kind_tag()).collect();
        assert_eq!(tags, vec!["turn_done", "turn_start"]);
        assert_eq!(next.events[0].0.as_deref(), Some("u1"));
        assert_eq!(next.events[1].0.as_deref(), Some("u3"));
    }

    #[test]
    fn resumes_from_persisted_offset_without_duplicates() {
        let dir = temp_dir("resume");
        let store = TabEventStore::open(&dir).expect("open store");
        let t = target(&dir, "s1.jsonl", 1);
        let lines = sample_lines();
        append_lines(&t.path, &lines[..3]);

        let mut slot = None;
        let first = poll_transcript(&store, &mut slot, &t).expect("poll 1");
        assert_eq!(
            kinds(&first),
            vec!["turn_start", "assistant_message", "tool_start"]
        );
        assert!(
            poll_transcript(&store, &mut slot, &t)
                .expect("idle")
                .is_empty()
        );

        // Simulated daemon restart: fresh store handle and no in-memory tail.
        drop(slot);
        drop(store);
        let store = TabEventStore::open(&dir).expect("reopen store");
        append_lines(&t.path, &lines[3..]);
        let mut slot = None;
        let second = poll_transcript(&store, &mut slot, &t).expect("poll 2");
        assert_eq!(
            kinds(&second),
            vec![
                "tool_done",
                "todos_updated",
                "tool_start",
                "assistant_message",
                "turn_done"
            ]
        );
        assert_eq!(second[0].seq, 4);
        match &second[0].event {
            TabEvent::ToolDone { name, .. } => assert_eq!(name, "Bash"),
            other => panic!("expected ToolDone, got {other:?}"),
        }
        let all = store
            .read_after("tab_7", 0, DEFAULT_REPLAY_LIMIT)
            .expect("replay");
        assert_eq!(all.len(), 8);
        let seqs: Vec<u64> = all.iter().map(|e| e.seq).collect();
        assert_eq!(seqs, (1..=8).collect::<Vec<_>>());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn partial_trailing_line_is_held_until_completed() {
        let dir = temp_dir("partial");
        let store = TabEventStore::open(&dir).expect("open store");
        let t = target(&dir, "s1.jsonl", 1);
        let line = user("u1", "2026-01-01T00:00:00Z", "hello");
        let (head, tail) = line.split_at(line.len() / 2);
        {
            let mut f = std::fs::File::create(&t.path).expect("create");
            f.write_all(head.as_bytes()).expect("write head");
        }
        let mut slot = None;
        assert!(
            poll_transcript(&store, &mut slot, &t)
                .expect("poll")
                .is_empty()
        );
        assert_eq!(
            store.load_transcript_cursor("tab_7").map(|c| c.offset),
            Some(0)
        );

        // Restart mid-line: the cursor never advanced past the partial bytes.
        let mut slot = None;
        {
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&t.path)
                .expect("reopen");
            writeln!(f, "{tail}").expect("write tail");
        }
        let envs = poll_transcript(&store, &mut slot, &t).expect("poll complete");
        assert_eq!(kinds(&envs), vec!["turn_start"]);
        let len = std::fs::metadata(&t.path).expect("meta").len();
        assert_eq!(
            store.load_transcript_cursor("tab_7").map(|c| c.offset),
            Some(len)
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn rotation_to_resumed_session_file_dedupes_copied_history() {
        let dir = temp_dir("rotate");
        let store = TabEventStore::open(&dir).expect("open store");
        let lines = sample_lines();
        let t1 = target(&dir, "s1.jsonl", 1);
        append_lines(&t1.path, &lines[..2]);
        let mut slot = None;
        assert_eq!(
            poll_transcript(&store, &mut slot, &t1)
                .expect("poll s1")
                .len(),
            2
        );

        // `--resume` writes a new session file that repeats the prior entries (same uuids).
        let t2 = target(&dir, "s2.jsonl", 1);
        append_lines(&t2.path, &lines[..2]);
        append_lines(&t2.path, &[user("u9", "2026-01-01T00:01:00Z", "again")]);
        let envs = poll_transcript(&store, &mut slot, &t2).expect("poll s2");
        assert_eq!(kinds(&envs), vec!["turn_done", "turn_start"]);
        assert_eq!(envs[0].seq, 3);

        // Truncation of the same file re-reads from 0 and still dedupes.
        std::fs::write(&t2.path, format!("{}\n", lines[0])).expect("truncate");
        assert!(
            poll_transcript(&store, &mut slot, &t2)
                .expect("poll trunc")
                .is_empty()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn transport_switch_and_existing_events_start_at_eof() {
        let dir = temp_dir("eof");
        let store = TabEventStore::open(&dir).expect("open store");
        let lines = sample_lines();
        let t1 = target(&dir, "s1.jsonl", 1);
        append_lines(&t1.path, &lines[..2]);
        let mut slot = None;
        assert_eq!(
            poll_transcript(&store, &mut slot, &t1).expect("poll").len(),
            2
        );

        append_lines(&t1.path, &lines[2..4]);
        let t1g2 = target(&dir, "s1.jsonl", 2);
        assert!(
            poll_transcript(&store, &mut slot, &t1g2)
                .expect("switch")
                .is_empty()
        );
        append_lines(&t1.path, &[user("u5", "2026-01-01T00:02:00Z", "new")]);
        let envs = poll_transcript(&store, &mut slot, &t1g2).expect("after switch");
        assert_eq!(kinds(&envs), vec!["turn_start"]);
        assert_eq!(envs[0].generation, 2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn oversized_tool_output_from_transcript_spills_to_artifact() {
        let dir = temp_dir("spill");
        let store = TabEventStore::open(&dir).expect("open store");
        let t = target(&dir, "s1.jsonl", 1);
        let big = "y".repeat(ARTIFACT_SPILL_THRESHOLD_BYTES * 2);
        append_lines(
            &t.path,
            &[
                assistant(
                    "a1",
                    "2026-01-01T00:00:00Z",
                    &json!([{"type": "tool_use", "id": "t1", "name": "Bash", "input": {}}]),
                    None,
                ),
                tool_result("u1", "2026-01-01T00:00:01Z", "t1", &big),
            ],
        );
        let mut slot = None;
        let envs = poll_transcript(&store, &mut slot, &t).expect("poll");
        match &envs[1].event {
            TabEvent::ToolDone {
                output,
                artifact: Some(art),
                ..
            } => {
                assert!(output.len() < big.len());
                let body = std::fs::read_to_string(t.artifacts_dir.join(&art.id)).expect("art");
                assert_eq!(body, big);
            }
            other => panic!("expected spilled ToolDone, got {other:?}"),
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}
