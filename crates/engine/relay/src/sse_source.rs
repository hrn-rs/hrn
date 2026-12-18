//! Universal SSE + HTTP REST / JSON-RPC 2.0 tracker adapter (`SseTrackerSource`) with
//! exponential backoff reconnect and `Last-Event-ID` resumption.

use crate::config::SourceConfig;
use crate::source::{
    ChatEventStream, ChatSource, ClaimOutcome, IncomingChatEvent, PostReplyRequest,
    PostReplyResult, ThreadContext, ThreadMessage,
};
use bytes::Bytes;
use hrn_edge_http::{HttpClient, SseEvent};
use hrn_kernel::{BoxFuture, CancelFlag, HrnError, Result};
use http::StatusCode;
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::sync::mpsc;

const HTTP_OP_TIMEOUT: Duration = Duration::from_secs(20);
const MAX_FETCH_BODY_BYTES: usize = 2 * 1024 * 1024;

/// Universal SSE + HTTP REST / JSON-RPC tracker adapter compatible with Keel-like event streams
/// and custom webhooks/issue trackers.
pub struct SseTrackerSource {
    config: SourceConfig,
    http: HttpClient,
    token: Option<String>,
}

impl SseTrackerSource {
    /// Construct an [`SseTrackerSource`] from `config`, reading credentials from `token_env` (if set).
    pub fn new(config: SourceConfig) -> Result<Self> {
        let token = config
            .token_env
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(|env_name| std::env::var(env_name).ok())
            .map(|v| v.trim().to_owned())
            .filter(|v| !v.is_empty());
        Self::with_token(config, token)
    }

    /// Construct an [`SseTrackerSource`] with an explicit optional bearer/API token (useful for tests).
    pub fn with_token(config: SourceConfig, token: Option<String>) -> Result<Self> {
        let has_base = config
            .base_url
            .as_deref()
            .map(str::trim)
            .is_some_and(|u| !u.is_empty());
        if !has_base {
            return Err(HrnError::Config(format!(
                "sse_tracker source `{}` requires `base_url`",
                config.id
            )));
        }
        let http = HttpClient::new()?;
        Ok(Self {
            config,
            http,
            token,
        })
    }

    fn base_url(&self) -> &str {
        self.config
            .base_url
            .as_deref()
            .map_or("", |s| s.trim().trim_end_matches('/'))
    }

    fn endpoint_url(&self, path: &str) -> String {
        let base = self.base_url();
        if path.starts_with("http://") || path.starts_with("https://") {
            path.to_owned()
        } else if path.starts_with('/') {
            format!("{base}{path}")
        } else {
            format!("{base}/{path}")
        }
    }

    fn expand_template(&self, template: &str, thread_id: &str) -> String {
        let encoded = utf8_percent_encode(thread_id, NON_ALPHANUMERIC).to_string();
        let path = template.replace("{thread_id}", &encoded);
        self.endpoint_url(&path)
    }

    fn auth_headers(&self, extra: &[(&str, &str)]) -> Vec<(String, String)> {
        let mut headers = Vec::with_capacity(extra.len() + 2);
        if let Some(tok) = self.token.as_deref() {
            headers.push((
                self.config.auth_header.clone(),
                format!("{}{tok}", self.config.auth_prefix),
            ));
        }
        for &(k, v) in extra {
            headers.push((k.to_owned(), v.to_owned()));
        }
        headers
    }

    async fn post_json_rpc(&self, method: &str, params: Value) -> Result<Value> {
        let rpc_path = self.config.rpc_path.as_deref().unwrap_or("/rpc");
        let url = self.endpoint_url(rpc_path);
        let payload = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": params,
        });
        let body = Bytes::from(serde_json::to_vec(&payload)?);
        let headers = self.auth_headers(&[("Content-Type", "application/json")]);
        let resp = self
            .http
            .post_raw(&url, &headers, body, HTTP_OP_TIMEOUT)
            .await?;
        if !resp.status.is_success() {
            return Err(resp.status_error());
        }
        let val: Value = serde_json::from_slice(&resp.body)
            .map_err(|e| HrnError::Io(format!("decode JSON-RPC response for `{method}`: {e}")))?;
        if let Some(err) = val.get("error") {
            let code = err.get("code").and_then(Value::as_i64).unwrap_or(-1);
            let msg = err
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("JSON-RPC error");
            return Err(HrnError::Io(format!("JSON-RPC {method} error ({code}): {msg}")));
        }
        Ok(val.get("result").cloned().unwrap_or(Value::Null))
    }
}

impl ChatSource for SseTrackerSource {
    fn id(&self) -> &str {
        &self.config.id
    }

    fn subscribe_events(
        &self,
        last_event_id: Option<String>,
        cancel: CancelFlag,
    ) -> BoxFuture<Result<ChatEventStream>> {
        let url = self.endpoint_url(&self.config.events_path);
        let http = self.http.clone();
        let source_id = self.config.id.clone();
        let base_headers = self.auth_headers(&[("Accept", "text/event-stream")]);
        let base_ms = self.config.reconnect_base_ms.max(50);
        let max_ms = self.config.reconnect_max_ms.max(base_ms);
        let idle = Duration::from_secs(self.config.sse_idle_timeout_secs.max(5));
        let stream_cancel = cancel.child();

        Box::pin(async move {
            let (tx, rx) = mpsc::channel::<Result<IncomingChatEvent>>(128);
            let task_cancel = stream_cancel.clone();
            tokio::spawn(async move {
                let mut cursor = last_event_id;
                let mut attempt: u32 = 0;
                let mut server_retry_ms: Option<u64> = None;

                while !task_cancel.is_cancelled() && !tx.is_closed() {
                    let mut headers = base_headers.clone();
                    if let Some(ref id) = cursor
                        && !id.trim().is_empty()
                    {
                        headers.push(("Last-Event-ID".to_owned(), id.clone()));
                    }
                    let connect = tokio::select! {
                        () = task_cancel.cancelled() => break,
                        res = http.get_sse(&url, &headers, idle) => res,
                    };
                    if let Ok(mut stream) = connect {
                        attempt = 0;
                        while !task_cancel.is_cancelled() && !tx.is_closed() {
                            let next = tokio::select! {
                                () = task_cancel.cancelled() => break,
                                ev = stream.next_event() => ev,
                            };
                            if let Ok(Some(sse)) = next {
                                if let Some(r) = sse.retry_ms {
                                    server_retry_ms = Some(r);
                                }
                                if let Some(id) = sse
                                    .id
                                    .as_deref()
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty())
                                {
                                    cursor = Some(id.to_owned());
                                }
                                if let Some(parsed) = parse_sse_chat_event(&source_id, &sse) {
                                    cursor = Some(parsed.event_id.clone());
                                    if tx.send(Ok(parsed)).await.is_err() {
                                        return;
                                    }
                                }
                            } else {
                                if let Some(id) = stream.last_event_id()
                                    && !id.trim().is_empty()
                                {
                                    cursor = Some(id.to_owned());
                                }
                                break;
                            }
                        }
                    }

                    if task_cancel.is_cancelled() || tx.is_closed() {
                        break;
                    }
                    let delay = compute_reconnect_backoff(attempt, base_ms, max_ms, server_retry_ms);
                    attempt = attempt.saturating_add(1);
                    tokio::select! {
                        () = task_cancel.cancelled() => break,
                        () = tokio::time::sleep(delay) => {}
                    }
                }
            });

            Ok(ChatEventStream::new(rx, stream_cancel))
        })
    }

    fn fetch_thread(&self, thread_id: &str, limit: usize) -> BoxFuture<Result<ThreadContext>> {
        let tid = thread_id.to_owned();
        let rpc_enabled = self.config.rpc_path.is_some();
        let url = format!(
            "{}?limit={}",
            self.expand_template(&self.config.thread_path_template, thread_id),
            limit.max(1)
        );
        let headers = self.auth_headers(&[("Accept", "application/json")]);
        let http = self.http.clone();
        let config = self.config.clone();
        let token = self.token.clone();
        Box::pin(async move {
            let val: Value = if rpc_enabled {
                let helper = Self {
                    config,
                    http,
                    token,
                };
                helper
                    .post_json_rpc("tracker.fetch_thread", json!({ "thread_id": tid, "limit": limit }))
                    .await?
            } else {
                let resp = http
                    .get(&url, &headers, HTTP_OP_TIMEOUT, MAX_FETCH_BODY_BYTES)
                    .await?;
                if !resp.status.is_success() {
                    return Err(resp.status_error());
                }
                serde_json::from_slice(&resp.body)
                    .map_err(|e| HrnError::Io(format!("decode thread `{tid}` JSON: {e}")))?
            };
            Ok(decode_thread_context(&tid, &val))
        })
    }

    fn claim_reply(
        &self,
        thread_id: &str,
        event_id: &str,
        lease_ttl_secs: u64,
    ) -> BoxFuture<Result<ClaimOutcome>> {
        let tid = thread_id.to_owned();
        let eid = event_id.to_owned();
        let bot_id = self.config.bot_author_id.clone();
        let rpc_enabled = self.config.rpc_path.is_some();
        let url = self.expand_template(&self.config.claim_path_template, thread_id);
        let headers = self.auth_headers(&[("Content-Type", "application/json")]);
        let http = self.http.clone();
        let config = self.config.clone();
        let token = self.token.clone();

        Box::pin(async move {
            let payload = json!({
                "thread_id": tid,
                "event_id": eid,
                "owner": bot_id,
                "ttl_secs": lease_ttl_secs,
            });
            if rpc_enabled {
                let helper = Self {
                    config,
                    http,
                    token,
                };
                let val = helper.post_json_rpc("tracker.claim_reply", payload).await?;
                return Ok(decode_claim_outcome(&val, &eid));
            }
            let body = Bytes::from(serde_json::to_vec(&payload)?);
            let resp = http
                .post_raw(&url, &headers, body, HTTP_OP_TIMEOUT)
                .await?;
            if resp.status == StatusCode::CONFLICT {
                let val: Value = serde_json::from_slice(&resp.body).unwrap_or(Value::Null);
                let owner = val
                    .get("owner")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                return Ok(ClaimOutcome::AlreadyClaimed { owner });
            }
            if !resp.status.is_success() {
                return Err(resp.status_error());
            }
            let val: Value = serde_json::from_slice(&resp.body).unwrap_or(Value::Null);
            Ok(decode_claim_outcome(&val, &eid))
        })
    }

    fn post_reply(&self, req: PostReplyRequest) -> BoxFuture<Result<PostReplyResult>> {
        let rpc_enabled = self.config.rpc_path.is_some();
        let url = self.expand_template(&self.config.reply_path_template, &req.thread_id);
        let headers = self.auth_headers(&[
            ("Content-Type", "application/json"),
            ("Idempotency-Key", &req.idempotency_key),
        ]);
        let http = self.http.clone();
        let config = self.config.clone();
        let token = self.token.clone();

        Box::pin(async move {
            let payload = json!({
                "thread_id": req.thread_id,
                "reply_to_message_id": req.reply_to_message_id,
                "lease_id": req.lease_id,
                "body": req.body,
                "idempotency_key": req.idempotency_key,
            });
            let val: Value = if rpc_enabled {
                let helper = Self {
                    config,
                    http,
                    token,
                };
                helper.post_json_rpc("tracker.post_reply", payload).await?
            } else {
                let body = Bytes::from(serde_json::to_vec(&payload)?);
                let resp = http
                    .post_raw(&url, &headers, body, HTTP_OP_TIMEOUT)
                    .await?;
                if !resp.status.is_success() {
                    return Err(resp.status_error());
                }
                serde_json::from_slice(&resp.body).unwrap_or(Value::Null)
            };
            let message_id = str_any(&val, &["message_id", "comment_id", "id"])
                .unwrap_or_else(|| format!("msg_{}", req.idempotency_key));
            Ok(PostReplyResult { message_id })
        })
    }
}

/// Compute exponential reconnect delay with bounded deterministic jitter, honoring server `retry:`.
#[must_use]
pub fn compute_reconnect_backoff(
    attempt: u32,
    base_ms: u64,
    max_ms: u64,
    server_retry_ms: Option<u64>,
) -> Duration {
    let shift = attempt.min(10);
    let exp = base_ms.saturating_mul(1u64 << shift).min(max_ms);
    let floor = server_retry_ms.map_or(exp, |hint| hint.max(exp).min(max_ms));
    let mut jitter_byte = [0u8; 1];
    let _ = getrandom::getrandom(&mut jitter_byte);
    let jitter = u64::from(jitter_byte[0]) % (floor / 4).max(1);
    Duration::from_millis(floor.saturating_add(jitter).min(max_ms))
}

/// Decode one SSE frame into an [`IncomingChatEvent`], supporting both canonical relay JSON and
/// common issue-tracker/Keel field names.
#[must_use]
pub fn parse_sse_chat_event(source_id: &str, sse: &SseEvent) -> Option<IncomingChatEvent> {
    let raw = sse.data.trim();
    if raw.is_empty() || raw == "[DONE]" {
        return None;
    }
    let val: Value = serde_json::from_str(raw).ok()?;
    if !val.is_object() {
        return None;
    }
    if let Ok(mut canonical) = serde_json::from_value::<IncomingChatEvent>(val.clone()) {
        if canonical.source_id.trim().is_empty() {
            source_id.clone_into(&mut canonical.source_id);
        }
        if canonical.event_id.trim().is_empty()
            && let Some(id) = sse.id.as_deref()
        {
            id.clone_into(&mut canonical.event_id);
        }
        return (!canonical.event_id.is_empty() && !canonical.thread_id.is_empty())
            .then_some(canonical);
    }

    let event_id = str_any(&val, &["event_id", "id"])
        .or_else(|| sse.id.clone())?;
    let thread_id = str_any(&val, &["thread_id", "issue_id", "ticket_id", "conversation_id"])?;
    let message_id = str_any(&val, &["message_id", "comment_id", "id"])
        .unwrap_or_else(|| event_id.clone());
    let parent_message_id = str_any(&val, &["parent_message_id", "reply_to", "in_reply_to"]);
    let author_id = str_any(&val, &["author_id", "author", "user_id", "sender"])
        .unwrap_or_else(|| "unknown".to_owned());
    let author_name = str_any(&val, &["author_name", "sender_name"]);
    let author_is_bot = val
        .get("author_is_bot")
        .or_else(|| val.get("is_bot"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let title = str_any(&val, &["title", "subject"]);
    let body = str_any(&val, &["body", "text", "content", "message"]).unwrap_or_default();
    let labels = val
        .get("labels")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    let workspace_hint = str_any(&val, &["workspace_hint", "workspace_id", "workspace"]);
    let skill_hint = str_any(&val, &["skill_hint", "skill"]);
    let timestamp_ms = val
        .get("timestamp_ms")
        .and_then(Value::as_u64)
        .unwrap_or_else(hrn_edge_ipc::auth::now_unix_ms);

    Some(IncomingChatEvent {
        event_id,
        source_id: source_id.to_owned(),
        thread_id,
        message_id,
        parent_message_id,
        author_id,
        author_name,
        author_is_bot,
        title,
        body,
        labels,
        workspace_hint,
        skill_hint,
        timestamp_ms,
    })
}

fn decode_thread_context(thread_id: &str, val: &Value) -> ThreadContext {
    if let Ok(ctx) = serde_json::from_value::<ThreadContext>(val.clone())
        && !ctx.thread_id.is_empty()
    {
        return ctx;
    }
    let title = str_any(val, &["title", "subject"]);
    let labels = val
        .get("labels")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    let messages = val
        .get("messages")
        .or_else(|| val.get("comments"))
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .enumerate()
                .map(|(i, item)| ThreadMessage {
                    message_id: str_any(item, &["message_id", "comment_id", "id"])
                        .unwrap_or_else(|| format!("m_{i}")),
                    author_id: str_any(item, &["author_id", "author", "user_id"])
                        .unwrap_or_else(|| "unknown".to_owned()),
                    author_name: str_any(item, &["author_name", "sender_name"]),
                    body: str_any(item, &["body", "text", "content"]).unwrap_or_default(),
                    timestamp_ms: item.get("timestamp_ms").and_then(Value::as_u64).unwrap_or(0),
                })
                .collect()
        })
        .unwrap_or_default();
    ThreadContext {
        thread_id: thread_id.to_owned(),
        title,
        labels,
        messages,
    }
}

fn decode_claim_outcome(val: &Value, event_id: &str) -> ClaimOutcome {
    let status = val.get("status").and_then(Value::as_str).unwrap_or("claimed");
    if status.eq_ignore_ascii_case("already_claimed")
        || val.get("claimed").and_then(Value::as_bool) == Some(false)
    {
        return ClaimOutcome::AlreadyClaimed {
            owner: val.get("owner").and_then(Value::as_str).map(str::to_owned),
        };
    }
    let lease_id = str_any(val, &["lease_id", "claim_id", "id"])
        .unwrap_or_else(|| format!("lease_{event_id}"));
    ClaimOutcome::Claimed { lease_id }
}

fn str_any(val: &Value, keys: &[&str]) -> Option<String> {
    for key in keys {
        if let Some(s) = val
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
