//! Strict NDJSON JSON-RPC 2.0 framing for ACP (Agent Client Protocol) over stdio.
//!
//! Preserves all unknown fields (`_meta`, `messageId`, `toolCallId`, `configOptions`, etc.)
//! verbatim so proxied ACP messages never drop vendor extensions.

use hrn_kernel::{HrnError, Result};
use serde_json::{Map, Value, json};
use std::io::Write as _;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;

/// Standard JSON-RPC 2.0 internal error code.
pub const RPC_INTERNAL_ERROR: i64 = -32603;
/// Standard JSON-RPC 2.0 invalid params error code.
pub const RPC_INVALID_PARAMS: i64 = -32602;
/// Standard JSON-RPC 2.0 method not found error code.
pub const RPC_METHOD_NOT_FOUND: i64 = -32601;

/// Parsed JSON-RPC 2.0 frame preserving raw parameter/result payloads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RpcMessage {
    /// Request expecting a response with matching `id`.
    Request {
        /// JSON-RPC request identifier (`Number` or `String`).
        id: Value,
        /// JSON-RPC method name.
        method: String,
        /// Optional raw request parameters.
        params: Option<Value>,
    },
    /// One-way notification (no `id`).
    Notification {
        /// JSON-RPC notification method name.
        method: String,
        /// Optional raw notification parameters.
        params: Option<Value>,
    },
    /// Response to an earlier request (`result` or `error`).
    Response {
        /// Matching request identifier.
        id: Value,
        /// Success result payload, if present.
        result: Option<Value>,
        /// JSON-RPC error object, if present.
        error: Option<Value>,
    },
}

impl RpcMessage {
    /// Construct a JSON-RPC 2.0 request.
    #[must_use]
    pub fn request(id: Value, method: impl Into<String>, params: Value) -> Self {
        Self::Request {
            id,
            method: method.into(),
            params: Some(params),
        }
    }

    /// Construct a JSON-RPC 2.0 notification.
    #[must_use]
    pub fn notification(method: impl Into<String>, params: Value) -> Self {
        Self::Notification {
            method: method.into(),
            params: Some(params),
        }
    }

    /// Construct a successful JSON-RPC 2.0 response.
    #[must_use]
    pub const fn ok_response(id: Value, result: Value) -> Self {
        Self::Response {
            id,
            result: Some(result),
            error: None,
        }
    }

    /// Construct a JSON-RPC 2.0 error response.
    #[must_use]
    pub fn err_response(id: Value, code: i64, message: impl Into<String>) -> Self {
        Self::Response {
            id,
            result: None,
            error: Some(json!({
                "code": code,
                "message": message.into(),
            })),
        }
    }

    /// Parse one NDJSON line into an [`RpcMessage`].
    pub fn parse_line(line: &str) -> Result<Self> {
        let val: Value = serde_json::from_str(line)
            .map_err(|e| HrnError::Config(format!("invalid JSON-RPC line: {e}")))?;
        let Some(mut obj) = val.as_object().cloned() else {
            return Err(HrnError::Config(
                "JSON-RPC message must be a JSON object".to_owned(),
            ));
        };
        let id = obj.remove("id").filter(|v| !v.is_null());
        let method = obj
            .remove("method")
            .and_then(|v| v.as_str().map(str::to_owned));

        match (id, method) {
            (Some(id), Some(method)) => Ok(Self::Request {
                id,
                method,
                params: obj.remove("params"),
            }),
            (None, Some(method)) => Ok(Self::Notification {
                method,
                params: obj.remove("params"),
            }),
            (Some(id), None) => Ok(Self::Response {
                id,
                result: obj.remove("result"),
                error: obj.remove("error"),
            }),
            (None, None) => Err(HrnError::Config(
                "JSON-RPC object has neither `id` nor `method`".to_owned(),
            )),
        }
    }

    /// Serialize as a single newline-terminated NDJSON line (`"jsonrpc":"2.0"` guaranteed).
    pub fn to_ndjson_line(&self) -> Result<String> {
        let mut map = Map::new();
        map.insert("jsonrpc".to_owned(), Value::String("2.0".to_owned()));
        match self {
            Self::Request { id, method, params } => {
                map.insert("id".to_owned(), id.clone());
                map.insert("method".to_owned(), Value::String(method.clone()));
                if let Some(p) = params {
                    map.insert("params".to_owned(), p.clone());
                }
            }
            Self::Notification { method, params } => {
                map.insert("method".to_owned(), Value::String(method.clone()));
                if let Some(p) = params {
                    map.insert("params".to_owned(), p.clone());
                }
            }
            Self::Response { id, result, error } => {
                map.insert("id".to_owned(), id.clone());
                if let Some(err) = error {
                    map.insert("error".to_owned(), err.clone());
                } else {
                    map.insert("result".to_owned(), result.clone().unwrap_or(Value::Null));
                }
            }
        }
        let mut encoded = serde_json::to_string(&Value::Object(map))
            .map_err(|e| HrnError::Internal(format!("serialize JSON-RPC frame: {e}")))?;
        encoded.push('\n');
        Ok(encoded)
    }
}

/// Spawn a dedicated NDJSON writer task flushing every line immediately.
pub fn spawn_ndjson_writer<W>(
    mut writer: W,
) -> (
    mpsc::UnboundedSender<RpcMessage>,
    tokio::task::JoinHandle<()>,
)
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    let (tx, mut rx) = mpsc::unbounded_channel::<RpcMessage>();
    let handle = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            let Ok(line) = msg.to_ndjson_line() else {
                continue;
            };
            if writer.write_all(line.as_bytes()).await.is_err() {
                break;
            }
            if writer.flush().await.is_err() {
                break;
            }
        }
    });
    (tx, handle)
}

/// Read the next non-empty line from an NDJSON stream (`Ok(None)` on EOF).
pub async fn read_ndjson_line<R>(reader: &mut R) -> std::io::Result<Option<String>>
where
    R: AsyncBufRead + Unpin,
{
    let mut buf = String::new();
    loop {
        buf.clear();
        let n = reader.read_line(&mut buf).await?;
        if n == 0 {
            return Ok(None);
        }
        let trimmed = buf.trim();
        if !trimmed.is_empty() {
            return Ok(Some(trimmed.to_owned()));
        }
    }
}

/// Write a diagnostic line strictly to stderr (never touching stdout JSON-RPC framing).
pub fn acp_stderr_log(msg: &str) {
    let mut stderr = std::io::stderr().lock();
    let _ = stderr.write_all(b"[hrn-acp] ");
    let _ = stderr.write_all(msg.as_bytes());
    let _ = stderr.write_all(b"\n");
    let _ = stderr.flush();
}

/// Stable string key for matching JSON-RPC request IDs (`Number` or `String`).
#[must_use]
pub fn rpc_id_key(id: &Value) -> String {
    match id {
        Value::Number(n) => format!("n:{n}"),
        Value::String(s) => format!("s:{s}"),
        other => format!("v:{other}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_request_notification_and_response() {
        let req = RpcMessage::request(json!(1), "initialize", json!({"protocolVersion": 1}));
        let line = req.to_ndjson_line().expect("serialize req");
        assert!(line.ends_with('\n'));
        assert_eq!(RpcMessage::parse_line(line.trim()).expect("parse req"), req);

        let notif = RpcMessage::notification("session/update", json!({"sessionId": "s1"}));
        let line = notif.to_ndjson_line().expect("serialize notif");
        assert_eq!(
            RpcMessage::parse_line(line.trim()).expect("parse notif"),
            notif
        );

        let resp = RpcMessage::ok_response(json!("abc"), json!({"ok": true}));
        let line = resp.to_ndjson_line().expect("serialize resp");
        assert_eq!(
            RpcMessage::parse_line(line.trim()).expect("parse resp"),
            resp
        );

        let err = RpcMessage::err_response(json!(7), RPC_INTERNAL_ERROR, "boom");
        let line = err.to_ndjson_line().expect("serialize err");
        assert_eq!(RpcMessage::parse_line(line.trim()).expect("parse err"), err);
    }

    #[test]
    fn rpc_id_key_distinguishes_numbers_from_strings() {
        assert_ne!(rpc_id_key(&json!(1)), rpc_id_key(&json!("1")));
        assert_eq!(rpc_id_key(&json!(42)), rpc_id_key(&json!(42)));
    }
}
