//! Shared `hyper` HTTP/1.1, JSON body, SSE streaming, bearer-auth, and WebSocket upgrade
//! helpers used by both [`crate::DaemonServer`] and [`crate::MobileWebServer`].

use crate::auth::ct_eq;
use crate::protocol::{DaemonEvent, ErrorResponse};
use bytes::Bytes;
use hrn_kernel::HrnError;
use http::{HeaderValue, Request, Response, StatusCode, header};
use http_body::{Body, Frame};
use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper::upgrade::OnUpgrade;
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::convert::Infallible;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, watch};

/// Maximum JSON request body accepted by IPC HTTP endpoints (2 MiB).
pub const MAX_REQUEST_BODY: usize = 2 * 1024 * 1024;

/// Streaming or single-chunk HTTP response body backed by a bounded `mpsc` byte channel.
pub enum RespBody {
    /// Single buffered response payload (or empty when `None`).
    Once(Option<Bytes>),
    /// Incremental streaming payload (used for SSE responses).
    Stream(mpsc::Receiver<Bytes>),
}

impl RespBody {
    /// Empty HTTP body (e.g., for `101 Switching Protocols` responses).
    #[must_use]
    pub const fn empty() -> Self {
        Self::Once(None)
    }

    /// Single-chunk buffered body.
    #[must_use]
    pub fn bytes(data: impl Into<Bytes>) -> Self {
        Self::Once(Some(data.into()))
    }

    /// Streaming body reading chunks from `rx`.
    #[must_use]
    pub const fn stream(rx: mpsc::Receiver<Bytes>) -> Self {
        Self::Stream(rx)
    }
}

impl Body for RespBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<Frame<Self::Data>, Self::Error>>> {
        match &mut *self {
            Self::Once(slot) => Poll::Ready(slot.take().map(|b| Ok(Frame::data(b)))),
            Self::Stream(rx) => match rx.poll_recv(cx) {
                Poll::Ready(Some(chunk)) => Poll::Ready(Some(Ok(Frame::data(chunk)))),
                Poll::Ready(None) => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            },
        }
    }
}

/// Response header profile matching either the loopback IPC daemon or the browser-facing web API.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeaderProfile {
    /// Local loopback daemon API (`Content-Type: application/json`).
    Loopback,
    /// Browser/PWA API (`charset=utf-8`, `Cache-Control: no-store`, `X-Content-Type-Options: nosniff`).
    Web,
}

/// Configuration for [`sse_response`] event names, keepalive pings, and shutdown cancellation.
pub struct SseOptions {
    /// SSE `event:` field value (e.g., `"agent"` or `"daemon"`).
    pub event_name: &'static str,
    /// Optional keepalive comment interval (`: ping\n\n`).
    pub keepalive: Option<Duration>,
    /// Optional shutdown watch channel terminating the SSE stream promptly when `true`.
    pub shutdown_rx: Option<watch::Receiver<bool>>,
    /// Response header profile controlling security headers on the SSE response.
    pub profile: HeaderProfile,
}

/// Stream [`DaemonEvent`]s from `rx` as a Server-Sent Events HTTP response.
pub fn sse_response(rx: broadcast::Receiver<DaemonEvent>, opts: SseOptions) -> Response<RespBody> {
    sse_stream_response(rx, opts, |item| item.seq)
}

/// Stream any serializable broadcast event `T` from `rx` as a Server-Sent Events HTTP response.
pub fn sse_stream_response<T, F>(
    mut rx: broadcast::Receiver<T>,
    opts: SseOptions,
    seq_fn: F,
) -> Response<RespBody>
where
    T: Serialize + Clone + Send + 'static,
    F: Fn(&T) -> u64 + Send + 'static,
{
    let (tx, body_rx) = mpsc::channel::<Bytes>(64);
    let event_name = opts.event_name;
    let keepalive = opts.keepalive;
    let mut shutdown_rx = opts.shutdown_rx;
    tokio::spawn(async move {
        if tx
            .send(Bytes::from_static(b": connected\n\n"))
            .await
            .is_err()
        {
            return;
        }
        let mut ping = keepalive.map(tokio::time::interval);
        if let Some(interval) = ping.as_mut() {
            interval.tick().await;
        }
        loop {
            tokio::select! {
                changed = async {
                    match shutdown_rx.as_mut() {
                        Some(srx) => srx.changed().await,
                        None => std::future::pending().await,
                    }
                } => {
                    if changed.is_err() || shutdown_rx.as_ref().is_some_and(|srx| *srx.borrow()) {
                        break;
                    }
                }
                () = async {
                    match ping.as_mut() {
                        Some(interval) => {
                            interval.tick().await;
                        }
                        None => std::future::pending::<()>().await,
                    }
                } => {
                    if tx.send(Bytes::from_static(b": ping\n\n")).await.is_err() {
                        break;
                    }
                }
                ev = rx.recv() => match ev {
                    Ok(item) => {
                        if let Ok(json) = serde_json::to_string(&item) {
                            let id = seq_fn(&item);
                            let frame =
                                format!("id: {id}\nevent: {event_name}\ndata: {json}\n\n");
                            if tx.send(Bytes::from(frame)).await.is_err() {
                                break;
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        let frame = format!(": lagged {n} events\n\n");
                        if tx.send(Bytes::from(frame)).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    });

    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/event-stream; charset=utf-8")
        .header(header::CACHE_CONTROL, "no-cache")
        .header("x-accel-buffering", "no");
    if opts.profile == HeaderProfile::Web {
        builder = builder.header(header::X_CONTENT_TYPE_OPTIONS, "nosniff");
    }
    builder.body(RespBody::stream(body_rx)).unwrap_or_else(|_| {
        json_error(
            opts.profile,
            StatusCode::INTERNAL_SERVER_ERROR,
            "sse response error",
        )
    })
}

/// Build an SSE streaming response that replays `initial` persisted events first and then forwards
/// live broadcast events, deduplicating persisted items with `0 < seq <= last_sent_seq` while
/// forwarding ephemeral (`seq == 0`) live deltas without overwriting `Last-Event-ID`.
pub fn sse_stream_response_with_replay<T, F>(
    initial: Vec<T>,
    mut rx: broadcast::Receiver<T>,
    opts: SseOptions,
    seq_fn: F,
) -> Response<RespBody>
where
    T: Clone + Serialize + Send + 'static,
    F: Fn(&T) -> u64 + Send + 'static,
{
    let (body_tx, body_rx) = mpsc::channel::<Bytes>(128);
    tokio::spawn(async move {
        let mut last_persisted_seq = 0u64;
        for item in initial {
            let seq = seq_fn(&item);
            if seq > last_persisted_seq {
                last_persisted_seq = seq;
            }
            if let Ok(json) = serde_json::to_string(&item) {
                let frame = if seq > 0 {
                    format!("id: {seq}\nevent: {}\ndata: {json}\n\n", opts.event_name)
                } else {
                    format!("event: {}\ndata: {json}\n\n", opts.event_name)
                };
                if body_tx.send(Bytes::from(frame)).await.is_err() {
                    return;
                }
            }
        }
        let mut shutdown_rx = opts.shutdown_rx;
        let mut ping = opts.keepalive.map(tokio::time::interval);
        if let Some(ref mut iv) = ping {
            iv.tick().await;
        }
        loop {
            tokio::select! {
                () = async {
                    match shutdown_rx.as_mut() {
                        Some(srx) => { let _ = srx.changed().await; }
                        None => std::future::pending::<()>().await,
                    }
                } => break,
                () = async {
                    match ping.as_mut() {
                        Some(iv) => { iv.tick().await; }
                        None => std::future::pending::<()>().await,
                    }
                } => {
                    if body_tx.send(Bytes::from_static(b": ping\n\n")).await.is_err() {
                        break;
                    }
                }
                ev = rx.recv() => match ev {
                    Ok(item) => {
                        let seq = seq_fn(&item);
                        if seq > 0 && seq <= last_persisted_seq {
                            continue;
                        }
                        if seq > last_persisted_seq {
                            last_persisted_seq = seq;
                        }
                        if let Ok(json) = serde_json::to_string(&item) {
                            let frame = if seq > 0 {
                                format!("id: {seq}\nevent: {}\ndata: {json}\n\n", opts.event_name)
                            } else {
                                format!("event: {}\ndata: {json}\n\n", opts.event_name)
                            };
                            if body_tx.send(Bytes::from(frame)).await.is_err() {
                                break;
                            }
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        let frame = format!(": lagged {n} events\n\n");
                        if body_tx.send(Bytes::from(frame)).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    });

    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/event-stream; charset=utf-8")
        .header(header::CACHE_CONTROL, "no-cache")
        .header("x-accel-buffering", "no");
    if opts.profile == HeaderProfile::Web {
        builder = builder.header(header::X_CONTENT_TYPE_OPTIONS, "nosniff");
    }
    builder.body(RespBody::stream(body_rx)).unwrap_or_else(|_| {
        json_error(
            opts.profile,
            StatusCode::INTERNAL_SERVER_ERROR,
            "sse response error",
        )
    })
}

/// Read and deserialize a JSON request body bounded by [`MAX_REQUEST_BODY`].
pub async fn read_json<T: DeserializeOwned>(
    req: Request<Incoming>,
    profile: HeaderProfile,
) -> std::result::Result<T, Box<Response<RespBody>>> {
    let mut body = req.into_body();
    let mut buf = Vec::new();
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|e| {
            Box::new(json_error(
                profile,
                StatusCode::BAD_REQUEST,
                &format!("read body: {e}"),
            ))
        })?;
        if let Some(chunk) = frame.data_ref() {
            if buf.len().saturating_add(chunk.len()) > MAX_REQUEST_BODY {
                return Err(Box::new(json_error(
                    profile,
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "request body exceeds limit",
                )));
            }
            buf.extend_from_slice(chunk);
        }
    }
    serde_json::from_slice(&buf).map_err(|e| {
        Box::new(json_error(
            profile,
            StatusCode::BAD_REQUEST,
            &format!("invalid JSON: {e}"),
        ))
    })
}

/// Serialize `payload` as a JSON HTTP response with headers matching `profile`.
pub fn json_ok<T: Serialize>(
    profile: HeaderProfile,
    status: StatusCode,
    payload: &T,
) -> Response<RespBody> {
    let body = serde_json::to_vec(payload).unwrap_or_else(|_| b"{}".to_vec());
    let mut builder = Response::builder().status(status);
    builder = match profile {
        HeaderProfile::Loopback => builder.header(header::CONTENT_TYPE, "application/json"),
        HeaderProfile::Web => builder
            .header(header::CONTENT_TYPE, "application/json; charset=utf-8")
            .header(header::CACHE_CONTROL, "no-store")
            .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
    };
    builder
        .body(RespBody::bytes(body))
        .unwrap_or_else(|_| Response::new(RespBody::empty()))
}

/// Return a JSON [`ErrorResponse`] with `status` and `msg`.
pub fn json_error(profile: HeaderProfile, status: StatusCode, msg: &str) -> Response<RespBody> {
    json_ok(
        profile,
        status,
        &ErrorResponse {
            error: msg.to_owned(),
        },
    )
}

/// Return a UTF-8 `text/plain` error response with `status` and `msg`.
pub fn text_error(profile: HeaderProfile, status: StatusCode, msg: &str) -> Response<RespBody> {
    let mut builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8");
    if profile == HeaderProfile::Web {
        builder = builder
            .header(header::CACHE_CONTROL, "no-store")
            .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff");
    }
    builder
        .body(RespBody::bytes(msg.to_owned()))
        .unwrap_or_else(|_| Response::new(RespBody::empty()))
}

/// Map an [`HrnError`] to a standard JSON error response with appropriate HTTP status.
pub fn err_to_response(profile: HeaderProfile, err: &HrnError) -> Response<RespBody> {
    let status = match err {
        HrnError::Auth(_) => StatusCode::UNAUTHORIZED,
        HrnError::Config(_) | HrnError::Tool(_) => StatusCode::BAD_REQUEST,
        HrnError::Store(_) => StatusCode::NOT_FOUND,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    json_error(profile, status, &err.to_string())
}

/// Extract the trimmed token from an `Authorization: Bearer <token>` header.
#[must_use]
pub fn extract_bearer(auth: Option<&HeaderValue>) -> Option<&str> {
    let raw = auth.and_then(|v| v.to_str().ok())?;
    raw.strip_prefix("Bearer ").map(str::trim)
}

/// Verify an `Authorization: Bearer <token>` header against `expected_token` in constant time.
#[must_use]
pub fn verify_bearer(auth: Option<&HeaderValue>, expected_token: &str) -> bool {
    extract_bearer(auth).is_some_and(|tok| ct_eq(tok.as_bytes(), expected_token.as_bytes()))
}

/// Extract a query parameter value by exact `key` from a URI query string (`a=1&token=xyz`).
#[must_use]
pub fn extract_query_param(query: Option<&str>, key: &str) -> Option<String> {
    let q = query?;
    for pair in q.split('&') {
        let Some((k, v)) = pair.split_once('=') else {
            continue;
        };
        if k == key {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                return Some(percent_decode_simple(trimmed));
            }
        }
    }
    None
}

fn percent_decode_simple(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut idx = 0;
    while idx < bytes.len() {
        if bytes.get(idx) == Some(&b'%')
            && let (Some(&hi), Some(&lo)) = (bytes.get(idx + 1), bytes.get(idx + 2))
            && let (Some(h), Some(l)) = (hex_nibble(hi), hex_nibble(lo))
        {
            out.push((h << 4) | l);
            idx += 3;
            continue;
        }
        if let Some(&b) = bytes.get(idx) {
            out.push(b);
        }
        idx += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

const fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Return `true` iff `host` names a loopback interface (`127.0.0.1`, `localhost`, or `[::1]`).
#[must_use]
pub fn is_loopback_host(host: Option<&HeaderValue>) -> bool {
    let Some(raw) = host.and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let trimmed = raw.trim();
    if let Some(rest) = trimmed.strip_prefix("[::1]") {
        return rest.is_empty() || rest.starts_with(':');
    }
    let name = trimmed.split(':').next().unwrap_or("");
    name.eq_ignore_ascii_case("127.0.0.1") || name.eq_ignore_ascii_case("localhost")
}

/// Validate an HTTP/1.1 WebSocket upgrade request and return the `101 Switching Protocols`
/// response paired with a [`hyper::upgrade::OnUpgrade`] handle.
///
/// Connections calling this helper must be served with hyper's `.with_upgrades()` enabled.
/// Pass the resolved [`hyper::upgrade::Upgraded`] stream to [`hrn_edge_http::split_upgraded_ws`].
pub fn upgrade_websocket(
    req: Request<Incoming>,
    profile: HeaderProfile,
) -> std::result::Result<(Response<RespBody>, OnUpgrade), Box<Response<RespBody>>> {
    let upgrade_ok = req
        .headers()
        .get(header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
    let key = req
        .headers()
        .get("sec-websocket-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let Some(key) = key.filter(|_| upgrade_ok) else {
        return Err(Box::new(json_error(
            profile,
            StatusCode::BAD_REQUEST,
            "expected WebSocket upgrade",
        )));
    };
    let on_upgrade = hyper::upgrade::on(req);
    let resp = hrn_edge_http::ws_upgrade_response(&key, RespBody::empty());
    Ok((resp, on_upgrade))
}
