//! Shared `hyper` HTTP/1.1, JSON body, SSE streaming, bearer-auth, and WebSocket upgrade
//! helpers used by both [`crate::DaemonServer`] and [`crate::MobileWebServer`].

use crate::auth::ct_eq;
use crate::mux_protocol::{MuxResync, MuxResyncReason};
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
    /// Report a lagged subscriber with an `event: resync` frame (see [`MuxResync`]) instead
    /// of a `: lagged` comment.
    pub resync_on_lag: bool,
}

/// `event: resync` SSE frame carrying `resync`.
#[must_use]
pub fn sse_resync_frame(resync: &MuxResync) -> Bytes {
    let json = serde_json::to_string(resync).unwrap_or_else(|_| "{}".to_owned());
    Bytes::from(format!("event: resync\ndata: {json}\n\n"))
}

fn lag_frame(missed: u64, resync: bool) -> Bytes {
    if resync {
        sse_resync_frame(&MuxResync {
            reason: MuxResyncReason::Lagged,
            missed: Some(missed),
            latest_seq: None,
        })
    } else {
        Bytes::from(format!(": lagged {missed} events\n\n"))
    }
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
    let resync_on_lag = opts.resync_on_lag;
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
                        if tx.send(lag_frame(n, resync_on_lag)).await.is_err() {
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
    rx: broadcast::Receiver<T>,
    opts: SseOptions,
    seq_fn: F,
) -> Response<RespBody>
where
    T: Clone + Serialize + Send + 'static,
    F: Fn(&T) -> u64 + Send + 'static,
{
    replay_then_live(Vec::new(), initial, rx, opts, seq_fn, true)
}

/// Write the raw `lead` frames (comments, a `resync` notice), then `initial`, then live events.
/// Live events are dropped only when `initial` already carried them; past that they go out
/// as they come, even out of seq order.
pub fn sse_stream_response_with_lead<T, F>(
    lead: Vec<Bytes>,
    initial: Vec<T>,
    rx: broadcast::Receiver<T>,
    opts: SseOptions,
    seq_fn: F,
) -> Response<RespBody>
where
    T: Clone + Serialize + Send + 'static,
    F: Fn(&T) -> u64 + Send + 'static,
{
    replay_then_live(lead, initial, rx, opts, seq_fn, false)
}

/// Target byte threshold for coalescing replayed SSE frames into a single HTTP chunk before
/// switching to 0-latency per-event live streaming.
const SSE_REPLAY_COALESCE_BYTES: usize = 32 * 1024;

/// Serialize `initial` replay items into coalesced [`SSE_REPLAY_COALESCE_BYTES`] chunks and send
/// them over `body_tx`. Returns `Some(last_persisted_seq)` on success, or `None` if the receiver
/// closed mid-replay.
async fn send_coalesced_replay<T, F>(
    body_tx: &mpsc::Sender<Bytes>,
    initial: Vec<T>,
    event_name: &str,
    seq_fn: F,
) -> Option<(u64, F)>
where
    T: Serialize,
    F: Fn(&T) -> u64,
{
    use std::fmt::Write as _;

    let mut last_persisted_seq = 0u64;
    if initial.is_empty() {
        return Some((last_persisted_seq, seq_fn));
    }
    let mut replay_buf = String::with_capacity(SSE_REPLAY_COALESCE_BYTES);
    for item in initial {
        let seq = seq_fn(&item);
        if seq > last_persisted_seq {
            last_persisted_seq = seq;
        }
        if let Ok(json) = serde_json::to_string(&item) {
            if seq > 0 {
                let _ = write!(
                    replay_buf,
                    "id: {seq}\nevent: {event_name}\ndata: {json}\n\n"
                );
            } else {
                let _ = write!(replay_buf, "event: {event_name}\ndata: {json}\n\n");
            }
            if replay_buf.len() >= SSE_REPLAY_COALESCE_BYTES {
                let chunk = std::mem::replace(
                    &mut replay_buf,
                    String::with_capacity(SSE_REPLAY_COALESCE_BYTES),
                );
                body_tx.send(Bytes::from(chunk)).await.ok()?;
            }
        }
    }
    if !replay_buf.is_empty() {
        body_tx.send(Bytes::from(replay_buf)).await.ok()?;
    }
    Some((last_persisted_seq, seq_fn))
}

fn replay_then_live<T, F>(
    lead: Vec<Bytes>,
    initial: Vec<T>,
    mut rx: broadcast::Receiver<T>,
    opts: SseOptions,
    seq_fn: F,
    dedup_live: bool,
) -> Response<RespBody>
where
    T: Clone + Serialize + Send + 'static,
    F: Fn(&T) -> u64 + Send + 'static,
{
    let (body_tx, body_rx) = mpsc::channel::<Bytes>(128);
    tokio::spawn(async move {
        for frame in lead {
            if body_tx.send(frame).await.is_err() {
                return;
            }
        }
        let Some((mut last_persisted_seq, seq_fn)) =
            send_coalesced_replay(&body_tx, initial, opts.event_name, seq_fn).await
        else {
            return;
        };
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
                        if dedup_live && seq > last_persisted_seq {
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
                        if body_tx.send(lag_frame(n, opts.resync_on_lag)).await.is_err() {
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
    read_json_body(req.into_body(), profile).await
}

/// [`read_json`] over a bare body, for callers that do not hold a `hyper` request.
pub async fn read_json_body<T, B>(
    body: B,
    profile: HeaderProfile,
) -> std::result::Result<T, Box<Response<RespBody>>>
where
    T: DeserializeOwned,
    B: Body<Data = Bytes> + Unpin,
    B::Error: std::fmt::Display,
{
    let buf = read_body_bytes(body, profile).await?;
    serde_json::from_slice(&buf).map_err(|e| {
        Box::new(json_error(
            profile,
            StatusCode::BAD_REQUEST,
            &format!("invalid JSON: {e}"),
        ))
    })
}

/// Collect a request body bounded by [`MAX_REQUEST_BODY`].
pub async fn read_body_bytes<B>(
    body: B,
    profile: HeaderProfile,
) -> std::result::Result<Vec<u8>, Box<Response<RespBody>>>
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: std::fmt::Display,
{
    read_body_bytes_up_to(body, profile, MAX_REQUEST_BODY).await
}

/// Collect a request body of at most `limit` bytes (413 past it).
pub async fn read_body_bytes_up_to<B>(
    mut body: B,
    profile: HeaderProfile,
    limit: usize,
) -> std::result::Result<Vec<u8>, Box<Response<RespBody>>>
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: std::fmt::Display,
{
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
            if buf.len().saturating_add(chunk.len()) > limit {
                return Err(Box::new(json_error(
                    profile,
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "request body exceeds limit",
                )));
            }
            buf.extend_from_slice(chunk);
        }
    }
    Ok(buf)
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

/// Wire error kinds of the daemon HTTP API: the one table that decides an error's status and
/// its `code` (see `docs/DAEMON_HTTP_API.md`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    /// Malformed or semantically invalid request.
    BadRequest,
    /// Missing or invalid credentials.
    Unauthorized,
    /// Valid credentials that may not touch this resource.
    Forbidden,
    /// The route or the addressed entity does not exist.
    NotFound,
    /// The route exists but not for this method.
    MethodNotAllowed,
    /// Another operation on the same entity is in flight.
    Conflict,
    /// The entity's current state forbids the operation.
    InvalidState,
    /// Request body above [`MAX_REQUEST_BODY`].
    PayloadTooLarge,
    /// Body in a content type the route does not take.
    UnsupportedMediaType,
    /// Caller exceeded a rate limit.
    RateLimited,
    /// A dependency of the route is not up yet.
    Unavailable,
    /// Daemon-side failure (storage, I/O, provider, bug).
    Internal,
    /// The daemon was started without the feature behind the route (mux disabled).
    NotImplemented,
}

impl ErrorKind {
    /// HTTP status for this kind.
    #[must_use]
    pub const fn status(self) -> StatusCode {
        match self {
            Self::BadRequest => StatusCode::BAD_REQUEST,
            Self::Unauthorized => StatusCode::UNAUTHORIZED,
            Self::Forbidden => StatusCode::FORBIDDEN,
            Self::NotFound => StatusCode::NOT_FOUND,
            Self::MethodNotAllowed => StatusCode::METHOD_NOT_ALLOWED,
            Self::Conflict | Self::InvalidState => StatusCode::CONFLICT,
            Self::PayloadTooLarge => StatusCode::PAYLOAD_TOO_LARGE,
            Self::UnsupportedMediaType => StatusCode::UNSUPPORTED_MEDIA_TYPE,
            Self::RateLimited => StatusCode::TOO_MANY_REQUESTS,
            Self::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
            Self::Internal => StatusCode::INTERNAL_SERVER_ERROR,
            Self::NotImplemented => StatusCode::NOT_IMPLEMENTED,
        }
    }

    /// Stable `code` string carried in the error body.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::BadRequest => "bad_request",
            Self::Unauthorized => "unauthorized",
            Self::Forbidden => "forbidden",
            Self::NotFound => "not_found",
            Self::MethodNotAllowed => "method_not_allowed",
            Self::Conflict => "conflict",
            Self::InvalidState => "invalid_state",
            Self::PayloadTooLarge => "payload_too_large",
            Self::UnsupportedMediaType => "unsupported_media_type",
            Self::RateLimited => "rate_limited",
            Self::Unavailable => "unavailable",
            Self::Internal => "internal",
            Self::NotImplemented => "not_implemented",
        }
    }

    /// Kind of a handler-built error that only names a status.
    #[must_use]
    pub fn from_status(status: StatusCode) -> Self {
        match status {
            StatusCode::BAD_REQUEST => Self::BadRequest,
            StatusCode::UNAUTHORIZED => Self::Unauthorized,
            StatusCode::FORBIDDEN => Self::Forbidden,
            StatusCode::NOT_FOUND => Self::NotFound,
            StatusCode::METHOD_NOT_ALLOWED => Self::MethodNotAllowed,
            StatusCode::CONFLICT => Self::Conflict,
            StatusCode::PAYLOAD_TOO_LARGE => Self::PayloadTooLarge,
            StatusCode::UNSUPPORTED_MEDIA_TYPE => Self::UnsupportedMediaType,
            StatusCode::TOO_MANY_REQUESTS => Self::RateLimited,
            StatusCode::SERVICE_UNAVAILABLE => Self::Unavailable,
            StatusCode::NOT_IMPLEMENTED => Self::NotImplemented,
            _ => Self::Internal,
        }
    }

    /// Kind of an engine error.
    #[must_use]
    pub const fn of(err: &HrnError) -> Self {
        match err {
            HrnError::Auth(_) => Self::Unauthorized,
            HrnError::Config(_) | HrnError::Tool(_) => Self::BadRequest,
            HrnError::NotFound(_) => Self::NotFound,
            HrnError::Conflict(_) => Self::Conflict,
            HrnError::InvalidState(_) => Self::InvalidState,
            HrnError::Cancelled
            | HrnError::Provider { .. }
            | HrnError::Store(_)
            | HrnError::Io(_)
            | HrnError::MaxSteps(_)
            | HrnError::Internal(_) => Self::Internal,
        }
    }
}

/// Return a JSON [`ErrorResponse`] of `kind` with `msg`.
pub fn kind_error(profile: HeaderProfile, kind: ErrorKind, msg: &str) -> Response<RespBody> {
    json_ok(
        profile,
        kind.status(),
        &ErrorResponse {
            error: msg.to_owned(),
            code: Some(kind.code().to_owned()),
        },
    )
}

/// Return a JSON [`ErrorResponse`] with `status` and `msg`.
pub fn json_error(profile: HeaderProfile, status: StatusCode, msg: &str) -> Response<RespBody> {
    json_ok(
        profile,
        status,
        &ErrorResponse {
            error: msg.to_owned(),
            code: Some(ErrorKind::from_status(status).code().to_owned()),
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

/// Map an [`HrnError`] to a JSON error response through [`ErrorKind::of`].
pub fn err_to_response(profile: HeaderProfile, err: &HrnError) -> Response<RespBody> {
    kind_error(profile, ErrorKind::of(err), &err.to_string())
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_status_built_error_keeps_the_kind_it_was_built_from() {
        let kinds = [
            ErrorKind::BadRequest,
            ErrorKind::Unauthorized,
            ErrorKind::Forbidden,
            ErrorKind::NotFound,
            ErrorKind::MethodNotAllowed,
            ErrorKind::Conflict,
            ErrorKind::PayloadTooLarge,
            ErrorKind::UnsupportedMediaType,
            ErrorKind::RateLimited,
            ErrorKind::Unavailable,
            ErrorKind::Internal,
            ErrorKind::NotImplemented,
        ];
        for kind in kinds {
            assert_eq!(ErrorKind::from_status(kind.status()), kind);
        }
        // Shares 409 with `Conflict`, so only an engine error can carry it.
        assert_eq!(ErrorKind::InvalidState.status(), StatusCode::CONFLICT);
    }

    #[test]
    fn storage_failures_are_internal_and_missing_entities_are_not_found() {
        assert_eq!(
            ErrorKind::of(&HrnError::Store("database is locked".into())),
            ErrorKind::Internal
        );
        assert_eq!(
            ErrorKind::of(&HrnError::NotFound("unknown tab `t`".into())),
            ErrorKind::NotFound
        );
    }

    #[derive(Clone, Serialize)]
    struct TestSseItem {
        seq: u64,
        payload: String,
    }

    #[tokio::test]
    async fn sse_replay_coalesces_into_32k_chunks_then_streams_live_immediately() {
        let (tx, rx) = broadcast::channel::<TestSseItem>(32);
        let initial: Vec<TestSseItem> = (1..=500)
            .map(|seq| TestSseItem {
                seq,
                payload: "x".repeat(200),
            })
            .collect();
        let resp = sse_stream_response_with_replay(
            initial,
            rx,
            SseOptions {
                event_name: "tab",
                keepalive: None,
                shutdown_rx: None,
                profile: HeaderProfile::Loopback,
                resync_on_lag: false,
            },
            |item| item.seq,
        );
        let mut body = resp.into_body();
        let mut replay_chunks = 0usize;
        let mut combined = String::new();
        while combined.matches("\n\n").count() < 500 {
            let frame = body
                .frame()
                .await
                .expect("stream frame")
                .expect("infallible");
            let bytes = frame.into_data().expect("data frame");
            replay_chunks += 1;
            combined.push_str(std::str::from_utf8(&bytes).expect("utf-8 sse"));
        }
        // 500 items of ~240 bytes (~120 KiB total) should coalesce into ~4 chunks, not 500.
        assert!(
            replay_chunks <= 8,
            "expected coalesced 32 KiB chunks, got {replay_chunks}"
        );
        assert!(combined.contains("id: 1\nevent: tab\n"));
        assert!(combined.contains("id: 500\nevent: tab\n"));

        // Duplicate seq <= 500 on live channel is deduplicated; seq 501 flushes immediately
        // as its own chunk without waiting for 32 KiB.
        let _ = tx.send(TestSseItem {
            seq: 500,
            payload: "dup".into(),
        });
        let _ = tx.send(TestSseItem {
            seq: 501,
            payload: "live".into(),
        });
        let live_frame = tokio::time::timeout(Duration::from_secs(2), body.frame())
            .await
            .expect("live event must flush immediately")
            .expect("frame")
            .expect("infallible");
        let live_bytes = live_frame.into_data().expect("data");
        let live_text = std::str::from_utf8(&live_bytes).expect("utf-8");
        assert!(live_text.contains("id: 501\nevent: tab\n"), "{live_text}");
        assert!(live_text.contains("\"live\""), "{live_text}");
        assert!(!live_text.contains("\"dup\""), "{live_text}");
    }
}
