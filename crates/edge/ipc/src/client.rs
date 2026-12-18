//! Loopback HTTP/1.1 + SSE client for communicating with a local or SSH-tunneled `hrn daemon`.

use crate::auth::{RunFile, ct_eq, read_run_file};
use crate::protocol::{
    ApproveRequest, CreateSessionRequest, DaemonEvent, ErrorResponse, HealthResponse, OkResponse,
    RestoreSessionRequest, RestoreSessionResponse, SessionSummaryDto, StartTurnRequest,
    SteerRequest,
};
use bytes::Bytes;
use hrn_edge_http::SseParser;
use hrn_kernel::{HrnError, Result};
use http::{Method, Request, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::sync::Mutex as AsyncMutex;

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(15);
const ERROR_BODY_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_RESPONSE_BODY: usize = 4 * 1024 * 1024;

/// Streaming SSE subscriber yielding [`DaemonEvent`]s from `GET /v1/sessions/{id}/events`.
pub struct DaemonEventStream {
    body: Incoming,
    parser: SseParser,
    pending: VecDeque<DaemonEvent>,
    eof: bool,
}

impl DaemonEventStream {
    /// Receive the next [`DaemonEvent`], or `Ok(None)` when the stream closes cleanly.
    pub async fn next_event(&mut self) -> Result<Option<DaemonEvent>> {
        loop {
            if let Some(ev) = self.pending.pop_front() {
                return Ok(Some(ev));
            }
            if self.eof {
                return Ok(None);
            }
            match self.body.frame().await {
                Some(Ok(frame)) => {
                    if let Some(data) = frame.data_ref() {
                        for sse in self.parser.push(data) {
                            if !sse.data.trim().is_empty()
                                && let Ok(ev) = serde_json::from_str::<DaemonEvent>(&sse.data)
                            {
                                self.pending.push_back(ev);
                            }
                        }
                    }
                }
                Some(Err(err)) => {
                    return Err(HrnError::Io(format!("daemon SSE stream error: {err}")));
                }
                None => {
                    self.eof = true;
                    for sse in self.parser.finish() {
                        if !sse.data.trim().is_empty()
                            && let Ok(ev) = serde_json::from_str::<DaemonEvent>(&sse.data)
                        {
                            self.pending.push_back(ev);
                        }
                    }
                }
            }
        }
    }
}

/// Reusable loopback HTTP/1.1 keep-alive connection slot shared across clones of [`IpcClient`].
#[derive(Clone, Default)]
struct ConnPool(Arc<AsyncMutex<Option<http1::SendRequest<Full<Bytes>>>>>);

impl std::fmt::Debug for ConnPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ConnPool(..)")
    }
}

/// Authenticated loopback client for a local or SSH-tunneled `hrn daemon`.
#[derive(Clone, Debug)]
pub struct IpcClient {
    addr: SocketAddr,
    token: String,
    expected_host_key: Option<String>,
    pool: ConnPool,
}

impl IpcClient {
    /// Create a client targeting `addr` (must be loopback) with `token` and optional pinned
    /// daemon `expected_host_key`.
    pub fn new(addr: SocketAddr, token: String, expected_host_key: Option<String>) -> Result<Self> {
        if !addr.ip().is_loopback() {
            return Err(HrnError::Auth(format!(
                "IPC client refuses non-loopback address `{addr}`"
            )));
        }
        Ok(Self {
            addr,
            token,
            expected_host_key,
            pool: ConnPool::default(),
        })
    }

    /// Construct a client from a local `run.json` file.
    pub fn from_run_file(path: &Path) -> Result<Self> {
        let rf = read_run_file(path)?;
        Self::from_run_file_struct(&rf)
    }

    /// Construct a client from an already-loaded [`RunFile`].
    pub fn from_run_file_struct(rf: &RunFile) -> Result<Self> {
        let addr = rf.loopback_addr()?;
        Self::new(addr, rf.token.clone(), Some(rf.host_key.clone()))
    }

    /// Loopback socket address targeted by this client.
    #[must_use]
    pub const fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Whether `self` and `other` target the exact same daemon socket address, bearer token, and
    /// pinned host key.
    #[must_use]
    pub fn same_endpoint(&self, other: &Self) -> bool {
        self.addr == other.addr
            && ct_eq(self.token.as_bytes(), other.token.as_bytes())
            && self.expected_host_key == other.expected_host_key
    }

    pub(crate) fn token_str(&self) -> &str {
        &self.token
    }

    /// Query `GET /v1/health` and verify the pinned `host_key` if configured.
    pub async fn health(&self) -> Result<HealthResponse> {
        let resp: HealthResponse = self
            .request_json(Method::GET, "/v1/health", Option::<&()>::None)
            .await?;
        if let Some(expected) = &self.expected_host_key
            && !ct_eq(resp.host_key.as_bytes(), expected.as_bytes())
        {
            return Err(HrnError::Auth(format!(
                "daemon host-key mismatch: expected `{expected}`, remote presented `{}`",
                resp.host_key
            )));
        }
        Ok(resp)
    }

    /// List all sessions known to the daemon.
    pub async fn list_sessions(&self) -> Result<Vec<SessionSummaryDto>> {
        self.request_json(Method::GET, "/v1/sessions", Option::<&()>::None)
            .await
    }

    /// Create a new session on the daemon.
    pub async fn create_session(&self, req: &CreateSessionRequest) -> Result<SessionSummaryDto> {
        self.request_json(Method::POST, "/v1/sessions", Some(req))
            .await
    }

    /// Start a turn on `session_id`.
    pub async fn start_turn(&self, session_id: &str, req: &StartTurnRequest) -> Result<()> {
        let _: OkResponse = self
            .request_json(
                Method::POST,
                &format!("/v1/sessions/{session_id}/turns"),
                Some(req),
            )
            .await?;
        Ok(())
    }

    /// Queue steering guidance for `session_id`.
    pub async fn steer(&self, session_id: &str, text: String) -> Result<()> {
        let _: OkResponse = self
            .request_json(
                Method::POST,
                &format!("/v1/sessions/{session_id}/steer"),
                Some(&SteerRequest { text }),
            )
            .await?;
        Ok(())
    }

    /// Interrupt an active turn in `session_id`.
    pub async fn interrupt(&self, session_id: &str) -> Result<()> {
        let _: OkResponse = self
            .request_json(
                Method::POST,
                &format!("/v1/sessions/{session_id}/interrupt"),
                Option::<&()>::None,
            )
            .await?;
        Ok(())
    }

    /// Answer an approval request for `session_id`.
    pub async fn approve(&self, session_id: &str, call_id: String, approved: bool) -> Result<()> {
        let _: OkResponse = self
            .request_json(
                Method::POST,
                &format!("/v1/sessions/{session_id}/approve"),
                Some(&ApproveRequest { call_id, approved }),
            )
            .await?;
        Ok(())
    }

    /// Continue an interrupted session turn on the daemon (`POST /v1/sessions/{id}/restore`).
    pub async fn restore_session(&self, session_id: &str, auto_approve: bool) -> Result<bool> {
        let resp: RestoreSessionResponse = self
            .request_json(
                Method::POST,
                &format!("/v1/sessions/{session_id}/restore"),
                Some(&RestoreSessionRequest { auto_approve }),
            )
            .await?;
        Ok(resp.restored)
    }

    /// Subscribe to live SSE events for `session_id`.
    pub async fn subscribe_events(&self, session_id: &str) -> Result<DaemonEventStream> {
        let resp = self
            .send_raw(
                Method::GET,
                &format!("/v1/sessions/{session_id}/events"),
                Bytes::new(),
            )
            .await?;
        if !resp.status().is_success() {
            return Err(parse_error_response(resp).await);
        }
        Ok(DaemonEventStream {
            body: resp.into_body(),
            parser: SseParser::default(),
            pending: VecDeque::new(),
            eof: false,
        })
    }

    pub(crate) async fn request_json<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<&Req>,
    ) -> Result<Resp> {
        self.request_json_with_timeout(method, path, body, DEFAULT_TIMEOUT)
            .await
    }

    pub(crate) async fn request_json_with_timeout<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: Option<&Req>,
        timeout: Duration,
    ) -> Result<Resp> {
        self.request_json_with_headers_and_timeout(method, path, body, &[], timeout)
            .await
    }

    pub(crate) async fn request_json_with_headers_and_timeout<
        Req: Serialize,
        Resp: DeserializeOwned,
    >(
        &self,
        method: Method,
        path: &str,
        body: Option<&Req>,
        extra_headers: &[(&str, &str)],
        timeout: Duration,
    ) -> Result<Resp> {
        let bytes = match body {
            Some(payload) => Bytes::from(serde_json::to_vec(payload)?),
            None => Bytes::new(),
        };
        let cached = self.pool.0.lock().await.take();
        let (mut sender, reused) = if let Some(mut s) = cached
            && !s.is_closed()
            && matches!(
                tokio::time::timeout(DEFAULT_TIMEOUT, s.ready()).await,
                Ok(Ok(()))
            ) {
            (s, true)
        } else {
            (self.open_http1_sender().await?, false)
        };
        let req = self.build_request_with_headers(
            method.clone(),
            path,
            bytes.clone(),
            extra_headers,
        )?;
        let resp = match tokio::time::timeout(timeout, sender.send_request(req)).await {
            Ok(Ok(r)) => r,
            Ok(Err(err)) if reused && (err.is_closed() || err.is_canceled()) => {
                // Idle keep-alive socket was closed by the daemon before request transmission.
                sender = self.open_http1_sender().await?;
                let retry_req =
                    self.build_request_with_headers(method, path, bytes, extra_headers)?;
                tokio::time::timeout(timeout, sender.send_request(retry_req))
                    .await
                    .map_err(|_| HrnError::Io("daemon HTTP request timed out".to_owned()))?
                    .map_err(|e| HrnError::Io(format!("daemon HTTP request failed: {e}")))?
            }
            Ok(Err(e)) => {
                return Err(HrnError::Io(format!("daemon HTTP request failed: {e}")));
            }
            Err(_) => {
                return Err(HrnError::Io("daemon HTTP request timed out".to_owned()));
            }
        };
        if !resp.status().is_success() {
            return Err(parse_error_response(resp).await);
        }
        let body_timeout = timeout.max(DEFAULT_TIMEOUT);
        let raw = collect_body(resp.into_body(), MAX_RESPONSE_BODY, body_timeout).await?;
        if !sender.is_closed() {
            *self.pool.0.lock().await = Some(sender);
        }
        serde_json::from_slice(&raw)
            .map_err(|e| HrnError::Internal(format!("decode daemon JSON response: {e}")))
    }

    pub(crate) async fn send_raw(
        &self,
        method: Method,
        path: &str,
        body: Bytes,
    ) -> Result<http::Response<Incoming>> {
        let mut sender = self.open_http1_sender().await?;
        let req = self.build_request(method, path, body)?;
        tokio::time::timeout(DEFAULT_TIMEOUT, sender.send_request(req))
            .await
            .map_err(|_| HrnError::Io("daemon HTTP request timed out".to_owned()))?
            .map_err(|e| HrnError::Io(format!("daemon HTTP request failed: {e}")))
    }

    async fn open_http1_sender(&self) -> Result<http1::SendRequest<Full<Bytes>>> {
        let stream = tokio::time::timeout(DEFAULT_TIMEOUT, TcpStream::connect(self.addr))
            .await
            .map_err(|_| HrnError::Io(format!("connect to daemon `{}` timed out", self.addr)))?
            .map_err(|e| HrnError::Io(format!("connect to daemon `{}` failed: {e}", self.addr)))?;
        let _ = stream.set_nodelay(true);
        let (sender, conn) =
            tokio::time::timeout(DEFAULT_TIMEOUT, http1::handshake(TokioIo::new(stream)))
                .await
                .map_err(|_| HrnError::Io("daemon HTTP/1 handshake timed out".to_owned()))?
                .map_err(|e| HrnError::Io(format!("daemon HTTP/1 handshake failed: {e}")))?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        Ok(sender)
    }

    fn build_request(
        &self,
        method: Method,
        path: &str,
        body: Bytes,
    ) -> Result<Request<Full<Bytes>>> {
        self.build_request_with_headers(method, path, body, &[])
    }

    fn build_request_with_headers(
        &self,
        method: Method,
        path: &str,
        body: Bytes,
        extra_headers: &[(&str, &str)],
    ) -> Result<Request<Full<Bytes>>> {
        let host_header = self.addr.to_string();
        let mut builder = Request::builder()
            .method(method)
            .uri(path)
            .header(header::HOST, host_header)
            .header(header::AUTHORIZATION, format!("Bearer {}", self.token));
        for &(name, value) in extra_headers {
            builder = builder.header(name, value);
        }
        if !body.is_empty() {
            builder = builder.header(header::CONTENT_TYPE, "application/json");
        }
        builder
            .body(Full::new(body))
            .map_err(|e| HrnError::Internal(format!("build IPC request: {e}")))
    }
}

pub(crate) async fn collect_body(
    mut body: Incoming,
    max_bytes: usize,
    timeout: Duration,
) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    let read = async {
        while let Some(frame) = body.frame().await {
            let frame = frame.map_err(|e| HrnError::Io(format!("read daemon body: {e}")))?;
            if let Some(chunk) = frame.data_ref() {
                if buf.len().saturating_add(chunk.len()) > max_bytes {
                    return Err(HrnError::Io("daemon response exceeded size limit".into()));
                }
                buf.extend_from_slice(chunk);
            }
        }
        Ok::<(), HrnError>(())
    };
    tokio::time::timeout(timeout, read)
        .await
        .map_err(|_| HrnError::Io("daemon response body read timed out".to_owned()))??;
    Ok(buf)
}

pub(crate) async fn parse_error_response(resp: http::Response<Incoming>) -> HrnError {
    let status = resp.status();
    let raw = collect_body(resp.into_body(), 64 * 1024, ERROR_BODY_TIMEOUT)
        .await
        .unwrap_or_default();
    let parsed = serde_json::from_slice::<ErrorResponse>(&raw).ok();
    let message = parsed.as_ref().map_or_else(
        || {
            let text = String::from_utf8_lossy(&raw).trim().to_owned();
            if text.is_empty() {
                format!("daemon HTTP {}", status.as_u16())
            } else {
                format!("daemon HTTP {}: {text}", status.as_u16())
            }
        },
        |env| format!("daemon HTTP {}: {}", status.as_u16(), env.error),
    );
    // Daemons without `typed_errors` send no code: their 409 was only ever a conflict.
    let code = parsed.and_then(|env| env.code);
    match (status, code.as_deref()) {
        (StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN, _) => HrnError::Auth(message),
        (StatusCode::NOT_FOUND, _) => HrnError::NotFound(message),
        (StatusCode::CONFLICT, Some("invalid_state")) => HrnError::InvalidState(message),
        (StatusCode::CONFLICT, _) => HrnError::Conflict(message),
        (StatusCode::BAD_REQUEST, _) => HrnError::Config(message),
        _ => HrnError::Io(message),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn request_json_times_out_when_server_stalls_mid_body() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let mut buf = [0u8; 4096];
            let _ = sock.read(&mut buf).await;
            // Send headers promising 100 bytes, send 1 byte, and stall forever.
            let _ = sock
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{")
                .await;
            tokio::time::sleep(Duration::from_secs(30)).await;
        });

        let client = IpcClient::new(addr, "tok".to_owned(), None).expect("client");
        // Directly exercise `collect_body` with a short timeout via a raw request so the test
        // finishes in ~100ms instead of waiting `DEFAULT_TIMEOUT` (15s).
        let resp = client
            .send_raw(Method::GET, "/v1/health", Bytes::new())
            .await
            .expect("headers received");
        let err = collect_body(
            resp.into_body(),
            MAX_RESPONSE_BODY,
            Duration::from_millis(100),
        )
        .await
        .expect_err("stalled body must time out");
        assert!(
            err.to_string().contains("timed out"),
            "unexpected error: {err}"
        );
    }
}
