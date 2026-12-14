//! Opt-in Mobile Pocket Supervision HTTP/1.1 + SSE (+ WebSocket upgrade) server.
//!
//! Unlike the loopback-only [`crate::DaemonServer`], [`MobileWebServer`] may bind `0.0.0.0`,
//! Tailscale or LAN interfaces. It is started by the daemon's `[remote]` listener and
//! `hrn remote pair` (mux tabs, `/api/mux/*`) and by `/remote` in the TUI (one live session,
//! `/api/sessions/*`). Access is gated by single-use 256-bit pairing codes exchanged for
//! constant-time-verified bearer session tokens with explicit `view` vs `control` RBAC.

use crate::http_util::{
    HeaderProfile, RespBody, SseOptions, err_to_response, extract_bearer, json_error, json_ok,
    read_json, read_json_body, sse_response,
};
use crate::mobile_web_auth::{AuthedDevice, DeviceInfo, MobileRole, PairLimiter, PairingStore};
use crate::mux_protocol::{CreateTabRequest, MuxBackend, SendPromptRequest};
use crate::mux_server::{
    extract_bearer_or_query, handle_tab_approve, handle_tab_ask, handle_tab_cancel,
    resume_cursor_from, upgrade_and_bridge_pty_ws,
};
use crate::protocol::{DaemonEvent, OkResponse, SessionSummaryDto, StartTurnRequest, SteerRequest};
use crate::tunnel::TunnelHost;
use bytes::Bytes;
use hrn_kernel::{
    ApprovalRequest, AskRequest, BoxFuture, DagNode, PermissionMode, Result, ThinkingLevel,
};
use http::{HeaderMap, Method, Request, Response, StatusCode, header};
use http_body_util::BodyExt;
use http_body_util::combinators::UnsyncBoxBody;
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use serde::{Deserialize, Serialize};
use std::convert::Infallible;
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::net::TcpListener;
#[cfg(unix)]
use tokio::net::UnixListener;
use tokio::sync::{Semaphore, broadcast, watch};

/// Mobile PWA template: one inline `<script>` holding the `/*@NOBLE@*/`, `/*@E2EE@*/` and
/// `@PWA_BUILD@` markers that [`mobile_pwa_html`] fills in.
pub const MOBILE_PWA_TEMPLATE: &str = include_str!("../data/mobile_pwa.html");
const NOBLE_JS: &str = include_str!("../data/pwa/noble.min.js");
const E2EE_JS: &str = include_str!("../data/pwa/e2ee.js");
const NOBLE_MARKER: &str = "/*@NOBLE@*/";
const E2EE_MARKER: &str = "/*@E2EE@*/";
const BUILD_MARKER: &str = "@PWA_BUILD@";

const PROFILE: HeaderProfile = HeaderProfile::Web;
const MAX_CONCURRENT_CONNS: usize = 128;
const SSE_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);
/// A client must finish each request head within this window.
pub(crate) const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(15);

const MOBILE_SW_TEMPLATE: &str = include_str!("../data/mobile_sw.js");

const ICON_192: &[u8] = include_bytes!("../data/mobile_icons/icon-192.png");
const ICON_512: &[u8] = include_bytes!("../data/mobile_icons/icon-512.png");
const ICON_MASKABLE_512: &[u8] = include_bytes!("../data/mobile_icons/maskable-512.png");
const APPLE_TOUCH_ICON: &[u8] = include_bytes!("../data/mobile_icons/apple-touch-icon.png");

/// Path-relative PWA manifest, so the same bytes work at `/` and under a relay's `/h/<hid>/`.
pub const MOBILE_MANIFEST_JSON: &str = r##"{"id":"./","name":"hrn remote","short_name":"hrn","start_url":"./","scope":"./","display":"standalone","orientation":"portrait","background_color":"#0a0b11","theme_color":"#0a0b11","icons":[{"src":"icons/icon-192.png","sizes":"192x192","type":"image/png","purpose":"any"},{"src":"icons/icon-512.png","sizes":"512x512","type":"image/png","purpose":"any"},{"src":"icons/maskable-512.png","sizes":"512x512","type":"image/png","purpose":"maskable"}]}"##;

struct PwaBundle {
    html: String,
    build: String,
    csp: String,
    gzip: Bytes,
    gzip_sha256: [u8; 32],
    sw: String,
}

fn pwa_bundle() -> &'static PwaBundle {
    static BUNDLE: OnceLock<PwaBundle> = OnceLock::new();
    BUNDLE.get_or_init(|| {
        let joined = MOBILE_PWA_TEMPLATE
            .replacen(NOBLE_MARKER, NOBLE_JS, 1)
            .replacen(E2EE_MARKER, E2EE_JS, 1);
        // The page cannot embed the hash of bytes that contain it, so the build id hashes the
        // page with the marker still in place; SESSION and the service worker use the same id.
        let build = crate::auth::sha256_hex(joined.as_bytes());
        let html = joined.replacen(BUILD_MARKER, &build, 1);
        let style_hash = inline_tag_sha256(&html, "<style>", "</style>");
        let script_hash = inline_tag_sha256(&html, "<script>", "</script>");
        let csp = format!(
            "default-src 'none'; script-src 'sha256-{script_hash}'; \
             style-src 'sha256-{style_hash}'; connect-src 'self' ws: wss:; \
             img-src 'self' data:; manifest-src 'self'; worker-src 'self'; \
             base-uri 'none'; form-action 'self'; frame-ancestors 'none'"
        );
        let gzip = Bytes::from(gzip_bytes(html.as_bytes()));
        let gzip_sha256 = crate::auth::sha256(&gzip);
        let sw = MOBILE_SW_TEMPLATE.replacen(BUILD_MARKER, &build[..8], 1);
        PwaBundle {
            html,
            build,
            csp,
            gzip,
            gzip_sha256,
            sw,
        }
    })
}

fn gzip_bytes(data: &[u8]) -> Vec<u8> {
    use std::io::Write as _;
    let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
    // Writing into a Vec cannot fail.
    let _ = enc.write_all(data);
    enc.finish().unwrap_or_default()
}

/// The assembled single-file PWA: template plus vendored noble and `e2ee.js`, build id filled in.
pub fn mobile_pwa_html() -> &'static str {
    &pwa_bundle().html
}

/// Build id of the assembled PWA (SHA-256 hex), embedded in the page and sent in SESSION.
pub fn mobile_pwa_build() -> &'static str {
    &pwa_bundle().build
}

/// The assembled PWA gzip-compressed, as served and as uploaded to a relay (`PWA_PUT`).
pub fn mobile_pwa_gzip() -> &'static Bytes {
    &pwa_bundle().gzip
}

/// `pwa_sha256` for relay HELLO and `PWA_PUT`: SHA-256 of [`mobile_pwa_gzip`].
pub fn mobile_pwa_sha256() -> [u8; 32] {
    pwa_bundle().gzip_sha256
}

/// Service worker for the PWA shell, its cache name keyed by the build id.
pub fn mobile_sw_js() -> &'static str {
    &pwa_bundle().sw
}

/// Static PWA files next to the page (`sw.js`, icons), by path relative to the page:
/// `(content type, bytes, cache-control)`. A relay serves the same set under `/h/<hid>/`.
pub fn pwa_asset(rel: &str) -> Option<(&'static str, &'static [u8], &'static str)> {
    const PNG: &str = "image/png";
    const DAY: &str = "public, max-age=86400";
    Some(match rel {
        "sw.js" => (
            "text/javascript; charset=utf-8",
            mobile_sw_js().as_bytes(),
            "no-cache",
        ),
        "apple-touch-icon.png" => (PNG, APPLE_TOUCH_ICON, DAY),
        "icons/icon-192.png" => (PNG, ICON_192, DAY),
        "icons/icon-512.png" => (PNG, ICON_512, DAY),
        "icons/maskable-512.png" => (PNG, ICON_MASKABLE_512, DAY),
        _ => return None,
    })
}

/// Hash-based CSP for [`mobile_pwa_html`], whose single inline `<style>` and `<script>` are
/// allowed by digest instead of `'unsafe-inline'`.
pub fn mobile_pwa_csp() -> &'static str {
    &pwa_bundle().csp
}

/// Base64 SHA-256 of the first `open`...`close` element body, CRLF-normalized like browsers do.
pub fn inline_tag_sha256(html: &str, open: &str, close: &str) -> String {
    use base64::Engine as _;
    let body = html
        .split_once(open)
        .and_then(|(_, rest)| rest.split_once(close))
        .map_or("", |(inner, _)| inner);
    let normalized = body.replace("\r\n", "\n").replace('\r', "\n");
    base64::engine::general_purpose::STANDARD.encode(crate::auth::sha256(normalized.as_bytes()))
}

/// Host metadata exposed to paired mobile clients via `POST /api/pair` and `GET /api/info`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileHostInfo {
    /// Human-readable host name.
    pub host_name: String,
    /// Operating mode: `"mux"` for daemon tabs or `"live"` for one attached TUI session.
    pub mode: String,
    /// Currently active session identifier, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_session_id: Option<String>,
    /// Available model aliases configured on the host.
    pub models: Vec<String>,
    /// `hrn` version string.
    pub version: String,
    /// Daemon capabilities the phone client may rely on (empty outside the daemon).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub capabilities: Vec<String>,
}

/// Full session snapshot returned by `GET /api/sessions/{id}/transcript`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionTranscriptDto {
    /// Session summary metadata.
    pub meta: SessionSummaryDto,
    /// Whether a turn is currently running.
    pub busy: bool,
    /// Active thinking effort level.
    pub thinking: ThinkingLevel,
    /// Active tool permission mode.
    pub permission_mode: PermissionMode,
    /// Chronological DAG nodes for the active branch.
    pub nodes: Vec<DagNode>,
    /// Outstanding approval prompts awaiting user decision.
    #[serde(default)]
    pub pending_approvals: Vec<ApprovalRequest>,
    /// Outstanding structured `ask` forms awaiting user answers.
    #[serde(default)]
    pub pending_asks: Vec<AskRequest>,
}

/// Request body for `POST /api/sessions/{id}/approve`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileApproveRequest {
    /// Tool call or approval prompt identifier.
    pub call_id: String,
    /// `true` to allow the tool call, `false` to deny it.
    pub approved: bool,
    /// When `true` and `approved`, grant persistent/session-wide tool approval where permitted.
    #[serde(default)]
    pub always: bool,
}

/// Request body for `POST /api/sessions/{id}/ask`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileAskAnswerRequest {
    /// Identifier of the pending [`AskRequest`].
    pub id: String,
    /// Ordered answers corresponding to each field of the form.
    pub answers: Vec<String>,
}

/// Request body for `POST /api/pair`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PairRequest {
    /// Single-use pairing code extracted from `#pair=<code>` or entered manually.
    pub code: String,
    /// Optional display name for the new device (e.g. "Work iPhone").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device_name: Option<String>,
}

/// Response body for `POST /api/pair`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairResponse {
    /// Fresh 256-bit bearer token for `Authorization: Bearer <token>`.
    pub token: String,
    /// Authorized role (`"view"` or `"control"`).
    pub role: MobileRole,
    /// Host metadata snapshot.
    pub host: MobileHostInfo,
    /// Identifier of the device session just created (revocable from the host).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device_id: Option<String>,
}

/// Response body for `GET /api/me`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileMeResponse {
    /// Caller's device identifier.
    pub device_id: String,
    /// Caller's device name.
    pub name: String,
    /// Caller's role.
    pub role: MobileRole,
    /// When the caller's session ends if unused, in Unix milliseconds.
    pub expires_ms: u64,
}

/// Response body for `GET /api/info`, flattening [`MobileHostInfo`] with the caller's role.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MobileInfoResponse {
    /// Host metadata fields.
    #[serde(flatten)]
    pub host: MobileHostInfo,
    /// Caller's authorized role (`"view"` or `"control"`).
    pub role: MobileRole,
}

/// Backend port connecting [`MobileWebServer`] to a local `hrn` daemon or live TUI session.
///
/// Only the live `/remote` hub serves `/api/sessions/*`; mux-only backends keep the defaults,
/// which list no sessions and answer everything else with `404`.
pub trait MobileWebBackend: Send + Sync + 'static {
    /// Static or dynamic host metadata.
    fn host_info(&self) -> MobileHostInfo;
    /// List known sessions (most recently updated first).
    fn list_sessions(&self) -> BoxFuture<Result<Vec<SessionSummaryDto>>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    /// Fetch the full transcript and pending interactive prompts for `session_id`.
    fn session_transcript(&self, _session_id: &str) -> BoxFuture<Result<SessionTranscriptDto>> {
        no_sessions()
    }
    /// Start a new turn on `session_id`.
    fn start_turn(&self, _session_id: String, _req: StartTurnRequest) -> BoxFuture<Result<()>> {
        no_sessions()
    }
    /// Inject a steering message into a running turn on `session_id`.
    fn steer(&self, _session_id: String, _text: String) -> BoxFuture<Result<()>> {
        no_sessions()
    }
    /// Interrupt an active turn on `session_id`.
    fn interrupt(&self, _session_id: String) -> BoxFuture<Result<()>> {
        no_sessions()
    }
    /// Answer a pending approval request for `session_id`.
    fn approve(&self, _session_id: String, _req: MobileApproveRequest) -> BoxFuture<Result<()>> {
        no_sessions()
    }
    /// Answer a pending `ask` form for `session_id`.
    fn answer_ask(
        &self,
        _session_id: String,
        _req: MobileAskAnswerRequest,
    ) -> BoxFuture<Result<()>> {
        no_sessions()
    }
    /// Subscribe to live [`DaemonEvent`] updates for `session_id`.
    fn subscribe(
        &self,
        _session_id: String,
    ) -> BoxFuture<Result<broadcast::Receiver<DaemonEvent>>> {
        no_sessions()
    }
    /// Optional local `hrn-mux` multiplexer backend for multi-agent tabs and binary PTY `WebSockets`.
    fn mux_backend(&self) -> Option<Arc<dyn MuxBackend>> {
        None
    }
}

fn no_sessions<T: Send + 'static>() -> BoxFuture<Result<T>> {
    Box::pin(async {
        Err(hrn_kernel::HrnError::NotFound(
            "this host serves mux tabs only (`/api/mux/*`)".to_owned(),
        ))
    })
}

/// Identity a reverse proxy in front of a Unix-socket server vouches for.
///
/// The proxy must strip `header` from client requests and set it only after its own
/// authentication (Caddy `forward_auth` with `copy_headers`). A request whose header value is in
/// `users` gets a `control` session from `POST /api/proxy-session` without a pairing code.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TrustedProxyUser {
    /// Request header carrying the authenticated user name (e.g. `X-Forwarded-User`).
    pub header: String,
    /// User names allowed to get a control session.
    pub users: Vec<String>,
    /// Lifetime of sessions minted this way.
    pub session_ttl: Duration,
}

impl TrustedProxyUser {
    /// Parse `HEADER=user[,user...]`.
    pub fn parse(spec: &str, session_ttl: Duration) -> Option<Self> {
        let (header, users) = spec.split_once('=')?;
        let header = header.trim();
        let users: Vec<String> = users
            .split(',')
            .map(str::trim)
            .filter(|u| !u.is_empty())
            .map(str::to_owned)
            .collect();
        if http::HeaderName::from_bytes(header.as_bytes()).is_err() || users.is_empty() {
            return None;
        }
        Some(Self {
            header: header.to_owned(),
            users,
            session_ttl,
        })
    }
}

/// Request body handed to [`dispatch`]: the HTTP body, or one reassembled from tunnel records.
pub(crate) type DispatchBody =
    UnsyncBoxBody<Bytes, Box<dyn std::error::Error + Send + Sync + 'static>>;

/// One authenticated phone API request, independent of the transport it arrived on.
pub(crate) struct DispatchRequest<'a> {
    pub(crate) method: &'a Method,
    /// Non-empty path segments, e.g. `["api", "mux", "tabs"]`.
    pub(crate) segs: &'a [&'a str],
    pub(crate) query: Option<&'a str>,
    /// Request headers; only `Last-Event-ID` is read.
    pub(crate) headers: &'a HeaderMap,
    pub(crate) body: DispatchBody,
    /// Interleave `: ping` comments into SSE responses. The tunnel turns this off: its own
    /// keepalives run outside the session.
    pub(crate) sse_keepalive: bool,
}

pub(crate) struct ServerState {
    backend: Arc<dyn MobileWebBackend>,
    store: Arc<PairingStore>,
    proxy_user: Option<TrustedProxyUser>,
    limiter: PairLimiter,
    shutdown_rx: watch::Receiver<bool>,
    tunnel: Option<Arc<TunnelHost>>,
    legacy_bearer: AtomicBool,
}

impl ServerState {
    /// Flips to `true` when the listener shuts down.
    pub(crate) fn shutdown_watch(&self) -> watch::Receiver<bool> {
        self.shutdown_rx.clone()
    }

    pub(crate) fn backend_mux(&self) -> Option<Arc<dyn MuxBackend>> {
        self.backend.mux_backend()
    }

    /// The legacy bearer plane is closed to this peer: `legacy_bearer` is off and the peer is not
    /// loopback (a Unix socket peer counts as local).
    fn legacy_closed(&self, peer: Option<IpAddr>) -> bool {
        !self.legacy_bearer.load(Ordering::Relaxed) && peer.is_some_and(|ip| !ip.is_loopback())
    }

    fn e2ee_device(&self, device_id: &str) -> Option<crate::remote_e2ee::store::DeviceRecord> {
        self.tunnel.as_ref()?.devices.get(device_id)
    }

    /// Stop signal for one device's long-lived stream: server shutdown or device revocation.
    pub(crate) fn stream_stop(&self, device_id: &str) -> watch::Receiver<bool> {
        let mut shutdown = self.shutdown_rx.clone();
        let mut revoked = match &self.tunnel {
            Some(t) if t.devices.contains(device_id) => t.devices.revocation_watch(device_id),
            _ => self.store.revocation_watch(device_id),
        };
        let (tx, rx) = watch::channel(false);
        if *shutdown.borrow() || *revoked.borrow() {
            let _ = tx.send(true);
            return rx;
        }
        tokio::spawn(async move {
            tokio::select! {
                _ = shutdown.wait_for(|v| *v) => {}
                _ = revoked.wait_for(|v| *v) => {}
                () = tx.closed() => return,
            }
            let _ = tx.send(true);
        });
        rx
    }
}

/// Handle returned by [`MobileWebServer::bind`] for pairing code minting, status, and shutdown.
pub struct MobileWebHandle {
    addr: SocketAddr,
    state: Arc<ServerState>,
    shutdown_tx: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl MobileWebHandle {
    /// Bound socket address of the mobile web server.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Mint a single-use pairing code granting `role` for `ttl`.
    pub fn create_pairing(&self, role: MobileRole, ttl: Duration) -> Result<String> {
        self.state.store.create_pairing(role, ttl)
    }

    /// Number of currently active paired mobile sessions.
    pub fn connected_count(&self) -> usize {
        self.state.store.connected_count()
    }

    /// Revoke all outstanding pairing codes and active mobile sessions immediately; returns
    /// how many device sessions were dropped.
    pub fn revoke_all(&self) -> usize {
        self.state.store.revoke_all()
    }

    /// Paired devices, oldest first.
    pub fn list_devices(&self) -> Vec<DeviceInfo> {
        self.state.store.list_devices()
    }

    /// Revoke one device and end its open streams; `false` when unknown.
    pub fn revoke_device(&self, id: &str) -> bool {
        self.state.store.revoke_device(id)
    }

    /// Rename one device; `false` when unknown.
    pub fn rename_device(&self, id: &str, name: &str) -> bool {
        self.state.store.rename_device(id, name)
    }

    /// Open (`true`) or close the legacy bearer plane (`/api/pair`, bearer routes) to
    /// non-loopback peers. Loopback peers always keep it.
    pub fn set_legacy_bearer(&self, on: bool) {
        self.state.legacy_bearer.store(on, Ordering::Relaxed);
    }

    /// Trigger graceful shutdown and wait for the accept loop to exit.
    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        let _ = self.task.await;
    }
}

/// Serve one accepted mobile-web TCP connection with HTTP/1.1 + HTTP Upgrade (WebSocket) support.
pub(crate) async fn serve_http1_with_upgrades<S, F, Fut>(stream: S, handler: F)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    F: Fn(Request<Incoming>) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = Response<RespBody>> + Send + 'static,
{
    serve_http1_with_timeout(stream, HEADER_READ_TIMEOUT, handler).await;
}

pub(crate) async fn serve_http1_with_timeout<S, F, Fut>(
    stream: S,
    header_read_timeout: Duration,
    handler: F,
) where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    F: Fn(Request<Incoming>) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = Response<RespBody>> + Send + 'static,
{
    let io = TokioIo::new(stream);
    let svc = service_fn(move |req| {
        let handler = handler.clone();
        async move { Ok::<_, Infallible>(handler(req).await) }
    });
    let _ = http1::Builder::new()
        .timer(TokioTimer::new())
        .header_read_timeout(header_read_timeout)
        .serve_connection(io, svc)
        .with_upgrades()
        .await;
}

/// Opt-in Mobile Pocket Supervision HTTP + SSE (+ WebSocket upgrade) server.
pub struct MobileWebServer;

impl MobileWebServer {
    /// Bind and start serving on `listen_addr` (allows loopback, Tailscale, LAN, or `0.0.0.0`).
    pub async fn bind(
        listen_addr: SocketAddr,
        backend: Arc<dyn MobileWebBackend>,
    ) -> Result<MobileWebHandle> {
        Self::bind_with_store(listen_addr, backend, Arc::new(PairingStore::new())).await
    }

    /// Like [`Self::bind`], with a caller-owned (possibly persistent) device store.
    pub async fn bind_with_store(
        listen_addr: SocketAddr,
        backend: Arc<dyn MobileWebBackend>,
        store: Arc<PairingStore>,
    ) -> Result<MobileWebHandle> {
        Self::bind_with_tunnel(listen_addr, backend, store, None, true).await
    }

    /// Like [`Self::bind_with_store`], also serving the `pq-e2ee-v1` tunnel on `/ws/c`.
    /// `legacy_bearer` is the initial [`MobileWebHandle::set_legacy_bearer`].
    pub async fn bind_with_tunnel(
        listen_addr: SocketAddr,
        backend: Arc<dyn MobileWebBackend>,
        store: Arc<PairingStore>,
        tunnel: Option<Arc<TunnelHost>>,
        legacy_bearer: bool,
    ) -> Result<MobileWebHandle> {
        let listener = TcpListener::bind(listen_addr).await?;
        let addr = listener.local_addr()?;
        Ok(Self::spawn(
            Listener::Tcp(listener),
            addr,
            backend,
            (store, tunnel),
            None,
            legacy_bearer,
        ))
    }

    /// Bind and start serving on a Unix domain socket at `path` with permission `mode`, for a
    /// local reverse proxy (Caddy) in front. A stale socket file at `path` is replaced. Must be
    /// called inside a Tokio runtime.
    ///
    /// With `proxy_user`, the proxy's authenticated identity replaces pairing for listed users.
    #[cfg(unix)]
    pub fn bind_unix(
        path: &std::path::Path,
        mode: u32,
        backend: Arc<dyn MobileWebBackend>,
        proxy_user: Option<TrustedProxyUser>,
    ) -> Result<MobileWebHandle> {
        use std::os::unix::fs::{FileTypeExt, PermissionsExt};
        if std::fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_socket()) {
            std::fs::remove_file(path)?;
        }
        let listener = UnixListener::bind(path)?;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))?;
        let addr = SocketAddr::from(([127, 0, 0, 1], 0));
        let store = Arc::new(proxy_user.as_ref().map_or_else(PairingStore::new, |p| {
            PairingStore::with_session_ttl(p.session_ttl)
        }));
        Ok(Self::spawn(
            Listener::Unix(listener),
            addr,
            backend,
            (store, None),
            proxy_user,
            true,
        ))
    }

    fn spawn(
        listener: Listener,
        addr: SocketAddr,
        backend: Arc<dyn MobileWebBackend>,
        (store, tunnel): (Arc<PairingStore>, Option<Arc<TunnelHost>>),
        proxy_user: Option<TrustedProxyUser>,
        legacy_bearer: bool,
    ) -> MobileWebHandle {
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let state = Arc::new(ServerState {
            backend,
            store,
            proxy_user,
            limiter: PairLimiter::default(),
            shutdown_rx: shutdown_rx.clone(),
            tunnel,
            legacy_bearer: AtomicBool::new(legacy_bearer),
        });
        if let Some(t) = &state.tunnel {
            t.attach_server(&state);
        }
        let sem = Arc::new(Semaphore::new(MAX_CONCURRENT_CONNS));
        let task_state = Arc::clone(&state);

        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    changed = shutdown_rx.changed() => {
                        if changed.is_err() || *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    accepted = listener.accept() => {
                        let Ok((conn, peer)) = accepted else {
                            break;
                        };
                        let Ok(permit) = Arc::clone(&sem).try_acquire_owned() else {
                            drop(conn);
                            continue;
                        };
                        let st = Arc::clone(&task_state);
                        tokio::spawn(async move {
                            let _permit = permit;
                            let handler = move |req| {
                                let st = Arc::clone(&st);
                                async move { handle_request(st, peer, req).await }
                            };
                            match conn {
                                Conn::Tcp(stream) => serve_http1_with_upgrades(stream, handler).await,
                                #[cfg(unix)]
                                Conn::Unix(stream) => serve_http1_with_upgrades(stream, handler).await,
                            }
                        });
                    }
                }
            }
        });

        MobileWebHandle {
            addr,
            state,
            shutdown_tx,
            task,
        }
    }
}

enum Listener {
    Tcp(TcpListener),
    #[cfg(unix)]
    Unix(UnixListener),
}

enum Conn {
    Tcp(tokio::net::TcpStream),
    #[cfg(unix)]
    Unix(tokio::net::UnixStream),
}

impl Listener {
    async fn accept(&self) -> std::io::Result<(Conn, Option<IpAddr>)> {
        match self {
            Self::Tcp(l) => l
                .accept()
                .await
                .map(|(s, a)| (Conn::Tcp(s), Some(a.ip().to_canonical()))),
            #[cfg(unix)]
            Self::Unix(l) => l.accept().await.map(|(s, _)| (Conn::Unix(s), None)),
        }
    }
}

async fn handle_request(
    state: Arc<ServerState>,
    peer: Option<IpAddr>,
    req: Request<Incoming>,
) -> Response<RespBody> {
    let method = req.method().clone();
    let path = req.uri().path().to_owned();
    let segs: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();

    match (&method, segs.as_slice()) {
        (&Method::GET, [] | ["index.html"]) => html_response(req.headers()),
        (&Method::GET, ["manifest.json"]) => manifest_response(),
        (&Method::GET, ["sw.js" | "apple-touch-icon.png"] | ["icons", _]) => {
            match pwa_asset(path.trim_start_matches('/')) {
                Some((ct, bytes, cache)) => static_response(ct, Bytes::from_static(bytes), cache),
                None => json_error(PROFILE, StatusCode::NOT_FOUND, "unknown icon"),
            }
        }
        (&Method::GET, ["ws", "c"]) => match &state.tunnel {
            Some(t) => crate::tunnel::direct::upgrade(Arc::clone(t), peer, req),
            None => json_error(PROFILE, StatusCode::NOT_FOUND, "not found"),
        },
        _ if state.legacy_closed(peer) => json_error(PROFILE, StatusCode::NOT_FOUND, "not found"),
        (&Method::POST, ["api", "pair"]) => handle_pair(&state, peer, req).await,
        (&Method::POST, ["api", "proxy-session"]) => handle_proxy_session(&state, &req),
        _ => route_authenticated(&state, peer, &method, segs.as_slice(), req).await,
    }
}

async fn handle_pair(
    state: &ServerState,
    peer: Option<IpAddr>,
    req: Request<Incoming>,
) -> Response<RespBody> {
    if state.limiter.is_limited(peer) {
        return json_error(
            PROFILE,
            StatusCode::TOO_MANY_REQUESTS,
            "too many failed pairing attempts; retry later",
        );
    }
    let body = match read_json::<PairRequest>(req, PROFILE).await {
        Ok(b) => b,
        Err(resp) => return *resp,
    };
    let name = body.device_name.as_deref().unwrap_or_default();
    let Some(dev) = state.store.redeem_device(&body.code, name, peer) else {
        state.limiter.record_failure(peer);
        return json_error(
            PROFILE,
            StatusCode::UNAUTHORIZED,
            "invalid or expired pairing code",
        );
    };
    pair_ok(state, dev)
}

fn pair_ok(state: &ServerState, dev: crate::mobile_web_auth::RedeemedDevice) -> Response<RespBody> {
    json_ok(
        PROFILE,
        StatusCode::OK,
        &PairResponse {
            token: dev.token,
            role: dev.role,
            host: state.backend.host_info(),
            device_id: Some(dev.device_id),
        },
    )
}

fn handle_proxy_session(state: &ServerState, req: &Request<Incoming>) -> Response<RespBody> {
    let Some(proxy) = state.proxy_user.as_ref() else {
        return json_error(PROFILE, StatusCode::NOT_FOUND, "not found");
    };
    // JSON content type forces a CORS preflight, so another site cannot mint a session.
    let is_json = req
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.starts_with("application/json"));
    if !is_json {
        return json_error(
            PROFILE,
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "expected application/json",
        );
    }
    let mut values = req.headers().get_all(proxy.header.as_str()).iter();
    let user = match (values.next(), values.next()) {
        (Some(v), None) => v.to_str().ok().map(str::trim),
        _ => None,
    };
    if !user.is_some_and(|u| proxy.users.iter().any(|allowed| allowed == u)) {
        return json_error(PROFILE, StatusCode::FORBIDDEN, "proxy identity not allowed");
    }
    let name = format!("proxy:{}", user.unwrap_or_default());
    let minted = state
        .store
        .create_pairing(MobileRole::Control, Duration::from_secs(5))
        .ok()
        .and_then(|code| state.store.redeem_device(&code, &name, None));
    let Some(dev) = minted else {
        return json_error(
            PROFILE,
            StatusCode::SERVICE_UNAVAILABLE,
            "too many active sessions",
        );
    };
    pair_ok(state, dev)
}

/// Legacy bearer authentication of an HTTP request (`?token=` is also accepted on `/ws/pty/*`).
pub(crate) fn authenticate(
    state: &ServerState,
    peer: Option<IpAddr>,
    req: &Request<Incoming>,
) -> std::result::Result<AuthedDevice, Box<Response<RespBody>>> {
    let segs: Vec<&str> = req
        .uri()
        .path()
        .split('/')
        .filter(|s| !s.is_empty())
        .collect();
    let is_pty_ws = *req.method() == Method::GET && matches!(segs.as_slice(), ["ws", "pty", _]);
    let token = if is_pty_ws {
        extract_bearer_or_query(req)
    } else {
        extract_bearer(req.headers().get(header::AUTHORIZATION)).map(str::to_owned)
    };
    token
        .as_deref()
        .and_then(|tok| state.store.authenticate(tok, peer))
        .ok_or_else(|| {
            Box::new(json_error(
                PROFILE,
                StatusCode::UNAUTHORIZED,
                "missing or invalid bearer token",
            ))
        })
}

async fn route_authenticated(
    state: &ServerState,
    peer: Option<IpAddr>,
    method: &Method,
    segs: &[&str],
    req: Request<Incoming>,
) -> Response<RespBody> {
    let authed = match authenticate(state, peer, &req) {
        Ok(authed) => authed,
        Err(resp) => return *resp,
    };
    if let (&Method::GET, ["ws", "pty", pane_id]) = (method, segs) {
        let Some(mux) = state.backend.mux_backend() else {
            return json_error(PROFILE, StatusCode::NOT_FOUND, "mux backend unavailable");
        };
        return upgrade_and_bridge_pty_ws(
            mux,
            (*pane_id).to_owned(),
            req,
            PROFILE,
            authed.role.can_control(),
            state.stream_stop(&authed.device_id),
        )
        .await;
    }
    let (parts, body) = req.into_parts();
    let request = DispatchRequest {
        method,
        segs,
        query: parts.uri.query(),
        headers: &parts.headers,
        body: body.map_err(Into::into).boxed_unsync(),
        sse_keepalive: true,
    };
    dispatch(state, &authed, request).await
}

/// Every authenticated phone API route except `/ws/pty/*`, shared by the HTTP listener and the
/// e2ee tunnel.
pub(crate) async fn dispatch(
    state: &ServerState,
    authed: &AuthedDevice,
    req: DispatchRequest<'_>,
) -> Response<RespBody> {
    let role = authed.role;
    let (method, segs) = (req.method, req.segs);
    match (method, segs) {
        (&Method::GET, ["api", "me"]) => me_response(state, authed),
        (&Method::POST, ["api", "me", "logout"]) => {
            if let Some(t) = &state.tunnel
                && t.devices.contains(&authed.device_id)
            {
                return match t.devices.revoke(&authed.device_id) {
                    Ok(_) => json_ok(PROFILE, StatusCode::OK, &OkResponse { ok: true }),
                    Err(err) => err_to_response(PROFILE, &err),
                };
            }
            state.store.revoke_device(&authed.device_id);
            json_ok(PROFILE, StatusCode::OK, &OkResponse { ok: true })
        }
        (&Method::GET | &Method::POST | &Method::DELETE, ["api", "mux", ..]) => {
            route_mux_mobile(state, authed, req).await
        }
        (&Method::GET, ["api", "info"]) => json_ok(
            PROFILE,
            StatusCode::OK,
            &MobileInfoResponse {
                host: state.backend.host_info(),
                role,
            },
        ),
        (&Method::GET, ["api", "sessions"]) => match state.backend.list_sessions().await {
            Ok(list) => json_ok(PROFILE, StatusCode::OK, &list),
            Err(err) => err_to_response(PROFILE, &err),
        },
        (&Method::GET, ["api", "sessions", id, "transcript"]) => {
            match state.backend.session_transcript(id).await {
                Ok(tr) => json_ok(PROFILE, StatusCode::OK, &tr),
                Err(err) => err_to_response(PROFILE, &err),
            }
        }
        (&Method::GET, ["api", "sessions", id, "events"]) => {
            match state.backend.subscribe((*id).to_owned()).await {
                Ok(rx) => sse_response(
                    rx,
                    SseOptions {
                        event_name: "daemon",
                        keepalive: req.sse_keepalive.then_some(SSE_KEEPALIVE_INTERVAL),
                        shutdown_rx: Some(state.stream_stop(&authed.device_id)),
                        profile: PROFILE,
                        resync_on_lag: false,
                    },
                ),
                Err(err) => err_to_response(PROFILE, &err),
            }
        }
        (&Method::POST, ["api", "sessions", ..]) => {
            if !role.can_control() {
                return json_error(
                    PROFILE,
                    StatusCode::FORBIDDEN,
                    "view-only session cannot mutate",
                );
            }
            route_control_post(state, segs, req.body).await
        }
        _ => json_error(PROFILE, StatusCode::NOT_FOUND, "unknown mobile API route"),
    }
}

/// `DELETE .../queue/{queued_id}` drops a queued prompt; `POST .../queue/{queued_id}/steer`
/// moves it to the front and interrupts the turn.
async fn route_prompt_queue(
    mux: &Arc<dyn MuxBackend>,
    method: &Method,
    tab_id: &str,
    queued_id: &str,
    rest: &[&str],
) -> Response<RespBody> {
    let (tab_id, queued_id) = (tab_id.to_owned(), queued_id.to_owned());
    let result = match (method, rest) {
        (&Method::DELETE, []) => mux.cancel_queued_prompt(tab_id, queued_id).await,
        (&Method::POST, ["steer"]) => mux.steer_queued_prompt(tab_id, queued_id).await,
        _ => return json_error(PROFILE, StatusCode::NOT_FOUND, "unknown mobile mux route"),
    };
    match result {
        Ok(tab) => json_ok(PROFILE, StatusCode::OK, &tab),
        Err(err) => err_to_response(PROFILE, &err),
    }
}

async fn route_mux_mobile(
    state: &ServerState,
    authed: &AuthedDevice,
    req: DispatchRequest<'_>,
) -> Response<RespBody> {
    let Some(mux) = state.backend.mux_backend() else {
        return json_error(PROFILE, StatusCode::NOT_FOUND, "mux backend unavailable");
    };
    let role = authed.role;
    let (method, segs) = (req.method, req.segs);
    let after_seq = resume_cursor_from(req.query, req.headers);
    let keepalive = req.sse_keepalive;
    match (method, segs) {
        (&Method::GET, ["api", "mux", "workspaces"]) => match mux.list_workspaces().await {
            Ok(list) => json_ok(PROFILE, StatusCode::OK, &list),
            Err(err) => err_to_response(PROFILE, &err),
        },
        (&Method::GET, ["api", "mux", "tabs", id, "events"]) => {
            crate::mux_server::tab_events_sse(
                &mux,
                id,
                after_seq,
                stream_opts(state, authed, "tab", false, keepalive),
            )
            .await
        }
        (&Method::GET, ["api", "mux", "tabs"]) => match mux.list_tabs().await {
            Ok(tabs) => json_ok(PROFILE, StatusCode::OK, &tabs),
            Err(err) => err_to_response(PROFILE, &err),
        },
        (&Method::GET, ["api", "mux", "tabs", id]) => match mux.get_tab((*id).to_owned()).await {
            Ok(tab) => json_ok(PROFILE, StatusCode::OK, &tab),
            Err(err) => err_to_response(PROFILE, &err),
        },
        (&Method::GET, ["api", "mux", "panes", pane_id, "snapshot"]) => {
            match mux.pane_snapshot((*pane_id).to_owned()).await {
                Ok(snap) => json_ok(PROFILE, StatusCode::OK, &snap),
                Err(err) => err_to_response(PROFILE, &err),
            }
        }
        (&Method::GET, ["api", "mux", "events"]) => {
            crate::mux_server::mux_events_sse(
                &mux,
                after_seq,
                stream_opts(state, authed, "mux", true, keepalive),
            )
            .await
        }
        (_, ["api", "mux", "tabs", id, "queue", queued_id, rest @ ..]) => {
            if !role.can_control() {
                return json_error(
                    PROFILE,
                    StatusCode::FORBIDDEN,
                    "view-only session cannot mutate",
                );
            }
            route_prompt_queue(&mux, method, id, queued_id, rest).await
        }
        (&Method::POST, ["api", "mux", ..]) => {
            if !role.can_control() {
                return json_error(
                    PROFILE,
                    StatusCode::FORBIDDEN,
                    "view-only session cannot mutate",
                );
            }
            route_mux_post(&mux, segs, req.body).await
        }
        _ => json_error(PROFILE, StatusCode::NOT_FOUND, "unknown mobile mux route"),
    }
}

async fn route_mux_post(
    mux: &Arc<dyn MuxBackend>,
    segs: &[&str],
    body: DispatchBody,
) -> Response<RespBody> {
    match segs {
        ["api", "mux", "tabs"] => {
            match read_json_body::<CreateTabRequest, _>(body, PROFILE).await {
                Ok(body) => match mux.create_tab(body).await {
                    Ok(tab) => json_ok(PROFILE, StatusCode::CREATED, &tab),
                    Err(err) => err_to_response(PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        ["api", "mux", "tabs", id, "prompt"] => {
            match read_json_body::<SendPromptRequest, _>(body, PROFILE).await {
                Ok(body) if !body.attachments.is_empty() => json_error(
                    PROFILE,
                    StatusCode::BAD_REQUEST,
                    "attachments are only accepted on the local daemon API",
                ),
                Ok(body) => match mux.send_prompt((*id).to_owned(), body).await {
                    Ok(res) => json_ok(PROFILE, StatusCode::ACCEPTED, &res),
                    Err(err) => err_to_response(PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        ["api", "mux", "tabs", id, "approve"] => handle_tab_approve(mux, id, body, PROFILE).await,
        ["api", "mux", "tabs", id, "ask"] => handle_tab_ask(mux, id, body, PROFILE).await,
        ["api", "mux", "tabs", id, "cancel"] => handle_tab_cancel(mux, id, body, PROFILE).await,
        ["api", "mux", "tabs", id, "close"] => match mux.close_tab((*id).to_owned()).await {
            Ok(()) => json_ok(PROFILE, StatusCode::OK, &OkResponse { ok: true }),
            Err(err) => err_to_response(PROFILE, &err),
        },
        _ => json_error(PROFILE, StatusCode::NOT_FOUND, "unknown mobile mux route"),
    }
}

async fn route_control_post(
    state: &ServerState,
    segs: &[&str],
    req: DispatchBody,
) -> Response<RespBody> {
    match segs {
        ["api", "sessions", id, "turns"] => {
            match read_json_body::<StartTurnRequest, _>(req, PROFILE).await {
                Ok(body) => match state.backend.start_turn((*id).to_owned(), body).await {
                    Ok(()) => json_ok(PROFILE, StatusCode::ACCEPTED, &OkResponse { ok: true }),
                    Err(err) => err_to_response(PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        ["api", "sessions", id, "steer"] => {
            match read_json_body::<SteerRequest, _>(req, PROFILE).await {
                Ok(body) => match state.backend.steer((*id).to_owned(), body.text).await {
                    Ok(()) => json_ok(PROFILE, StatusCode::OK, &OkResponse { ok: true }),
                    Err(err) => err_to_response(PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        ["api", "sessions", id, "interrupt"] => {
            match state.backend.interrupt((*id).to_owned()).await {
                Ok(()) => json_ok(PROFILE, StatusCode::OK, &OkResponse { ok: true }),
                Err(err) => err_to_response(PROFILE, &err),
            }
        }
        ["api", "sessions", id, "approve"] => {
            match read_json_body::<MobileApproveRequest, _>(req, PROFILE).await {
                Ok(body) => match state.backend.approve((*id).to_owned(), body).await {
                    Ok(()) => json_ok(PROFILE, StatusCode::OK, &OkResponse { ok: true }),
                    Err(err) => err_to_response(PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        ["api", "sessions", id, "ask"] => {
            match read_json_body::<MobileAskAnswerRequest, _>(req, PROFILE).await {
                Ok(body) => match state.backend.answer_ask((*id).to_owned(), body).await {
                    Ok(()) => json_ok(PROFILE, StatusCode::OK, &OkResponse { ok: true }),
                    Err(err) => err_to_response(PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        _ => json_error(PROFILE, StatusCode::NOT_FOUND, "unknown mobile API route"),
    }
}

fn stream_opts(
    state: &ServerState,
    authed: &AuthedDevice,
    event_name: &'static str,
    resync_on_lag: bool,
    keepalive: bool,
) -> SseOptions {
    SseOptions {
        event_name,
        keepalive: keepalive.then_some(SSE_KEEPALIVE_INTERVAL),
        shutdown_rx: Some(state.stream_stop(&authed.device_id)),
        profile: PROFILE,
        resync_on_lag,
    }
}

fn me_response(state: &ServerState, authed: &AuthedDevice) -> Response<RespBody> {
    if let Some(dev) = state.e2ee_device(&authed.device_id) {
        return json_ok(
            PROFILE,
            StatusCode::OK,
            &MobileMeResponse {
                device_id: dev.id,
                name: dev.name,
                role: authed.role,
                expires_ms: 0,
            },
        );
    }
    let Some(dev) = state
        .store
        .list_devices()
        .into_iter()
        .find(|d| d.id == authed.device_id)
    else {
        return json_error(PROFILE, StatusCode::UNAUTHORIZED, "device was revoked");
    };
    json_ok(
        PROFILE,
        StatusCode::OK,
        &MobileMeResponse {
            device_id: dev.id,
            name: dev.name,
            role: dev.role,
            expires_ms: dev.expires_ms,
        },
    )
}

fn static_response(
    content_type: &'static str,
    body: Bytes,
    cache: &'static str,
) -> Response<RespBody> {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::CACHE_CONTROL, cache)
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .body(RespBody::bytes(body))
        .unwrap_or_else(|_| Response::new(RespBody::empty()))
}

fn accepts_gzip(headers: &HeaderMap) -> bool {
    headers
        .get_all(header::ACCEPT_ENCODING)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .any(|enc| {
            let mut parts = enc.split(';');
            let name = parts.next().unwrap_or("").trim();
            let q_zero = parts.any(|p| {
                p.trim()
                    .strip_prefix("q=")
                    .and_then(|q| q.trim().parse::<f32>().ok())
                    .is_some_and(|q| q <= 0.0)
            });
            (name.eq_ignore_ascii_case("gzip") || name == "*") && !q_zero
        })
}

fn html_response(req_headers: &HeaderMap) -> Response<RespBody> {
    let gzip = accepts_gzip(req_headers);
    let mut b = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/html; charset=utf-8")
        .header(header::CACHE_CONTROL, "no-store")
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .header(header::REFERRER_POLICY, "no-referrer")
        .header(header::X_FRAME_OPTIONS, "DENY")
        .header(header::VARY, "Accept-Encoding")
        .header(header::CONTENT_SECURITY_POLICY, mobile_pwa_csp());
    let body = if gzip {
        b = b.header(header::CONTENT_ENCODING, "gzip");
        mobile_pwa_gzip().clone()
    } else {
        Bytes::from_static(mobile_pwa_html().as_bytes())
    };
    b.body(RespBody::bytes(body))
        .unwrap_or_else(|_| Response::new(RespBody::empty()))
}

fn manifest_response() -> Response<RespBody> {
    Response::builder()
        .status(StatusCode::OK)
        .header(
            header::CONTENT_TYPE,
            "application/manifest+json; charset=utf-8",
        )
        .header(header::CACHE_CONTROL, "no-store")
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .body(RespBody::bytes(Bytes::from_static(
            MOBILE_MANIFEST_JSON.as_bytes(),
        )))
        .unwrap_or_else(|_| Response::new(RespBody::empty()))
}

#[cfg(test)]
#[path = "mobile_web_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "mobile_web_dispatch_tests.rs"]
mod dispatch_tests;
