//! Loopback HTTP/1.1 + SSE daemon server (`127.0.0.1`).
//!
//! Security invariants enforced on every connection:
//! - Binds ONLY loopback interfaces (`127.0.0.1` / `::1`).
//! - Rejects ANY request carrying an `Origin` header (`403 Forbidden`).
//! - Enforces a loopback `Host` header (`127.0.0.1`, `localhost`, `[::1]`).
//! - Requires a valid `Authorization: Bearer <token>` verified in constant time (`401`).

use crate::auth::ct_eq;
use crate::http_util::{
    HeaderProfile, RespBody, SseOptions, err_to_response, is_loopback_host, json_error, json_ok,
    read_json, sse_response, verify_bearer,
};
use crate::mux_protocol::MuxBackend;
use crate::mux_server::{
    extract_bearer_or_query, handle_hook_request, handle_mux_admin_request,
    handle_tab_side_query_request, handle_tab_sub_request, handle_workspace_scoped_request,
};
use crate::protocol::{
    ApproveRequest, CreateSessionRequest, DaemonEvent, HealthResponse, OkResponse,
    RestoreSessionRequest, RestoreSessionResponse, SessionSummaryDto, StartTurnRequest,
    SteerRequest,
};
use crate::remote_admin::{RemoteController, handle_remote_admin_request};
use crate::update_api::{UpdateBackend, handle_update_request};
use hrn_kernel::{BoxFuture, HrnError, Result};
use http::{Method, Request, Response, StatusCode, header};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, OnceLock};
use tokio::net::TcpListener;
use tokio::sync::{broadcast, watch};

const PROFILE: HeaderProfile = HeaderProfile::Loopback;

/// Backend port implemented by the `hrn` binary to connect [`DaemonServer`] to `AgentRuntime`.
pub trait DaemonBackend: Send + Sync + 'static {
    /// List known sessions (most recently updated first).
    fn list_sessions(&self) -> BoxFuture<Result<Vec<SessionSummaryDto>>>;
    /// Create a new session on the daemon host.
    fn create_session(&self, req: CreateSessionRequest) -> BoxFuture<Result<SessionSummaryDto>>;
    /// Start an async agent turn for `session_id`.
    fn start_turn(&self, session_id: String, req: StartTurnRequest) -> BoxFuture<Result<()>>;
    /// Queue a steering message on an active session turn.
    fn steer(&self, session_id: String, text: String) -> BoxFuture<Result<()>>;
    /// Interrupt an active session turn.
    fn interrupt(&self, session_id: String) -> BoxFuture<Result<()>>;
    /// Answer a pending approval request for `session_id`.
    fn approve(&self, session_id: String, req: ApproveRequest) -> BoxFuture<Result<()>>;
    /// Continue an interrupted session turn (`POST /v1/sessions/{id}/restore`).
    fn restore_session(
        &self,
        _session_id: String,
        _req: RestoreSessionRequest,
    ) -> BoxFuture<Result<bool>> {
        Box::pin(async { Ok(false) })
    }
    /// Subscribe to live [`DaemonEvent`] updates for `session_id`.
    fn subscribe(&self, session_id: String) -> BoxFuture<Result<broadcast::Receiver<DaemonEvent>>>;
}

struct ServerState {
    backend: Arc<dyn DaemonBackend>,
    mux: Option<Arc<dyn MuxBackend>>,
    token: String,
    host_key: String,
    remote: Arc<OnceLock<Arc<RemoteController>>>,
    update: Arc<OnceLock<Arc<dyn UpdateBackend>>>,
    shutdown_tx: watch::Sender<bool>,
    shutdown_rx: watch::Receiver<bool>,
}

/// Handle returned by [`DaemonServer::bind`] allowing graceful shutdown and address inspection.
pub struct DaemonHandle {
    addr: SocketAddr,
    remote: Arc<OnceLock<Arc<RemoteController>>>,
    update: Arc<OnceLock<Arc<dyn UpdateBackend>>>,
    shutdown_tx: watch::Sender<bool>,
    shutdown_rx: watch::Receiver<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl DaemonHandle {
    /// Bound loopback socket address.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Serve `/v1/remote/*` from `ctrl`; `false` if a controller was already attached.
    pub fn attach_remote(&self, ctrl: Arc<RemoteController>) -> bool {
        self.remote.set(ctrl).is_ok()
    }

    /// Serve `/v1/update*` from `backend`; `false` if one was already attached.
    pub fn attach_update(&self, backend: Arc<dyn UpdateBackend>) -> bool {
        self.update.set(backend).is_ok()
    }

    /// Subscribe to graceful shutdown notifications (including `POST /v1/shutdown`).
    #[must_use]
    pub fn subscribe_shutdown(&self) -> watch::Receiver<bool> {
        self.shutdown_rx.clone()
    }

    /// Trigger graceful shutdown and wait for the accept loop to exit.
    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        let _ = self.task.await;
    }
}

/// Loopback HTTP + SSE (+ WebSocket PTY) IPC server.
pub struct DaemonServer;

impl DaemonServer {
    /// Bind and start serving on `listen_addr` (must be loopback, e.g. `127.0.0.1:0`).
    pub async fn bind(
        listen_addr: SocketAddr,
        token: String,
        host_key: String,
        backend: Arc<dyn DaemonBackend>,
    ) -> Result<DaemonHandle> {
        Self::bind_with_mux(listen_addr, token, host_key, backend, None).await
    }

    /// Bind and start serving on `listen_addr` with an optional [`MuxBackend`] enabling
    /// `/v1/mux/*`, `/v1/tabs/{tab_id}/sub/*`, and `/api/hooks/{tab_id}` endpoints.
    pub async fn bind_with_mux(
        listen_addr: SocketAddr,
        token: String,
        host_key: String,
        backend: Arc<dyn DaemonBackend>,
        mux: Option<Arc<dyn MuxBackend>>,
    ) -> Result<DaemonHandle> {
        if !listen_addr.ip().is_loopback() {
            return Err(HrnError::Auth(format!(
                "refusing to bind daemon to non-loopback address `{listen_addr}` (use SSH tunneling for remote access)"
            )));
        }
        let listener = TcpListener::bind(listen_addr).await?;
        let addr = listener.local_addr()?;
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let remote = Arc::new(OnceLock::new());
        let update = Arc::new(OnceLock::new());
        let state = Arc::new(ServerState {
            backend,
            mux,
            token,
            host_key,
            remote: Arc::clone(&remote),
            update: Arc::clone(&update),
            shutdown_tx: shutdown_tx.clone(),
            shutdown_rx: shutdown_rx.clone(),
        });
        let handle_rx = shutdown_rx.clone();

        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    changed = shutdown_rx.changed() => {
                        if changed.is_err() || *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    accepted = listener.accept() => {
                        let Ok((stream, _peer)) = accepted else {
                            break;
                        };
                        let _ = stream.set_nodelay(true);
                        let state = Arc::clone(&state);
                        tokio::spawn(async move {
                            let io = TokioIo::new(stream);
                            let svc = service_fn(move |req| {
                                let state = Arc::clone(&state);
                                async move { Ok::<_, Infallible>(handle_request(state, req).await) }
                            });
                            let _ = http1::Builder::new()
                                .serve_connection(io, svc)
                                .with_upgrades()
                                .await;
                        });
                    }
                }
            }
        });

        Ok(DaemonHandle {
            addr,
            remote,
            update,
            shutdown_tx,
            shutdown_rx: handle_rx,
            task,
        })
    }
}

async fn handle_request(state: Arc<ServerState>, req: Request<Incoming>) -> Response<RespBody> {
    if req.headers().contains_key(header::ORIGIN) {
        return json_error(PROFILE, StatusCode::FORBIDDEN, "Origin header is forbidden");
    }
    if !is_loopback_host(req.headers().get(header::HOST)) {
        return json_error(
            PROFILE,
            StatusCode::FORBIDDEN,
            "non-loopback Host header rejected",
        );
    }

    let method = req.method().clone();
    let path = req.uri().path().to_owned();
    let segs: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();

    if method == Method::POST && segs.get(..2) == Some(&["api", "hooks"]) {
        return match &state.mux {
            Some(mux) => handle_hook_request(mux, segs.as_slice(), req).await,
            None => mux_disabled_response(),
        };
    }
    if method == Method::POST
        && matches!(segs.as_slice(), ["v1", "tabs", _, "side-query"])
    {
        return match &state.mux {
            Some(mux) => {
                handle_tab_side_query_request(mux, &state.token, segs.as_slice(), req).await
            }
            None => mux_disabled_response(),
        };
    }
    if segs.first() == Some(&"v1")
        && segs.get(1) == Some(&"tabs")
        && matches!(segs.get(3), Some(&"sub" | &"hooks"))
    {
        return match &state.mux {
            Some(mux) => {
                handle_tab_sub_request(mux, &state.token, &method, segs.as_slice(), req).await
            }
            None => mux_disabled_response(),
        };
    }
    if segs.first() == Some(&"v1") && segs.get(1) == Some(&"ws") && segs.len() >= 4 {
        return match &state.mux {
            Some(mux) => {
                handle_workspace_scoped_request(mux, &state.token, &method, segs.as_slice(), req)
                    .await
            }
            None => mux_disabled_response(),
        };
    }

    if !verify_admin_auth(&state, &method, segs.as_slice(), &req) {
        return json_error(
            PROFILE,
            StatusCode::UNAUTHORIZED,
            "missing or invalid bearer token",
        );
    }
    if segs.get(..2) == Some(&["v1", "remote"]) {
        return match state.remote.get() {
            Some(ctrl) => handle_remote_admin_request(ctrl, &method, segs.as_slice(), req).await,
            None => json_error(
                PROFILE,
                StatusCode::NOT_IMPLEMENTED,
                "phone remote access is not enabled on this daemon",
            ),
        };
    }
    if segs.get(..2) == Some(&["v1", "update"]) {
        return handle_update_request(state.update.get().map(|b| &**b), &method, segs.as_slice())
            .await;
    }
    if segs.get(..2) == Some(&["v1", "mux"]) {
        return match &state.mux {
            Some(mux) => {
                handle_mux_admin_request(mux, &state.shutdown_rx, &method, segs.as_slice(), req)
                    .await
            }
            None => mux_disabled_response(),
        };
    }
    route_daemon_v1(&state, &method, segs.as_slice(), req).await
}

fn mux_disabled_response() -> Response<RespBody> {
    json_error(
        PROFILE,
        StatusCode::NOT_IMPLEMENTED,
        "mux backend is not enabled on this daemon",
    )
}

fn verify_admin_auth(
    state: &ServerState,
    method: &Method,
    segs: &[&str],
    req: &Request<Incoming>,
) -> bool {
    let is_pty_ws = *method == Method::GET && matches!(segs, ["v1", "mux", "panes", _, "ws"]);
    if is_pty_ws {
        extract_bearer_or_query(req)
            .is_some_and(|tok| ct_eq(tok.as_bytes(), state.token.as_bytes()))
    } else {
        verify_bearer(req.headers().get(header::AUTHORIZATION), &state.token)
    }
}

async fn route_daemon_v1(
    state: &ServerState,
    method: &Method,
    segs: &[&str],
    req: Request<Incoming>,
) -> Response<RespBody> {
    match (method, segs) {
        (&Method::GET, ["v1", "health"]) => match state.backend.list_sessions().await {
            Ok(sessions) => json_ok(
                PROFILE,
                StatusCode::OK,
                &HealthResponse {
                    status: "ok".to_owned(),
                    pid: std::process::id(),
                    version: env!("CARGO_PKG_VERSION").to_owned(),
                    host_key: state.host_key.clone(),
                    sessions: sessions.len(),
                    protocol_version: crate::IPC_PROTOCOL_VERSION,
                    capabilities: crate::daemon_capabilities(),
                },
            ),
            Err(err) => err_to_response(PROFILE, &err),
        },
        (&Method::POST, ["v1", "shutdown"]) => {
            let _ = state.shutdown_tx.send(true);
            json_ok(PROFILE, StatusCode::OK, &OkResponse { ok: true })
        }
        (&Method::GET, ["v1", "sessions"]) => match state.backend.list_sessions().await {
            Ok(list) => json_ok(PROFILE, StatusCode::OK, &list),
            Err(err) => err_to_response(PROFILE, &err),
        },
        (&Method::GET, ["v1", "sessions", id, "events"]) => {
            match state.backend.subscribe((*id).to_owned()).await {
                Ok(rx) => sse_response(
                    rx,
                    SseOptions {
                        event_name: "agent",
                        keepalive: None,
                        shutdown_rx: Some(state.shutdown_rx.clone()),
                        profile: PROFILE,
                        resync_on_lag: false,
                    },
                ),
                Err(err) => err_to_response(PROFILE, &err),
            }
        }
        (&Method::POST, _) => route_post(state, segs, req).await,
        _ => json_error(PROFILE, StatusCode::NOT_FOUND, "unknown daemon route"),
    }
}

async fn route_post(
    state: &ServerState,
    segs: &[&str],
    req: Request<Incoming>,
) -> Response<RespBody> {
    match segs {
        ["v1", "sessions"] => match read_json::<CreateSessionRequest>(req, PROFILE).await {
            Ok(body) => match state.backend.create_session(body).await {
                Ok(created) => json_ok(PROFILE, StatusCode::CREATED, &created),
                Err(err) => err_to_response(PROFILE, &err),
            },
            Err(resp) => *resp,
        },
        ["v1", "sessions", id, "turns"] => {
            match read_json::<StartTurnRequest>(req, PROFILE).await {
                Ok(body) => match state.backend.start_turn((*id).to_owned(), body).await {
                    Ok(()) => json_ok(PROFILE, StatusCode::ACCEPTED, &OkResponse { ok: true }),
                    Err(err) => err_to_response(PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        ["v1", "sessions", id, "steer"] => match read_json::<SteerRequest>(req, PROFILE).await {
            Ok(body) => match state.backend.steer((*id).to_owned(), body.text).await {
                Ok(()) => json_ok(PROFILE, StatusCode::OK, &OkResponse { ok: true }),
                Err(err) => err_to_response(PROFILE, &err),
            },
            Err(resp) => *resp,
        },
        ["v1", "sessions", id, "interrupt"] => {
            match state.backend.interrupt((*id).to_owned()).await {
                Ok(()) => json_ok(PROFILE, StatusCode::OK, &OkResponse { ok: true }),
                Err(err) => err_to_response(PROFILE, &err),
            }
        }
        ["v1", "sessions", id, "approve"] => {
            match read_json::<ApproveRequest>(req, PROFILE).await {
                Ok(body) => match state.backend.approve((*id).to_owned(), body).await {
                    Ok(()) => json_ok(PROFILE, StatusCode::OK, &OkResponse { ok: true }),
                    Err(err) => err_to_response(PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        ["v1", "sessions", id, "restore"] => {
            match read_json::<RestoreSessionRequest>(req, PROFILE).await {
                Ok(body) => match state.backend.restore_session((*id).to_owned(), body).await {
                    Ok(restored) => json_ok(
                        PROFILE,
                        StatusCode::ACCEPTED,
                        &RestoreSessionResponse { restored },
                    ),
                    Err(err) => err_to_response(PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        _ => json_error(PROFILE, StatusCode::NOT_FOUND, "unknown daemon route"),
    }
}
