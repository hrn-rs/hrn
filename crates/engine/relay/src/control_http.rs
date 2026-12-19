//! Loopback HTTP/1.1 control server for `hrn-desk` (`GET /v1/relay/status`,
//! `GET /v1/relay/drafts`, `POST /v1/relay/drafts/{id}/approve`, `POST /v1/relay/drafts/{id}/edit`,
//! `POST /v1/relay/drafts/{id}/reject`).
//!
//! Enforces the same security invariants as `hrn daemon`:
//! - Loopback bind only (`127.0.0.1` / `::1`).
//! - Rejects any request carrying an `Origin` header (`403`).
//! - Rejects non-loopback `Host` headers (`403`).
//! - Constant-time bearer authentication (`401`).

use crate::engine::RelayEngine;
use hrn_edge_ipc::auth::ct_eq;
use hrn_edge_ipc::http_util::{
    HeaderProfile, RespBody, err_to_response, extract_query_param, is_loopback_host, json_error,
    json_ok, read_json, verify_bearer,
};
use hrn_kernel::{HrnError, Result};
use http::{Method, Request, Response, StatusCode, header};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::watch;

const PROFILE: HeaderProfile = HeaderProfile::Loopback;

#[derive(Debug, Default, Deserialize)]
struct RejectDraftBody {
    #[serde(default)]
    reason: Option<String>,
}

#[derive(Debug, Deserialize)]
struct EditDraftBody {
    answer: String,
}

struct ControlState {
    engine: Arc<RelayEngine>,
    token: String,
}

/// Handle returned by [`RelayControlServer::bind`] for shutdown and bound address inspection.
pub struct RelayControlHandle {
    addr: SocketAddr,
    shutdown_tx: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl RelayControlHandle {
    /// Bound loopback socket address.
    #[must_use]
    pub const fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Gracefully stop the loopback control server.
    pub async fn shutdown(self) {
        let _ = self.shutdown_tx.send(true);
        let _ = self.task.await;
    }
}

/// Loopback HTTP control API exposing relay status and draft approve/reject for `hrn-desk`.
pub struct RelayControlServer;

impl RelayControlServer {
    /// Bind and start serving on loopback `listen_addr`.
    pub async fn bind(
        listen_addr: SocketAddr,
        token: String,
        engine: Arc<RelayEngine>,
    ) -> Result<RelayControlHandle> {
        if !listen_addr.ip().is_loopback() {
            return Err(HrnError::Auth(format!(
                "refusing to bind relay control server to non-loopback `{listen_addr}`"
            )));
        }
        let listener = TcpListener::bind(listen_addr).await?;
        let addr = listener.local_addr()?;
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let state = Arc::new(ControlState { engine, token });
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
                                async move { Ok::<_, Infallible>(handle_req(state, req).await) }
                            });
                            let _ = http1::Builder::new().serve_connection(io, svc).await;
                        });
                    }
                }
            }
        });
        Ok(RelayControlHandle {
            addr,
            shutdown_tx,
            task,
        })
    }
}

async fn handle_req(state: Arc<ControlState>, req: Request<Incoming>) -> Response<RespBody> {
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
    let auth_ok = verify_bearer(req.headers().get(header::AUTHORIZATION), &state.token)
        && !ct_eq(state.token.as_bytes(), b"");
    if !auth_ok {
        return json_error(
            PROFILE,
            StatusCode::UNAUTHORIZED,
            "missing or invalid relay control bearer token",
        );
    }

    let method = req.method().clone();
    let path = req.uri().path().to_owned();
    let segs: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();

    match (method, segs.as_slice()) {
        (Method::GET, ["v1", "relay", "status"]) => match state.engine.status() {
            Ok(status) => json_ok(PROFILE, StatusCode::OK, &status),
            Err(err) => err_to_response(PROFILE, &err),
        },
        (Method::GET, ["v1", "relay", "drafts"]) => {
            let include_all = extract_query_param(req.uri().query(), "all")
                .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
            match state.engine.list_drafts(include_all) {
                Ok(drafts) => json_ok(PROFILE, StatusCode::OK, &drafts),
                Err(err) => err_to_response(PROFILE, &err),
            }
        }
        (Method::POST, ["v1", "relay", "drafts", id, "approve"]) => {
            match state.engine.approve_draft(id).await {
                Ok(draft) => json_ok(PROFILE, StatusCode::OK, &draft),
                Err(err) => err_to_response(PROFILE, &err),
            }
        }
        (Method::POST, ["v1", "relay", "drafts", id, "edit"]) => {
            let body = match read_json::<EditDraftBody>(req, PROFILE).await {
                Ok(body) => body,
                Err(resp) => return *resp,
            };
            match state.engine.edit_draft(id, &body.answer) {
                Ok(draft) => json_ok(PROFILE, StatusCode::OK, &draft),
                Err(err) => err_to_response(PROFILE, &err),
            }
        }
        (Method::POST, ["v1", "relay", "drafts", id, "reject"]) => {
            let body = read_json::<RejectDraftBody>(req, PROFILE)
                .await
                .unwrap_or_default();
            match state.engine.reject_draft(id, body.reason.as_deref()) {
                Ok(draft) => json_ok(PROFILE, StatusCode::OK, &draft),
                Err(err) => err_to_response(PROFILE, &err),
            }
        }
        _ => json_error(
            PROFILE,
            StatusCode::NOT_FOUND,
            "unknown relay control route",
        ),
    }
}
