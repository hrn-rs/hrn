//! HTTP, SSE, hook-ingestion, horizontally-scoped subagent, and RFC 6455 binary PTY WebSocket
//! handlers for `hrn-mux`.

use crate::auth::ct_eq;
use crate::http_util::{
    HeaderProfile, RespBody, SseOptions, err_to_response, extract_bearer, extract_query_param,
    json_error, json_ok, read_body_bytes, read_body_bytes_up_to, read_json, sse_resync_frame,
    sse_stream_response_with_lead, sse_stream_response_with_replay, upgrade_websocket,
};
use crate::mux_protocol::{
    AcpBridgeEvent, AcpBridgeRegister, AcpDaemonMessage, CreateTabRequest, CreateWorkspaceRequest,
    HookIngestBody, MuxBackend, MuxConfigDto, MuxPtyAttachment, PtyInputRequest, PtyResizeRequest,
    PtyWsControl, RenameTabRequest, RenameWorkspaceRequest, RestartTabRequest, RestartTabsRequest,
    SendPromptRequest, SideQueryRequest, SubBatchRequest, SubSpawnRequest, SubWaitRequest,
    SwitchTransportRequest, TabApproveRequest, TabAskAnswerRequest, TabCancelRequest,
    TabMutationOutcome, TabMutationResponse, TabSessionActionRequest, WaitTabsRequest,
};
use crate::mux_protocol::{MAX_ATTACHMENT_BYTES, is_valid_artifact_id};
use crate::protocol::{ErrorResponse, OkResponse};
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use bytes::Bytes;
use hrn_edge_http::{WsEvent, split_upgraded_ws};
use http::{HeaderMap, Method, Request, Response, StatusCode, header};
use http_body::Body;
use hyper::body::Incoming;
use hyper::upgrade::OnUpgrade;
use std::sync::Arc;
use tokio::sync::{broadcast, mpsc, watch};

/// Maximum single WebSocket frame accepted on a PTY stream (4 MiB — plenty for large pastes).
const MAX_PTY_WS_MESSAGE_BYTES: usize = 4 * 1024 * 1024;
const LOOPBACK_PROFILE: HeaderProfile = HeaderProfile::Loopback;

/// Handle `POST /api/hooks/{tab_id}` and `POST /api/hooks/{tab_id}/{sub_id}` authenticated by
/// each tab's dedicated hook bearer token (never requiring the global daemon admin token).
pub(crate) async fn handle_hook_request(
    mux: &Arc<dyn MuxBackend>,
    segs: &[&str],
    req: Request<Incoming>,
) -> Response<RespBody> {
    let (tab_id, sub_id) = match segs {
        ["api", "hooks", tab_id] => ((*tab_id).to_owned(), None),
        ["api", "hooks", tab_id, sub_id] => ((*tab_id).to_owned(), Some((*sub_id).to_owned())),
        _ => {
            return json_error(
                LOOPBACK_PROFILE,
                StatusCode::NOT_FOUND,
                "unknown hook route",
            );
        }
    };
    let Some(token) = extract_bearer(req.headers().get(header::AUTHORIZATION)) else {
        return json_error(
            LOOPBACK_PROFILE,
            StatusCode::UNAUTHORIZED,
            "missing hook bearer token",
        );
    };
    if !mux.verify_hook_token(&tab_id, token) {
        return json_error(
            LOOPBACK_PROFILE,
            StatusCode::FORBIDDEN,
            "invalid hook token for tab",
        );
    }
    let body = match read_json::<HookIngestBody>(req, LOOPBACK_PROFILE).await {
        Ok(b) => b,
        Err(resp) => return *resp,
    };
    match mux.ingest_hook(tab_id, sub_id, body).await {
        Ok(()) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &OkResponse { ok: true }),
        Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
    }
}

fn is_relay_caller(req: &Request<Incoming>) -> bool {
    let relay_hdr = req
        .headers()
        .get("x-hrn-relay")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            let trimmed = v.trim();
            trimmed == "1" || trimmed.eq_ignore_ascii_case("true")
        });
    let caller_hdr = req
        .headers()
        .get("x-hrn-caller")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("relay"));
    relay_hdr || caller_hdr
}

fn side_query_err_response(err: &hrn_kernel::HrnError) -> Response<RespBody> {
    let msg = err.to_string();
    if msg.contains("busy:") || msg.contains("too many concurrent side-queries") {
        json_error(LOOPBACK_PROFILE, StatusCode::TOO_MANY_REQUESTS, &msg)
    } else if matches!(err, hrn_kernel::HrnError::Auth(_)) {
        json_error(LOOPBACK_PROFILE, StatusCode::FORBIDDEN, &msg)
    } else {
        err_to_response(LOOPBACK_PROFILE, err)
    }
}

/// Handle `POST /v1/tabs/{tab_id}/side-query` authenticated by either the daemon admin token
/// (`HRN_HUB_ADMIN`) or the target tab's owning workspace `HRN_WS_TOKEN`.
///
/// Rejects missing bearer tokens with `401`, and rejects wrong-workspace tokens, `HRN_TAB_TOKEN`,
/// hook tokens, or unknown tabs (for non-admin tokens) uniformly with `403 Forbidden` to prevent
/// cross-workspace tab-existence oracles.
pub(crate) async fn handle_tab_side_query_request(
    mux: &Arc<dyn MuxBackend>,
    admin_token: &str,
    segs: &[&str],
    req: Request<Incoming>,
) -> Response<RespBody> {
    let Some(&tab_id) = segs.get(2) else {
        return json_error(LOOPBACK_PROFILE, StatusCode::NOT_FOUND, "missing tab id");
    };
    let Some(token) = extract_bearer(req.headers().get(header::AUTHORIZATION)) else {
        return json_error(
            LOOPBACK_PROFILE,
            StatusCode::UNAUTHORIZED,
            "missing side-query bearer token",
        );
    };
    let is_admin = ct_eq(token.as_bytes(), admin_token.as_bytes());
    let is_ws = !is_admin && mux.verify_tab_workspace_token(tab_id, token);
    if !is_admin && !is_ws {
        return json_error(
            LOOPBACK_PROFILE,
            StatusCode::FORBIDDEN,
            "bearer token is not authorized for side-query on this tab",
        );
    }
    let caller_is_relay = is_relay_caller(&req);
    let mut body = match read_json::<SideQueryRequest>(req, LOOPBACK_PROFILE).await {
        Ok(b) => b,
        Err(resp) => return *resp,
    };
    if !body.read_only {
        return json_error(
            LOOPBACK_PROFILE,
            StatusCode::FORBIDDEN,
            "side-query is strictly read-only; read_only=false is forbidden",
        );
    }
    body.read_only = true;
    match mux
        .side_query(tab_id.to_owned(), body, caller_is_relay || is_ws)
        .await
    {
        Ok(resp) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &resp),
        Err(err) => side_query_err_response(&err),
    }
}

/// Handle horizontally-isolated `/v1/tabs/{tab_id}/sub*` routes.
///
/// Accepts EITHER the daemon admin token OR `tab_id`'s exact `HRN_TAB_TOKEN`. Any valid token for
/// a *different* tab is rejected with `403 Forbidden`, enforcing the horizontal isolation wall.
pub(crate) async fn handle_tab_sub_request(
    mux: &Arc<dyn MuxBackend>,
    admin_token: &str,
    method: &Method,
    segs: &[&str],
    req: Request<Incoming>,
) -> Response<RespBody> {
    let Some(&tab_id) = segs.get(2) else {
        return json_error(LOOPBACK_PROFILE, StatusCode::NOT_FOUND, "missing tab id");
    };
    let Some(token) = extract_bearer(req.headers().get(header::AUTHORIZATION)) else {
        return json_error(
            LOOPBACK_PROFILE,
            StatusCode::UNAUTHORIZED,
            "missing tab bearer token",
        );
    };
    let authorized =
        ct_eq(token.as_bytes(), admin_token.as_bytes()) || mux.verify_tab_token(tab_id, token);
    if !authorized {
        return json_error(
            LOOPBACK_PROFILE,
            StatusCode::FORBIDDEN,
            "tab token is not authorized for this tab",
        );
    }

    match (method, segs) {
        (&Method::GET, ["v1", "tabs", tid, "sub"]) => match mux.sub_list((*tid).to_owned()).await {
            Ok(list) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &list),
            Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
        },
        (&Method::GET, ["v1", "tabs", tid, "sub", sub_id]) => {
            match mux
                .sub_result((*tid).to_owned(), (*sub_id).to_owned())
                .await
            {
                Ok(res) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &res),
                Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
            }
        }
        (&Method::POST, ["v1", "tabs", tid, "sub", "spawn"]) => {
            match read_json::<SubSpawnRequest>(req, LOOPBACK_PROFILE).await {
                Ok(body) => match mux.sub_spawn((*tid).to_owned(), body).await {
                    Ok(sub) => json_ok(LOOPBACK_PROFILE, StatusCode::CREATED, &sub),
                    Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        (&Method::POST, ["v1", "tabs", tid, "sub", "batch"]) => {
            match read_json::<SubBatchRequest>(req, LOOPBACK_PROFILE).await {
                Ok(body) => match mux.sub_batch((*tid).to_owned(), body).await {
                    Ok(list) => json_ok(LOOPBACK_PROFILE, StatusCode::CREATED, &list),
                    Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        (&Method::POST, ["v1", "tabs", tid, "hooks"]) => {
            match read_json::<serde_json::Value>(req, LOOPBACK_PROFILE).await {
                Ok(payload) => {
                    let event = payload
                        .get("event")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or("event")
                        .to_owned();
                    let driver = payload
                        .get("driver")
                        .and_then(serde_json::Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .unwrap_or("hrn")
                        .to_owned();
                    let body = HookIngestBody {
                        driver,
                        event,
                        payload,
                    };
                    match mux.ingest_hook((*tid).to_owned(), None, body).await {
                        Ok(()) => {
                            json_ok(LOOPBACK_PROFILE, StatusCode::OK, &OkResponse { ok: true })
                        }
                        Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
                    }
                }
                Err(resp) => *resp,
            }
        }
        (&Method::POST, ["v1", "tabs", tid, "sub", "wait"]) => {
            match read_json::<SubWaitRequest>(req, LOOPBACK_PROFILE).await {
                Ok(body) => match mux.sub_wait((*tid).to_owned(), body).await {
                    Ok(list) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &list),
                    Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        _ => json_error(
            LOOPBACK_PROFILE,
            StatusCode::NOT_FOUND,
            "unknown tab subagent route",
        ),
    }
}

/// Handle L2 workspace-scoped `/v1/ws/{ws_id}/*` routes for Workspace Sub-directors.
///
/// Accepts EITHER the daemon admin token OR `ws_id`'s exact `HRN_WS_TOKEN`. Any token for a
/// different workspace (or a tab token) is rejected with `403 Forbidden`, enforcing strict
/// per-workspace isolation.
pub(crate) async fn handle_workspace_scoped_request(
    mux: &Arc<dyn MuxBackend>,
    admin_token: &str,
    method: &Method,
    segs: &[&str],
    req: Request<Incoming>,
) -> Response<RespBody> {
    let Some(&ws_id) = segs.get(2) else {
        return json_error(
            LOOPBACK_PROFILE,
            StatusCode::NOT_FOUND,
            "missing workspace id",
        );
    };
    let Some(token) = extract_bearer(req.headers().get(header::AUTHORIZATION)) else {
        return json_error(
            LOOPBACK_PROFILE,
            StatusCode::UNAUTHORIZED,
            "missing workspace bearer token",
        );
    };
    let authorized =
        ct_eq(token.as_bytes(), admin_token.as_bytes()) || mux.verify_workspace_token(ws_id, token);
    if !authorized {
        return json_error(
            LOOPBACK_PROFILE,
            StatusCode::FORBIDDEN,
            "workspace token is not authorized for this workspace",
        );
    }
    route_workspace_scoped(mux, ws_id, method, segs, req).await
}

async fn route_workspace_scoped(
    mux: &Arc<dyn MuxBackend>,
    ws_id: &str,
    method: &Method,
    segs: &[&str],
    req: Request<Incoming>,
) -> Response<RespBody> {
    match (method, segs) {
        (&Method::GET, ["v1", "ws", _, "tabs"]) => {
            match mux.list_workspace_tabs(ws_id.to_owned()).await {
                Ok(tabs) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &tabs),
                Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
            }
        }
        (&Method::GET, ["v1", "ws", _, "tabs", tid]) => {
            match mux
                .get_workspace_tab(ws_id.to_owned(), (*tid).to_owned())
                .await
            {
                Ok(tab) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &tab),
                Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
            }
        }
        (&Method::POST, ["v1", "ws", _, "tabs"]) => {
            match read_json::<CreateTabRequest>(req, LOOPBACK_PROFILE).await {
                Ok(body) => match mux.create_workspace_tab(ws_id.to_owned(), body).await {
                    Ok(tab) => json_ok(LOOPBACK_PROFILE, StatusCode::CREATED, &tab),
                    Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        (&Method::POST, ["v1", "ws", _, "tabs", tid, "side-query"]) => {
            handle_ws_side_query(mux, ws_id, tid, req).await
        }
        (&Method::POST, ["v1", "ws", _, "tabs", tid, "prompt"]) => {
            match read_json::<SendPromptRequest>(req, LOOPBACK_PROFILE).await {
                Ok(body) if !body.attachments.is_empty() => json_error(
                    LOOPBACK_PROFILE,
                    StatusCode::BAD_REQUEST,
                    "attachments need the admin API",
                ),
                Ok(body) => match mux
                    .send_workspace_prompt(ws_id.to_owned(), (*tid).to_owned(), body)
                    .await
                {
                    Ok(res) => json_ok(LOOPBACK_PROFILE, StatusCode::ACCEPTED, &res),
                    Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        (&Method::POST, ["v1", "ws", _, "tabs", tid, "rename"]) => {
            match read_json::<RenameTabRequest>(req, LOOPBACK_PROFILE).await {
                Ok(body) => match mux
                    .rename_workspace_tab(ws_id.to_owned(), (*tid).to_owned(), body.title)
                    .await
                {
                    Ok(tab) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &tab),
                    Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        (&Method::POST, ["v1", "ws", _, "tabs", "restart"]) => {
            handle_ws_restart_tabs(mux, ws_id, req).await
        }
        (&Method::POST, ["v1", "ws", _, "tabs", tid, "restart"]) => {
            handle_ws_restart_tab(mux, ws_id, tid, req).await
        }
        (&Method::POST, ["v1", "ws", _, "tabs", "prune"]) => {
            match mux.prune_workspace_tabs(ws_id.to_owned()).await {
                Ok(res) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &res),
                Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
            }
        }
        (&Method::POST, ["v1", "ws", _, "tabs", "wait"]) => {
            handle_ws_wait_tabs(mux, ws_id, req).await
        }
        (&Method::POST, ["v1", "ws", _, "tabs", tid, "close"])
        | (&Method::DELETE, ["v1", "ws", _, "tabs", tid]) => {
            match mux
                .close_workspace_tab(ws_id.to_owned(), (*tid).to_owned())
                .await
            {
                Ok(()) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &OkResponse { ok: true }),
                Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
            }
        }
        (&Method::GET, ["v1", "ws", _, "panes", pane_id, "snapshot"]) => {
            match mux
                .workspace_pane_snapshot(ws_id.to_owned(), (*pane_id).to_owned())
                .await
            {
                Ok(snap) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &snap),
                Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
            }
        }
        _ => json_error(
            LOOPBACK_PROFILE,
            StatusCode::NOT_FOUND,
            "unknown workspace-scoped mux route",
        ),
    }
}

async fn handle_ws_side_query(
    mux: &Arc<dyn MuxBackend>,
    ws_id: &str,
    tid: &str,
    req: Request<Incoming>,
) -> Response<RespBody> {
    match read_json::<SideQueryRequest>(req, LOOPBACK_PROFILE).await {
        Ok(mut body) => {
            if !body.read_only {
                return json_error(
                    LOOPBACK_PROFILE,
                    StatusCode::FORBIDDEN,
                    "side-query is strictly read-only; read_only=false is forbidden",
                );
            }
            body.read_only = true;
            match mux
                .ws_side_query(ws_id.to_owned(), tid.to_owned(), body, true)
                .await
            {
                Ok(resp) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &resp),
                Err(err) => side_query_err_response(&err),
            }
        }
        Err(resp) => *resp,
    }
}

async fn handle_ws_wait_tabs(
    mux: &Arc<dyn MuxBackend>,
    ws_id: &str,
    req: Request<Incoming>,
) -> Response<RespBody> {
    match read_json::<WaitTabsRequest>(req, LOOPBACK_PROFILE).await {
        Ok(body) => match mux.wait_workspace_tabs(ws_id.to_owned(), body).await {
            Ok(res) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &res),
            Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
        },
        Err(resp) => *resp,
    }
}

async fn handle_ws_restart_tabs(
    mux: &Arc<dyn MuxBackend>,
    ws_id: &str,
    req: Request<Incoming>,
) -> Response<RespBody> {
    match read_json::<RestartTabsRequest>(req, LOOPBACK_PROFILE).await {
        Ok(body) => match mux.restart_workspace_tabs(ws_id.to_owned(), body).await {
            Ok(res) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &res),
            Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
        },
        Err(resp) => *resp,
    }
}

async fn handle_ws_restart_tab(
    mux: &Arc<dyn MuxBackend>,
    ws_id: &str,
    tid: &str,
    req: Request<Incoming>,
) -> Response<RespBody> {
    match read_json::<RestartTabRequest>(req, LOOPBACK_PROFILE).await {
        Ok(body) => match mux
            .restart_workspace_tab(ws_id.to_owned(), tid.to_owned(), body)
            .await
        {
            Ok(tab) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &tab),
            Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
        },
        Err(resp) => *resp,
    }
}

async fn handle_mux_config_request(
    mux: &Arc<dyn MuxBackend>,
    method: &Method,
    req: Request<Incoming>,
) -> Response<RespBody> {
    match *method {
        Method::GET => match mux.get_mux_config().await {
            Ok(cfg) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &cfg),
            Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
        },
        Method::PUT | Method::POST => {
            match read_json::<MuxConfigDto>(req, LOOPBACK_PROFILE).await {
                Ok(body) => match mux.update_mux_config(body).await {
                    Ok(saved) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &saved),
                    Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        _ => json_error(
            LOOPBACK_PROFILE,
            StatusCode::METHOD_NOT_ALLOWED,
            "use GET or PUT on /v1/mux/config",
        ),
    }
}

async fn handle_mux_workspace_request(
    mux: &Arc<dyn MuxBackend>,
    method: &Method,
    segs: &[&str],
    req: Request<Incoming>,
) -> Response<RespBody> {
    match (method, segs) {
        (&Method::GET, ["v1", "mux", "workspaces"]) => match mux.list_workspaces().await {
            Ok(list) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &list),
            Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
        },
        (&Method::POST, ["v1", "mux", "workspaces"]) => {
            match read_json::<CreateWorkspaceRequest>(req, LOOPBACK_PROFILE).await {
                Ok(body) => match mux.create_workspace(body).await {
                    Ok(ws) => json_ok(LOOPBACK_PROFILE, StatusCode::CREATED, &ws),
                    Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        (&Method::POST, ["v1", "mux", "workspaces", id, "rename"]) => {
            match read_json::<RenameWorkspaceRequest>(req, LOOPBACK_PROFILE).await {
                Ok(body) => match mux.rename_workspace((*id).to_owned(), body.name).await {
                    Ok(ws) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &ws),
                    Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        (&Method::POST, ["v1", "mux", "workspaces", id, "close"])
        | (&Method::DELETE, ["v1", "mux", "workspaces", id]) => {
            match mux.close_workspace((*id).to_owned()).await {
                Ok(()) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &OkResponse { ok: true }),
                Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
            }
        }
        _ => json_error(
            LOOPBACK_PROFILE,
            StatusCode::NOT_FOUND,
            "unknown mux workspace route",
        ),
    }
}

/// Handle `/v1/mux/panes/*` routes (snapshot, input, resize, PTY WebSocket).
async fn handle_mux_pane_request(
    mux: &Arc<dyn MuxBackend>,
    shutdown_rx: &watch::Receiver<bool>,
    method: &Method,
    segs: &[&str],
    req: Request<Incoming>,
) -> Response<RespBody> {
    match (method, segs) {
        (&Method::GET, ["v1", "mux", "panes", pane_id, "snapshot"]) => {
            match mux.pane_snapshot((*pane_id).to_owned()).await {
                Ok(snap) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &snap),
                Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
            }
        }
        (&Method::POST, ["v1", "mux", "panes", pane_id, "input"]) => {
            match read_json::<PtyInputRequest>(req, LOOPBACK_PROFILE).await {
                Ok(body) => match mux.pane_input((*pane_id).to_owned(), body).await {
                    Ok(()) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &OkResponse { ok: true }),
                    Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        (&Method::POST, ["v1", "mux", "panes", pane_id, "resize"]) => {
            match read_json::<PtyResizeRequest>(req, LOOPBACK_PROFILE).await {
                Ok(body) => match mux
                    .pane_resize((*pane_id).to_owned(), body.cols, body.rows)
                    .await
                {
                    Ok(()) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &OkResponse { ok: true }),
                    Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        (&Method::GET, ["v1", "mux", "panes", pane_id, "ws"]) => {
            upgrade_and_bridge_pty_ws(
                Arc::clone(mux),
                (*pane_id).to_owned(),
                req,
                LOOPBACK_PROFILE,
                true,
                shutdown_rx.clone(),
            )
            .await
        }
        _ => json_error(
            LOOPBACK_PROFILE,
            StatusCode::NOT_FOUND,
            "unknown mux pane route",
        ),
    }
}

/// Handle admin-authenticated `/v1/mux/*` routes (workspaces, tabs, panes, SSE events, PTY WS).
#[expect(
    clippy::too_many_lines,
    reason = "centralized HTTP route dispatch table for admin mux endpoints"
)]
pub(crate) async fn handle_mux_admin_request(
    mux: &Arc<dyn MuxBackend>,
    shutdown_rx: &watch::Receiver<bool>,
    method: &Method,
    segs: &[&str],
    req: Request<Incoming>,
) -> Response<RespBody> {
    if matches!(segs, ["v1", "mux", "config"]) {
        return handle_mux_config_request(mux, method, req).await;
    }
    if matches!(segs, ["v1", "mux", "workspaces", ..]) {
        return handle_mux_workspace_request(mux, method, segs, req).await;
    }
    if matches!(segs, ["v1", "mux", "panes", ..]) {
        return handle_mux_pane_request(mux, shutdown_rx, method, segs, req).await;
    }
    match (method, segs) {
        (&Method::GET, ["v1", "mux", "tabs"]) => match mux.list_tabs().await {
            Ok(tabs) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &tabs),
            Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
        },
        (&Method::GET, ["v1", "mux", "tabs", id]) => match mux.get_tab((*id).to_owned()).await {
            Ok(tab) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &tab),
            Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
        },
        (&Method::POST, ["v1", "mux", "tabs"]) => {
            match read_json::<CreateTabRequest>(req, LOOPBACK_PROFILE).await {
                Ok(body) => match mux.create_tab(body).await {
                    Ok(tab) => json_ok(LOOPBACK_PROFILE, StatusCode::CREATED, &tab),
                    Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        (&Method::POST, ["v1", "mux", "tabs", id, "rename"]) => {
            match read_json::<RenameTabRequest>(req, LOOPBACK_PROFILE).await {
                Ok(body) => match mux.rename_tab((*id).to_owned(), body.title).await {
                    Ok(tab) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &tab),
                    Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        (&Method::POST, ["v1", "mux", "tabs", id, "prompt"]) => {
            match read_json::<SendPromptRequest>(req, LOOPBACK_PROFILE).await {
                Ok(body) => match mux.send_prompt((*id).to_owned(), body).await {
                    Ok(res) => json_ok(LOOPBACK_PROFILE, StatusCode::ACCEPTED, &res),
                    Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        (&Method::POST, ["v1", "mux", "tabs", id, "attachments"]) => {
            handle_tab_attachment_upload(mux, id, req).await
        }
        (&Method::DELETE, ["v1", "mux", "tabs", id, "queue", qid]) => {
            match mux
                .cancel_queued_prompt((*id).to_owned(), (*qid).to_owned())
                .await
            {
                Ok(tab) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &tab),
                Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
            }
        }
        (&Method::POST, ["v1", "mux", "tabs", id, "queue", qid, "steer"]) => {
            match mux
                .steer_queued_prompt((*id).to_owned(), (*qid).to_owned())
                .await
            {
                Ok(tab) => json_ok(LOOPBACK_PROFILE, StatusCode::ACCEPTED, &tab),
                Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
            }
        }
        (&Method::POST, ["v1", "mux", "tabs", "restart"]) => {
            handle_admin_restart_tabs(mux, req).await
        }
        (&Method::POST, ["v1", "mux", "tabs", id, "restart"]) => {
            handle_admin_restart_tab(mux, id, req).await
        }
        (&Method::POST, ["v1", "mux", "tabs", "prune"]) => match mux.prune_tabs().await {
            Ok(res) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &res),
            Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
        },
        (&Method::POST, ["v1", "mux", "tabs", "wait"]) => {
            match read_json::<WaitTabsRequest>(req, LOOPBACK_PROFILE).await {
                Ok(body) => match mux.wait_tabs(body).await {
                    Ok(res) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &res),
                    Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
                },
                Err(resp) => *resp,
            }
        }
        (&Method::POST, ["v1", "mux", "tabs", id, "close"])
        | (&Method::DELETE, ["v1", "mux", "tabs", id]) => {
            match mux.close_tab((*id).to_owned()).await {
                Ok(()) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &OkResponse { ok: true }),
                Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
            }
        }
        (&Method::GET, ["v1", "mux", "tabs", id, "events"]) => {
            handle_tab_events_sse(mux, shutdown_rx, id, resume_cursor(&req)).await
        }
        (&Method::GET, ["v1", "mux", "tabs", id, "artifacts", artifact_id]) => {
            handle_tab_artifact(mux, id, artifact_id).await
        }
        (&Method::POST, ["v1", "mux", "tabs", id, "approve"]) => {
            handle_tab_approve(mux, id, req.into_body(), LOOPBACK_PROFILE).await
        }
        (&Method::POST, ["v1", "mux", "tabs", id, "ask"]) => {
            handle_tab_ask(mux, id, req.into_body(), LOOPBACK_PROFILE).await
        }
        (&Method::POST, ["v1", "mux", "tabs", id, "cancel"]) => {
            handle_tab_cancel(mux, id, req.into_body(), LOOPBACK_PROFILE).await
        }
        (&Method::POST, ["v1", "mux", "tabs", id, "command"]) => {
            handle_tab_command(mux, id, req).await
        }
        (&Method::POST, ["v1", "mux", "tabs", id, "switch-transport"]) => {
            handle_tab_switch_transport(mux, id, req).await
        }
        (&Method::GET, ["v1", "mux", "acp", "bridge"]) => {
            upgrade_and_bridge_acp_ws(Arc::clone(mux), req, LOOPBACK_PROFILE, shutdown_rx.clone())
        }
        (&Method::GET, ["v1", "mux", "events"]) => {
            mux_events_sse(
                mux,
                resume_cursor(&req),
                SseOptions {
                    event_name: "mux",
                    keepalive: Some(std::time::Duration::from_secs(15)),
                    shutdown_rx: Some(shutdown_rx.clone()),
                    profile: LOOPBACK_PROFILE,
                    resync_on_lag: true,
                },
            )
            .await
        }
        _ => json_error(LOOPBACK_PROFILE, StatusCode::NOT_FOUND, "unknown mux route"),
    }
}

/// Resume cursor of an SSE request: `?after_seq=N`, else `Last-Event-ID: N`, else `0`.
pub(crate) fn resume_cursor(req: &Request<Incoming>) -> u64 {
    resume_cursor_from(req.uri().query(), req.headers())
}

/// [`resume_cursor`] from a query string and headers.
pub(crate) fn resume_cursor_from(query: Option<&str>, headers: &HeaderMap) -> u64 {
    let query_after =
        extract_query_param(query, "after_seq").and_then(|v| v.trim().parse::<u64>().ok());
    let header_after = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok());
    query_after.or(header_after).unwrap_or(0)
}

/// `GET /v1/mux/events` (and the web `/api/mux/events`): replay after the resume cursor, or
/// an `event: resync` frame when the cursor fell out of the window, then live events.
pub(crate) async fn mux_events_sse(
    mux: &Arc<dyn MuxBackend>,
    after_seq: u64,
    opts: SseOptions,
) -> Response<RespBody> {
    match mux.subscribe_mux_events_after(after_seq).await {
        Ok(att) => {
            let mut lead = vec![Bytes::from_static(b": connected\n\n")];
            lead.extend(att.resync.as_ref().map(sse_resync_frame));
            sse_stream_response_with_lead(lead, att.replay, att.live_rx, opts, |env| env.seq)
        }
        Err(err) => err_to_response(opts.profile, &err),
    }
}

async fn handle_tab_events_sse(
    mux: &Arc<dyn MuxBackend>,
    shutdown_rx: &watch::Receiver<bool>,
    tab_id: &str,
    after_seq: u64,
) -> Response<RespBody> {
    tab_events_sse(
        mux,
        tab_id,
        after_seq,
        SseOptions {
            event_name: "tab",
            keepalive: Some(std::time::Duration::from_secs(15)),
            shutdown_rx: Some(shutdown_rx.clone()),
            profile: LOOPBACK_PROFILE,
            resync_on_lag: false,
        },
    )
    .await
}

/// Typed tab events SSE resuming after `after_seq` / `Last-Event-ID`, shared by the loopback
/// daemon and the mobile listener.
pub(crate) async fn tab_events_sse(
    mux: &Arc<dyn MuxBackend>,
    tab_id: &str,
    after_seq: u64,
    opts: SseOptions,
) -> Response<RespBody> {
    let profile = opts.profile;
    match mux.subscribe_tab_events(tab_id.to_owned(), after_seq).await {
        Ok(att) => sse_stream_response_with_replay(att.replay, att.live_rx, opts, |env| env.seq),
        Err(err) => err_to_response(profile, &err),
    }
}

async fn handle_tab_attachment_upload(
    mux: &Arc<dyn MuxBackend>,
    tab_id: &str,
    req: Request<Incoming>,
) -> Response<RespBody> {
    if !is_valid_artifact_id(tab_id) {
        return json_error(LOOPBACK_PROFILE, StatusCode::BAD_REQUEST, "invalid tab id");
    }
    if let Err(err) = mux.get_tab(tab_id.to_owned()).await {
        return err_to_response(LOOPBACK_PROFILE, &err);
    }
    let bytes = match read_body_bytes_up_to(req.into_body(), LOOPBACK_PROFILE, MAX_ATTACHMENT_BYTES)
        .await
    {
        Ok(bytes) => bytes,
        Err(resp) => return *resp,
    };
    if crate::mux_protocol::sniff_image(&bytes).is_none() {
        return json_error(
            LOOPBACK_PROFILE,
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "attachment must be a PNG, JPEG, GIF or WebP image",
        );
    }
    match mux.upload_tab_attachment(tab_id.to_owned(), bytes).await {
        Ok(dto) => json_ok(LOOPBACK_PROFILE, StatusCode::CREATED, &dto),
        Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
    }
}

async fn handle_tab_artifact(
    mux: &Arc<dyn MuxBackend>,
    tab_id: &str,
    artifact_id: &str,
) -> Response<RespBody> {
    if !is_valid_artifact_id(artifact_id) || !is_valid_artifact_id(tab_id) {
        return json_error(
            LOOPBACK_PROFILE,
            StatusCode::BAD_REQUEST,
            "invalid tab or artifact id",
        );
    }
    match mux
        .read_tab_artifact(tab_id.to_owned(), artifact_id.to_owned())
        .await
    {
        Ok(art) => Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, art.mime)
            .header(header::CONTENT_LENGTH, art.bytes.len())
            .header(header::CACHE_CONTROL, "no-store")
            .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
            .body(RespBody::bytes(art.bytes))
            .unwrap_or_else(|_| Response::new(RespBody::empty())),
        Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
    }
}

/// `POST .../tabs/{id}/approve`, shared by the loopback daemon and the mobile listener.
pub(crate) async fn handle_tab_approve<B>(
    mux: &Arc<dyn MuxBackend>,
    tab_id: &str,
    body: B,
    profile: HeaderProfile,
) -> Response<RespBody>
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: std::fmt::Display,
{
    match crate::http_util::read_json_body::<TabApproveRequest, _>(body, profile).await {
        Ok(req) => {
            tab_mutation_response(profile, mux.approve_tab_once(tab_id.to_owned(), req).await)
        }
        Err(resp) => *resp,
    }
}

/// `POST .../tabs/{id}/ask`, shared by the loopback daemon and the mobile listener.
pub(crate) async fn handle_tab_ask<B>(
    mux: &Arc<dyn MuxBackend>,
    tab_id: &str,
    body: B,
    profile: HeaderProfile,
) -> Response<RespBody>
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: std::fmt::Display,
{
    match crate::http_util::read_json_body::<TabAskAnswerRequest, _>(body, profile).await {
        Ok(req) => tab_mutation_response(
            profile,
            mux.answer_tab_ask_once(tab_id.to_owned(), req).await,
        ),
        Err(resp) => *resp,
    }
}

/// `POST .../tabs/{id}/cancel` with an optional [`TabCancelRequest`]; an empty or `null` body
/// is the legacy unscoped cancel.
pub(crate) async fn handle_tab_cancel<B>(
    mux: &Arc<dyn MuxBackend>,
    tab_id: &str,
    body: B,
    profile: HeaderProfile,
) -> Response<RespBody>
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: std::fmt::Display,
{
    let raw = match read_body_bytes(body, profile).await {
        Ok(raw) => raw,
        Err(resp) => return *resp,
    };
    let req = if raw.trim_ascii().is_empty() {
        TabCancelRequest::default()
    } else {
        match serde_json::from_slice::<Option<TabCancelRequest>>(&raw) {
            Ok(req) => req.unwrap_or_default(),
            Err(e) => {
                return json_error(
                    profile,
                    StatusCode::BAD_REQUEST,
                    &format!("invalid JSON: {e}"),
                );
            }
        }
    };
    tab_mutation_response(profile, mux.cancel_tab_turn(tab_id.to_owned(), req).await)
}

/// `200 {"ok":true[,"already"|"noop":true]}`, or `409 already_resolved`.
pub(crate) fn tab_mutation_response(
    profile: HeaderProfile,
    result: hrn_kernel::Result<TabMutationOutcome>,
) -> Response<RespBody> {
    let ok = TabMutationResponse {
        ok: true,
        ..TabMutationResponse::default()
    };
    match result {
        Ok(TabMutationOutcome::Applied) => json_ok(profile, StatusCode::OK, &ok),
        Ok(TabMutationOutcome::Already) => json_ok(
            profile,
            StatusCode::OK,
            &TabMutationResponse {
                already: true,
                ..ok
            },
        ),
        Ok(TabMutationOutcome::Noop) => json_ok(
            profile,
            StatusCode::OK,
            &TabMutationResponse { noop: true, ..ok },
        ),
        Ok(TabMutationOutcome::AlreadyResolved) => json_ok(
            profile,
            StatusCode::CONFLICT,
            &ErrorResponse {
                error: "prompt was already resolved with a different answer".to_owned(),
                code: Some("already_resolved".to_owned()),
            },
        ),
        Err(err) => err_to_response(profile, &err),
    }
}

async fn handle_tab_command(
    mux: &Arc<dyn MuxBackend>,
    tab_id: &str,
    req: Request<Incoming>,
) -> Response<RespBody> {
    match read_json::<TabSessionActionRequest>(req, LOOPBACK_PROFILE).await {
        Ok(body) => match mux.tab_session_action(tab_id.to_owned(), body).await {
            Ok(val) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &val),
            Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
        },
        Err(resp) => *resp,
    }
}

async fn handle_tab_switch_transport(
    mux: &Arc<dyn MuxBackend>,
    tab_id: &str,
    req: Request<Incoming>,
) -> Response<RespBody> {
    match read_json::<SwitchTransportRequest>(req, LOOPBACK_PROFILE).await {
        Ok(body) => match mux.switch_tab_transport(tab_id.to_owned(), body).await {
            Ok(tab) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &tab),
            Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
        },
        Err(resp) => *resp,
    }
}

async fn handle_admin_restart_tabs(
    mux: &Arc<dyn MuxBackend>,
    req: Request<Incoming>,
) -> Response<RespBody> {
    match read_json::<RestartTabsRequest>(req, LOOPBACK_PROFILE).await {
        Ok(body) => match mux.restart_tabs(body).await {
            Ok(res) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &res),
            Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
        },
        Err(resp) => *resp,
    }
}

async fn handle_admin_restart_tab(
    mux: &Arc<dyn MuxBackend>,
    id: &str,
    req: Request<Incoming>,
) -> Response<RespBody> {
    match read_json::<RestartTabRequest>(req, LOOPBACK_PROFILE).await {
        Ok(body) => match mux.restart_tab(id.to_owned(), body).await {
            Ok(tab) => json_ok(LOOPBACK_PROFILE, StatusCode::OK, &tab),
            Err(err) => err_to_response(LOOPBACK_PROFILE, &err),
        },
        Err(resp) => *resp,
    }
}

/// Extract an admin or session bearer token from `Authorization: Bearer ...` OR `?token=...`
/// query parameter (for browser WebSocket upgrades that cannot set custom request headers).
pub(crate) fn extract_bearer_or_query(req: &Request<Incoming>) -> Option<String> {
    if let Some(tok) = extract_bearer(req.headers().get(header::AUTHORIZATION)) {
        return Some(tok.to_owned());
    }
    extract_query_param(req.uri().query(), "token")
}

/// Upper bound on coalesced PTY output bytes sent per binary WebSocket frame.
const WS_COALESCE_MAX_BYTES: usize = 64 * 1024;

/// Queue depth between [`bridge_pty`] and the transport pumping its messages.
const PTY_CHANNEL_DEPTH: usize = 64;

/// One PTY stream message: the same text/binary messages the PTY WebSocket carries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PtyMsg {
    /// JSON [`PtyWsControl`] from the client.
    Text(String),
    /// Raw PTY bytes (input from the client, output to it).
    Binary(Bytes),
}

/// A pane attached by [`open_pty`], ready for [`bridge_pty`].
pub(crate) struct PtyOpen {
    attachment: MuxPtyAttachment,
    allow_write: bool,
}

/// Attach `pane_id` for a PTY stream, first resizing it to `size` when the caller may write.
pub(crate) async fn open_pty(
    mux: &Arc<dyn MuxBackend>,
    pane_id: &str,
    can_control: bool,
    size: Option<(u16, u16)>,
) -> hrn_kernel::Result<PtyOpen> {
    let allow_write = can_control && !mux.is_virtual_pane(pane_id);
    if allow_write
        && let Some((cols, rows)) = size
        && cols > 0
        && rows > 0
    {
        let _ = mux.pane_resize(pane_id.to_owned(), cols, rows).await;
    }
    let attachment = mux.attach_pane_pty(pane_id.to_owned()).await?;
    Ok(PtyOpen {
        attachment,
        allow_write,
    })
}

/// Upgrade an HTTP/1.1 WebSocket request and bridge it bidirectionally to a live `MuxBackend`
/// PTY pane (used by both `/v1/mux/panes/{pane_id}/ws` and Mobile PWA `/ws/pty/{pane_id}`).
pub(crate) async fn upgrade_and_bridge_pty_ws(
    mux: Arc<dyn MuxBackend>,
    pane_id: String,
    req: Request<Incoming>,
    profile: HeaderProfile,
    allow_write: bool,
    shutdown_rx: watch::Receiver<bool>,
) -> Response<RespBody> {
    let query = req.uri().query();
    let size = extract_query_param(query, "cols")
        .and_then(|v| v.parse::<u16>().ok())
        .zip(extract_query_param(query, "rows").and_then(|v| v.parse::<u16>().ok()));
    let open = match open_pty(&mux, &pane_id, allow_write, size).await {
        Ok(open) => open,
        Err(err) => return err_to_response(profile, &err),
    };
    let (resp, on_upgrade) = match upgrade_websocket(req, profile) {
        Ok(pair) => pair,
        Err(err_resp) => return *err_resp,
    };
    tokio::spawn(async move {
        let Ok(upgraded) = on_upgrade.await else {
            return;
        };
        let (reader, writer) = split_upgraded_ws(upgraded, MAX_PTY_WS_MESSAGE_BYTES);
        let (in_tx, in_rx) = mpsc::channel(PTY_CHANNEL_DEPTH);
        let (out_tx, out_rx) = mpsc::channel(PTY_CHANNEL_DEPTH);
        tokio::join!(
            bridge_pty(mux, pane_id, open, shutdown_rx, in_rx, out_tx),
            pump_pty_ws(reader, writer, in_tx, out_rx),
        );
    });
    resp
}

/// Carry [`PtyMsg`]s between a PTY WebSocket and [`bridge_pty`], answering pings here.
///
/// When the bridge ends (stop, pane gone) its sender drops and the socket gets a Close frame;
/// when the peer goes away first `inbound` drops and the bridge ends.
async fn pump_pty_ws(
    mut reader: hrn_edge_http::UpgradedWsReader,
    mut writer: hrn_edge_http::UpgradedWsWriter,
    inbound: mpsc::Sender<PtyMsg>,
    mut outbound: mpsc::Receiver<PtyMsg>,
) {
    let (pong_tx, mut pong_rx) = mpsc::channel::<Vec<u8>>(4);
    let read = async move {
        loop {
            let msg = match reader.next_event().await {
                Ok(WsEvent::Binary(bytes)) => PtyMsg::Binary(Bytes::from(bytes)),
                Ok(WsEvent::Text(text)) => PtyMsg::Text(text),
                Ok(WsEvent::Ping(payload)) => {
                    if pong_tx.send(payload).await.is_err() {
                        return;
                    }
                    continue;
                }
                Ok(WsEvent::Closed) | Err(_) => return,
            };
            // A bridge that already ended is about to drop `outbound` and close the socket.
            let _ = inbound.send(msg).await;
        }
    };
    let write = async move {
        loop {
            tokio::select! {
                msg = outbound.recv() => {
                    let sent = match msg {
                        Some(PtyMsg::Binary(bytes)) => writer.send_binary(&bytes).await,
                        Some(PtyMsg::Text(text)) => writer.send_text(&text).await,
                        None => {
                            let _ = writer.send_close().await;
                            return;
                        }
                    };
                    if sent.is_err() {
                        return;
                    }
                }
                Some(payload) = pong_rx.recv() => {
                    if writer.send_pong(&payload).await.is_err() {
                        return;
                    }
                }
            }
        }
    };
    tokio::select! {
        () = read => {}
        () = write => {}
    }
}

/// Bridge one attached PTY pane to a transport: pane output goes to `outbound` (coalesced,
/// with a snapshot resync after lag), `inbound` input and resize controls go to the pane when
/// writes are allowed. Returns on `stop`, when the pane output closes, when `outbound` is gone,
/// or when `inbound` ends.
pub(crate) async fn bridge_pty(
    mux: Arc<dyn MuxBackend>,
    pane_id: String,
    open: PtyOpen,
    mut stop: watch::Receiver<bool>,
    mut inbound: mpsc::Receiver<PtyMsg>,
    outbound: mpsc::Sender<PtyMsg>,
) {
    let PtyOpen {
        attachment,
        allow_write,
    } = open;
    if !attachment.initial_state.is_empty()
        && outbound
            .send(PtyMsg::Binary(Bytes::from(attachment.initial_state)))
            .await
            .is_err()
    {
        return;
    }
    let mut output_rx = attachment.output_rx;
    loop {
        tokio::select! {
            changed = stop.changed() => {
                if changed.is_err() || *stop.borrow() {
                    return;
                }
            }
            chunk = output_rx.recv() => {
                let alive = match chunk {
                    Ok(bytes) => {
                        forward_pty_chunk(&*mux, &pane_id, bytes, &mut output_rx, &outbound).await
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        send_snapshot_resync(&*mux, &pane_id, &outbound).await
                    }
                    Err(broadcast::error::RecvError::Closed) => false,
                };
                if !alive {
                    return;
                }
            }
            msg = inbound.recv() => {
                let Some(msg) = msg else {
                    return;
                };
                if allow_write {
                    apply_pty_input(&*mux, &pane_id, msg).await;
                }
            }
        }
    }
}

async fn apply_pty_input(mux: &dyn MuxBackend, pane_id: &str, msg: PtyMsg) {
    match msg {
        PtyMsg::Binary(bytes) => {
            if !bytes.is_empty() {
                let _ = mux.pane_write_raw(pane_id.to_owned(), bytes.to_vec()).await;
            }
        }
        PtyMsg::Text(text) => match serde_json::from_str::<PtyWsControl>(&text) {
            Ok(PtyWsControl::Resize { cols, rows }) => {
                let _ = mux.pane_resize(pane_id.to_owned(), cols, rows).await;
            }
            Ok(PtyWsControl::Input { data }) => {
                let _ = mux
                    .pane_write_raw(pane_id.to_owned(), data.into_bytes())
                    .await;
            }
            Err(_) => {}
        },
    }
}

/// `false` when `outbound` is gone.
async fn send_snapshot_resync(
    mux: &dyn MuxBackend,
    pane_id: &str,
    outbound: &mpsc::Sender<PtyMsg>,
) -> bool {
    if let Ok(snap) = mux.pane_snapshot(pane_id.to_owned()).await
        && let Ok(state) = B64.decode(&snap.state_ansi_base64)
        && !state.is_empty()
    {
        return outbound
            .send(PtyMsg::Binary(Bytes::from(state)))
            .await
            .is_ok();
    }
    true
}

/// Send `first` plus whatever output is already queued, up to [`WS_COALESCE_MAX_BYTES`].
/// `false` when the bridge should end.
async fn forward_pty_chunk(
    mux: &dyn MuxBackend,
    pane_id: &str,
    first: Vec<u8>,
    output_rx: &mut broadcast::Receiver<Vec<u8>>,
    outbound: &mpsc::Sender<PtyMsg>,
) -> bool {
    let mut bytes = first;
    let mut lagged = false;
    let mut closed = false;
    while bytes.len() < WS_COALESCE_MAX_BYTES {
        match output_rx.try_recv() {
            Ok(more) => bytes.extend_from_slice(&more),
            Err(broadcast::error::TryRecvError::Empty) => break,
            Err(broadcast::error::TryRecvError::Lagged(_)) => {
                lagged = true;
                break;
            }
            Err(broadcast::error::TryRecvError::Closed) => {
                closed = true;
                break;
            }
        }
    }
    let send_ok = if lagged {
        send_snapshot_resync(mux, pane_id, outbound).await
    } else if !bytes.is_empty() {
        outbound
            .send(PtyMsg::Binary(Bytes::from(bytes)))
            .await
            .is_ok()
    } else {
        true
    };
    send_ok && !closed
}

fn upgrade_and_bridge_acp_ws(
    mux: Arc<dyn MuxBackend>,
    req: Request<Incoming>,
    profile: HeaderProfile,
    shutdown_rx: watch::Receiver<bool>,
) -> Response<RespBody> {
    let (resp, on_upgrade) = match upgrade_websocket(req, profile) {
        Ok(pair) => pair,
        Err(err_resp) => return *err_resp,
    };
    tokio::spawn(async move {
        run_acp_bridge_ws(mux, on_upgrade, shutdown_rx).await;
    });
    resp
}

async fn read_acp_register_frame(
    reader: &mut hrn_edge_http::UpgradedWsReader,
    writer: &mut hrn_edge_http::UpgradedWsWriter,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Option<AcpBridgeRegister> {
    loop {
        tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    let _ = writer.send_close().await;
                    return None;
                }
            }
            ev = reader.next_event() => match ev {
                Ok(WsEvent::Text(text)) => match serde_json::from_str::<AcpBridgeRegister>(&text) {
                    Ok(reg) => return Some(reg),
                    Err(err) => {
                        let _ = send_acp_daemon_msg(
                            writer,
                            &AcpDaemonMessage::Error {
                                message: format!("invalid ACP bridge register frame: {err}"),
                            },
                        )
                        .await;
                        let _ = writer.send_close().await;
                        return None;
                    }
                },
                Ok(WsEvent::Ping(payload)) => {
                    if writer.send_pong(&payload).await.is_err() {
                        return None;
                    }
                }
                Ok(WsEvent::Binary(_)) => {}
                Ok(WsEvent::Closed) | Err(_) => return None,
            }
        }
    }
}

async fn run_acp_bridge_ws(
    mux: Arc<dyn MuxBackend>,
    on_upgrade: OnUpgrade,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let Ok(upgraded) = on_upgrade.await else {
        return;
    };
    let (mut reader, mut writer) = split_upgraded_ws(upgraded, MAX_PTY_WS_MESSAGE_BYTES);

    let Some(register) = read_acp_register_frame(&mut reader, &mut writer, &mut shutdown_rx).await
    else {
        return;
    };

    let attachment = match mux.acp_register_bridge(register).await {
        Ok(att) => att,
        Err(err) => {
            let _ = send_acp_daemon_msg(
                &mut writer,
                &AcpDaemonMessage::Error {
                    message: err.to_string(),
                },
            )
            .await;
            let _ = writer.send_close().await;
            return;
        }
    };

    let tab_id = attachment.tab_id;
    if send_acp_daemon_msg(&mut writer, &attachment.registered)
        .await
        .is_err()
    {
        let _ = mux.acp_bridge_disconnected(tab_id, None).await;
        return;
    }

    let mut outbound_rx = attachment.outbound_rx;
    let mut explicit_exit_code: Option<i32> = None;

    loop {
        tokio::select! {
            changed = shutdown_rx.changed() => {
                if changed.is_err() || *shutdown_rx.borrow() {
                    let _ = writer.send_close().await;
                    break;
                }
            }
            cmd = outbound_rx.recv() => {
                if let Some(msg) = cmd {
                    let is_close = matches!(msg, AcpDaemonMessage::Close);
                    if send_acp_daemon_msg(&mut writer, &msg).await.is_err() || is_close {
                        let _ = writer.send_close().await;
                        break;
                    }
                } else {
                    let _ = writer.send_close().await;
                    break;
                }
            }
            ev = reader.next_event() => {
                match ev {
                    Ok(WsEvent::Text(text)) => {
                        if let Ok(bridge_ev) = serde_json::from_str::<AcpBridgeEvent>(&text) {
                            if let AcpBridgeEvent::Close { exit_code } = bridge_ev {
                                explicit_exit_code = exit_code.or(Some(0));
                                let _ = writer.send_close().await;
                                break;
                            }
                            let _ = mux.acp_bridge_event(tab_id.clone(), bridge_ev).await;
                        }
                    }
                    Ok(WsEvent::Ping(payload)) => {
                        if writer.send_pong(&payload).await.is_err() {
                            break;
                        }
                    }
                    Ok(WsEvent::Binary(_)) => {}
                    Ok(WsEvent::Closed) | Err(_) => break,
                }
            }
        }
    }

    let _ = mux
        .acp_bridge_disconnected(tab_id, explicit_exit_code)
        .await;
}

async fn send_acp_daemon_msg(
    writer: &mut hrn_edge_http::UpgradedWsWriter,
    msg: &AcpDaemonMessage,
) -> hrn_kernel::Result<()> {
    let json = serde_json::to_string(msg)?;
    writer.send_text(&json).await
}
