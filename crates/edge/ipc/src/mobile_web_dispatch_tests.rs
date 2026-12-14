use super::*;
use crate::mux_protocol::{
    HookIngestBody, MuxEventEnvelope, MuxPtyAttachment, PaneSnapshotDto, PtyInputRequest,
    SendPromptResponse, SubBatchRequest, SubResultDto, SubSpawnRequest, SubWaitRequest,
    SubagentPaneDto, TabApproveRequest, TabAskAnswerRequest, TabCancelRequest, TabDto,
    TabMutationOutcome,
};
use crate::mux_server::{PtyMsg, bridge_pty, open_pty};
use hrn_kernel::{ApprovalDecision, HrnError};
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1 as client_http1;
use std::sync::Mutex;
use tokio::net::TcpStream;
use tokio::sync::mpsc;

const RUNNING_TURN: &str = "turn-2";

struct RetryMux {
    approvals: Mutex<Vec<(String, ApprovalDecision)>>,
    cancels: Mutex<Vec<Option<String>>>,
    pty_input: Mutex<Vec<Vec<u8>>>,
    pty_out: broadcast::Sender<Vec<u8>>,
}

impl RetryMux {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            approvals: Mutex::new(Vec::new()),
            cancels: Mutex::new(Vec::new()),
            pty_input: Mutex::new(Vec::new()),
            pty_out: broadcast::channel(16).0,
        })
    }
}

fn unsupported<T: Send + 'static>() -> BoxFuture<Result<T>> {
    Box::pin(async { Err(HrnError::NotFound("not in this mock".to_owned())) })
}

impl MuxBackend for RetryMux {
    fn list_tabs(&self) -> BoxFuture<Result<Vec<TabDto>>> {
        unsupported()
    }
    fn get_tab(&self, _tab_id: String) -> BoxFuture<Result<TabDto>> {
        unsupported()
    }
    fn create_tab(&self, _req: CreateTabRequest) -> BoxFuture<Result<TabDto>> {
        unsupported()
    }
    fn close_tab(&self, _tab_id: String) -> BoxFuture<Result<()>> {
        unsupported()
    }
    fn send_prompt(
        &self,
        _tab_id: String,
        _req: SendPromptRequest,
    ) -> BoxFuture<Result<SendPromptResponse>> {
        unsupported()
    }
    fn ingest_hook(
        &self,
        _tab_id: String,
        _sub_id: Option<String>,
        _body: HookIngestBody,
    ) -> BoxFuture<Result<()>> {
        unsupported()
    }
    fn sub_spawn(
        &self,
        _tab_id: String,
        _req: SubSpawnRequest,
    ) -> BoxFuture<Result<SubagentPaneDto>> {
        unsupported()
    }
    fn sub_batch(
        &self,
        _tab_id: String,
        _req: SubBatchRequest,
    ) -> BoxFuture<Result<Vec<SubagentPaneDto>>> {
        unsupported()
    }
    fn sub_wait(
        &self,
        _tab_id: String,
        _req: SubWaitRequest,
    ) -> BoxFuture<Result<Vec<SubagentPaneDto>>> {
        unsupported()
    }
    fn pane_snapshot(&self, _pane_id: String) -> BoxFuture<Result<PaneSnapshotDto>> {
        unsupported()
    }
    fn pane_input(&self, _pane_id: String, req: PtyInputRequest) -> BoxFuture<Result<()>> {
        use base64::Engine as _;
        let data = req
            .data_base64
            .and_then(|b| base64::engine::general_purpose::STANDARD.decode(b).ok())
            .unwrap_or_default();
        self.pty_input.lock().expect("lock").push(data);
        Box::pin(async { Ok(()) })
    }
    fn pane_resize(&self, _pane_id: String, _cols: u16, _rows: u16) -> BoxFuture<Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn attach_pane_pty(&self, _pane_id: String) -> BoxFuture<Result<MuxPtyAttachment>> {
        let output_rx = self.pty_out.subscribe();
        Box::pin(async move {
            Ok(MuxPtyAttachment {
                cols: 80,
                rows: 24,
                initial_state: b"screen".to_vec(),
                output_rx,
            })
        })
    }
    fn subscribe_mux_events(&self) -> BoxFuture<Result<broadcast::Receiver<MuxEventEnvelope>>> {
        unsupported()
    }
    fn verify_hook_token(&self, _tab_id: &str, _token: &str) -> bool {
        false
    }
    fn verify_tab_token(&self, _tab_id: &str, _token: &str) -> bool {
        false
    }
    fn sub_list(&self, _tab_id: String) -> BoxFuture<Result<Vec<SubagentPaneDto>>> {
        unsupported()
    }
    fn sub_result(&self, _tab_id: String, _sub_id: String) -> BoxFuture<Result<SubResultDto>> {
        unsupported()
    }
    fn approve_tab_once(
        &self,
        _tab_id: String,
        req: TabApproveRequest,
    ) -> BoxFuture<Result<TabMutationOutcome>> {
        let mut seen = self.approvals.lock().expect("lock");
        let outcome = match seen.iter().find(|(id, _)| *id == req.id) {
            Some((_, prev)) if *prev == req.decision => TabMutationOutcome::Already,
            Some(_) => TabMutationOutcome::AlreadyResolved,
            None => {
                seen.push((req.id, req.decision));
                TabMutationOutcome::Applied
            }
        };
        Box::pin(async move { Ok(outcome) })
    }
    fn answer_tab_ask_once(
        &self,
        _tab_id: String,
        _req: TabAskAnswerRequest,
    ) -> BoxFuture<Result<TabMutationOutcome>> {
        Box::pin(async { Ok(TabMutationOutcome::Already) })
    }
    fn cancel_tab_turn(
        &self,
        _tab_id: String,
        req: TabCancelRequest,
    ) -> BoxFuture<Result<TabMutationOutcome>> {
        let outcome = match req.turn_id.as_deref() {
            Some(turn) if turn != RUNNING_TURN => TabMutationOutcome::Noop,
            _ => TabMutationOutcome::Applied,
        };
        self.cancels.lock().expect("lock").push(req.turn_id);
        Box::pin(async move { Ok(outcome) })
    }
}

struct MuxOnly(Arc<RetryMux>);

impl MobileWebBackend for MuxOnly {
    fn host_info(&self) -> MobileHostInfo {
        MobileHostInfo {
            host_name: "test-host".to_owned(),
            mode: "mux".to_owned(),
            active_session_id: None,
            models: Vec::new(),
            version: "0.0.0".to_owned(),
            capabilities: Vec::new(),
        }
    }
    fn mux_backend(&self) -> Option<Arc<dyn MuxBackend>> {
        Some(Arc::clone(&self.0) as Arc<dyn MuxBackend>)
    }
}

async fn post(
    addr: SocketAddr,
    path: &str,
    bearer: Option<&str>,
    body: &str,
) -> (StatusCode, String) {
    let stream = TcpStream::connect(addr).await.expect("connect");
    let (mut sender, conn) = client_http1::handshake(TokioIo::new(stream))
        .await
        .expect("handshake");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let mut req = Request::builder()
        .method(Method::POST)
        .uri(path)
        .header(header::HOST, addr.to_string());
    if let Some(tok) = bearer {
        req = req.header(header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    let req = req
        .body(Full::new(Bytes::from(body.to_owned())))
        .expect("request");
    let resp = sender.send_request(req).await.expect("send");
    let status = resp.status();
    let bytes = resp.into_body().collect().await.expect("body").to_bytes();
    (status, String::from_utf8(bytes.to_vec()).expect("utf8"))
}

async fn paired_server(mux: &Arc<RetryMux>) -> (MobileWebHandle, String) {
    let handle = MobileWebServer::bind(
        SocketAddr::from(([127, 0, 0, 1], 0)),
        Arc::new(MuxOnly(Arc::clone(mux))),
    )
    .await
    .expect("bind");
    let code = handle
        .create_pairing(MobileRole::Control, Duration::from_mins(1))
        .expect("code");
    let (status, body) = post(
        handle.addr(),
        "/api/pair",
        None,
        &format!(r#"{{"code":"{code}"}}"#),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let pair: PairResponse = serde_json::from_str(&body).expect("pair");
    (handle, pair.token)
}

#[tokio::test]
async fn http_repeat_approve_answers_already_and_stale_cancel_noop() {
    let mux = RetryMux::new();
    let (handle, token) = paired_server(&mux).await;
    let addr = handle.addr();
    let tok = Some(token.as_str());
    let approve = r#"{"id":"appr-1","decision":{"decision":"deny"}}"#;

    let first = post(addr, "/api/mux/tabs/t1/approve", tok, approve).await;
    assert_eq!(first, (StatusCode::OK, r#"{"ok":true}"#.to_owned()));
    let repeat = post(addr, "/api/mux/tabs/t1/approve", tok, approve).await;
    assert_eq!(
        repeat,
        (StatusCode::OK, r#"{"ok":true,"already":true}"#.to_owned())
    );
    let (status, body) = post(
        addr,
        "/api/mux/tabs/t1/approve",
        tok,
        r#"{"id":"appr-1","decision":{"decision":"approve","scope":"once"}}"#,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let err: serde_json::Value = serde_json::from_str(&body).expect("json");
    assert_eq!(err["code"], "already_resolved");

    let ask = post(addr, "/api/mux/tabs/t1/ask", tok, r#"{"id":"ask-1"}"#).await;
    assert_eq!(
        ask,
        (StatusCode::OK, r#"{"ok":true,"already":true}"#.to_owned())
    );

    let stale = post(
        addr,
        "/api/mux/tabs/t1/cancel",
        tok,
        r#"{"turn_id":"turn-1"}"#,
    )
    .await;
    assert_eq!(
        stale,
        (StatusCode::OK, r#"{"ok":true,"noop":true}"#.to_owned())
    );
    let current = post(
        addr,
        "/api/mux/tabs/t1/cancel",
        tok,
        &format!(r#"{{"turn_id":"{RUNNING_TURN}"}}"#),
    )
    .await;
    assert_eq!(current, (StatusCode::OK, r#"{"ok":true}"#.to_owned()));
    let legacy = post(addr, "/api/mux/tabs/t1/cancel", tok, "").await;
    assert_eq!(legacy, (StatusCode::OK, r#"{"ok":true}"#.to_owned()));
    let (status, _) = post(addr, "/api/mux/tabs/t1/cancel", tok, "{nope").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        *mux.cancels.lock().expect("lock"),
        vec![
            Some("turn-1".to_owned()),
            Some(RUNNING_TURN.to_owned()),
            None
        ]
    );

    handle.shutdown().await;
}

#[tokio::test]
async fn dispatch_serves_a_request_without_a_hyper_request() {
    let mux = RetryMux::new();
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let state = ServerState {
        backend: Arc::new(MuxOnly(Arc::clone(&mux))),
        store: Arc::new(PairingStore::new()),
        proxy_user: None,
        limiter: PairLimiter::default(),
        shutdown_rx,
        tunnel: None,
        legacy_bearer: AtomicBool::new(true),
    };
    let control = AuthedDevice {
        device_id: "dev_1".to_owned(),
        role: MobileRole::Control,
    };
    let headers = HeaderMap::new();
    let body = |raw: &'static str| -> DispatchBody {
        Full::new(Bytes::from_static(raw.as_bytes()))
            .map_err(Into::into)
            .boxed_unsync()
    };
    let cancel = |raw: &'static str| DispatchRequest {
        method: &Method::POST,
        segs: &["api", "mux", "tabs", "t1", "cancel"],
        query: None,
        headers: &headers,
        body: body(raw),
        sse_keepalive: false,
    };

    let resp = dispatch(&state, &control, cancel(r#"{"turn_id":"old"}"#)).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = resp.into_body().collect().await.expect("body").to_bytes();
    assert_eq!(&bytes[..], br#"{"ok":true,"noop":true}"#);

    let view = AuthedDevice {
        device_id: "dev_2".to_owned(),
        role: MobileRole::View,
    };
    let resp = dispatch(&state, &view, cancel("")).await;
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    assert_eq!(mux.cancels.lock().expect("lock").len(), 1);
}

#[tokio::test]
async fn phone_and_tunnel_dispatch_have_no_update_routes() {
    let mux = RetryMux::new();
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let state = ServerState {
        backend: Arc::new(MuxOnly(Arc::clone(&mux))),
        store: Arc::new(PairingStore::new()),
        proxy_user: None,
        limiter: PairLimiter::default(),
        shutdown_rx,
        tunnel: None,
        legacy_bearer: AtomicBool::new(true),
    };
    let control = AuthedDevice {
        device_id: "dev_1".to_owned(),
        role: MobileRole::Control,
    };
    let headers = HeaderMap::new();
    let routes: [(&Method, &[&str]); 6] = [
        (&Method::GET, &["api", "update"]),
        (&Method::POST, &["api", "update", "check"]),
        (&Method::POST, &["api", "update", "stage"]),
        (&Method::GET, &["v1", "update"]),
        (&Method::POST, &["v1", "update", "check"]),
        (&Method::POST, &["v1", "update", "stage"]),
    ];
    for (method, segs) in routes {
        let req = DispatchRequest {
            method,
            segs,
            query: None,
            headers: &headers,
            body: Full::new(Bytes::new()).map_err(Into::into).boxed_unsync(),
            sse_keepalive: false,
        };
        let resp = dispatch(&state, &control, req).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND, "{method} {segs:?}");
    }
}

async fn recv_pty(rx: &mut mpsc::Receiver<PtyMsg>) -> Option<PtyMsg> {
    tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("pty output timeout")
}

#[tokio::test]
async fn bridge_pty_moves_output_and_input_over_channels() {
    let mux = RetryMux::new();
    let dyn_mux: Arc<dyn MuxBackend> = Arc::clone(&mux) as Arc<dyn MuxBackend>;
    let (stop_tx, stop_rx) = watch::channel(false);
    let (in_tx, in_rx) = mpsc::channel(8);
    let (out_tx, mut out_rx) = mpsc::channel(8);
    let open = open_pty(&dyn_mux, "pane_1", true, None)
        .await
        .expect("open");
    let bridge = tokio::spawn(bridge_pty(
        dyn_mux,
        "pane_1".to_owned(),
        open,
        stop_rx,
        in_rx,
        out_tx,
    ));

    assert_eq!(
        recv_pty(&mut out_rx).await,
        Some(PtyMsg::Binary(Bytes::from_static(b"screen")))
    );
    mux.pty_out.send(b"ls\r\n".to_vec()).expect("pane output");
    assert_eq!(
        recv_pty(&mut out_rx).await,
        Some(PtyMsg::Binary(Bytes::from_static(b"ls\r\n")))
    );

    in_tx
        .send(PtyMsg::Binary(Bytes::from_static(b"x")))
        .await
        .expect("input");
    in_tx
        .send(PtyMsg::Text(r#"{"type":"input","data":"y"}"#.to_owned()))
        .await
        .expect("control");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while mux.pty_input.lock().expect("lock").len() < 2 {
        assert!(tokio::time::Instant::now() < deadline, "pty input timeout");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        *mux.pty_input.lock().expect("lock"),
        vec![b"x".to_vec(), b"y".to_vec()]
    );

    stop_tx.send(true).expect("stop");
    tokio::time::timeout(Duration::from_secs(5), bridge)
        .await
        .expect("bridge ends on stop")
        .expect("join");
    assert_eq!(
        recv_pty(&mut out_rx).await,
        None,
        "the bridge drops its sender"
    );
}

/// Serves `handle`'s routes on a fresh loopback port, but with every request seen as coming
/// from `peer`.
async fn front_as_peer(handle: &MobileWebHandle, peer: IpAddr) -> SocketAddr {
    let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .expect("bind front");
    let addr = listener.local_addr().expect("addr");
    let state = Arc::clone(&handle.state);
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let st = Arc::clone(&state);
            tokio::spawn(serve_http1_with_upgrades(stream, move |req| {
                handle_request(Arc::clone(&st), Some(peer), req)
            }));
        }
    });
    addr
}

#[tokio::test]
async fn legacy_bearer_off_answers_404_to_non_loopback_peers_only() {
    let mux = RetryMux::new();
    let handle = MobileWebServer::bind_with_tunnel(
        SocketAddr::from(([127, 0, 0, 1], 0)),
        Arc::new(MuxOnly(Arc::clone(&mux))),
        Arc::new(PairingStore::new()),
        None,
        false,
    )
    .await
    .expect("bind");
    let code = handle
        .create_pairing(MobileRole::Control, Duration::from_mins(1))
        .expect("code");
    let (status, body) = post(
        handle.addr(),
        "/api/pair",
        None,
        &format!(r#"{{"code":"{code}"}}"#),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "loopback pairing stays open: {body}"
    );
    let token = serde_json::from_str::<PairResponse>(&body)
        .expect("pair")
        .token;
    let tok = Some(token.as_str());
    let cancel = r#"{"turn_id":"turn-0"}"#;

    let lan = front_as_peer(&handle, IpAddr::from([192, 168, 1, 7])).await;
    let lan_code = handle
        .create_pairing(MobileRole::Control, Duration::from_mins(1))
        .expect("code");
    let pair_body = format!(r#"{{"code":"{lan_code}"}}"#);
    assert_eq!(
        post(lan, "/api/pair", None, &pair_body).await.0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        post(lan, "/api/mux/tabs/t1/cancel", tok, cancel).await.0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        post(lan, "/api/sessions/s1/interrupt", tok, "{}").await.0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        post(lan, "/api/proxy-session", None, "{}").await.0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        post(handle.addr(), "/api/mux/tabs/t1/cancel", tok, cancel)
            .await
            .0,
        StatusCode::OK,
        "loopback bearer stays open"
    );

    handle.set_legacy_bearer(true);
    assert_eq!(
        post(lan, "/api/mux/tabs/t1/cancel", tok, cancel).await.0,
        StatusCode::OK
    );
    let (status, body) = post(lan, "/api/pair", None, &pair_body).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    handle.shutdown().await;
}

#[tokio::test]
async fn phone_and_tunnel_dispatch_take_no_attachments() {
    let mux = RetryMux::new();
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let state = ServerState {
        backend: Arc::new(MuxOnly(Arc::clone(&mux))),
        store: Arc::new(PairingStore::new()),
        proxy_user: None,
        limiter: PairLimiter::default(),
        shutdown_rx,
        tunnel: None,
        legacy_bearer: AtomicBool::new(true),
    };
    let control = AuthedDevice {
        device_id: "dev_1".to_owned(),
        role: MobileRole::Control,
    };
    let headers = HeaderMap::new();
    let req = |segs: &'static [&'static str], raw: &'static [u8]| DispatchRequest {
        method: &Method::POST,
        segs,
        query: None,
        headers: &headers,
        body: Full::new(Bytes::from_static(raw))
            .map_err(Into::into)
            .boxed_unsync(),
        sse_keepalive: false,
    };

    let upload = req(
        &["api", "mux", "tabs", "t1", "attachments"],
        b"\x89PNG\r\n\x1a\n",
    );
    let resp = dispatch(&state, &control, upload).await;
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    let with_ids = req(
        &["api", "mux", "tabs", "t1", "prompt"],
        br#"{"prompt":"x","attachments":["att_0123456789abcdef0123456789abcdef"]}"#,
    );
    let resp = dispatch(&state, &control, with_ids).await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    let plain = req(
        &["api", "mux", "tabs", "t1", "prompt"],
        br#"{"prompt":"x"}"#,
    );
    let resp = dispatch(&state, &control, plain).await;
    assert_ne!(resp.status(), StatusCode::BAD_REQUEST);
}
