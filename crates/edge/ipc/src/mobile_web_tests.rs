use super::*;
use crate::http_util::upgrade_websocket;
use crate::mux_protocol::{
    AgentDriverKind, ChatTurnEntry, HookIngestBody, MuxEvent, MuxEventEnvelope, MuxPtyAttachment,
    PaneSnapshotDto, PtyInputRequest, PtyWsControl, SubBatchRequest, SubResultDto, SubSpawnRequest,
    SubWaitRequest, SubagentPaneDto, TabDto, TabRole, TabStatus,
};
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use hrn_edge_http::{SseParser, WsEvent, connect_ws, split_upgraded_ws};
use hrn_kernel::{
    AgentEvent, AgentStatus, Choice, DagPayload, Field, Form, HrnError, Item, Kind, Msg,
};
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1 as client_http1;
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::Mutex;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;

#[derive(Default)]
struct MockState {
    sessions: Vec<SessionSummaryDto>,
    turns: Vec<(String, StartTurnRequest)>,
    steers: Vec<(String, String)>,
    interrupts: Vec<String>,
    approvals: Vec<(String, MobileApproveRequest)>,
    asks: Vec<(String, MobileAskAnswerRequest)>,
    channels: HashMap<String, broadcast::Sender<DaemonEvent>>,
}

struct MockMobileBackend {
    state: Mutex<MockState>,
    mux: Option<Arc<dyn MuxBackend>>,
}

impl MockMobileBackend {
    fn new() -> Self {
        Self::with_mux(None)
    }

    fn with_mux(mux: Option<Arc<dyn MuxBackend>>) -> Self {
        let mut s = MockState::default();
        let (tx, _) = broadcast::channel(32);
        s.channels.insert("s1".to_owned(), tx);
        s.sessions.push(SessionSummaryDto {
            id: "s1".to_owned(),
            title: "Build mobile web".to_owned(),
            cwd: "/repo".to_owned(),
            model: Some("sonnet".to_owned()),
            status: AgentStatus::Idle,
            active_turn: false,
            updated_at_ms: 1_700_000_000_000,
        });
        Self {
            state: Mutex::new(s),
            mux,
        }
    }

    fn emit(&self, session_id: &str, event: DaemonEvent) {
        let guard = self.state.lock().expect("lock");
        if let Some(tx) = guard.channels.get(session_id) {
            let _ = tx.send(event);
        }
    }
}

impl MobileWebBackend for MockMobileBackend {
    fn host_info(&self) -> MobileHostInfo {
        MobileHostInfo {
            host_name: "workstation".to_owned(),
            mode: "live".to_owned(),
            active_session_id: Some("s1".to_owned()),
            models: vec!["sonnet".to_owned(), "opus".to_owned()],
            version: "0.1.0".to_owned(),
            capabilities: vec!["prompt_queue".to_owned()],
        }
    }

    fn list_sessions(&self) -> BoxFuture<Result<Vec<SessionSummaryDto>>> {
        let sessions = self.state.lock().expect("lock").sessions.clone();
        Box::pin(async move { Ok(sessions) })
    }

    fn session_transcript(&self, session_id: &str) -> BoxFuture<Result<SessionTranscriptDto>> {
        let guard = self.state.lock().expect("lock");
        let meta = guard
            .sessions
            .iter()
            .find(|s| s.id == session_id)
            .cloned()
            .ok_or_else(|| HrnError::NotFound(format!("unknown session `{session_id}`")));
        let sid = session_id.to_owned();
        Box::pin(async move {
            let meta = meta?;
            Ok(SessionTranscriptDto {
                meta,
                busy: false,
                thinking: ThinkingLevel::Medium,
                permission_mode: PermissionMode::Default,
                nodes: vec![DagNode {
                    id: "n1".to_owned(),
                    session_id: sid.clone(),
                    parent_id: None,
                    created_at_ms: 1_700_000_000_000,
                    payload: DagPayload::Message {
                        turn_id: "t1".to_owned(),
                        msg: Msg::user("hello mobile"),
                    },
                }],
                pending_approvals: vec![ApprovalRequest {
                    id: "apr-1".to_owned(),
                    session_id: sid.clone(),
                    call_id: Some("apr-1".to_owned()),
                    tool_name: "bash".to_owned(),
                    summary: "cargo test".to_owned(),
                    diff: None,
                    reason: None,
                    targets: Vec::new(),
                    choices: Vec::new(),
                    tier: None,
                    expires_at_ms: None,
                }],
                pending_asks: vec![AskRequest {
                    id: "ask-1".to_owned(),
                    session_id: sid,
                    form: Form {
                        items: vec![Item::Field(Field {
                            name: "env".to_owned(),
                            question: "Target environment?".to_owned(),
                            required: true,
                            kind: Kind::One,
                            options: vec![Choice {
                                label: "Staging".to_owned(),
                                value: "staging".to_owned(),
                                checked: true,
                            }],
                            other: false,
                        })],
                    },
                }],
            })
        })
    }

    fn start_turn(&self, session_id: String, req: StartTurnRequest) -> BoxFuture<Result<()>> {
        self.state
            .lock()
            .expect("lock")
            .turns
            .push((session_id, req));
        Box::pin(async { Ok(()) })
    }

    fn steer(&self, session_id: String, text: String) -> BoxFuture<Result<()>> {
        self.state
            .lock()
            .expect("lock")
            .steers
            .push((session_id, text));
        Box::pin(async { Ok(()) })
    }

    fn interrupt(&self, session_id: String) -> BoxFuture<Result<()>> {
        self.state.lock().expect("lock").interrupts.push(session_id);
        Box::pin(async { Ok(()) })
    }

    fn approve(&self, session_id: String, req: MobileApproveRequest) -> BoxFuture<Result<()>> {
        self.state
            .lock()
            .expect("lock")
            .approvals
            .push((session_id, req));
        Box::pin(async { Ok(()) })
    }

    fn answer_ask(&self, session_id: String, req: MobileAskAnswerRequest) -> BoxFuture<Result<()>> {
        self.state
            .lock()
            .expect("lock")
            .asks
            .push((session_id, req));
        Box::pin(async { Ok(()) })
    }

    fn subscribe(&self, session_id: String) -> BoxFuture<Result<broadcast::Receiver<DaemonEvent>>> {
        let rx = self
            .state
            .lock()
            .expect("lock")
            .channels
            .get(&session_id)
            .map(broadcast::Sender::subscribe)
            .ok_or_else(|| HrnError::NotFound(format!("unknown session `{session_id}`")));
        Box::pin(async move { rx })
    }

    fn mux_backend(&self) -> Option<Arc<dyn MuxBackend>> {
        self.mux.clone()
    }
}

/// Windows answers a loopback connect with WSAETIMEDOUT or a refusal when the box is
/// saturated by parallel test binaries, even though the listener is bound and accepting.
async fn connect_loopback(addr: SocketAddr) -> TcpStream {
    let mut last = None;
    for attempt in 0..5u32 {
        match tokio::time::timeout(Duration::from_secs(5), TcpStream::connect(addr)).await {
            Ok(Ok(stream)) => return stream,
            Ok(Err(e))
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::TimedOut
                        | std::io::ErrorKind::ConnectionRefused
                        | std::io::ErrorKind::AddrNotAvailable
                ) =>
            {
                last = Some(e.to_string());
            }
            Ok(Err(e)) => panic!("connect {addr}: {e}"),
            Err(_) => last = Some("no answer in 5s".to_owned()),
        }
        tokio::time::sleep(Duration::from_millis(50 << attempt)).await;
    }
    panic!("connect {addr}: {}", last.unwrap_or_default());
}

async fn connect_ws_retrying(url: &str) -> hrn_edge_http::WsStream {
    let mut last = String::new();
    for attempt in 0..5u32 {
        match connect_ws(url).await {
            Ok(ws) => return ws,
            Err(e) => last = e.to_string(),
        }
        tokio::time::sleep(Duration::from_millis(50 << attempt)).await;
    }
    panic!("ws connect {url}: {last}");
}

async fn send_http(
    addr: SocketAddr,
    method: Method,
    path: &str,
    bearer: Option<&str>,
    body: Option<&str>,
) -> http::Response<Incoming> {
    let stream = connect_loopback(addr).await;
    let (mut sender, conn) = client_http1::handshake(TokioIo::new(stream))
        .await
        .expect("handshake");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let mut b = Request::builder()
        .method(method)
        .uri(path)
        .header(header::HOST, addr.to_string());
    if let Some(tok) = bearer {
        b = b.header(header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    let bytes = match body {
        Some(raw) => {
            b = b.header(header::CONTENT_TYPE, "application/json");
            Bytes::from(raw.to_owned())
        }
        None => Bytes::new(),
    };
    let req = b.body(Full::new(bytes)).expect("req");
    sender.send_request(req).await.expect("send")
}

async fn body_text(resp: http::Response<Incoming>) -> String {
    let bytes = resp
        .into_body()
        .collect()
        .await
        .expect("collect")
        .to_bytes();
    String::from_utf8(bytes.to_vec()).expect("utf8")
}

#[tokio::test]
async fn serves_pwa_html_security_headers_and_manifest() {
    let backend = Arc::new(MockMobileBackend::new());
    let handle =
        MobileWebServer::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0), backend)
            .await
            .expect("bind");

    let resp = send_http(handle.addr(), Method::GET, "/", None, None).await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("text/html; charset=utf-8")
    );
    assert_eq!(
        resp.headers()
            .get(header::CACHE_CONTROL)
            .and_then(|v| v.to_str().ok()),
        Some("no-store")
    );
    assert_eq!(
        resp.headers()
            .get(header::X_CONTENT_TYPE_OPTIONS)
            .and_then(|v| v.to_str().ok()),
        Some("nosniff")
    );
    assert_eq!(
        resp.headers()
            .get(header::REFERRER_POLICY)
            .and_then(|v| v.to_str().ok()),
        Some("no-referrer")
    );
    let csp = resp
        .headers()
        .get(header::CONTENT_SECURITY_POLICY)
        .and_then(|v| v.to_str().ok())
        .expect("csp");
    assert!(csp.contains("connect-src 'self' ws: wss:"), "{csp}");
    let html = body_text(resp).await;
    assert!(html.contains("hrn remote"));
    assert!(!html.contains("innerHTML"), "PWA must never use innerHTML");

    let manifest = send_http(handle.addr(), Method::GET, "/manifest.json", None, None).await;
    assert_eq!(manifest.status(), StatusCode::OK);
    let mjson: serde_json::Value = serde_json::from_str(&body_text(manifest).await).expect("json");
    assert_eq!(mjson["name"], "hrn remote");
    assert_eq!(mjson["display"], "standalone");

    handle.shutdown().await;
}

async fn pair_as(handle: &MobileWebHandle, role: MobileRole) -> PairResponse {
    let code = handle
        .create_pairing(role, Duration::from_mins(1))
        .expect("code");
    let resp = send_http(
        handle.addr(),
        Method::POST,
        "/api/pair",
        None,
        Some(&format!(r#"{{"code":"{code}"}}"#)),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    serde_json::from_str(&body_text(resp).await).expect("pair")
}

#[tokio::test]
async fn pairing_single_use_expiry_and_revoke_work() {
    let backend = Arc::new(MockMobileBackend::new());
    let handle =
        MobileWebServer::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0), backend)
            .await
            .expect("bind");
    let addr = handle.addr();

    let unauth = send_http(addr, Method::GET, "/api/info", None, None).await;
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    let expired_code = handle
        .create_pairing(MobileRole::Control, Duration::ZERO)
        .expect("expired");
    let exp_resp = send_http(
        addr,
        Method::POST,
        "/api/pair",
        None,
        Some(&format!(r#"{{"code":"{expired_code}"}}"#)),
    )
    .await;
    assert_eq!(exp_resp.status(), StatusCode::UNAUTHORIZED);

    let ctrl_code = handle
        .create_pairing(MobileRole::Control, Duration::from_mins(1))
        .expect("ctrl code");
    let first = send_http(
        addr,
        Method::POST,
        "/api/pair",
        None,
        Some(&format!(r#"{{"code":"{ctrl_code}"}}"#)),
    )
    .await;
    assert_eq!(first.status(), StatusCode::OK);
    let paired: PairResponse = serde_json::from_str(&body_text(first).await).expect("pair");
    assert_eq!(paired.role, MobileRole::Control);
    assert_eq!(paired.host.host_name, "workstation");
    assert_eq!(handle.connected_count(), 1);

    let replay = send_http(
        addr,
        Method::POST,
        "/api/pair",
        None,
        Some(&format!(r#"{{"code":"{ctrl_code}"}}"#)),
    )
    .await;
    assert_eq!(replay.status(), StatusCode::UNAUTHORIZED);

    handle.revoke_all();
    assert_eq!(handle.connected_count(), 0);
    let revoked = send_http(
        addr,
        Method::GET,
        "/api/sessions",
        Some(&paired.token),
        None,
    )
    .await;
    assert_eq!(revoked.status(), StatusCode::UNAUTHORIZED);

    handle.shutdown().await;
}

#[tokio::test]
async fn view_rbac_blocks_mutations_and_control_endpoints_succeed() {
    let backend = Arc::new(MockMobileBackend::new());
    let handle = MobileWebServer::bind(
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        Arc::clone(&backend) as Arc<dyn MobileWebBackend>,
    )
    .await
    .expect("bind");
    let addr = handle.addr();

    let view_pair = pair_as(&handle, MobileRole::View).await;
    let ctrl_pair = pair_as(&handle, MobileRole::Control).await;
    assert_eq!(handle.connected_count(), 2);

    let view_info = send_http(addr, Method::GET, "/api/info", Some(&view_pair.token), None).await;
    assert_eq!(view_info.status(), StatusCode::OK);
    let view_tr = send_http(
        addr,
        Method::GET,
        "/api/sessions/s1/transcript",
        Some(&view_pair.token),
        None,
    )
    .await;
    assert_eq!(view_tr.status(), StatusCode::OK);
    let tr: SessionTranscriptDto = serde_json::from_str(&body_text(view_tr).await).expect("tr");
    assert_eq!(tr.nodes.len(), 1);
    assert_eq!(tr.pending_approvals.len(), 1);
    assert_eq!(tr.pending_asks.len(), 1);

    let mutations = [
        (
            "/api/sessions/s1/turns",
            Some(r#"{"prompt":"run tests"}"#),
            StatusCode::ACCEPTED,
        ),
        (
            "/api/sessions/s1/steer",
            Some(r#"{"text":"focus on ipc"}"#),
            StatusCode::OK,
        ),
        ("/api/sessions/s1/interrupt", None, StatusCode::OK),
        (
            "/api/sessions/s1/approve",
            Some(r#"{"call_id":"apr-1","approved":true,"always":true}"#),
            StatusCode::OK,
        ),
        (
            "/api/sessions/s1/ask",
            Some(r#"{"id":"ask-1","answers":["staging"]}"#),
            StatusCode::OK,
        ),
    ];

    for &(path, body, expected_ctrl_status) in &mutations {
        let denied_resp = send_http(addr, Method::POST, path, Some(&view_pair.token), body).await;
        assert_eq!(
            denied_resp.status(),
            StatusCode::FORBIDDEN,
            "view must be 403 on {path}"
        );
        let allowed_resp = send_http(addr, Method::POST, path, Some(&ctrl_pair.token), body).await;
        assert_eq!(
            allowed_resp.status(),
            expected_ctrl_status,
            "ctrl failed on {path}"
        );
    }

    {
        let st = backend.state.lock().expect("lock");
        assert_eq!(st.turns.len(), 1);
        assert_eq!(st.steers.len(), 1);
        assert_eq!(st.interrupts, vec!["s1"]);
        assert_eq!(st.approvals.len(), 1);
        assert!(st.approvals[0].1.always);
        assert_eq!(st.asks.len(), 1);
        assert_eq!(st.asks[0].1.answers, vec!["staging"]);
    }

    handle.shutdown().await;
}

#[tokio::test]
async fn sse_streams_daemon_events_over_authenticated_fetch() {
    let backend = Arc::new(MockMobileBackend::new());
    let handle = MobileWebServer::bind(
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        Arc::clone(&backend) as Arc<dyn MobileWebBackend>,
    )
    .await
    .expect("bind");
    let addr = handle.addr();

    let paired = pair_as(&handle, MobileRole::View).await;
    let resp = send_http(
        addr,
        Method::GET,
        "/api/sessions/s1/events",
        Some(&paired.token),
        None,
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("text/event-stream; charset=utf-8")
    );

    let mut body = resp.into_body();
    let first = tokio::time::timeout(Duration::from_secs(2), body.frame())
        .await
        .expect("connected timeout")
        .expect("connected frame")
        .expect("ok frame");
    assert_eq!(
        first.data_ref().map(AsRef::as_ref),
        Some(b": connected\n\n".as_slice())
    );

    backend.emit(
        "s1",
        DaemonEvent {
            seq: 42,
            session_id: "s1".to_owned(),
            event: AgentEvent::TextDelta {
                delta: "hello from pocket".to_owned(),
            },
        },
    );

    let mut parser = SseParser::default();
    let frame = tokio::time::timeout(Duration::from_secs(2), body.frame())
        .await
        .expect("event timeout")
        .expect("event frame")
        .expect("ok frame");
    let data = frame.data_ref().expect("data");
    let raw_text = std::str::from_utf8(data).expect("utf8");
    assert!(
        raw_text.starts_with("id: 42\nevent: daemon\ndata: "),
        "{raw_text}"
    );
    let events = parser.push(data);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].event.as_deref(), Some("daemon"));
    let decoded: DaemonEvent = serde_json::from_str(&events[0].data).expect("decode daemon event");
    assert_eq!(decoded.seq, 42);
    assert_eq!(
        decoded.event,
        AgentEvent::TextDelta {
            delta: "hello from pocket".to_owned()
        }
    );

    handle.shutdown().await;
}

#[tokio::test]
async fn http1_server_drops_a_client_that_never_finishes_its_head() {
    assert_eq!(HEADER_READ_TIMEOUT, Duration::from_secs(15));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        serve_http1_with_timeout(stream, Duration::from_millis(300), |_req| async {
            json_error(HeaderProfile::Web, StatusCode::NOT_FOUND, "not found")
        })
        .await;
    });

    let mut tcp = TcpStream::connect(addr).await.expect("connect");
    tcp.write_all(b"GET / HTTP/1.1\r\nHost: x\r\nX-Slow: ")
        .await
        .expect("write");
    let mut buf = Vec::new();
    let read = tokio::time::timeout(Duration::from_secs(5), tcp.read_to_end(&mut buf))
        .await
        .expect("server kept a half-sent head open");
    assert!(read.is_ok() || buf.is_empty());
    assert!(
        !String::from_utf8_lossy(&buf).contains("404"),
        "partial head was routed"
    );
}

#[tokio::test]
async fn http1_server_supports_websocket_upgrades_with_text_and_binary() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");

    let srv = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        serve_http1_with_upgrades(stream, |req| async move {
            if req.uri().path() == "/ws/pty/pane-1" {
                match upgrade_websocket(req, HeaderProfile::Web) {
                    Ok((resp, on_upgrade)) => {
                        tokio::spawn(async move {
                            let Ok(upgraded) = on_upgrade.await else {
                                return;
                            };
                            let (mut reader, mut writer) = split_upgraded_ws(upgraded, 64 * 1024);
                            while let Ok(ev) = reader.next_event().await {
                                match ev {
                                    WsEvent::Text(t) => {
                                        let _ = writer.send_text(&format!("pty:{t}")).await;
                                    }
                                    WsEvent::Binary(b) => {
                                        let _ = writer.send_binary(&b).await;
                                    }
                                    WsEvent::Ping(p) => {
                                        let _ = writer.send_pong(&p).await;
                                    }
                                    WsEvent::Closed => {
                                        let _ = writer.send_close().await;
                                        break;
                                    }
                                }
                            }
                        });
                        return resp;
                    }
                    Err(resp) => return *resp,
                }
            }
            json_error(HeaderProfile::Web, StatusCode::NOT_FOUND, "not found")
        })
        .await;
    });

    let mut ws = connect_ws(&format!("ws://{addr}/ws/pty/pane-1"))
        .await
        .expect("ws upgrade");
    ws.send_text("ls -la").await.expect("send text");
    assert_eq!(
        ws.recv_text().await.expect("recv text").as_deref(),
        Some("pty:ls -la")
    );

    let bin = vec![0x1Bu8, b'[', b'3', b'2', b'm', b'o', b'k'];
    ws.send_binary(&bin).await.expect("send bin");
    assert_eq!(
        ws.recv_binary().await.expect("recv bin").as_deref(),
        Some(bin.as_slice())
    );
    ws.send_close().await.expect("send close");
    assert_eq!(ws.next_event().await.expect("closed"), WsEvent::Closed);

    srv.await.expect("server task");
}

struct MockMuxState {
    tabs: Vec<TabDto>,
    prompts: Vec<(String, String)>,
    closed: Vec<String>,
    inputs: Vec<(String, Vec<u8>)>,
    resizes: Vec<(String, u16, u16)>,
    approvals: Vec<(String, String)>,
    asks: Vec<(String, String)>,
    cancels: Vec<String>,
    steered: Vec<(String, String)>,
    dropped: Vec<(String, String)>,
    tab_replay: Vec<crate::mux_protocol::TabEventEnvelope>,
    mux_tx: broadcast::Sender<MuxEventEnvelope>,
    tab_tx: broadcast::Sender<crate::mux_protocol::TabEventEnvelope>,
    pty_tx: broadcast::Sender<Vec<u8>>,
}

struct MockMuxBackend {
    state: Mutex<MockMuxState>,
}

impl MockMuxBackend {
    fn new() -> Self {
        let (mux_tx, _) = broadcast::channel(32);
        let (pty_tx, _) = broadcast::channel(32);
        let (tab_tx, _) = broadcast::channel(32);
        let tab = TabDto {
            id: "tab_1".to_owned(),
            index: 1,
            workspace_id: None,
            pane_id: "pane_1".to_owned(),
            driver: AgentDriverKind::Claude,
            transport: crate::TabTransport::Pty,
            title: "backend".to_owned(),
            cwd: "/repo".to_owned(),
            model: Some("sonnet".to_owned()),
            status: TabStatus::Idle,
            role: TabRole::Session,
            is_conductor: false,
            cols: 120,
            rows: 36,
            created_at_ms: 1,
            updated_at_ms: 1,
            cli_session_id: None,
            transcript_path: None,
            last_message: Some("Ready".to_owned()),
            exit_code: None,
            turn_done_at_ms: None,
            chat_history: vec![ChatTurnEntry {
                role: "assistant".to_owned(),
                text: "Ready".to_owned(),
                timestamp_ms: 1,
            }],
            capabilities: None,
            last_seq: 0,
            pending_approvals: 0,
            attention: crate::TabAttention::None,
            subagents: Vec::new(),
            queued_prompts: Vec::new(),
        };
        Self {
            state: Mutex::new(MockMuxState {
                tabs: vec![tab],
                prompts: Vec::new(),
                closed: Vec::new(),
                inputs: Vec::new(),
                resizes: Vec::new(),
                approvals: Vec::new(),
                asks: Vec::new(),
                cancels: Vec::new(),
                steered: Vec::new(),
                dropped: Vec::new(),
                tab_replay: Vec::new(),
                mux_tx,
                tab_tx,
                pty_tx,
            }),
        }
    }
}

impl MuxBackend for MockMuxBackend {
    fn subscribe_tab_events(
        &self,
        tab_id: String,
        after_seq: u64,
    ) -> BoxFuture<Result<crate::mux_protocol::TabEventsAttachment>> {
        let guard = self.state.lock().expect("lock");
        let replay = guard
            .tab_replay
            .iter()
            .filter(|e| e.tab_id == tab_id && e.seq > after_seq)
            .cloned()
            .collect();
        let live_rx = guard.tab_tx.subscribe();
        Box::pin(async move { Ok(crate::mux_protocol::TabEventsAttachment { replay, live_rx }) })
    }

    fn approve_tab(
        &self,
        tab_id: String,
        req: crate::mux_protocol::TabApproveRequest,
    ) -> BoxFuture<Result<()>> {
        self.state
            .lock()
            .expect("lock")
            .approvals
            .push((tab_id, req.id));
        Box::pin(async { Ok(()) })
    }

    fn answer_tab_ask(
        &self,
        tab_id: String,
        req: crate::mux_protocol::TabAskAnswerRequest,
    ) -> BoxFuture<Result<()>> {
        self.state.lock().expect("lock").asks.push((tab_id, req.id));
        Box::pin(async { Ok(()) })
    }

    fn cancel_tab(&self, tab_id: String) -> BoxFuture<Result<()>> {
        self.state.lock().expect("lock").cancels.push(tab_id);
        Box::pin(async { Ok(()) })
    }

    fn steer_queued_prompt(&self, tab_id: String, queued_id: String) -> BoxFuture<Result<TabDto>> {
        self.state
            .lock()
            .expect("lock")
            .steered
            .push((tab_id.clone(), queued_id));
        self.get_tab(tab_id)
    }

    fn cancel_queued_prompt(&self, tab_id: String, queued_id: String) -> BoxFuture<Result<TabDto>> {
        self.state
            .lock()
            .expect("lock")
            .dropped
            .push((tab_id.clone(), queued_id));
        self.get_tab(tab_id)
    }

    fn list_tabs(&self) -> BoxFuture<Result<Vec<TabDto>>> {
        let tabs = self.state.lock().expect("lock").tabs.clone();
        Box::pin(async move { Ok(tabs) })
    }

    fn get_tab(&self, tab_id: String) -> BoxFuture<Result<TabDto>> {
        let found = self
            .state
            .lock()
            .expect("lock")
            .tabs
            .iter()
            .find(|t| t.id == tab_id)
            .cloned()
            .ok_or_else(|| HrnError::NotFound(format!("unknown tab `{tab_id}`")));
        Box::pin(async move { found })
    }

    fn create_tab(&self, req: CreateTabRequest) -> BoxFuture<Result<TabDto>> {
        let mut st = self.state.lock().expect("lock");
        let idx = st.tabs.len() + 1;
        let role = req.effective_role();
        let tab = TabDto {
            id: format!("tab_{idx}"),
            index: idx,
            workspace_id: req.workspace_id,
            pane_id: format!("pane_{idx}"),
            driver: req.driver,
            transport: crate::TabTransport::Pty,
            title: req.title.unwrap_or_else(|| format!("tab-{idx}")),
            cwd: req.cwd,
            model: req.model,
            status: TabStatus::Idle,
            role,
            is_conductor: req.is_conductor,
            cols: 120,
            rows: 36,
            created_at_ms: 2,
            updated_at_ms: 2,
            cli_session_id: None,
            transcript_path: None,
            last_message: None,
            exit_code: None,
            turn_done_at_ms: None,
            chat_history: Vec::new(),
            capabilities: None,
            last_seq: 0,
            pending_approvals: 0,
            attention: crate::TabAttention::None,
            subagents: Vec::new(),
            queued_prompts: Vec::new(),
        };
        st.tabs.push(tab.clone());
        Box::pin(async move { Ok(tab) })
    }

    fn send_prompt(
        &self,
        tab_id: String,
        req: SendPromptRequest,
    ) -> BoxFuture<Result<crate::SendPromptResponse>> {
        self.state
            .lock()
            .expect("lock")
            .prompts
            .push((tab_id, req.prompt));
        Box::pin(async { Ok(crate::SendPromptResponse::sent()) })
    }

    fn close_tab(&self, tab_id: String) -> BoxFuture<Result<()>> {
        self.state.lock().expect("lock").closed.push(tab_id);
        Box::pin(async { Ok(()) })
    }

    fn pane_snapshot(&self, pane_id: String) -> BoxFuture<Result<PaneSnapshotDto>> {
        Box::pin(async move {
            Ok(PaneSnapshotDto {
                pane_id,
                cols: 120,
                rows: 36,
                cursor_row: 0,
                cursor_col: 8,
                screen_text: "$ ready\n".to_owned(),
                state_ansi_base64: B64.encode(b"\x1b[32m$ ready\x1b[0m"),
                alive: true,
            })
        })
    }

    fn pane_input(&self, pane_id: String, req: PtyInputRequest) -> BoxFuture<Result<()>> {
        let bytes = req
            .data_base64
            .as_deref()
            .and_then(|b| B64.decode(b).ok())
            .or_else(|| req.text.map(String::into_bytes))
            .unwrap_or_default();
        self.state
            .lock()
            .expect("lock")
            .inputs
            .push((pane_id, bytes));
        Box::pin(async { Ok(()) })
    }

    fn pane_resize(&self, pane_id: String, cols: u16, rows: u16) -> BoxFuture<Result<()>> {
        self.state
            .lock()
            .expect("lock")
            .resizes
            .push((pane_id, cols, rows));
        Box::pin(async { Ok(()) })
    }

    fn attach_pane_pty(&self, _pane_id: String) -> BoxFuture<Result<MuxPtyAttachment>> {
        let rx = self.state.lock().expect("lock").pty_tx.subscribe();
        Box::pin(async move {
            Ok(MuxPtyAttachment {
                cols: 120,
                rows: 36,
                initial_state: b"\x1b[32minit\x1b[0m".to_vec(),
                output_rx: rx,
            })
        })
    }

    fn subscribe_mux_events(&self) -> BoxFuture<Result<broadcast::Receiver<MuxEventEnvelope>>> {
        let rx = self.state.lock().expect("lock").mux_tx.subscribe();
        Box::pin(async move { Ok(rx) })
    }

    fn verify_hook_token(&self, _tab_id: &str, _token: &str) -> bool {
        false
    }

    fn verify_tab_token(&self, _tab_id: &str, _token: &str) -> bool {
        false
    }

    fn ingest_hook(
        &self,
        _tab_id: String,
        _sub_id: Option<String>,
        _body: HookIngestBody,
    ) -> BoxFuture<Result<()>> {
        Box::pin(async { Ok(()) })
    }

    fn sub_list(&self, _tab_id: String) -> BoxFuture<Result<Vec<SubagentPaneDto>>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn sub_spawn(
        &self,
        _tab_id: String,
        _req: SubSpawnRequest,
    ) -> BoxFuture<Result<SubagentPaneDto>> {
        Box::pin(async { Err(HrnError::Auth("unsupported".to_owned())) })
    }

    fn sub_batch(
        &self,
        _tab_id: String,
        _req: SubBatchRequest,
    ) -> BoxFuture<Result<Vec<SubagentPaneDto>>> {
        Box::pin(async { Err(HrnError::Auth("unsupported".to_owned())) })
    }

    fn sub_wait(
        &self,
        _tab_id: String,
        _req: SubWaitRequest,
    ) -> BoxFuture<Result<Vec<SubagentPaneDto>>> {
        Box::pin(async { Err(HrnError::Auth("unsupported".to_owned())) })
    }

    fn sub_result(&self, _tab_id: String, _sub_id: String) -> BoxFuture<Result<SubResultDto>> {
        Box::pin(async { Err(HrnError::Auth("unsupported".to_owned())) })
    }
}

#[tokio::test]
async fn mux_http_and_sse_routes_enforce_rbac_and_reject_query_token() {
    let mux = Arc::new(MockMuxBackend::new());
    let backend = Arc::new(MockMobileBackend::with_mux(Some(
        Arc::clone(&mux) as Arc<dyn MuxBackend>
    )));
    let handle =
        MobileWebServer::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0), backend)
            .await
            .expect("bind");
    let addr = handle.addr();

    let view = pair_as(&handle, MobileRole::View).await;
    let ctrl = pair_as(&handle, MobileRole::Control).await;

    // Query `?token=` MUST be rejected on HTTP API routes (only permitted for `/ws/pty/*`).
    let q_denied = send_http(
        addr,
        Method::GET,
        &format!("/api/mux/tabs?token={}", ctrl.token),
        None,
        None,
    )
    .await;
    assert_eq!(q_denied.status(), StatusCode::UNAUTHORIZED);

    // View token can read tabs, snapshots, and SSE events, but cannot mutate.
    let list_resp = send_http(addr, Method::GET, "/api/mux/tabs", Some(&view.token), None).await;
    assert_eq!(list_resp.status(), StatusCode::OK);
    let tabs: Vec<TabDto> = serde_json::from_str(&body_text(list_resp).await).expect("tabs");
    assert_eq!(tabs.len(), 1);
    assert_eq!(tabs[0].id, "tab_1");

    let snap_resp = send_http(
        addr,
        Method::GET,
        "/api/mux/panes/pane_1/snapshot",
        Some(&view.token),
        None,
    )
    .await;
    assert_eq!(snap_resp.status(), StatusCode::OK);

    for (path, body, ok_status) in [
        (
            "/api/mux/tabs",
            Some(r#"{"driver":"hrn","cwd":".","title":"mobile"}"#),
            StatusCode::CREATED,
        ),
        (
            "/api/mux/tabs/tab_1/prompt",
            Some(r#"{"prompt":"check build"}"#),
            StatusCode::ACCEPTED,
        ),
        ("/api/mux/tabs/tab_1/close", None, StatusCode::OK),
    ] {
        let denied = send_http(addr, Method::POST, path, Some(&view.token), body).await;
        assert_eq!(denied.status(), StatusCode::FORBIDDEN, "view on {path}");
        let ok = send_http(addr, Method::POST, path, Some(&ctrl.token), body).await;
        assert_eq!(ok.status(), ok_status, "ctrl on {path}");
    }

    // SSE mux events stream works with view token.
    let sse_resp = send_http(
        addr,
        Method::GET,
        "/api/mux/events",
        Some(&view.token),
        None,
    )
    .await;
    assert_eq!(sse_resp.status(), StatusCode::OK);
    let mut sse_body = sse_resp.into_body();
    let _ = tokio::time::timeout(Duration::from_secs(2), sse_body.frame())
        .await
        .expect("connected");
    let _ = mux
        .state
        .lock()
        .expect("lock")
        .mux_tx
        .send(MuxEventEnvelope {
            seq: 7,
            timestamp_ms: 1_700_000_000_000,
            event: MuxEvent::TabClosed {
                tab_id: "tab_9".to_owned(),
            },
        });
    let ev_frame = tokio::time::timeout(Duration::from_secs(2), sse_body.frame())
        .await
        .expect("mux sse timeout")
        .expect("mux sse frame")
        .expect("ok");
    let ev_text = std::str::from_utf8(ev_frame.data_ref().expect("bytes")).expect("utf8");
    assert!(ev_text.contains("event: mux"), "{ev_text}");
    assert!(ev_text.contains("tab_9"), "{ev_text}");

    handle.shutdown().await;
}

#[tokio::test]
async fn mux_pty_websocket_enforces_view_readonly_and_control_rw() {
    let mux = Arc::new(MockMuxBackend::new());
    let backend = Arc::new(MockMobileBackend::with_mux(Some(
        Arc::clone(&mux) as Arc<dyn MuxBackend>
    )));
    let handle =
        MobileWebServer::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0), backend)
            .await
            .expect("bind");
    let addr = handle.addr();

    let view = pair_as(&handle, MobileRole::View).await;
    let ctrl = pair_as(&handle, MobileRole::Control).await;

    // View PTY WebSocket receives initial state + live output, but input/resize are ignored.
    let mut view_ws =
        connect_ws_retrying(&format!("ws://{addr}/ws/pty/pane_1?token={}", view.token)).await;
    let init = view_ws.recv_binary().await.expect("init").expect("bytes");
    assert_eq!(init, b"\x1b[32minit\x1b[0m");
    let _ = mux
        .state
        .lock()
        .expect("lock")
        .pty_tx
        .send(b"live-chunk".to_vec());
    let chunk = view_ws.recv_binary().await.expect("live").expect("bytes");
    assert_eq!(chunk, b"live-chunk");
    view_ws.send_binary(b"blocked").await.expect("send");
    view_ws
        .send_text(&serde_json::to_string(&PtyWsControl::Resize { cols: 80, rows: 24 }).expect("j"))
        .await
        .expect("resize");
    tokio::time::sleep(Duration::from_millis(60)).await;
    {
        let st = mux.state.lock().expect("lock");
        assert!(st.inputs.is_empty(), "view WS must stay read-only");
        assert!(st.resizes.is_empty(), "view WS must not resize");
    }
    let _ = view_ws.send_close().await;

    // Control PTY WebSocket receives initial state and forwards binary input + JSON resize.
    let mut ctrl_ws =
        connect_ws_retrying(&format!("ws://{addr}/ws/pty/pane_1?token={}", ctrl.token)).await;
    let _ = ctrl_ws.recv_binary().await.expect("init");
    ctrl_ws.send_binary(b"ls\r").await.expect("send bin");
    ctrl_ws
        .send_text(
            &serde_json::to_string(&PtyWsControl::Resize {
                cols: 100,
                rows: 30,
            })
            .expect("json"),
        )
        .await
        .expect("send resize");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        {
            let st = mux.state.lock().expect("lock");
            if (!st.inputs.is_empty() && !st.resizes.is_empty())
                || tokio::time::Instant::now() >= deadline
            {
                assert_eq!(st.inputs, vec![("pane_1".to_owned(), b"ls\r".to_vec())]);
                assert_eq!(st.resizes, vec![("pane_1".to_owned(), 100, 30)]);
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let _ = ctrl_ws.send_close().await;

    handle.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn unix_socket_serves_pwa_and_requires_pairing() {
    use std::os::unix::fs::PermissionsExt;
    let dir = std::env::temp_dir().join(format!("hrn-mw-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("dir");
    let path = dir.join("web.sock");
    std::fs::write(&path, b"").expect("plain file");
    assert!(
        MobileWebServer::bind_unix(&path, 0o660, Arc::new(MockMobileBackend::new()), None).is_err(),
        "a regular file at the path must not be removed"
    );
    std::fs::remove_file(&path).expect("rm");

    let handle = MobileWebServer::bind_unix(&path, 0o660, Arc::new(MockMobileBackend::new()), None)
        .expect("bind unix");
    let mode = std::fs::metadata(&path).expect("meta").permissions().mode() & 0o777;
    assert_eq!(mode, 0o660);

    let get = |uri: &'static str| {
        let path = path.clone();
        async move {
            let stream = tokio::net::UnixStream::connect(&path)
                .await
                .expect("connect");
            let (mut sender, conn) = client_http1::handshake(TokioIo::new(stream))
                .await
                .expect("handshake");
            tokio::spawn(conn);
            let req = Request::builder()
                .uri(uri)
                .header(header::HOST, "lab.example")
                .body(Full::new(Bytes::new()))
                .expect("req");
            sender.send_request(req).await.expect("send").status()
        }
    };
    assert_eq!(get("/").await, StatusCode::OK);
    assert_eq!(get("/api/info").await, StatusCode::UNAUTHORIZED);

    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn trusted_proxy_user_parses_header_and_users() {
    let ttl = Duration::from_hours(8);
    let p = TrustedProxyUser::parse("X-Forwarded-User=alice, alice-lab", ttl).expect("parse");
    assert_eq!(p.header, "X-Forwarded-User");
    assert_eq!(p.users, vec!["alice".to_owned(), "alice-lab".to_owned()]);
    assert!(TrustedProxyUser::parse("X-Forwarded-User=", ttl).is_none());
    assert!(TrustedProxyUser::parse("bad header=alice", ttl).is_none());
    assert!(TrustedProxyUser::parse("no-equals", ttl).is_none());
}

#[cfg(unix)]
#[tokio::test]
async fn proxy_session_trusts_only_listed_single_header_with_json() {
    let dir = std::env::temp_dir().join(format!("hrn-mwp-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("dir");
    let path = dir.join("web.sock");
    let proxy = TrustedProxyUser::parse("X-Forwarded-User=alice", Duration::from_hours(8));
    let handle =
        MobileWebServer::bind_unix(&path, 0o660, Arc::new(MockMobileBackend::new()), proxy)
            .expect("bind unix");

    let send = |method: Method, uri: &'static str, headers: Vec<(&'static str, String)>| {
        let path = path.clone();
        async move {
            let stream = tokio::net::UnixStream::connect(&path)
                .await
                .expect("connect");
            let (mut sender, conn) = client_http1::handshake(TokioIo::new(stream))
                .await
                .expect("handshake");
            tokio::spawn(conn);
            let mut req = Request::builder()
                .method(method)
                .uri(uri)
                .header(header::HOST, "lab.example");
            for (k, v) in headers {
                req = req.header(k, v);
            }
            let resp = sender
                .send_request(req.body(Full::new(Bytes::from_static(b"{}"))).expect("req"))
                .await
                .expect("send");
            let status = resp.status();
            let body = resp.into_body().collect().await.expect("body").to_bytes();
            (status, String::from_utf8_lossy(&body).into_owned())
        }
    };
    let json = || ("content-type", "application/json".to_owned());

    let (st, _) = send(Method::POST, "/api/proxy-session", vec![json()]).await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let who = |u: &str| ("x-forwarded-user", u.to_owned());
    let (st, _) = send(
        Method::POST,
        "/api/proxy-session",
        vec![json(), who("mallory")],
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, _) = send(
        Method::POST,
        "/api/proxy-session",
        vec![json(), who("alice"), who("alice")],
    )
    .await;
    assert_eq!(
        st,
        StatusCode::FORBIDDEN,
        "duplicate identity headers are refused"
    );
    let (st, _) = send(Method::POST, "/api/proxy-session", vec![who("alice")]).await;
    assert_eq!(st, StatusCode::UNSUPPORTED_MEDIA_TYPE);

    let (st, body) = send(
        Method::POST,
        "/api/proxy-session",
        vec![json(), who("alice")],
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let pair: PairResponse = serde_json::from_str(&body).expect("pair json");
    assert_eq!(pair.role, MobileRole::Control);
    let (st, _) = send(
        Method::GET,
        "/api/info",
        vec![("authorization", format!("Bearer {}", pair.token))],
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    handle.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn proxy_session_is_off_on_tcp() {
    let handle = MobileWebServer::bind(
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        Arc::new(MockMobileBackend::new()),
    )
    .await
    .expect("bind");
    let resp = send_http(
        handle.addr(),
        Method::POST,
        "/api/proxy-session",
        None,
        Some("{}"),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    handle.shutdown().await;
}

#[path = "mobile_web_device_tests.rs"]
mod device;
