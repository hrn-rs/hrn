//! Daemon HTTP contract: one status and `code` per error kind on every mux route, and
//! `GET /v1/mux/events` resume (`after_seq`, `Last-Event-ID`) with `event: resync` gaps.

#![expect(
    clippy::unwrap_used,
    reason = "integration tests unwrap setup/assertions"
)]

use hrn_edge_ipc::{
    ApproveRequest, CreateSessionRequest, CreateTabRequest, DaemonBackend, DaemonEvent,
    DaemonHandle, DaemonServer, HookIngestBody, IpcClient, MuxBackend, MuxEvent, MuxEventEnvelope,
    MuxEventLog, MuxEventsAttachment, MuxPtyAttachment, PaneSnapshotDto, PtyInputRequest,
    RestartTabRequest, SendPromptRequest, SendPromptResponse, SessionSummaryDto, StartTurnRequest,
    SubBatchRequest, SubResultDto, SubSpawnRequest, SubWaitRequest, SubagentPaneDto,
    SwitchTransportRequest, TabDto,
};
use hrn_kernel::{BoxFuture, HrnError, Result};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::broadcast;

const TOKEN: &str = "admin-secret";

struct NoSessions;

impl DaemonBackend for NoSessions {
    fn list_sessions(&self) -> BoxFuture<Result<Vec<SessionSummaryDto>>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn create_session(&self, _req: CreateSessionRequest) -> BoxFuture<Result<SessionSummaryDto>> {
        Box::pin(async { Err(HrnError::Config("unused".to_owned())) })
    }
    fn start_turn(&self, _session_id: String, _req: StartTurnRequest) -> BoxFuture<Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn steer(&self, _session_id: String, _text: String) -> BoxFuture<Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn interrupt(&self, _session_id: String) -> BoxFuture<Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn approve(&self, _session_id: String, _req: ApproveRequest) -> BoxFuture<Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn subscribe(
        &self,
        _session_id: String,
    ) -> BoxFuture<Result<broadcast::Receiver<DaemonEvent>>> {
        let (_tx, rx) = broadcast::channel(1);
        Box::pin(async move { Ok(rx) })
    }
}

/// Every tab or pane id names the error its routes fail with.
fn failure(id: &str) -> HrnError {
    let msg = format!("`{id}`");
    match id {
        "missing" => HrnError::NotFound(msg),
        "busy" => HrnError::Conflict(msg),
        "exited" => HrnError::InvalidState(msg),
        "bad" => HrnError::Config(msg),
        "db" => HrnError::Store(msg),
        _ => HrnError::Io(msg),
    }
}

fn fail<T: Send + 'static>(id: &str) -> BoxFuture<Result<T>> {
    let err = failure(id);
    Box::pin(async move { Err(err) })
}

struct ContractMux {
    log: MuxEventLog,
}

impl MuxBackend for ContractMux {
    fn list_tabs(&self) -> BoxFuture<Result<Vec<TabDto>>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn get_tab(&self, tab_id: String) -> BoxFuture<Result<TabDto>> {
        fail(&tab_id)
    }
    fn create_tab(&self, _req: CreateTabRequest) -> BoxFuture<Result<TabDto>> {
        fail("busy")
    }
    fn send_prompt(
        &self,
        tab_id: String,
        _req: SendPromptRequest,
    ) -> BoxFuture<Result<SendPromptResponse>> {
        fail(&tab_id)
    }
    fn close_tab(&self, tab_id: String) -> BoxFuture<Result<()>> {
        fail(&tab_id)
    }
    fn restart_tab(&self, tab_id: String, _req: RestartTabRequest) -> BoxFuture<Result<TabDto>> {
        fail(&tab_id)
    }
    fn cancel_tab(&self, tab_id: String) -> BoxFuture<Result<()>> {
        fail(&tab_id)
    }
    fn switch_tab_transport(
        &self,
        tab_id: String,
        _req: SwitchTransportRequest,
    ) -> BoxFuture<Result<TabDto>> {
        fail(&tab_id)
    }
    fn pane_snapshot(&self, pane_id: String) -> BoxFuture<Result<PaneSnapshotDto>> {
        fail(&pane_id)
    }
    fn pane_input(&self, pane_id: String, _req: PtyInputRequest) -> BoxFuture<Result<()>> {
        fail(&pane_id)
    }
    fn pane_resize(&self, pane_id: String, _cols: u16, _rows: u16) -> BoxFuture<Result<()>> {
        fail(&pane_id)
    }
    fn attach_pane_pty(&self, pane_id: String) -> BoxFuture<Result<MuxPtyAttachment>> {
        fail(&pane_id)
    }
    fn subscribe_mux_events(&self) -> BoxFuture<Result<broadcast::Receiver<MuxEventEnvelope>>> {
        let rx = self.log.subscribe();
        Box::pin(async move { Ok(rx) })
    }
    fn subscribe_mux_events_after(&self, after_seq: u64) -> BoxFuture<Result<MuxEventsAttachment>> {
        let att = self.log.subscribe_after(after_seq);
        Box::pin(async move { Ok(att) })
    }
    fn verify_hook_token(&self, _tab_id: &str, _token: &str) -> bool {
        false
    }
    fn ingest_hook(
        &self,
        tab_id: String,
        _sub_id: Option<String>,
        _body: HookIngestBody,
    ) -> BoxFuture<Result<()>> {
        fail(&tab_id)
    }
    fn verify_tab_token(&self, _tab_id: &str, _token: &str) -> bool {
        false
    }
    fn sub_list(&self, tab_id: String) -> BoxFuture<Result<Vec<SubagentPaneDto>>> {
        fail(&tab_id)
    }
    fn sub_spawn(
        &self,
        tab_id: String,
        _req: SubSpawnRequest,
    ) -> BoxFuture<Result<SubagentPaneDto>> {
        fail(&tab_id)
    }
    fn sub_batch(
        &self,
        tab_id: String,
        _req: SubBatchRequest,
    ) -> BoxFuture<Result<Vec<SubagentPaneDto>>> {
        fail(&tab_id)
    }
    fn sub_wait(
        &self,
        tab_id: String,
        _req: SubWaitRequest,
    ) -> BoxFuture<Result<Vec<SubagentPaneDto>>> {
        fail(&tab_id)
    }
    fn sub_result(&self, tab_id: String, _sub_id: String) -> BoxFuture<Result<SubResultDto>> {
        fail(&tab_id)
    }
}

async fn serve(log: MuxEventLog) -> (DaemonHandle, Arc<ContractMux>) {
    let mux = Arc::new(ContractMux { log });
    let handle = DaemonServer::bind_with_mux(
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        TOKEN.to_owned(),
        "host-fp".to_owned(),
        Arc::new(NoSessions),
        Some(Arc::clone(&mux) as Arc<dyn MuxBackend>),
    )
    .await
    .unwrap();
    (handle, mux)
}

async fn call(
    addr: SocketAddr,
    method: &str,
    path: &str,
    token: &str,
    body: Option<&str>,
) -> (u16, serde_json::Value) {
    let mut sock = TcpStream::connect(addr).await.unwrap();
    let body = body.unwrap_or("");
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {token}\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    sock.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), sock.read_to_end(&mut buf))
        .await
        .unwrap()
        .unwrap();
    let text = String::from_utf8_lossy(&buf);
    let status = text
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap();
    let (head, body) = text.split_once("\r\n\r\n").unwrap();
    let body = if head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        dechunk(body)
    } else {
        body.to_owned()
    };
    let json = serde_json::from_str(&body).unwrap_or(serde_json::Value::Null);
    (status, json)
}

fn dechunk(mut raw: &str) -> String {
    let mut out = String::new();
    while let Some((size, rest)) = raw.split_once("\r\n") {
        let size = usize::from_str_radix(size.trim(), 16).unwrap_or(0);
        if size == 0 {
            break;
        }
        out.push_str(rest.get(..size).unwrap());
        raw = rest.get(size..).unwrap().trim_start_matches("\r\n");
    }
    out
}

#[tokio::test]
async fn every_route_maps_each_error_kind_to_one_status_and_code() {
    let (handle, _mux) = serve(MuxEventLog::new(1, 8, 8)).await;
    let addr = handle.addr();
    let kinds = [
        ("missing", 404, "not_found"),
        ("busy", 409, "conflict"),
        ("exited", 409, "invalid_state"),
        ("bad", 400, "bad_request"),
        ("db", 500, "internal"),
        ("io", 500, "internal"),
    ];
    let routes: [(&str, &str, Option<&str>); 9] = [
        ("GET", "/v1/mux/tabs/{id}", None),
        (
            "POST",
            "/v1/mux/tabs/{id}/prompt",
            Some(r#"{"prompt":"hi"}"#),
        ),
        ("POST", "/v1/mux/tabs/{id}/restart", Some("{}")),
        (
            "POST",
            "/v1/mux/tabs/{id}/switch-transport",
            Some(r#"{"transport":{"kind":"pty"}}"#),
        ),
        ("POST", "/v1/mux/tabs/{id}/cancel", None),
        ("POST", "/v1/mux/tabs/{id}/close", None),
        ("DELETE", "/v1/mux/tabs/{id}", None),
        ("GET", "/v1/mux/panes/{id}/snapshot", None),
        (
            "POST",
            "/v1/mux/panes/{id}/resize",
            Some(r#"{"cols":80,"rows":24}"#),
        ),
    ];
    for (id, status, code) in kinds {
        for (method, path, body) in routes {
            let path = path.replace("{id}", id);
            let (got, json) = call(addr, method, &path, TOKEN, body).await;
            assert_eq!(got, status, "{method} {path}: {json}");
            assert_eq!(json["code"], code, "{method} {path}: {json}");
            let msg = json["error"].as_str().unwrap();
            assert!(msg.contains(&format!("`{id}`")), "{method} {path}: {msg}");
        }
    }

    let handler_built = [
        ("GET", "/v1/mux/nowhere", TOKEN, None, 404, "not_found"),
        (
            "POST",
            "/v1/mux/tabs/x/prompt",
            TOKEN,
            Some("{"),
            400,
            "bad_request",
        ),
        ("GET", "/v1/mux/tabs/x", "wrong", None, 401, "unauthorized"),
        (
            "PATCH",
            "/v1/mux/config",
            TOKEN,
            None,
            405,
            "method_not_allowed",
        ),
    ];
    for (method, path, token, body, status, code) in handler_built {
        let (got, json) = call(addr, method, path, token, body).await;
        assert_eq!(got, status, "{method} {path}: {json}");
        assert_eq!(json["code"], code, "{method} {path}: {json}");
    }

    let client = IpcClient::new(addr, TOKEN.to_owned(), Some("host-fp".to_owned())).unwrap();
    for (id, check) in [
        (
            "missing",
            (|e| matches!(e, HrnError::NotFound(_))) as fn(&HrnError) -> bool,
        ),
        ("busy", |e| matches!(e, HrnError::Conflict(_))),
        ("exited", |e| matches!(e, HrnError::InvalidState(_))),
        ("bad", |e| matches!(e, HrnError::Config(_))),
    ] {
        let err = client.get_tab(id).await.unwrap_err();
        assert!(check(&err), "{id}: {err:?}");
    }

    handle.shutdown().await;
}

fn emit(log: &MuxEventLog, n: usize) {
    for i in 0..n {
        log.emit(
            MuxEvent::WorkspaceClosed {
                workspace_id: format!("ws_{i}"),
            },
            0,
        );
    }
}

/// Opens `GET /v1/mux/events`, resuming by `query` and/or a `Last-Event-ID` header.
async fn open_stream(addr: SocketAddr, query: &str, last_event_id: Option<u64>) -> TcpStream {
    let mut sock = TcpStream::connect(addr).await.unwrap();
    let header = last_event_id.map_or_else(String::new, |id| format!("Last-Event-ID: {id}\r\n"));
    let req = format!(
        "GET /v1/mux/events{query} HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {TOKEN}\r\n\
         {header}Accept: text/event-stream\r\n\r\n"
    );
    sock.write_all(req.as_bytes()).await.unwrap();
    sock
}

/// Reads until `done` holds for the accumulated stream text.
async fn read_until(sock: &mut TcpStream, seen: &mut String, done: impl Fn(&str) -> bool) {
    let mut buf = [0u8; 4096];
    while !done(seen) {
        let n = tokio::time::timeout(Duration::from_secs(5), sock.read(&mut buf))
            .await
            .ok()
            .unwrap()
            .unwrap();
        assert!(n > 0, "stream closed; so far:\n{seen}");
        seen.push_str(&String::from_utf8_lossy(buf.get(..n).unwrap()));
    }
}

fn ids(stream: &str) -> Vec<u64> {
    stream
        .lines()
        .filter_map(|l| l.strip_prefix("id: "))
        .map(|v| v.trim().parse().unwrap())
        .collect()
}

#[tokio::test]
async fn mux_events_resume_from_after_seq_and_last_event_id() {
    let log = MuxEventLog::new(100, 16, 64);
    emit(&log, 5);
    let (handle, mux) = serve(log).await;
    let addr = handle.addr();

    let mut by_query = open_stream(addr, "?after_seq=102", None).await;
    let mut seen = String::new();
    read_until(&mut by_query, &mut seen, |s| s.contains("id: 104\n")).await;
    assert_eq!(ids(&seen), [103, 104], "{seen}");
    assert!(!seen.contains("event: resync"), "{seen}");

    let mut by_header = open_stream(addr, "", Some(102)).await;
    let mut seen = String::new();
    read_until(&mut by_header, &mut seen, |s| s.contains("id: 104\n")).await;
    assert_eq!(ids(&seen), [103, 104], "{seen}");
    emit(&mux.log, 1);
    read_until(&mut by_header, &mut seen, |s| s.contains("id: 105\n")).await;
    assert_eq!(ids(&seen), [103, 104, 105]);

    // The query wins over the header.
    let mut both = open_stream(addr, "?after_seq=104", Some(101)).await;
    let mut seen = String::new();
    read_until(&mut both, &mut seen, |s| s.contains("id: 105\n")).await;
    assert_eq!(ids(&seen), [105], "{seen}");

    handle.shutdown().await;
}

#[tokio::test]
async fn mux_events_ask_for_a_resync_when_the_cursor_is_out_of_the_window() {
    let log = MuxEventLog::new(100, 4, 64);
    emit(&log, 10);
    let (handle, mux) = serve(log).await;
    let mut sock = open_stream(handle.addr(), "?after_seq=101", None).await;
    let mut seen = String::new();
    read_until(&mut sock, &mut seen, |s| s.contains("event: resync")).await;
    assert!(
        seen.contains(r#"data: {"reason":"cursor_unknown","latest_seq":109}"#),
        "{seen}"
    );
    assert!(ids(&seen).is_empty(), "{seen}");
    emit(&mux.log, 1);
    read_until(&mut sock, &mut seen, |s| s.contains("id: 110\n")).await;
    handle.shutdown().await;
}

#[tokio::test]
async fn a_lagging_mux_subscriber_gets_a_resync_event() {
    let log = MuxEventLog::new(1, 64, 4);
    let (handle, mux) = serve(log).await;
    let mut sock = open_stream(handle.addr(), "", None).await;
    let mut seen = String::new();
    read_until(&mut sock, &mut seen, |s| s.contains(": connected")).await;
    // The test runtime is single-threaded: the stream task cannot drain the channel while
    // these are emitted, so it overflows the 4-slot channel.
    emit(&mux.log, 40);
    read_until(&mut sock, &mut seen, |s| s.contains("id: 40\n")).await;
    assert!(
        seen.contains("event: resync") && seen.contains(r#""reason":"lagged","missed":36"#),
        "{seen}"
    );
    assert_eq!(ids(&seen), [37, 38, 39, 40], "{seen}");
    handle.shutdown().await;
}
