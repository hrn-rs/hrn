//! `/v1/update*` on the loopback daemon API: auth, body shape, managed-install 409.

#![expect(
    clippy::unwrap_used,
    reason = "integration tests unwrap setup/assertions"
)]

use hrn_edge_ipc::{
    ApproveRequest, CreateSessionRequest, DaemonBackend, DaemonEvent, DaemonServer, IpcClient,
    SessionSummaryDto, StageError, StagedUpdateDto, StartTurnRequest, UpdateBackend,
    UpdateStatusDto,
};
use hrn_kernel::{BoxFuture, HrnError, Result};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::broadcast;

const TOKEN: &str = "admin-secret";

struct NoSessions;

fn unused<T: Send + 'static>() -> BoxFuture<Result<T>> {
    Box::pin(async { Err(HrnError::NotFound("not used here".to_owned())) })
}

impl DaemonBackend for NoSessions {
    fn list_sessions(&self) -> BoxFuture<Result<Vec<SessionSummaryDto>>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn create_session(&self, _req: CreateSessionRequest) -> BoxFuture<Result<SessionSummaryDto>> {
        unused()
    }
    fn start_turn(&self, _session_id: String, _req: StartTurnRequest) -> BoxFuture<Result<()>> {
        unused()
    }
    fn steer(&self, _session_id: String, _text: String) -> BoxFuture<Result<()>> {
        unused()
    }
    fn interrupt(&self, _session_id: String) -> BoxFuture<Result<()>> {
        unused()
    }
    fn approve(&self, _session_id: String, _req: ApproveRequest) -> BoxFuture<Result<()>> {
        unused()
    }
    fn subscribe(
        &self,
        _session_id: String,
    ) -> BoxFuture<Result<broadcast::Receiver<DaemonEvent>>> {
        unused()
    }
}

struct FakeUpdates {
    managed: AtomicBool,
    checks: AtomicUsize,
}

fn status(staged: bool) -> UpdateStatusDto {
    UpdateStatusDto {
        current: "0.1.4".to_owned(),
        latest: Some("0.1.5".to_owned()),
        update_available: true,
        release_url: Some("https://github.com/hrn-rs/hrn/releases/tag/v0.1.5".to_owned()),
        install_method: "standalone".to_owned(),
        checked_at: Some(1_700_000_000),
        staged: staged.then(|| StagedUpdateDto {
            version: "0.1.5".to_owned(),
            path: "/opt/hrn/hrn.new".to_owned(),
        }),
        auto_check: true,
    }
}

impl UpdateBackend for FakeUpdates {
    fn status(&self) -> BoxFuture<Result<UpdateStatusDto>> {
        Box::pin(async { Ok(status(false)) })
    }
    fn check(&self) -> BoxFuture<Result<UpdateStatusDto>> {
        self.checks.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(status(false)) })
    }
    fn stage(&self) -> BoxFuture<std::result::Result<UpdateStatusDto, StageError>> {
        let managed = self.managed.load(Ordering::SeqCst);
        Box::pin(async move {
            if managed {
                Err(StageError::Managed {
                    command: "scoop update hrn".to_owned(),
                })
            } else {
                Ok(status(true))
            }
        })
    }
}

async fn call(addr: SocketAddr, method: &str, path: &str, extra: &str) -> (u16, String) {
    let mut sock = TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\n{extra}Content-Length: 0\r\nConnection: close\r\n\r\n"
    );
    sock.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), sock.read_to_end(&mut buf))
        .await
        .unwrap()
        .unwrap();
    let text = String::from_utf8_lossy(&buf).into_owned();
    let code = text
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap();
    (code, text)
}

fn body_json(raw: &str) -> serde_json::Value {
    let body = raw.split_once("\r\n\r\n").unwrap().1;
    let span = body.get(body.find('{').unwrap()..=body.rfind('}').unwrap());
    serde_json::from_str(span.unwrap()).unwrap()
}

#[tokio::test]
async fn update_routes_need_the_admin_token_and_return_the_contract_shape() {
    let handle = DaemonServer::bind(
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        TOKEN.to_owned(),
        "host-fp".to_owned(),
        Arc::new(NoSessions),
    )
    .await
    .unwrap();
    let addr = handle.addr();
    let auth = format!("Authorization: Bearer {TOKEN}\r\n");

    let (code, _) = call(addr, "GET", "/v1/update", &auth).await;
    assert_eq!(code, 501, "no backend attached yet");

    let fake = Arc::new(FakeUpdates {
        managed: AtomicBool::new(false),
        checks: AtomicUsize::new(0),
    });
    assert!(handle.attach_update(Arc::clone(&fake) as Arc<dyn UpdateBackend>));

    for (method, path) in [
        ("GET", "/v1/update"),
        ("POST", "/v1/update/check"),
        ("POST", "/v1/update/stage"),
    ] {
        let (code, _) = call(addr, method, path, "").await;
        assert_eq!(code, 401, "{method} {path} without a token");
        let (code, _) = call(addr, method, path, "Authorization: Bearer nope\r\n").await;
        assert_eq!(code, 401, "{method} {path} with a wrong token");
        let with_origin = format!("{auth}Origin: https://evil.example\r\n");
        let (code, _) = call(addr, method, path, &with_origin).await;
        assert_eq!(code, 403, "{method} {path} from a browser origin");
    }
    let (code, _) = call(addr, "POST", "/v1/update", &auth).await;
    assert_eq!(code, 404);
    let (code, _) = call(addr, "GET", "/v1/update/stage", &auth).await;
    assert_eq!(code, 404);

    let client = IpcClient::new(addr, TOKEN.to_owned(), Some("host-fp".to_owned())).unwrap();
    let got = client.update_status().await.unwrap();
    assert_eq!(got, status(false));
    let got = client.check_update().await.unwrap();
    assert_eq!(got.latest.as_deref(), Some("0.1.5"));
    assert_eq!(fake.checks.load(Ordering::SeqCst), 1);
    let got = client.stage_update().await.unwrap();
    assert_eq!(got.staged.unwrap().version, "0.1.5");

    let (code, raw) = call(addr, "GET", "/v1/update", &auth).await;
    assert_eq!(code, 200);
    let json = body_json(&raw);
    let mut keys: Vec<&str> = json
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "auto_check",
            "checked_at",
            "current",
            "install_method",
            "latest",
            "release_url",
            "staged",
            "update_available"
        ]
    );

    fake.managed.store(true, Ordering::SeqCst);
    let (code, raw) = call(addr, "POST", "/v1/update/stage", &auth).await;
    assert_eq!(code, 409);
    let json = body_json(&raw);
    assert_eq!(json["error"], "managed_install");
    assert_eq!(json["command"], "scoop update hrn");

    let health = client.health().await.unwrap();
    assert!(health.capabilities.iter().any(|c| c == "update"));

    handle.shutdown().await;
}
