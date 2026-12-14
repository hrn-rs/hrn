use super::*;
use crate::mobile_web::MobileHostInfo;
use crate::protocol::{CreateSessionRequest, DaemonEvent, SessionSummaryDto, StartTurnRequest};
use hrn_kernel::BoxFuture;
use std::sync::Mutex;
use tokio::sync::broadcast;

struct NoSessions;

impl MobileWebBackend for NoSessions {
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
}

fn controller(
    config: RemoteConfigDto,
) -> (Arc<RemoteController>, Arc<Mutex<Vec<RemoteConfigDto>>>) {
    let saved = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&saved);
    let ctrl = RemoteController::new(
        Arc::new(NoSessions),
        Arc::new(PairingStore::new()),
        "SHA256:00ff".to_owned(),
        config,
        Box::new(move |c| {
            sink.lock().expect("lock").push(c.clone());
            Ok(())
        }),
    );
    (ctrl, saved)
}

fn loopback_enabled() -> RemoteConfigDto {
    RemoteConfigDto {
        enabled: true,
        bind: "loopback".to_owned(),
        ..RemoteConfigDto::default()
    }
}

#[tokio::test]
async fn disabled_by_default_binds_nothing_and_refuses_pairing() {
    let (ctrl, saved) = controller(RemoteConfigDto::default());
    let status = ctrl.start().await;
    assert!(!status.config.enabled);
    assert_eq!(status.bound, None);
    let err = ctrl
        .create_pairing(&CreatePairingRequest::default())
        .await
        .expect_err("off");
    assert!(matches!(err, HrnError::InvalidState(_)), "{err}");
    assert!(saved.lock().expect("lock").is_empty());
}

#[tokio::test]
async fn enabling_binds_and_persists_the_chosen_port() {
    let (ctrl, saved) = controller(RemoteConfigDto::default());
    let status = ctrl.update(loopback_enabled()).await.expect("enable");
    let bound: SocketAddr = status
        .bound
        .as_deref()
        .expect("bound")
        .parse()
        .expect("addr");
    assert!(bound.ip().is_loopback());
    assert_ne!(bound.port(), 0);
    assert_eq!(status.config.port, bound.port());
    assert_eq!(
        saved.lock().expect("lock").last().map(|c| c.port),
        Some(bound.port())
    );
    assert_eq!(status.warning, None);

    let off = ctrl
        .update(RemoteConfigDto {
            enabled: false,
            ..status.config.clone()
        })
        .await
        .expect("disable");
    assert_eq!(off.bound, None);
    assert!(tokio::net::TcpStream::connect(bound).await.is_err());
}

#[tokio::test]
async fn start_restores_a_saved_enabled_config() {
    let (ctrl, _saved) = controller(loopback_enabled());
    let status = ctrl.start().await;
    assert!(status.bound.is_some(), "{status:?}");
    ctrl.shutdown().await;
}

#[tokio::test]
async fn pairing_url_qr_and_deep_link_redeem_on_the_listener() {
    let (ctrl, _saved) = controller(RemoteConfigDto::default());
    let status = ctrl.update(loopback_enabled()).await.expect("enable");
    let bound = status.bound.expect("bound");
    let pairing = ctrl
        .create_pairing(&CreatePairingRequest {
            role: Some(MobileRole::View),
            ttl_secs: Some(60),
        })
        .await
        .expect("pairing");
    let link = hrn_edge_e2ee::pairing::parse_pair_url(&pairing.url).expect("pair link");
    assert_eq!(link.route, format!("http://{bound}/"));
    assert_eq!(pairing.route, "lan");
    assert!(pairing.id.starts_with("pr_"));
    assert_eq!(pairing.role, MobileRole::View);
    assert!(
        pairing
            .deep_link
            .starts_with("hrn://pair?u=http%3A%2F%2F127.0.0.1%3A")
    );
    assert!(pairing.deep_link.ends_with("&fp=SHA256%3A00ff"));

    let matrix = QrMatrix::encode_with(&pairing.url, EcLevel::M).expect("qr");
    assert!(matrix.version() <= 6);
    assert_eq!(pairing.qr.size, matrix.size());
    for y in 0..matrix.size() {
        for x in 0..matrix.size() {
            assert_eq!(pairing.qr.is_dark(x, y), matrix.is_dark(x, y), "{x},{y}");
        }
    }

    let code = pairing
        .deep_link
        .split("&c=")
        .nth(1)
        .and_then(|rest| rest.split('&').next())
        .expect("legacy code");
    let redeemed = ctrl
        .store
        .redeem_device(code, "phone", None)
        .expect("redeem");
    assert_eq!(redeemed.role, MobileRole::View);
    let devices = ctrl.devices();
    assert_eq!(devices.len(), 1);
    assert_eq!(devices[0].kind, "legacy");
    assert!(ctrl.revoke(&redeemed.device_id).expect("revoke"));
    assert!(!ctrl.revoke(&redeemed.device_id).expect("again"));

    ctrl.update(RemoteConfigDto {
        legacy_bearer: Some(false),
        ..loopback_enabled()
    })
    .await
    .expect("legacy off");
    let e2ee_only = ctrl
        .create_pairing(&CreatePairingRequest::default())
        .await
        .expect("pairing");
    assert_eq!(e2ee_only.deep_link, "");
    ctrl.shutdown().await;
}

#[tokio::test]
async fn public_url_wins_and_bad_values_are_rejected_without_saving() {
    let (ctrl, saved) = controller(RemoteConfigDto::default());
    let status = ctrl
        .update(RemoteConfigDto {
            public_url: "https://box.example.ts.net/".to_owned(),
            ..loopback_enabled()
        })
        .await
        .expect("enable");
    let pairing = ctrl
        .create_pairing(&CreatePairingRequest::default())
        .await
        .expect("pair");
    let link = hrn_edge_e2ee::pairing::parse_pair_url(&pairing.url).expect("pair link");
    assert_eq!(link.route, "https://box.example.ts.net/");
    assert_eq!(pairing.role, MobileRole::Control);
    let save_count = saved.lock().expect("lock").len();

    for bad in ["ftp://x", "https://x/?a=1", "https://x/#frag"] {
        let err = ctrl
            .update(RemoteConfigDto {
                public_url: bad.to_owned(),
                ..status.config.clone()
            })
            .await
            .expect_err(bad);
        assert!(matches!(err, HrnError::Config(_)), "{bad}: {err}");
    }
    assert!(
        ctrl.update(RemoteConfigDto {
            bind: "not-an-ip".to_owned(),
            ..status.config.clone()
        })
        .await
        .is_err()
    );
    for bad in [
        "relay.example.net",
        "https://relay.example.net/h/x",
        "https://u@r",
        "http://relay.example.net",
        "http://192.168.1.5:8787",
        "http://127.0.0.1.evil.net",
        "http://[::1]x",
    ] {
        let err = ctrl
            .update(RemoteConfigDto {
                relay_url: Some(bad.to_owned()),
                ..status.config.clone()
            })
            .await
            .expect_err(bad);
        assert!(matches!(err, HrnError::Config(_)), "{bad}: {err}");
    }
    assert_eq!(saved.lock().expect("lock").len(), save_count);
    for ok in [
        "http://127.0.0.1:8787",
        "http://localhost",
        "http://[::1]:9/",
    ] {
        assert!(
            is_loopback_authority(ok.trim_start_matches("http://").trim_end_matches('/')),
            "{ok}"
        );
    }
    assert!(ctrl.status().await.bound.is_some(), "old listener stays up");
    ctrl.shutdown().await;
}

#[test]
fn bind_resolution_and_transport_warnings() {
    assert_eq!(
        resolve_bind("loopback").expect("lo"),
        IpAddr::V4(Ipv4Addr::LOCALHOST)
    );
    assert_eq!(
        resolve_bind("all").expect("all"),
        IpAddr::V4(Ipv4Addr::UNSPECIFIED)
    );
    assert_eq!(
        resolve_bind("100.101.102.103").expect("lit"),
        IpAddr::V4(Ipv4Addr::new(100, 101, 102, 103))
    );
    assert!(resolve_bind("nope").is_err());

    let lan = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 20));
    let ts = IpAddr::V4(Ipv4Addr::new(100, 101, 102, 103));
    assert_eq!(
        transport_warning(lan, "").as_deref(),
        Some("plain_http_lan")
    );
    assert_eq!(transport_warning(ts, ""), None);
    assert_eq!(transport_warning(lan, "https://box.example"), None);
    assert_eq!(
        transport_warning(lan, "http://box.example").as_deref(),
        Some("plain_http_public_url")
    );
}

impl crate::server::DaemonBackend for NoSessions {
    fn list_sessions(&self) -> BoxFuture<Result<Vec<SessionSummaryDto>>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn create_session(&self, _req: CreateSessionRequest) -> BoxFuture<Result<SessionSummaryDto>> {
        Box::pin(async { Err(HrnError::NotFound("sessions".to_owned())) })
    }
    fn start_turn(&self, _id: String, _req: StartTurnRequest) -> BoxFuture<Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn steer(&self, _id: String, _text: String) -> BoxFuture<Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn interrupt(&self, _id: String) -> BoxFuture<Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn approve(&self, _id: String, _req: crate::protocol::ApproveRequest) -> BoxFuture<Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn subscribe(&self, _id: String) -> BoxFuture<Result<broadcast::Receiver<DaemonEvent>>> {
        let (_tx, rx) = broadcast::channel(1);
        Box::pin(async move { Ok(rx) })
    }
}

async fn raw_call(
    addr: SocketAddr,
    method: &str,
    path: &str,
    token: &str,
    body: Option<&str>,
) -> (u16, serde_json::Value) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut sock = tokio::net::TcpStream::connect(addr).await.expect("connect");
    let body = body.unwrap_or("");
    let req = format!(
        "{method} {path} HTTP/1.0\r\nHost: 127.0.0.1\r\nAuthorization: Bearer {token}\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    sock.write_all(req.as_bytes()).await.expect("write");
    let mut buf = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), sock.read_to_end(&mut buf))
        .await
        .expect("timeout")
        .expect("read");
    let text = String::from_utf8_lossy(&buf);
    let status = text
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .expect("status");
    let (_, raw_body) = text.split_once("\r\n\r\n").expect("head");
    let json = serde_json::from_str(raw_body).unwrap_or(serde_json::Value::Null);
    (status, json)
}

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "one walk through every admin route")]
async fn daemon_routes_remote_admin_behind_the_admin_token() {
    let daemon = crate::server::DaemonServer::bind(
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        "admin-secret".to_owned(),
        "SHA256:00ff".to_owned(),
        Arc::new(NoSessions),
    )
    .await
    .expect("daemon");
    let addr = daemon.addr();

    let (status, _) = raw_call(addr, "GET", "/v1/remote", "admin-secret", None).await;
    assert_eq!(status, 501, "no controller attached");

    let (ctrl, _saved) = controller(RemoteConfigDto::default());
    assert!(daemon.attach_remote(Arc::clone(&ctrl)));

    let (status, _) = raw_call(addr, "GET", "/v1/remote", "wrong", None).await;
    assert_eq!(status, 401);

    let (status, body) = raw_call(addr, "GET", "/v1/remote", "admin-secret", None).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["config"]["enabled"], false);

    let enable = r#"{"enabled":true,"bind":"loopback"}"#;
    let (status, body) = raw_call(
        addr,
        "PUT",
        "/v1/remote/config",
        "admin-secret",
        Some(enable),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert!(body["bound"].as_str().is_some(), "{body}");

    let (status, pairing) = raw_call(
        addr,
        "POST",
        "/v1/remote/pairings",
        "admin-secret",
        Some("{}"),
    )
    .await;
    assert_eq!(status, 201, "{pairing}");
    assert!(pairing["url"].as_str().expect("url").contains("/#"));
    assert!(pairing["qr"]["size"].as_u64().expect("size") >= 21);
    let id = pairing["id"].as_str().expect("id");
    let (status, st) = raw_call(
        addr,
        "GET",
        &format!("/v1/remote/pairings/{id}?wait_ms=0"),
        "admin-secret",
        None,
    )
    .await;
    assert_eq!(status, 200, "{st}");
    assert_eq!(st, serde_json::json!({"state":"waiting"}));
    let (status, body) = raw_call(
        addr,
        "POST",
        &format!("/v1/remote/pairings/{id}/decide"),
        "admin-secret",
        Some(r#"{"req_id":"rq_none","allow":true}"#),
    )
    .await;
    assert_eq!(status, 409, "{body}");
    let (status, _) = raw_call(
        addr,
        "DELETE",
        &format!("/v1/remote/pairings/{id}"),
        "admin-secret",
        None,
    )
    .await;
    assert_eq!(status, 200);
    let (_, st) = raw_call(
        addr,
        "GET",
        &format!("/v1/remote/pairings/{id}?wait_ms=1000"),
        "admin-secret",
        None,
    )
    .await;
    assert_eq!(st["state"], "expired");
    let (status, _) = raw_call(
        addr,
        "GET",
        "/v1/remote/pairings/pr_missing",
        "admin-secret",
        None,
    )
    .await;
    assert_eq!(status, 404);

    let (status, devices) = raw_call(addr, "GET", "/v1/remote/devices", "admin-secret", None).await;
    assert_eq!(status, 200);
    assert_eq!(devices, serde_json::json!([]));

    let (status, body) = raw_call(
        addr,
        "POST",
        "/v1/remote/devices/dev_missing/revoke",
        "admin-secret",
        None,
    )
    .await;
    assert_eq!(status, 404, "{body}");
    assert_eq!(body["code"], "not_found");

    let (status, body) = raw_call(
        addr,
        "POST",
        "/v1/remote/devices/revoke-all",
        "admin-secret",
        None,
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(body["revoked"], 0);

    ctrl.shutdown().await;
    daemon.shutdown().await;
}

#[test]
fn legacy_bearer_defaults_on_only_for_loopback_binds() {
    let with = |bind: &str, legacy: Option<bool>| RemoteConfigDto {
        bind: bind.to_owned(),
        legacy_bearer: legacy,
        ..RemoteConfigDto::default()
    };
    for bind in ["loopback", "", "127.0.0.1", "::1"] {
        assert!(with(bind, None).legacy_bearer_enabled(), "{bind}");
    }
    for bind in ["tailscale", "lan", "all", "192.168.1.20", "0.0.0.0"] {
        assert!(!with(bind, None).legacy_bearer_enabled(), "{bind}");
    }
    assert!(with("lan", Some(true)).legacy_bearer_enabled());
    assert!(!with("loopback", Some(false)).legacy_bearer_enabled());
}

#[test]
fn daemon_advertises_e2ee_and_relay_v2() {
    let caps = crate::protocol::daemon_capabilities();
    for cap in ["remote_pairing", "remote_e2ee_v1", "remote_relay_v2"] {
        assert!(caps.iter().any(|c| c == cap), "{cap}");
    }
}
