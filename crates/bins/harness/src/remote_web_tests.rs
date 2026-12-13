use super::*;
use hrn_edge_ipc::{MobileHostInfo, PairResponse, SessionSummaryDto};
use std::fmt::Write as _;
use std::net::{IpAddr, Ipv4Addr};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

fn req(choices: Vec<ApprovalGrantScope>) -> ApprovalRequest {
    ApprovalRequest {
        id: "call-1".to_owned(),
        session_id: "s1".to_owned(),
        call_id: Some("call-1".to_owned()),
        tool_name: "bash".to_owned(),
        summary: "git status".to_owned(),
        diff: None,
        reason: None,
        targets: Vec::new(),
        choices,
        tier: None,
        expires_at_ms: None,
    }
}

async fn http_call(
    addr: SocketAddr,
    method: &str,
    path: &str,
    bearer: Option<&str>,
    body: Option<&str>,
) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    let body_bytes = body.unwrap_or("").as_bytes();
    let mut raw = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n");
    if let Some(tok) = bearer {
        let _ = write!(raw, "Authorization: Bearer {tok}\r\n");
    }
    if body.is_some() {
        raw.push_str("Content-Type: application/json\r\n");
        let _ = write!(raw, "Content-Length: {}\r\n", body_bytes.len());
    }
    raw.push_str("\r\n");
    stream.write_all(raw.as_bytes()).await.expect("write head");
    if !body_bytes.is_empty() {
        stream.write_all(body_bytes).await.expect("write body");
    }
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.expect("read");
    let text = String::from_utf8_lossy(&buf).into_owned();
    let (head, body_out) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    let is_chunked = head.lines().any(|l| {
        let lower = l.to_ascii_lowercase();
        lower.starts_with("transfer-encoding:") && lower.contains("chunked")
    });
    let decoded = if is_chunked {
        decode_chunked(body_out)
    } else {
        body_out.to_owned()
    };
    (status, decoded)
}

fn decode_chunked(mut raw: &str) -> String {
    let mut out = String::new();
    while let Some((size_hex, rest)) = raw.split_once("\r\n") {
        let size = usize::from_str_radix(size_hex.trim(), 16).unwrap_or(0);
        if size == 0 {
            break;
        }
        let chunk = rest.get(..size).unwrap_or(rest);
        out.push_str(chunk);
        raw = rest
            .get(size..)
            .and_then(|s| s.strip_prefix("\r\n"))
            .unwrap_or("");
    }
    out
}

#[test]
fn resolve_bind_addr_applies_port_override_and_rejects_bad_input() {
    let addr = resolve_bind_addr("0.0.0.0:0", Some(8799)).expect("valid");
    assert_eq!(
        addr,
        SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 8799)
    );

    let keep = resolve_bind_addr("127.0.0.1:9123", None).expect("valid");
    assert_eq!(keep.port(), 9123);

    assert!(resolve_bind_addr("not-an-addr", None).is_err());
}

#[test]
fn build_display_urls_prefers_public_url_and_preserves_explicit_bind() {
    let unspecified = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 8788);
    let (primary, _alts) =
        build_display_urls(unspecified, Some("https://box.tail.ts.net/"), "pair=abc");
    assert_eq!(primary, "https://box.tail.ts.net/#pair=abc");

    let explicit = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 2)), 8788);
    let (primary_ex, alts_ex) = build_display_urls(explicit, None, "pair=xyz");
    assert_eq!(primary_ex, "http://198.51.100.2:8788/#pair=xyz");
    assert!(alts_ex.is_empty(), "{alts_ex:?}");

    let (primary_unspec, _) = build_display_urls(unspecified, None, "pair=lan");
    assert!(primary_unspec.starts_with("http://"));
    assert!(primary_unspec.ends_with(":8788/#pair=lan"));
}

#[test]
fn approval_decision_enforces_plain_only_once_restriction() {
    let denied = approval_decision_from_mobile(&req(Vec::new()), false, true);
    assert!(!denied.is_approved());

    let plain_only = req(vec![ApprovalGrantScope::Once]);
    let granted_once = approval_decision_from_mobile(&plain_only, true, true);
    assert_eq!(granted_once, ApprovalDecision::once());

    let normal = req(vec![
        ApprovalGrantScope::Once,
        ApprovalGrantScope::ToolSession,
    ]);
    let granted_session = approval_decision_from_mobile(&normal, true, true);
    assert_eq!(granted_session, ApprovalDecision::tool_session());

    let single = approval_decision_from_mobile(&normal, true, false);
    assert_eq!(single, ApprovalDecision::once());
}

#[test]
fn answers_to_submission_maps_all_form_field_kinds() {
    let form = Form::parse(
        "<form>\
            <input type=radio name=env value=dev> Dev\
            <input type=radio name=env value=prod> Prod\
            <input type=checkbox name=checks value=fmt> Format\
            <input type=checkbox name=checks value=clippy> Clippy\
            <input type=checkbox name=confirm value=yes> Confirm\
            <input type=text name=note>\
            <input type=hidden name=token value=secret_default>\
         </form>",
    )
    .expect("valid form");

    let sub = answers_to_submission(
        &form,
        &[
            "prod".to_owned(),
            "fmt, Clippy".to_owned(),
            "true".to_owned(),
            "ship it".to_owned(),
            String::new(),
        ],
    );
    assert!(!sub.timed_out);
    assert_eq!(sub.values["env"], "prod");
    assert_eq!(sub.values["checks"], serde_json::json!(["fmt", "clippy"]));
    assert_eq!(sub.values["confirm"], "yes");
    assert_eq!(sub.values["note"], "ship it");
    assert_eq!(sub.values["token"], "secret_default");
}

#[tokio::test]
async fn pair_backend_serves_mux_only_with_pairing_and_rbac_over_http() {
    let run_file =
        std::env::temp_dir().join(format!("hrn-pair-no-daemon-{}.json", std::process::id()));
    let backend = Arc::new(MuxMobileBackend::new(
        Arc::new(IpcMuxProxy::new(run_file)),
        Vec::new(),
    ));
    let handle =
        MobileWebServer::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0), backend)
            .await
            .expect("bind");
    let addr = handle.addr();

    let mut tokens = Vec::new();
    for role in [MobileRole::Control, MobileRole::View] {
        let code = handle
            .create_pairing(role, Duration::from_mins(1))
            .expect("code");
        let (st, body) = http_call(
            addr,
            "POST",
            "/api/pair",
            None,
            Some(&format!(r#"{{"code":"{code}"}}"#)),
        )
        .await;
        assert_eq!(st, 200, "{body}");
        let paired: PairResponse = serde_json::from_str(&body).expect("pair");
        assert_eq!(paired.role, role);
        tokens.push(paired.token);
    }
    let (ctrl, view) = (&tokens[0], &tokens[1]);

    let (st, body) = http_call(addr, "GET", "/api/info", Some(ctrl), None).await;
    assert_eq!(st, 200, "{body}");
    let info: MobileHostInfo = serde_json::from_str(&body).expect("info");
    assert_eq!(info.mode, "mux");
    assert!(info.capabilities.is_empty(), "{:?}", info.capabilities);

    let (st, body) = http_call(addr, "GET", "/api/sessions", Some(view), None).await;
    assert_eq!(st, 200, "{body}");
    let sessions: Vec<SessionSummaryDto> = serde_json::from_str(&body).expect("sessions");
    assert!(sessions.is_empty(), "{sessions:?}");
    let (st, _) = http_call(addr, "GET", "/api/sessions/s1/transcript", Some(view), None).await;
    assert_eq!(st, 404);

    let (st, _) = http_call(
        addr,
        "POST",
        "/api/mux/tabs",
        Some(view),
        Some(r#"{"driver":"claude","cwd":"."}"#),
    )
    .await;
    assert_eq!(st, 403);

    handle.revoke_all();
    let (st, _) = http_call(addr, "GET", "/api/info", Some(ctrl), None).await;
    assert_eq!(st, 401);

    handle.shutdown().await;
}
