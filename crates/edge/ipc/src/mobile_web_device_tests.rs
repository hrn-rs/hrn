use super::*;
use crate::mobile_web_auth::{DeviceInfo, SessionPolicy};
use crate::mux_protocol::{TabEvent, TabEventEnvelope};

async fn bind_with_mux() -> (Arc<MockMuxBackend>, MobileWebHandle) {
    let mux = Arc::new(MockMuxBackend::new());
    let backend = Arc::new(MockMobileBackend::with_mux(Some(
        Arc::clone(&mux) as Arc<dyn MuxBackend>
    )));
    let handle = MobileWebServer::bind_with_store(
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        backend,
        Arc::new(PairingStore::with_policy(SessionPolicy::DEVICE)),
    )
    .await
    .expect("bind");
    (mux, handle)
}

async fn pair_named(handle: &MobileWebHandle, role: MobileRole, name: &str) -> PairResponse {
    let code = handle
        .create_pairing(role, Duration::from_mins(1))
        .expect("code");
    let body = serde_json::json!({ "code": code, "device_name": name }).to_string();
    let resp = send_http(handle.addr(), Method::POST, "/api/pair", None, Some(&body)).await;
    assert_eq!(resp.status(), StatusCode::OK);
    serde_json::from_str(&body_text(resp).await).expect("pair")
}

fn text_envelope(seq: u64, delta: &str) -> TabEventEnvelope {
    TabEventEnvelope {
        tab_id: "tab_1".to_owned(),
        seq,
        generation: 0,
        timestamp_ms: 1_800_000_000_000,
        turn_id: None,
        step_id: None,
        sub_id: None,
        event: TabEvent::TextDelta {
            delta: delta.to_owned(),
            block_id: None,
        },
    }
}

async fn read_until(body: &mut Incoming, needle: &str) -> String {
    let mut acc = String::new();
    while !acc.contains(needle) {
        let frame = tokio::time::timeout(Duration::from_secs(3), body.frame())
            .await
            .unwrap_or_else(|_| panic!("timeout waiting for {needle:?}; got {acc:?}"))
            .expect("frame")
            .expect("ok");
        if let Some(data) = frame.data_ref() {
            acc.push_str(std::str::from_utf8(data).expect("utf8"));
        }
    }
    acc
}

#[tokio::test]
async fn pair_registers_named_device_visible_via_me_and_handle() {
    let (_mux, handle) = bind_with_mux().await;
    let paired = pair_named(&handle, MobileRole::Control, "Test Phone").await;
    let device_id = paired.device_id.clone().expect("device id");

    let me = send_http(
        handle.addr(),
        Method::GET,
        "/api/me",
        Some(&paired.token),
        None,
    )
    .await;
    assert_eq!(me.status(), StatusCode::OK);
    let me: serde_json::Value = serde_json::from_str(&body_text(me).await).expect("json");
    assert_eq!(me["device_id"], device_id.as_str());
    assert_eq!(me["name"], "Test Phone");
    assert_eq!(me["role"], "control");

    let devices: Vec<DeviceInfo> = handle.list_devices();
    assert_eq!(devices.len(), 1);
    assert_eq!(devices[0].name, "Test Phone");
    assert_eq!(devices[0].last_ip.as_deref(), Some("127.0.0.1"));

    handle.shutdown().await;
}

#[tokio::test]
async fn logout_revokes_only_the_caller() {
    let (_mux, handle) = bind_with_mux().await;
    let a = pair_named(&handle, MobileRole::View, "a").await;
    let b = pair_named(&handle, MobileRole::View, "b").await;

    let out = send_http(
        handle.addr(),
        Method::POST,
        "/api/me/logout",
        Some(&a.token),
        None,
    )
    .await;
    assert_eq!(out.status(), StatusCode::OK);
    let gone = send_http(handle.addr(), Method::GET, "/api/me", Some(&a.token), None).await;
    assert_eq!(gone.status(), StatusCode::UNAUTHORIZED);
    let still = send_http(handle.addr(), Method::GET, "/api/me", Some(&b.token), None).await;
    assert_eq!(still.status(), StatusCode::OK);

    handle.shutdown().await;
}

#[tokio::test]
async fn revoking_a_device_ends_its_open_event_stream() {
    let (_mux, handle) = bind_with_mux().await;
    let paired = pair_named(&handle, MobileRole::View, "p").await;
    let device_id = paired.device_id.clone().expect("id");

    let resp = send_http(
        handle.addr(),
        Method::GET,
        "/api/mux/events",
        Some(&paired.token),
        None,
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let mut body = resp.into_body();
    read_until(&mut body, ": connected").await;

    assert!(handle.revoke_device(&device_id));
    let ended = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match body.frame().await {
                None | Some(Err(_)) => break,
                Some(Ok(_)) => {}
            }
        }
    })
    .await;
    assert!(ended.is_ok(), "stream must close after revoke");

    let after = send_http(
        handle.addr(),
        Method::GET,
        "/api/mux/tabs",
        Some(&paired.token),
        None,
    )
    .await;
    assert_eq!(after.status(), StatusCode::UNAUTHORIZED);
    handle.shutdown().await;
}

#[tokio::test]
async fn per_peer_pair_limit_returns_429_before_global_limit() {
    let (_mux, handle) = bind_with_mux().await;
    for _ in 0..crate::mobile_web_auth::PER_PEER_FAIL_LIMIT {
        let r = send_http(
            handle.addr(),
            Method::POST,
            "/api/pair",
            None,
            Some(r#"{"code":"wrong"}"#),
        )
        .await;
        assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
    }
    let code = handle
        .create_pairing(MobileRole::View, Duration::from_mins(1))
        .expect("code");
    let limited = send_http(
        handle.addr(),
        Method::POST,
        "/api/pair",
        None,
        Some(&format!(r#"{{"code":"{code}"}}"#)),
    )
    .await;
    assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
    handle.shutdown().await;
}

#[tokio::test]
async fn tab_events_replay_after_seq_then_stream_live() {
    let (mux, handle) = bind_with_mux().await;
    {
        let mut g = mux.state.lock().expect("lock");
        g.tab_replay = vec![
            text_envelope(1, "one"),
            text_envelope(2, "two"),
            text_envelope(3, "three"),
        ];
    }
    let paired = pair_named(&handle, MobileRole::View, "p").await;
    let resp = send_http(
        handle.addr(),
        Method::GET,
        "/api/mux/tabs/tab_1/events?after_seq=1",
        Some(&paired.token),
        None,
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let mut body = resp.into_body();
    let replay = read_until(&mut body, "three").await;
    assert!(!replay.contains("\"one\""), "{replay}");
    assert!(replay.contains("event: tab"), "{replay}");
    assert!(replay.contains("id: 2"), "{replay}");

    let _ = mux
        .state
        .lock()
        .expect("lock")
        .tab_tx
        .send(text_envelope(4, "four"));
    read_until(&mut body, "four").await;
    handle.shutdown().await;
}

#[tokio::test]
async fn structured_tab_actions_need_control_and_reach_backend() {
    let (mux, handle) = bind_with_mux().await;
    let view = pair_named(&handle, MobileRole::View, "v").await;
    let ctrl = pair_named(&handle, MobileRole::Control, "c").await;
    let approve = serde_json::to_string(&crate::mux_protocol::TabApproveRequest {
        id: "appr_1".to_owned(),
        decision: hrn_kernel::ApprovalDecision::Deny,
    })
    .expect("json");
    let ask = r#"{"id":"ask_1","answers":null}"#;
    for (path, body) in [
        ("/api/mux/tabs/tab_1/approve", Some(approve.as_str())),
        ("/api/mux/tabs/tab_1/ask", Some(ask)),
        ("/api/mux/tabs/tab_1/cancel", None),
    ] {
        let denied = send_http(handle.addr(), Method::POST, path, Some(&view.token), body).await;
        assert_eq!(denied.status(), StatusCode::FORBIDDEN, "view {path}");
        let ok = send_http(handle.addr(), Method::POST, path, Some(&ctrl.token), body).await;
        assert_eq!(ok.status(), StatusCode::OK, "ctrl {path}");
    }
    {
        let g = mux.state.lock().expect("lock");
        assert_eq!(g.approvals, vec![("tab_1".to_owned(), "appr_1".to_owned())]);
        assert_eq!(g.asks, vec![("tab_1".to_owned(), "ask_1".to_owned())]);
        assert_eq!(g.cancels, vec!["tab_1".to_owned()]);
    }

    let ws = send_http(
        handle.addr(),
        Method::GET,
        "/api/mux/workspaces",
        Some(&view.token),
        None,
    )
    .await;
    assert_eq!(ws.status(), StatusCode::OK);
    handle.shutdown().await;
}

#[tokio::test]
async fn queued_prompt_steer_and_cancel_need_control_and_reach_backend() {
    let (mux, handle) = bind_with_mux().await;
    let view = pair_named(&handle, MobileRole::View, "v").await;
    let ctrl = pair_named(&handle, MobileRole::Control, "c").await;
    for (method, path) in [
        (Method::POST, "/api/mux/tabs/tab_1/queue/qp_1/steer"),
        (Method::DELETE, "/api/mux/tabs/tab_1/queue/qp_2"),
    ] {
        let denied = send_http(handle.addr(), method.clone(), path, Some(&view.token), None).await;
        assert_eq!(denied.status(), StatusCode::FORBIDDEN, "view {path}");
        let ok = send_http(handle.addr(), method, path, Some(&ctrl.token), None).await;
        assert_eq!(ok.status(), StatusCode::OK, "ctrl {path}");
    }
    {
        let g = mux.state.lock().expect("lock");
        assert_eq!(g.steered, vec![("tab_1".to_owned(), "qp_1".to_owned())]);
        assert_eq!(g.dropped, vec![("tab_1".to_owned(), "qp_2".to_owned())]);
    }
    let info = send_http(
        handle.addr(),
        Method::GET,
        "/api/info",
        Some(&view.token),
        None,
    )
    .await;
    let info: MobileHostInfo = serde_json::from_str(&body_text(info).await).expect("info");
    assert!(info.capabilities.iter().any(|c| c == "prompt_queue"));
    handle.shutdown().await;
}

#[tokio::test]
async fn pwa_shell_assets_and_hash_csp() {
    let (_mux, handle) = bind_with_mux().await;
    let root = send_http(handle.addr(), Method::GET, "/", None, None).await;
    let csp = root
        .headers()
        .get(header::CONTENT_SECURITY_POLICY)
        .and_then(|v| v.to_str().ok())
        .expect("csp")
        .to_owned();
    assert!(!csp.contains("unsafe-inline"), "{csp}");
    assert!(csp.contains("script-src 'sha256-"), "{csp}");
    assert!(csp.contains("worker-src 'self'"), "{csp}");

    let sw = send_http(handle.addr(), Method::GET, "/sw.js", None, None).await;
    assert_eq!(sw.status(), StatusCode::OK);
    assert!(
        sw.headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.starts_with("text/javascript"))
    );

    let manifest = send_http(handle.addr(), Method::GET, "/manifest.json", None, None).await;
    let m: serde_json::Value = serde_json::from_str(&body_text(manifest).await).expect("json");
    assert_eq!(m["start_url"], "./");
    assert_eq!(m["scope"], "./");
    let icons = m["icons"].as_array().expect("icons");
    assert!(icons.iter().any(|i| i["purpose"] == "maskable"));
    for icon in icons {
        let src = icon["src"].as_str().expect("src");
        assert!(!src.starts_with('/'), "{src}");
        let r = send_http(handle.addr(), Method::GET, &format!("/{src}"), None, None).await;
        assert_eq!(r.status(), StatusCode::OK, "{src}");
        assert_eq!(
            r.headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("image/png")
        );
    }
    let apple = send_http(
        handle.addr(),
        Method::GET,
        "/apple-touch-icon.png",
        None,
        None,
    )
    .await;
    assert_eq!(apple.status(), StatusCode::OK);
    handle.shutdown().await;
}

#[test]
fn pwa_keeps_one_inline_style_and_script_and_builds_dom_by_hand() {
    let html = MOBILE_PWA_TEMPLATE;
    assert_eq!(html.matches("<style>").count(), 1);
    assert_eq!(html.matches("<script>").count(), 1);
    assert_eq!(
        html.matches("<script").count(),
        1,
        "no external or extra scripts"
    );
    assert!(!html.contains("innerHTML"));
    assert!(
        !html.contains(" style=\""),
        "inline style attributes break the hash CSP"
    );
    assert!(html.contains("localStorage.setItem(TOKEN_KEY"));
    assert!(html.contains("device_name: deviceName()"));
    assert!(html.contains("/events?after_seq="));
    assert!(html.contains("window.isSecureContext"));
    for marker in ["/*@NOBLE@*/", "/*@E2EE@*/", "\"@PWA_BUILD@\""] {
        assert_eq!(html.matches(marker).count(), 1, "{marker}");
    }
    assert!(html.find("/*@NOBLE@*/") < html.find("/*@E2EE@*/"));
    assert!(html.contains("indexedDB.open(\"hrn\", 1)"));
    assert!(html.contains("navigator.storage.persist()"));
    assert!(html.contains("BASE + \"ws/c\""));
    assert!(
        !html.contains("location.href = raw"),
        "pasted links go through parsePairUrl"
    );
    assert!(html.contains("link = E2.parsePairUrl(raw)"));
    assert!(html.contains("BASE + \"sw.js\""));
    assert!(
        !html.contains("href=\"/"),
        "head links stay relative so the page also runs under /h/<hid>/"
    );
}

#[test]
fn assembled_pwa_inlines_the_crypto_and_matches_its_csp() {
    let html = mobile_pwa_html();
    for marker in ["/*@NOBLE@*/", "/*@E2EE@*/", "@PWA_BUILD@"] {
        assert!(!html.contains(marker), "{marker} left in the page");
    }
    assert!(html.contains("var HrnE2ee"));
    assert!(html.contains("ml_kem768"));
    assert_eq!(html.matches("<style>").count(), 1);
    assert_eq!(
        html.matches("</script>").count(),
        1,
        "inlined code closes the tag early"
    );
    assert!(!html.contains("<!--"));
    assert!(!html.contains("innerHTML"));

    let script = inline_tag_sha256(html, "<script>", "</script>");
    let style = inline_tag_sha256(html, "<style>", "</style>");
    assert_eq!(
        mobile_pwa_csp(),
        format!(
            "default-src 'none'; script-src 'sha256-{script}'; style-src 'sha256-{style}'; \
             connect-src 'self' ws: wss:; img-src 'self' data:; manifest-src 'self'; \
             worker-src 'self'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'"
        )
    );
    for banned in ["unsafe-inline", "unsafe-eval", "wasm-unsafe-eval"] {
        assert!(!mobile_pwa_csp().contains(banned), "{banned}");
    }

    let build = mobile_pwa_build();
    assert_eq!(build.len(), 64);
    let joined = MOBILE_PWA_TEMPLATE
        .replacen("/*@NOBLE@*/", include_str!("../data/pwa/noble.min.js"), 1)
        .replacen("/*@E2EE@*/", include_str!("../data/pwa/e2ee.js"), 1);
    assert_eq!(build, crate::auth::sha256_hex(joined.as_bytes()));
    assert!(html.contains(&format!("const PWA_BUILD = \"{build}\";")));
    assert!(mobile_sw_js().contains(&format!("'hrn-shell-{}'", &build[..8])));

    let gz = mobile_pwa_gzip();
    let mut plain = String::new();
    std::io::Read::read_to_string(&mut flate2::read::GzDecoder::new(&gz[..]), &mut plain)
        .expect("gunzip");
    assert_eq!(plain, html);
    assert_eq!(mobile_pwa_sha256(), crate::auth::sha256(gz));
    assert!(gz.len() < 128 * 1024, "gzip {} B", gz.len());
}

async fn get_with_headers(
    addr: SocketAddr,
    path: &str,
    headers: &[(&str, &str)],
) -> http::Response<Incoming> {
    let stream = connect_loopback(addr).await;
    let (mut sender, conn) = client_http1::handshake(TokioIo::new(stream))
        .await
        .expect("handshake");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let mut b = Request::builder()
        .method(Method::GET)
        .uri(path)
        .header(header::HOST, addr.to_string());
    for (k, v) in headers {
        b = b.header(*k, *v);
    }
    let req = b.body(Full::new(Bytes::new())).expect("req");
    sender.send_request(req).await.expect("send")
}

#[tokio::test]
async fn pwa_is_served_gzip_with_vary_and_plain_without_accept_encoding() {
    let (_mux, handle) = bind_with_mux().await;
    let gz = get_with_headers(
        handle.addr(),
        "/",
        &[("accept-encoding", "gzip, deflate, br")],
    )
    .await;
    assert_eq!(gz.status(), StatusCode::OK);
    assert_eq!(gz.headers()[header::CONTENT_ENCODING], "gzip");
    assert_eq!(gz.headers()[header::VARY], "Accept-Encoding");
    assert_eq!(
        gz.headers()[header::CONTENT_SECURITY_POLICY],
        mobile_pwa_csp()
    );
    let body = gz.into_body().collect().await.expect("body").to_bytes();
    assert_eq!(&body[..], &mobile_pwa_gzip()[..]);

    let refused = get_with_headers(handle.addr(), "/", &[("accept-encoding", "gzip;q=0")]).await;
    assert!(refused.headers().get(header::CONTENT_ENCODING).is_none());
    let plain = send_http(handle.addr(), Method::GET, "/", None, None).await;
    assert!(plain.headers().get(header::CONTENT_ENCODING).is_none());
    assert_eq!(body_text(plain).await, mobile_pwa_html());

    let sw = send_http(handle.addr(), Method::GET, "/sw.js", None, None).await;
    assert_eq!(body_text(sw).await, mobile_sw_js());
    handle.shutdown().await;
}
