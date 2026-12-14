use super::*;
use crate::relay::{RelayConfig, RelayHandle, serve};
use hrn_edge_e2ee::relay_id::{conn_id_b64, hid_b64, relay_key};
use hrn_edge_e2ee::relay_wire::{HOST_DOWN, HOST_UP, RejectReason};
use hrn_edge_e2ee::suite::CH_LEN;
use hrn_edge_http::{WsClient, connect_ws_client};
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;

const TOKEN: &str = "kHyLvWvaJEWdbcgQx68L-o9Y6GiONPNDdlEo0K_phrs";
const T: Duration = Duration::from_secs(5);

struct Env {
    relay: RelayHandle,
    hid: String,
    key_b64: String,
}

impl Env {
    async fn new(v2: RelayV2Config) -> Self {
        Self::with_secret(v2, [7; 32]).await
    }

    async fn with_secret(v2: RelayV2Config, secret: [u8; 32]) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let cfg = RelayConfig {
            v2: RelayV2Config {
                op_token: Some(Arc::from(TOKEN)),
                ..v2
            },
            ..RelayConfig::default()
        };
        let relay = serve(listener, cfg).await.expect("serve");
        let key = relay_key(&secret, &relay.base_url());
        Self {
            hid: hid_b64(TOKEN.as_bytes(), &key),
            key_b64: hrn_edge_e2ee::b64::encode(&key),
            relay,
        }
    }

    fn url(&self, tail: &str) -> String {
        format!(
            "{}/h/{}/{tail}",
            self.relay.base_url().replacen("http", "ws", 1),
            self.hid
        )
    }

    async fn phone(&self) -> WsClient {
        self.phone_from(&[]).await.expect("phone")
    }

    async fn phone_from(&self, headers: &[(&str, &str)]) -> hrn_kernel::Result<WsClient> {
        connect_ws_client(&self.url("ws/c"), headers, T, 1 << 20).await
    }

    async fn owner(&self, tail: &str) -> hrn_kernel::Result<WsClient> {
        let auth = format!("Bearer {TOKEN}");
        connect_ws_client(
            &self.url(tail),
            &[
                ("Authorization", auth.as_str()),
                ("X-Hrn-Relay-Key", self.key_b64.as_str()),
            ],
            T,
            1 << 20,
        )
        .await
    }

    async fn host(&self, boot: u8, sha: [u8; 32]) -> (WsClient, bool) {
        let mut h = self.owner("ws/host").await.expect("host");
        h.send_binary(
            &ControlFrame::Hello {
                boot_id: [boot; 16],
                pwa_sha256: sha,
            }
            .encode()
            .expect("hello"),
        )
        .await
        .expect("send hello");
        match ControlFrame::decode(&bin(&mut h).await) {
            Ok(ControlFrame::Ready { need_pwa }) => (h, need_pwa),
            other => panic!("READY expected, got {other:?}"),
        }
    }

    /// Phone CH -> INCOMING -> pipe dial -> SH; returns (phone, pipe).
    async fn bridge(&self, host: &mut WsClient) -> (WsClient, WsClient) {
        let mut phone = self.phone().await;
        phone.send_binary(&ch(1)).await.expect("ch");
        let conn = incoming(host).await;
        let mut pipe = self
            .owner(&format!("ws/pipe/{}", conn_id_b64(&conn)))
            .await
            .expect("pipe");
        pipe.send_binary(&[0x02; 1153]).await.expect("sh");
        assert_eq!(bin(&mut phone).await, vec![0x02; 1153]);
        (phone, pipe)
    }
}

fn ch(fill: u8) -> Vec<u8> {
    let mut v = vec![fill; CH_LEN];
    v[0] = 0x01;
    v
}

async fn next(ws: &mut WsClient) -> WsMsg {
    tokio::time::timeout(T, ws.next())
        .await
        .expect("timed out")
        .unwrap_or(WsMsg::Close(hrn_edge_http::CLOSE_ABNORMAL))
}

async fn bin(ws: &mut WsClient) -> Vec<u8> {
    match next(ws).await {
        WsMsg::Binary(b) => b,
        other => panic!("binary expected, got {other:?}"),
    }
}

async fn closed(ws: &mut WsClient) -> u16 {
    loop {
        match next(ws).await {
            WsMsg::Close(c) => return c,
            WsMsg::Binary(_) | WsMsg::Text(_) | WsMsg::Ping(_) | WsMsg::Pong(_) => {}
        }
    }
}

async fn incoming(host: &mut WsClient) -> [u8; 16] {
    match ControlFrame::decode(&bin(host).await) {
        Ok(ControlFrame::Incoming { conn_id, ch, .. }) => {
            assert_eq!(ch[0], 0x01);
            conn_id
        }
        other => panic!("INCOMING expected, got {other:?}"),
    }
}

#[tokio::test]
async fn mac_and_owner_auth() {
    let env = Env::new(RelayV2Config::default()).await;
    let http = hrn_edge_http::HttpClient::new().expect("http");
    let base = env.relay.base_url();

    let mut forged = env.hid.clone().into_bytes();
    forged[31] = if forged[31] == b'A' { b'B' } else { b'A' };
    let forged = String::from_utf8(forged).expect("utf8");
    for path in [
        format!("/h/{forged}/"),
        format!("/h/{forged}/ws/c"),
        "/h/short/".to_owned(),
    ] {
        let r = http
            .get(&format!("{base}{path}"), &[], T, 4096)
            .await
            .expect("get");
        assert_eq!(r.status, http::StatusCode::NOT_FOUND, "{path}");
    }
    let err = connect_ws_client(&env.url("ws/c").replace(&env.hid, &forged), &[], T, 1024)
        .await
        .err()
        .expect("forged phone");
    assert_eq!(err.code(), "not_found");

    let err = connect_ws_client(&env.url("ws/host"), &[], T, 1024)
        .await
        .err()
        .expect("no token");
    assert_eq!(err.code(), "auth");
    let auth = format!("Bearer {TOKEN}");
    let wrong_key = hrn_edge_e2ee::b64::encode(&[1u8; 32]);
    let err = connect_ws_client(
        &env.url("ws/host"),
        &[("Authorization", &auth), ("X-Hrn-Relay-Key", &wrong_key)],
        T,
        1024,
    )
    .await
    .err()
    .expect("wrong relay key");
    assert_eq!(err.code(), "auth");
    let err = connect_ws_client(
        &env.url("ws/host"),
        &[
            (
                "Authorization",
                "Bearer kHyLvWvaJEWdbcgQx68L-o9Y6GiONPNDdlEo0K_phrX",
            ),
            ("X-Hrn-Relay-Key", &env.key_b64),
        ],
        T,
        1024,
    )
    .await
    .err()
    .expect("wrong token");
    assert_eq!(err.code(), "auth");
    assert!(env.owner("ws/host").await.is_ok());

    let manifest = http
        .get(&format!("{base}/h/{}/manifest.json", env.hid), &[], T, 4096)
        .await
        .expect("manifest");
    assert_eq!(manifest.status, http::StatusCode::OK);
    let redirect = http
        .get(&format!("{base}/h/{}", env.hid), &[], T, 4096)
        .await
        .expect("redirect");
    assert_eq!(redirect.status, http::StatusCode::MOVED_PERMANENTLY);

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let off = serve(listener, RelayConfig::default())
        .await
        .expect("serve");
    let r = http
        .get(&format!("{}/h/{}/", off.base_url(), env.hid), &[], T, 4096)
        .await
        .expect("get");
    assert_eq!(r.status, http::StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn host_down_up_bridge_and_close_mapping() {
    let env = Env::new(RelayV2Config::default()).await;
    let mut phone = env.phone().await;
    phone.send_text("ping").await.expect("ping");
    assert_eq!(next(&mut phone).await, WsMsg::Text("pong".into()));
    phone.send_binary(&ch(1)).await.expect("ch");
    assert_eq!(bin(&mut phone).await, vec![HOST_DOWN]);

    let (mut host, need_pwa) = env.host(1, [0; 32]).await;
    assert!(need_pwa);
    assert_eq!(bin(&mut phone).await, vec![HOST_UP]);
    phone.send_binary(&ch(2)).await.expect("fresh ch");
    let conn = match ControlFrame::decode(&bin(&mut host).await) {
        Ok(ControlFrame::Incoming {
            conn_id, ch: got, ..
        }) => {
            assert_eq!(got.as_slice(), ch(2).as_slice());
            conn_id
        }
        other => panic!("{other:?}"),
    };

    let mut pipe = env
        .owner(&format!("ws/pipe/{}", conn_id_b64(&conn)))
        .await
        .expect("pipe");
    pipe.send_binary(&[0x02; 1153]).await.expect("sh");
    assert_eq!(bin(&mut phone).await, vec![0x02; 1153]);
    for i in 0..50u8 {
        phone
            .send_binary(&vec![i; 100 + usize::from(i)])
            .await
            .expect("c2h");
        pipe.send_binary(&vec![i; 65_000]).await.expect("h2c");
    }
    for i in 0..50u8 {
        assert_eq!(bin(&mut pipe).await, vec![i; 100 + usize::from(i)]);
        assert_eq!(bin(&mut phone).await, vec![i; 65_000]);
    }
    phone.send_text("ping").await.expect("ping");
    assert_eq!(next(&mut phone).await, WsMsg::Text("pong".into()));

    let reuse = env
        .owner(&format!("ws/pipe/{}", conn_id_b64(&conn)))
        .await
        .expect("second dial");
    let mut reuse = reuse;
    assert_eq!(closed(&mut reuse).await, 4404);

    pipe.close(1000).await.expect("close");
    assert_eq!(closed(&mut phone).await, 1000);

    let (mut phone, mut pipe) = env.bridge(&mut host).await;
    pipe.close(4001).await.expect("abnormal close");
    assert_eq!(closed(&mut phone).await, 4410);
    let (mut phone, mut pipe) = env.bridge(&mut host).await;
    phone.close(1000).await.expect("phone close");
    assert_eq!(closed(&mut pipe).await, 1000);
    let (phone, mut pipe) = env.bridge(&mut host).await;
    drop(phone);
    assert_eq!(closed(&mut pipe).await, 4410);
}

#[tokio::test]
async fn reject_codes_strikes_and_ban() {
    let env = Env::new(RelayV2Config::default()).await;
    let (mut host, _) = env.host(1, [0; 32]).await;
    let reasons = [
        RejectReason::UnknownKey,
        RejectReason::BadKey,
        RejectReason::Busy,
        RejectReason::Version,
        RejectReason::Duplicate,
        RejectReason::UnknownKey,
    ];
    for reason in reasons {
        let mut phone = env.phone().await;
        phone.send_binary(&ch(3)).await.expect("ch");
        let conn = incoming(&mut host).await;
        host.send_binary(
            &ControlFrame::Reject {
                conn_id: conn,
                reason,
            }
            .encode()
            .expect("reject"),
        )
        .await
        .expect("send reject");
        assert_eq!(closed(&mut phone).await, reason.close_code());
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    let err = env.phone_from(&[]).await.err().expect("banned");
    assert_eq!(err.code(), "provider", "{err}");
}

#[tokio::test]
async fn pre_bridge_rules_and_timeouts() {
    let env = Env::new(RelayV2Config {
        first_frame_timeout: Duration::from_millis(300),
        ..RelayV2Config::default()
    })
    .await;
    let mut phone = env.phone().await;
    phone.send_binary(&[0x01; 100]).await.expect("short");
    assert_eq!(closed(&mut phone).await, 4400);

    let mut phone = env.phone().await;
    assert_eq!(closed(&mut phone).await, 4408);

    let mut phone = env.phone().await;
    phone.send_text("hello").await.expect("text");
    assert_eq!(closed(&mut phone).await, 4400);

    let (mut host, _) = env.host(1, [0; 32]).await;
    let mut phone = env.phone().await;
    phone.send_binary(&ch(1)).await.expect("ch");
    let _ = incoming(&mut host).await;
    phone.send_binary(&[0x03; 33]).await.expect("cf too early");
    assert_eq!(closed(&mut phone).await, 4400);

    let mut silent = env.owner("ws/host").await.expect("host");
    assert_eq!(closed(&mut silent).await, 4408);
    let mut bad = env.owner("ws/host").await.expect("host");
    bad.send_binary(&[0x81, 0]).await.expect("not hello");
    assert_eq!(closed(&mut bad).await, 4400);

    let mut unknown = env
        .owner(&format!("ws/pipe/{}", conn_id_b64(&[9; 16])))
        .await
        .expect("pipe");
    assert_eq!(closed(&mut unknown).await, 4404);
}

#[tokio::test]
async fn room_caps_pending_eviction_and_waiting() {
    let env = Env::new(RelayV2Config {
        max_pending: 2,
        max_waiting: 1,
        max_bridged: 1,
        ip: IpLimits {
            sockets_per_ip: 64,
            upgrade_burst: 64,
            ..IpLimits::default()
        },
        ..RelayV2Config::default()
    })
    .await;
    let mut w1 = env.phone().await;
    w1.send_binary(&ch(1)).await.expect("ch");
    assert_eq!(bin(&mut w1).await, vec![HOST_DOWN]);
    let mut w2 = env.phone().await;
    w2.send_binary(&ch(1)).await.expect("ch");
    assert_eq!(closed(&mut w2).await, 4429);

    let (mut host, _) = env.host(1, [0; 32]).await;
    assert_eq!(bin(&mut w1).await, vec![HOST_UP]);
    let mut pending = Vec::new();
    for _ in 0..2 {
        let mut p = env.phone().await;
        p.send_binary(&ch(1)).await.expect("ch");
        let _ = incoming(&mut host).await;
        pending.push(p);
    }
    let mut third = env.phone().await;
    third.send_binary(&ch(1)).await.expect("ch");
    let conn = incoming(&mut host).await;
    assert_eq!(closed(&mut pending[0]).await, 4429);

    let mut pipe = env
        .owner(&format!("ws/pipe/{}", conn_id_b64(&conn)))
        .await
        .expect("pipe");
    pipe.send_binary(&[2; 1153]).await.expect("sh");
    assert_eq!(bin(&mut third).await, vec![2; 1153]);
    let mut over = env.phone().await;
    over.send_binary(&ch(1)).await.expect("ch");
    assert_eq!(closed(&mut over).await, 4429);
}

#[tokio::test]
async fn overflow_closes_both_with_4507() {
    let env = Env::new(RelayV2Config {
        bridge_buffer_bytes: 256 * 1024,
        ..RelayV2Config::default()
    })
    .await;
    let (mut host, _) = env.host(1, [0; 32]).await;
    let (phone, pipe) = env.bridge(&mut host).await;
    let (mut rx, mut tx) = pipe.into_split();
    let reader = tokio::spawn(async move {
        loop {
            match rx.next().await {
                Ok(WsMsg::Close(c)) => return c,
                Ok(_) => {}
                Err(_) => return hrn_edge_http::CLOSE_ABNORMAL,
            }
        }
    });
    let frame = vec![0x5a; 65_000];
    for _ in 0..4096 {
        if reader.is_finished() || tx.send_binary(&frame).await.is_err() {
            break;
        }
    }
    let code = tokio::time::timeout(T, reader)
        .await
        .expect("pipe close")
        .expect("join");
    assert_eq!(code, 4507);
    let (mut prx, _ptx) = phone.into_split();
    let code = tokio::time::timeout(T, async {
        loop {
            match prx.next().await {
                Ok(WsMsg::Close(c)) => return c,
                Ok(_) => {}
                Err(_) => return hrn_edge_http::CLOSE_ABNORMAL,
            }
        }
    })
    .await
    .expect("phone close");
    assert_eq!(code, 4507);
}

#[tokio::test]
async fn too_large_frame_closes_both_with_4413() {
    let env = Env::new(RelayV2Config::default()).await;
    let (mut host, _) = env.host(1, [0; 32]).await;
    let (mut phone, mut pipe) = env.bridge(&mut host).await;
    phone
        .send_binary(&vec![0; MAX_PIPE_FRAME + 1])
        .await
        .expect("big");
    assert_eq!(closed(&mut phone).await, 4413);
    assert_eq!(closed(&mut pipe).await, 4413);
}

#[tokio::test]
async fn host_replacement_same_and_new_boot() {
    let env = Env::new(RelayV2Config::default()).await;
    let (mut host1, _) = env.host(1, [0; 32]).await;
    let (mut phone, mut pipe) = env.bridge(&mut host1).await;

    let (mut host2, _) = env.host(1, [0; 32]).await;
    assert_eq!(closed(&mut host1).await, 4409);
    phone.send_binary(b"still bridged").await.expect("send");
    assert_eq!(bin(&mut pipe).await, b"still bridged".to_vec());

    let mut pending = env.phone().await;
    pending.send_binary(&ch(1)).await.expect("ch");
    let _ = incoming(&mut host2).await;

    let (mut host3, _) = env.host(2, [0; 32]).await;
    assert_eq!(closed(&mut host2).await, 4409);
    assert_eq!(closed(&mut phone).await, 4502);
    assert_eq!(closed(&mut pipe).await, 4502);
    assert_eq!(closed(&mut pending).await, 4502);
    let (mut phone, _pipe) = env.bridge(&mut host3).await;
    phone.send_text("ping").await.expect("ping");
    assert_eq!(next(&mut phone).await, WsMsg::Text("pong".into()));

    drop(host3);
    let mut late = env.phone().await;
    late.send_binary(&ch(1)).await.expect("ch");
    assert_eq!(bin(&mut late).await, vec![HOST_DOWN]);
}

#[tokio::test]
async fn host_loss_turns_pending_into_waiting() {
    let env = Env::new(RelayV2Config::default()).await;
    let (mut host, _) = env.host(1, [0; 32]).await;
    let mut phone = env.phone().await;
    phone.send_binary(&ch(1)).await.expect("ch");
    let _ = incoming(&mut host).await;
    host.close(1000).await.expect("close");
    assert_eq!(bin(&mut phone).await, vec![HOST_DOWN]);
    let (mut host, _) = env.host(1, [0; 32]).await;
    assert_eq!(bin(&mut phone).await, vec![HOST_UP]);
    phone.send_binary(&ch(4)).await.expect("ch");
    let _ = incoming(&mut host).await;
}

#[tokio::test]
async fn pwa_put_and_serve() {
    let env = Env::new(RelayV2Config::default()).await;
    let gz = b"\x1f\x8b synthetic gzip bytes".to_vec();
    let sha: [u8; 32] = Sha256::digest(&gz).into();
    let (mut host, need) = env.host(1, sha).await;
    assert!(need);
    host.send_binary(
        &ControlFrame::PwaPut {
            pwa_sha256: sha,
            csp: "default-src 'none'".into(),
            gzip: gz.clone(),
        }
        .encode()
        .expect("put"),
    )
    .await
    .expect("send put");
    let http = hrn_edge_http::HttpClient::new().expect("http");
    let url = format!("{}/h/{}/", env.relay.base_url(), env.hid);
    let mut got = None;
    for _ in 0..50 {
        let r = http.get(&url, &[], T, 1 << 20).await.expect("get");
        if r.status == http::StatusCode::OK {
            got = Some(r);
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let r = got.expect("pwa served");
    assert_eq!(
        r.headers
            .get("content-security-policy")
            .and_then(|v| v.to_str().ok()),
        Some("default-src 'none'")
    );
    assert_eq!(
        r.headers
            .get("content-encoding")
            .and_then(|v| v.to_str().ok()),
        Some("gzip")
    );
    assert_eq!(r.body.as_ref(), gz.as_slice());

    let (_host2, need) = env.host(1, sha).await;
    assert!(!need);
    let (mut host3, need) = env.host(1, [1; 32]).await;
    assert!(need);
    host3
        .send_binary(
            &ControlFrame::PwaPut {
                pwa_sha256: [1; 32],
                csp: String::new(),
                gzip: gz,
            }
            .encode()
            .expect("put"),
        )
        .await
        .expect("send");
    assert_eq!(closed(&mut host3).await, 4400);
}

#[tokio::test]
async fn per_ip_sockets_with_and_without_trust_proxy() {
    let limits = IpLimits {
        sockets_per_ip: 1,
        ..IpLimits::default()
    };
    let env = Env::new(RelayV2Config {
        ip: limits.clone(),
        ..RelayV2Config::default()
    })
    .await;
    let _a = env
        .phone_from(&[("X-Forwarded-For", "198.51.100.1")])
        .await
        .expect("first");
    let err = env
        .phone_from(&[("X-Forwarded-For", "198.51.100.2")])
        .await
        .err()
        .expect("same peer ip without --trust-proxy");
    assert_eq!(err.code(), "provider");

    let env = Env::new(RelayV2Config {
        ip: limits,
        trust_proxy: true,
        ..RelayV2Config::default()
    })
    .await;
    let _a = env
        .phone_from(&[("X-Forwarded-For", "198.51.100.1")])
        .await
        .expect("first");
    let _b = env
        .phone_from(&[("X-Forwarded-For", "198.51.100.2")])
        .await
        .expect("different forwarded ip");
    let err = env
        .phone_from(&[("X-Forwarded-For", "198.51.100.1")])
        .await
        .err()
        .expect("same forwarded ip");
    assert_eq!(err.code(), "provider");
}

#[tokio::test]
async fn idle_bridge_closes_with_1000() {
    let env = Env::new(RelayV2Config {
        idle_timeout: Duration::from_millis(1500),
        ..RelayV2Config::default()
    })
    .await;
    let (mut host, _) = env.host(1, [0; 32]).await;
    let (mut phone, mut pipe) = env.bridge(&mut host).await;
    assert_eq!(closed(&mut phone).await, 1000);
    assert_eq!(closed(&mut pipe).await, 1000);
}

#[test]
fn partner_code_mapping() {
    assert_eq!(bridge_partner_code(1000), 1000);
    assert_eq!(bridge_partner_code(1006), 4410);
    assert_eq!(bridge_partner_code(4403), 4410);
}

#[tokio::test]
async fn pwa_worker_and_icons_are_served_under_the_hid_path() {
    let env = Env::new(RelayV2Config::default()).await;
    let http = hrn_edge_http::HttpClient::new().expect("http");
    let base = format!("{}/h/{}/", env.relay.base_url(), env.hid);
    let sw = http
        .get(&format!("{base}sw.js"), &[], T, 1 << 20)
        .await
        .expect("sw");
    assert_eq!(sw.status, http::StatusCode::OK);
    assert_eq!(
        sw.headers.get("content-type").and_then(|v| v.to_str().ok()),
        Some("text/javascript; charset=utf-8")
    );
    assert_eq!(
        sw.body.as_ref(),
        crate::mobile_web::mobile_sw_js().as_bytes()
    );
    for icon in [
        "icons/icon-192.png",
        "icons/icon-512.png",
        "icons/maskable-512.png",
        "apple-touch-icon.png",
    ] {
        let r = http
            .get(&format!("{base}{icon}"), &[], T, 1 << 20)
            .await
            .expect("icon");
        assert_eq!(r.status, http::StatusCode::OK, "{icon}");
        assert_eq!(
            r.headers.get("content-type").and_then(|v| v.to_str().ok()),
            Some("image/png"),
            "{icon}"
        );
    }
    let bad = http
        .get(&format!("{base}icons/other.png"), &[], T, 1 << 20)
        .await
        .expect("other");
    assert_eq!(bad.status, http::StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn waiting_phone_that_sends_again_before_host_up_is_closed_4400() {
    let env = Env::new(RelayV2Config::default()).await;
    let mut phone = env.phone().await;
    phone.send_binary(&ch(1)).await.expect("ch");
    assert_eq!(bin(&mut phone).await, vec![HOST_DOWN]);
    phone.send_text("ping").await.expect("ping");
    assert_eq!(next(&mut phone).await, WsMsg::Text("pong".into()));
    phone.send_binary(&ch(2)).await.expect("second ch");
    assert_eq!(closed(&mut phone).await, 4400);
}

/// Raw upgrade, so the test can send a frame the reader fails on and then keep the socket open.
async fn raw_phone(env: &Env) -> tokio::net::TcpStream {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut s = tokio::net::TcpStream::connect(env.relay.addr())
        .await
        .expect("connect");
    let req = format!(
        "GET /h/{}/ws/c HTTP/1.1\r\nHost: {}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n",
        env.hid,
        env.relay.addr()
    );
    s.write_all(req.as_bytes()).await.expect("request");
    let mut head = Vec::new();
    let mut b = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        let n = tokio::time::timeout(T, s.read(&mut b))
            .await
            .expect("head")
            .expect("read");
        assert_eq!(n, 1, "eof in response head");
        head.push(b[0]);
    }
    assert!(
        head.starts_with(b"HTTP/1.1 101"),
        "{}",
        String::from_utf8_lossy(&head)
    );
    s
}

#[tokio::test]
async fn a_read_error_after_a_relay_close_releases_the_socket_at_once() {
    use tokio::io::AsyncWriteExt;
    let env = Env::new(RelayV2Config {
        ip: IpLimits {
            sockets_per_ip: 1,
            upgrade_burst: 64,
            ..IpLimits::default()
        },
        ..RelayV2Config::default()
    })
    .await;
    let mut s = raw_phone(&env).await;
    // Masked text frame "x": a protocol error, so the relay closes with 4400 and reads on.
    s.write_all(&[0x81, 0x81, 0, 0, 0, 0, b'x'])
        .await
        .expect("text");
    tokio::time::sleep(Duration::from_millis(300)).await;
    // Closing with the close frame unread resets the connection; the relay's reads then fail.
    drop(s);

    let start = Instant::now();
    loop {
        if env.phone_from(&[]).await.is_ok() {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "socket slot still held after a read error"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn forwarded_for_from_a_trusted_proxy_cidr() {
    let limits = IpLimits {
        sockets_per_ip: 1,
        ..IpLimits::default()
    };
    let env = Env::new(RelayV2Config {
        ip: limits,
        trusted_proxy_cidrs: vec!["127.0.0.0/8".parse().expect("cidr")],
        ..RelayV2Config::default()
    })
    .await;
    let _a = env
        .phone_from(&[("X-Forwarded-For", "198.51.100.1")])
        .await
        .expect("first");
    let _b = env
        .phone_from(&[("X-Forwarded-For", "198.51.100.2")])
        .await
        .expect("different forwarded ip");
    let _c = env
        .phone_from(&[("X-Forwarded-For", "2001:db8:1:2::1")])
        .await
        .expect("v6");
    let err = env
        .phone_from(&[("X-Forwarded-For", "2001:db8:1:2::2")])
        .await
        .err()
        .expect("same /64");
    assert_eq!(err.code(), "provider");
}
