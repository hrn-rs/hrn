//! In-process relay e2e: a real relay v2 server, daemons with the relay client, and a phone
//! built on the same e2ee crate the phone core uses.

use super::*;
use crate::mobile_web_auth::{MobileRole, PairingStore};
use crate::relay::v2::RelayV2Config;
use crate::relay::{RelayConfig, RelayHandle};
use crate::remote_admin::{
    CreatePairingRequest, DecidePairingRequest, PairingDto, RemoteConfigDto, RemoteController,
};
use crate::remote_e2ee::devices::DeviceRegistry;
use crate::tunnel::tests::{Backend, TestMux, crand};
use hrn_edge_e2ee::record::kind;
use hrn_edge_e2ee::relay_wire::{HOST_DOWN, HOST_UP};
use hrn_edge_e2ee::{ClientHs, ClientSecret, Mode, Opener, Record, Sealer};
use hrn_edge_http::connect_ws_client;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::io::Read as _;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

const TOKEN: &str = "kHyLvWvaJEWdbcgQx68L-o9Y6GiONPNDdlEo0K_phrs";
const T: Duration = Duration::from_secs(10);

async fn relay() -> RelayHandle {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    crate::relay::serve(
        listener,
        RelayConfig {
            v2: RelayV2Config {
                op_token: Some(Arc::from(TOKEN)),
                ..RelayV2Config::default()
            },
            ..RelayConfig::default()
        },
    )
    .await
    .expect("relay")
}

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        static N: AtomicU32 = AtomicU32::new(0);
        let dir = std::env::temp_dir().join(format!(
            "hrn-relay-client-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("scratch");
        Self(dir)
    }

    fn store(&self) -> PathBuf {
        self.0.join("remote-e2ee.bin")
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn config(origin: &str, token: Option<&str>) -> RemoteConfigDto {
    RemoteConfigDto {
        enabled: true,
        bind: "loopback".to_owned(),
        legacy_bearer: Some(false),
        relay_url: Some(origin.to_owned()),
        relay_token: token.map(str::to_owned),
        ..RemoteConfigDto::default()
    }
}

/// A daemon over the sealed store at `store`, started the way `remote_daemon::start` does.
async fn daemon(store: &std::path::Path, cfg: RemoteConfigDto) -> Arc<RemoteController> {
    let devices = DeviceRegistry::open(store).expect("store");
    let ctrl = RemoteController::with_devices(
        Arc::new(Backend(TestMux::new())),
        (Arc::new(PairingStore::new()), Arc::new(devices)),
        "SHA256:00ff".to_owned(),
        RemoteConfigDto {
            relay_token: None,
            ..cfg.clone()
        },
        Box::new(|_| Ok(())),
    );
    let status = ctrl.start().await;
    assert!(status.error.is_none(), "{status:?}");
    if cfg.relay_token.is_some() {
        // The token only arrives through PUT /v1/remote/config, as from the desk.
        ctrl.update(cfg).await.expect("relay token");
    }
    ctrl
}

async fn relay_state(ctrl: &RemoteController, want: &str) -> Value {
    let deadline = Instant::now() + T;
    loop {
        let relay = ctrl.status().await.relay.expect("relay status");
        if relay.state == want {
            return serde_json::to_value(relay).expect("json");
        }
        assert!(Instant::now() < deadline, "relay stuck at {relay:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// `ws://relay/h/<hid>/ws/c` from a pair link.
fn phone_url(pair_url: &str) -> String {
    let base = pair_url.split('#').next().expect("base");
    format!("{}ws/c", base.replacen("http://", "ws://", 1))
}

// ---------------------------------------------------------------------------------------------
// Phone

struct Phone {
    ws: WsClient,
    sealer: Sealer,
    opener: Opener,
    k_sas: Option<[u8; 32]>,
    /// When the relay said `HOST_UP`, if it had to.
    host_up: Option<Instant>,
}

async fn msg(ws: &mut WsClient) -> WsMsg {
    tokio::time::timeout(T, ws.next())
        .await
        .expect("relay timeout")
        .unwrap_or(WsMsg::Close(CLOSE_ABNORMAL))
}

/// CH -> SH -> CF on `url`, riding out `HOST_DOWN` with a fresh CH after `HOST_UP`.
async fn connect(url: &str, mode: Mode, secret: &[u8]) -> std::result::Result<Phone, u16> {
    let secret = ClientSecret::from_slice(mode, secret).expect("secret");
    let mut ws = connect_ws_client(url, &[], T, 1 << 20)
        .await
        .expect("phone socket");
    let mut host_up = None;
    let (mut hs, ch) = ClientHs::start(&secret, &crand());
    ws.send_binary(&ch).await.expect("ch");
    let sh = loop {
        match msg(&mut ws).await {
            WsMsg::Binary(b) if b == [HOST_DOWN] => {}
            WsMsg::Binary(b) if b == [HOST_UP] => {
                host_up = Some(Instant::now());
                let (next, ch) = ClientHs::start(&secret, &crand());
                hs = next;
                ws.send_binary(&ch).await.expect("fresh ch");
            }
            WsMsg::Binary(sh) => break sh,
            WsMsg::Close(code) => return Err(code),
            WsMsg::Text(_) | WsMsg::Ping(_) | WsMsg::Pong(_) => {}
        }
    };
    let (cf, keys) = hs.finish(&sh).expect("finish");
    ws.send_binary(&cf).await.expect("cf");
    let (sealer, opener) = keys.client_records();
    Ok(Phone {
        ws,
        sealer,
        opener,
        k_sas: keys.k_sas.as_ref().map(|k| **k),
        host_up,
    })
}

impl Phone {
    async fn send(&mut self, kind: u8, stream: u32, payload: &[u8]) {
        let frame = self.sealer.seal(kind, stream, payload).expect("seal");
        self.ws.send_binary(&frame).await.expect("send");
    }

    async fn rec(&mut self) -> Record {
        loop {
            match msg(&mut self.ws).await {
                WsMsg::Binary(b) => return self.opener.open(&b).expect("open"),
                WsMsg::Close(code) => panic!("closed with {code}"),
                WsMsg::Text(_) | WsMsg::Ping(_) | WsMsg::Pong(_) => {}
            }
        }
    }

    async fn closed(&mut self) -> u16 {
        loop {
            if let WsMsg::Close(code) = msg(&mut self.ws).await {
                return code;
            }
        }
    }

    async fn json(&mut self, want: u8) -> Value {
        let r = self.rec().await;
        assert_eq!(r.kind, want, "{}", String::from_utf8_lossy(&r.payload));
        serde_json::from_slice(&r.payload).expect("json")
    }

    async fn get(&mut self, stream: u32, path: &str) -> (u16, Value) {
        let head = json!({"m": "GET", "p": path, "h": {}});
        self.send(kind::REQ, stream, head.to_string().as_bytes())
            .await;
        self.send(kind::REQ_END, stream, &[]).await;
        let mut status = 0;
        let mut body = Vec::new();
        loop {
            let r = self.rec().await;
            match r.kind {
                kind::RES_HEAD => {
                    let h: Value = serde_json::from_slice(&r.payload).expect("head");
                    status = h["s"]
                        .as_u64()
                        .and_then(|s| u16::try_from(s).ok())
                        .expect("s");
                }
                kind::RES_DATA => body.extend_from_slice(&r.payload),
                kind::RES_END => break,
                kind::RES_ERR => panic!("{}", String::from_utf8_lossy(&r.payload)),
                _ => {}
            }
        }
        (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
    }
}

/// Pairing through the relay up to GRANT, with the desk allowing it.
async fn pair(ctrl: &RemoteController, p: &PairingDto) -> (String, [u8; 32]) {
    let secret = hrn_edge_e2ee::pairing::parse_pair_url(&p.url)
        .expect("pair link")
        .pair_secret;
    let mut phone = connect(&phone_url(&p.url), Mode::Pairing, &secret)
        .await
        .expect("pairing handshake");
    assert_eq!(phone.json(kind::SESSION).await["pairing"], true);
    let mut n_c = [0u8; 16];
    getrandom::getrandom(&mut n_c).expect("rng");
    let commit = hrn_edge_e2ee::pairing::commit(&n_c);
    let hello =
        json!({"label": "iPhone - Safari", "platform": "ios-pwa", "commit": b64::encode(&commit)});
    phone
        .send(kind::HELLO, 0, hello.to_string().as_bytes())
        .await;
    let nonce = phone.json(kind::PAIR_NONCE).await;
    let n_h: [u8; 16] = b64::decode_array(nonce["n_h"].as_str().expect("n_h")).expect("b64");
    let reveal = json!({ "n_c": b64::encode(&n_c) });
    phone
        .send(kind::PAIR_REVEAL, 0, reveal.to_string().as_bytes())
        .await;
    assert_eq!(
        phone.json(kind::PAIR_STATE).await,
        json!({"state": "confirm"})
    );
    let code = hrn_edge_e2ee::pairing::sas(&phone.k_sas.expect("k_sas"), &n_c, &n_h);

    let st = ctrl.pairing_status(&p.id, T, None).await.expect("known");
    let req = st.request.expect("request");
    assert_eq!(req.code, format!("{code:06}"));
    let decided = ctrl
        .decide_pairing(
            &p.id,
            &DecidePairingRequest {
                req_id: req.req_id,
                allow: true,
            },
        )
        .await
        .expect("decide");
    assert_eq!(decided, "granted");
    let grant = phone.json(kind::GRANT).await;
    assert_eq!(
        phone.closed().await,
        close::NORMAL,
        "1000 crosses the bridge"
    );
    let relay_route = grant["routes"]["routes"]
        .as_array()
        .expect("routes")
        .iter()
        .find(|r| r["k"] == "relay")
        .cloned()
        .expect("relay route in GRANT");
    assert_eq!(relay_route["url"], phone_url(&p.url).as_str());
    (
        grant["dev_id"].as_str().expect("dev").to_owned(),
        b64::decode_array(grant["psk"].as_str().expect("psk")).expect("psk"),
    )
}

async fn http_get(addr: std::net::SocketAddr, path: &str) -> (String, Vec<u8>) {
    let mut tcp = tokio::net::TcpStream::connect(addr).await.expect("connect");
    let req = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    tcp.write_all(req.as_bytes()).await.expect("write");
    let mut raw = Vec::new();
    tcp.read_to_end(&mut raw).await.expect("read");
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("head end");
    let head = String::from_utf8_lossy(raw.get(..split).unwrap_or_default()).to_lowercase();
    (head, raw.get(split + 4..).unwrap_or_default().to_vec())
}

// ---------------------------------------------------------------------------------------------
// Acceptance

#[tokio::test]
async fn phone_pairs_through_the_relay_and_resumes_after_a_daemon_restart() {
    let relay = relay().await;
    let origin = relay.base_url();
    let scratch = Scratch::new();
    let a = daemon(&scratch.store(), config(&origin, Some(TOKEN))).await;
    let connected = relay_state(&a, "connected").await;
    assert_eq!(connected, json!({"url": origin, "state": "connected"}));

    // The relay serves the daemon's own PWA, uploaded after READY{need_pwa}.
    let p = a
        .create_pairing(&CreatePairingRequest {
            role: Some(MobileRole::Control),
            ttl_secs: None,
        })
        .await
        .expect("pairing");
    assert_eq!(p.route, "relay");
    let page = p.url.split('#').next().expect("base");
    let page_path = page.strip_prefix(&origin).expect("relay link");
    let (head, body) = http_get(relay.addr(), page_path).await;
    assert!(head.starts_with("http/1.1 200"), "{head}");
    assert!(head.contains("content-encoding: gzip"), "{head}");
    assert!(head.contains(&format!(
        "content-security-policy: {}",
        crate::mobile_web::mobile_pwa_csp().to_lowercase()
    )));
    assert_eq!(body, pwa_bundle().gzip);

    // Pair, then the paired re-handshake, both through the relay.
    let (dev_id, psk) = pair(&a, &p).await;
    let url = phone_url(&p.url);
    let mut phone = connect(&url, Mode::Paired, &psk).await.expect("paired");
    let session = phone.json(kind::SESSION).await;
    assert_eq!(session["dev_id"], dev_id.as_str());
    assert_eq!(session["pwa"], crate::mobile_web::mobile_pwa_build());
    let routes = phone.json(kind::ROUTES).await;
    assert!(
        routes["routes"]
            .as_array()
            .expect("routes")
            .iter()
            .any(|r| r["url"] == url.as_str())
    );
    let (s, me) = phone.get(1, "/api/me").await;
    assert_eq!(s, 200);
    assert_eq!(me["device_id"], dev_id.as_str());
    assert_eq!(a.devices()[0].last_route.as_deref(), Some("relay"));

    // Daemon restart: the old bridge ends, the phone waits on HOST_DOWN, and resumes on HOST_UP.
    a.shutdown().await;
    drop(a);
    let code = phone.closed().await;
    assert!(code == 4410 || code == 4502, "bridge closed with {code}");
    let resume = tokio::spawn({
        let url = url.clone();
        async move { connect(&url, Mode::Paired, &psk).await }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let b = daemon(&scratch.store(), config(&origin, None)).await;
    let mut phone = resume.await.expect("join").expect("resumed");
    let host_up = phone.host_up.expect("phone waited for HOST_UP");
    let session = phone.json(kind::SESSION).await;
    let resumed_in = host_up.elapsed();
    assert_eq!(session["dev_id"], dev_id.as_str());
    assert!(
        resumed_in < Duration::from_secs(1),
        "resumed {resumed_in:?} after HOST_UP"
    );
    let (s, me) = phone.get(1, "/api/me").await;
    assert_eq!(s, 200);
    assert_eq!(me["device_id"], dev_id.as_str());
    assert_eq!(relay_state(&b, "connected").await["state"], "connected");
    b.shutdown().await;
    relay.shutdown().await;
}

#[tokio::test]
async fn host_rejects_reach_the_phone_as_close_codes() {
    let relay = relay().await;
    let origin = relay.base_url();
    let scratch = Scratch::new();
    let d = daemon(&scratch.store(), config(&origin, Some(TOKEN))).await;
    relay_state(&d, "connected").await;
    let p = d
        .create_pairing(&CreatePairingRequest::default())
        .await
        .expect("pairing");
    let url = phone_url(&p.url);

    let unknown = connect(&url, Mode::Paired, &[9; 32]).await;
    assert!(matches!(unknown, Err(4403)), "UNKNOWN_KEY");

    let secret = ClientSecret::from_slice(Mode::Pairing, &[1; 16]).expect("secret");
    let (_hs, ch) = ClientHs::start(&secret, &crand());
    let mut bad = ch.clone();
    bad[1] = 2;
    let mut ws = connect_ws_client(&url, &[], T, 1 << 20).await.expect("ws");
    ws.send_binary(&bad).await.expect("send");
    assert_eq!(close_code(&mut ws).await, 4426, "VERSION");

    // A replayed CH: the first one matched (and stays pending), the copy is a DUPLICATE.
    let pairing = hrn_edge_e2ee::pairing::parse_pair_url(&p.url)
        .expect("link")
        .pair_secret;
    let secret = ClientSecret::from_slice(Mode::Pairing, &pairing).expect("secret");
    let (_hs, ch) = ClientHs::start(&secret, &crand());
    let mut first = connect_ws_client(&url, &[], T, 1 << 20).await.expect("ws");
    first.send_binary(&ch).await.expect("send");
    match msg(&mut first).await {
        WsMsg::Binary(sh) => assert_eq!(sh.len(), hrn_edge_e2ee::suite::SH_LEN),
        other => panic!("SH expected, got {other:?}"),
    }
    let mut copy = connect_ws_client(&url, &[], T, 1 << 20).await.expect("ws");
    copy.send_binary(&ch).await.expect("send");
    assert_eq!(close_code(&mut copy).await, 4409, "DUPLICATE");
    d.shutdown().await;
    relay.shutdown().await;
}

async fn close_code(ws: &mut WsClient) -> u16 {
    loop {
        if let WsMsg::Close(code) = msg(ws).await {
            return code;
        }
    }
}

#[tokio::test]
async fn bad_token_reports_relay_auth_and_revoke_all_moves_the_room() {
    let relay = relay().await;
    let origin = relay.base_url();
    let scratch = Scratch::new();
    let wrong = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    let d = daemon(&scratch.store(), config(&origin, Some(wrong))).await;
    let err = relay_state(&d, "error").await;
    assert_eq!(
        err["error"], "relay_not_found",
        "a foreign token fails the hid MAC first"
    );
    let status = d.update(config(&origin, Some(TOKEN))).await.expect("token");
    assert!(status.relay.is_some());
    relay_state(&d, "connected").await;
    let s = d.status().await;
    let echoed = serde_json::to_string(&s).expect("json");
    assert!(!echoed.contains(TOKEN), "token is write-only");

    let before = d
        .create_pairing(&CreatePairingRequest::default())
        .await
        .expect("pairing");
    d.revoke_all().await.expect("revoke all");
    relay_state(&d, "connected").await;
    let after = d
        .create_pairing(&CreatePairingRequest::default())
        .await
        .expect("pairing");
    assert_ne!(phone_url(&before.url), phone_url(&after.url), "new hid");
    let secret = hrn_edge_e2ee::pairing::parse_pair_url(&after.url)
        .expect("link")
        .pair_secret;
    let mut phone = connect(&phone_url(&after.url), Mode::Pairing, &secret)
        .await
        .expect("the client serves the new room");
    assert!(phone.host_up.is_none());
    assert_eq!(phone.json(kind::SESSION).await["pairing"], true);

    let off = d
        .update(RemoteConfigDto {
            relay_url: Some(String::new()),
            ..config(&origin, None)
        })
        .await
        .expect("relay off");
    assert_eq!(
        serde_json::to_value(off.relay).expect("json"),
        json!({"url": null, "state": "off"})
    );
    d.shutdown().await;
    relay.shutdown().await;
}

#[test]
fn pwa_bundle_is_gzip_of_the_page_and_fits_one_control_frame() {
    let b = pwa_bundle();
    assert_eq!(b.gzip.get(..2), Some(&[0x1f, 0x8b][..]));
    let mut out = String::new();
    flate2::read::GzDecoder::new(b.gzip)
        .read_to_string(&mut out)
        .expect("gunzip");
    assert_eq!(out, crate::mobile_web::mobile_pwa_html());
    let sha: [u8; 32] = Sha256::digest(b.gzip).into();
    assert_eq!(sha, b.sha256);
    let put = ControlFrame::PwaPut {
        pwa_sha256: b.sha256,
        csp: b.csp.to_owned(),
        gzip: b.gzip.to_vec(),
    };
    assert!(put.encode().expect("encode").len() <= MAX_CONTROL_FRAME);
}

#[test]
fn reject_reasons_follow_the_close_codes() {
    for reason in [
        RejectReason::UnknownKey,
        RejectReason::BadKey,
        RejectReason::Busy,
        RejectReason::Version,
        RejectReason::Duplicate,
    ] {
        assert_eq!(reject_reason(reason.close_code()), reason);
    }
    assert_eq!(reject_reason(close::TIMEOUT), RejectReason::Busy);
}

#[test]
fn backoff_stays_within_the_jittered_schedule() {
    for (i, secs) in BACKOFF_SECS.iter().enumerate() {
        let d = backoff(i).as_millis();
        let base = u128::from(*secs) * 1000;
        assert!(d >= base * 8 / 10 && d <= base * 12 / 10, "{i}: {d}");
    }
    assert!(backoff(99) <= Duration::from_secs(36));
}

fn test_dialer() -> Dialer {
    RelayTarget {
        origin: "http://127.0.0.1:9".to_owned(),
        op_token: TOKEN.to_owned(),
        relay_key: Zeroizing::new([3; 32]),
    }
    .dialer()
}

#[test]
fn peer_limiter_bursts_refills_and_stays_bounded() {
    let mut l = PeerLimiter::default();
    let now = Instant::now();
    for _ in 0..10 {
        assert!(l.admit([1; 8], now));
    }
    assert!(!l.admit([1; 8], now), "burst spent");
    assert!(l.admit([2; 8], now), "other peers unaffected");
    assert!(
        l.admit([1; 8], now + Duration::from_secs(3)),
        "one refilled"
    );
    assert!(!l.admit([1; 8], now + Duration::from_secs(3)));
    for i in 0..u32::try_from(MAX_PEERS + 50).expect("small") {
        let mut p = [0u8; 8];
        p[..4].copy_from_slice(&i.to_be_bytes());
        p[7] = 9;
        l.admit(p, now + Duration::from_secs(10));
    }
    assert_eq!(l.peers.len(), MAX_PEERS);
}

#[tokio::test]
async fn pending_handshakes_are_capped_and_freed_on_close() {
    let dialer = Arc::new(test_dialer());
    let mut slots: Vec<_> = (0..MAX_PENDING)
        .map(|i| {
            let peer = [u8::try_from(i).expect("small"); 8];
            dialer.admit(peer).expect("slot")
        })
        .collect();
    assert!(dialer.admit([0xee; 8]).is_none(), "all slots taken");

    let (reject, mut rejected) = mpsc::channel(4);
    let pipe = RelayPipe {
        ch: vec![1],
        conn_id: [5; CONN_ID_LEN],
        dialer: Arc::clone(&dialer),
        reject,
        slot: slots.pop(),
    };
    let (_source, mut sink) = pipe.split();
    assert!(dialer.admit([0xee; 8]).is_none());
    sink.close(close::REJECTED).await;
    assert!(matches!(
        rejected.recv().await,
        Some(ControlFrame::Reject {
            conn_id: [5, ..],
            reason: RejectReason::UnknownKey
        })
    ));
    assert!(dialer.admit([0xee; 8]).is_some(), "closing frees the slot");
}

#[tokio::test]
async fn incoming_flood_from_one_peer_is_rejected_busy() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let relay = crate::relay::serve(
        listener,
        RelayConfig {
            v2: RelayV2Config {
                op_token: Some(Arc::from(TOKEN)),
                ip: crate::relay::v2::IpLimits {
                    upgrades_per_min: 600,
                    upgrade_burst: 100,
                    sockets_per_ip: 100,
                    rejects_per_min: 100,
                    ..crate::relay::v2::IpLimits::default()
                },
                ..RelayV2Config::default()
            },
            ..RelayConfig::default()
        },
    )
    .await
    .expect("relay");
    let scratch = Scratch::new();
    let d = daemon(&scratch.store(), config(&relay.base_url(), Some(TOKEN))).await;
    relay_state(&d, "connected").await;
    let p = d
        .create_pairing(&CreatePairingRequest::default())
        .await
        .expect("pairing");
    let url = phone_url(&p.url);
    let busy = RejectReason::Busy.close_code();
    let mut codes = Vec::new();
    for _ in 0..12 {
        codes.push(
            connect(&url, Mode::Paired, &[9; 32])
                .await
                .err()
                .expect("refused"),
        );
    }
    assert!(codes[..10].iter().all(|c| *c == 4403), "{codes:?}");
    assert!(codes[10..].iter().all(|c| *c == busy), "{codes:?}");
    d.shutdown().await;
    relay.shutdown().await;
}
