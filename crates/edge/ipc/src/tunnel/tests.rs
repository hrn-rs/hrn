//! Tunnel sessions against a real `/ws/c` listener, driven by an e2ee client built on the same
//! crate the phone core uses.

use super::pipe::close;
use super::*;
use crate::mobile_web::{MobileHostInfo, MobileWebBackend};
use crate::mobile_web_auth::{MobileRole, PairingStore};
use crate::mux_protocol::{
    CreateTabRequest, HookIngestBody, MuxBackend, MuxEventEnvelope, MuxPtyAttachment,
    PaneSnapshotDto, PtyInputRequest, SendPromptRequest, SendPromptResponse, SubBatchRequest,
    SubResultDto, SubSpawnRequest, SubWaitRequest, SubagentPaneDto, TabCancelRequest, TabDto,
    TabEvent, TabEventEnvelope, TabEventsAttachment, TabMutationOutcome,
};
use crate::remote_admin::{
    CreatePairingRequest, DecidePairingRequest, PairingDto, RemoteConfigDto, RemoteController,
};
use hrn_edge_e2ee::record::kind;
use hrn_edge_e2ee::{ClientHs, ClientRand, ClientSecret, Mode, Opener, Record, Sealer, b64};
use hrn_edge_http::{WsCodec, WsCodecReader, WsCodecWriter, WsOpcode};
use hrn_kernel::{BoxFuture, HrnError, Result};
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, ReadHalf, WriteHalf};
use tokio::net::TcpStream;
use tokio::sync::broadcast;

const T: Duration = Duration::from_secs(10);
const BIG: usize = 5 * 1024 * 1024;

// ---------------------------------------------------------------------------------------------
// Mock mux backend

pub(super) struct TestMux {
    events: Mutex<Vec<TabEventEnvelope>>,
    live: broadcast::Sender<TabEventEnvelope>,
    prompts: Mutex<Vec<SendPromptRequest>>,
    pty_input: Mutex<Vec<Vec<u8>>>,
    pty_out: broadcast::Sender<Vec<u8>>,
}

impl TestMux {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            events: Mutex::new(Vec::new()),
            live: broadcast::channel(64).0,
            prompts: Mutex::new(Vec::new()),
            pty_input: Mutex::new(Vec::new()),
            pty_out: broadcast::channel(16).0,
        })
    }

    pub(super) fn push_event(&self, seq: u64) {
        let env = TabEventEnvelope {
            tab_id: "t1".to_owned(),
            seq,
            generation: 0,
            timestamp_ms: seq,
            turn_id: None,
            step_id: None,
            sub_id: None,
            event: TabEvent::TurnStart {
                turn_id: format!("turn-{seq}"),
                user_text: format!("prompt {seq}"),
                client_msg_id: None,
            },
        };
        self.events.lock().expect("lock").push(env.clone());
        let _ = self.live.send(env);
    }
}

fn unsupported<T: Send + 'static>() -> BoxFuture<Result<T>> {
    Box::pin(async { Err(HrnError::NotFound("not in this mock".to_owned())) })
}

impl MuxBackend for TestMux {
    fn list_tabs(&self) -> BoxFuture<Result<Vec<TabDto>>> {
        Box::pin(async { Ok(Vec::new()) })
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
        req: SendPromptRequest,
    ) -> BoxFuture<Result<SendPromptResponse>> {
        self.prompts.lock().expect("lock").push(req);
        Box::pin(async {
            Ok(SendPromptResponse {
                ok: true,
                delivery: crate::mux_protocol::PromptDelivery::default(),
                queued: None,
                position: None,
            })
        })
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
    fn pane_snapshot(&self, pane_id: String) -> BoxFuture<Result<PaneSnapshotDto>> {
        let screen_text = if pane_id == "big" {
            "x".repeat(BIG)
        } else {
            "small".to_owned()
        };
        Box::pin(async move {
            Ok(PaneSnapshotDto {
                pane_id,
                cols: 80,
                rows: 24,
                cursor_row: 0,
                cursor_col: 0,
                alive: true,
                screen_text,
                state_ansi_base64: String::new(),
            })
        })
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
        _req: crate::mux_protocol::TabApproveRequest,
    ) -> BoxFuture<Result<TabMutationOutcome>> {
        Box::pin(async { Ok(TabMutationOutcome::Applied) })
    }
    fn cancel_tab_turn(
        &self,
        _tab_id: String,
        _req: TabCancelRequest,
    ) -> BoxFuture<Result<TabMutationOutcome>> {
        Box::pin(async { Ok(TabMutationOutcome::Noop) })
    }
    fn subscribe_tab_events(
        &self,
        tab_id: String,
        after_seq: u64,
    ) -> BoxFuture<Result<TabEventsAttachment>> {
        let live_rx = self.live.subscribe();
        let replay: Vec<TabEventEnvelope> = self
            .events
            .lock()
            .expect("lock")
            .iter()
            .filter(|e| e.tab_id == tab_id && e.seq > after_seq)
            .cloned()
            .collect();
        Box::pin(async move { Ok(TabEventsAttachment { replay, live_rx }) })
    }
}

pub(super) struct Backend(pub(super) Arc<TestMux>);

impl MobileWebBackend for Backend {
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

impl crate::server::DaemonBackend for Backend {
    fn list_sessions(&self) -> BoxFuture<Result<Vec<crate::protocol::SessionSummaryDto>>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn create_session(
        &self,
        _req: crate::protocol::CreateSessionRequest,
    ) -> BoxFuture<Result<crate::protocol::SessionSummaryDto>> {
        unsupported()
    }
    fn start_turn(
        &self,
        _id: String,
        _req: crate::protocol::StartTurnRequest,
    ) -> BoxFuture<Result<()>> {
        unsupported()
    }
    fn steer(&self, _id: String, _text: String) -> BoxFuture<Result<()>> {
        unsupported()
    }
    fn interrupt(&self, _id: String) -> BoxFuture<Result<()>> {
        unsupported()
    }
    fn approve(&self, _id: String, _req: crate::protocol::ApproveRequest) -> BoxFuture<Result<()>> {
        unsupported()
    }
    fn subscribe(
        &self,
        _id: String,
    ) -> BoxFuture<Result<broadcast::Receiver<crate::protocol::DaemonEvent>>> {
        unsupported()
    }
}

struct Daemon {
    ctrl: Arc<RemoteController>,
    mux: Arc<TestMux>,
    addr: SocketAddr,
}

async fn daemon() -> Daemon {
    let mux = TestMux::new();
    let ctrl = RemoteController::new(
        Arc::new(Backend(Arc::clone(&mux))),
        Arc::new(PairingStore::new()),
        "SHA256:00ff".to_owned(),
        RemoteConfigDto::default(),
        Box::new(|_| Ok(())),
    );
    let status = ctrl
        .update(RemoteConfigDto {
            enabled: true,
            bind: "loopback".to_owned(),
            legacy_bearer: Some(false),
            ..RemoteConfigDto::default()
        })
        .await
        .expect("enable");
    let addr = status.bound.expect("bound").parse().expect("addr");
    Daemon { ctrl, mux, addr }
}

impl Daemon {
    async fn pairing(&self, role: MobileRole) -> PairingDto {
        self.ctrl
            .create_pairing(&CreatePairingRequest {
                role: Some(role),
                ttl_secs: None,
            })
            .await
            .expect("pairing")
    }
}

// ---------------------------------------------------------------------------------------------
// e2ee test client

type Rd = WsCodecReader<ReadHalf<TcpStream>>;
type Wr = WsCodecWriter<WriteHalf<TcpStream>>;

enum Ev {
    Rec(Record),
    Closed(Option<u16>),
}

async fn ws_open(addr: SocketAddr) -> (Rd, Wr) {
    let mut tcp = TcpStream::connect(addr).await.expect("connect");
    let req = format!(
        "GET /ws/c HTTP/1.1\r\nHost: {addr}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
    );
    tcp.write_all(req.as_bytes()).await.expect("write");
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        tcp.read_exact(&mut byte).await.expect("read head");
        head.push(byte[0]);
    }
    assert!(
        head.starts_with(b"HTTP/1.1 101"),
        "{}",
        String::from_utf8_lossy(&head)
    );
    WsCodec::client(tcp, Vec::new()).into_split()
}

async fn next_frame(rd: &mut Rd) -> std::result::Result<Vec<u8>, Option<u16>> {
    loop {
        let frame = tokio::time::timeout(T, rd.read_frame())
            .await
            .expect("frame timeout");
        match frame {
            Ok(Some(f)) => match f.opcode {
                WsOpcode::Binary => return Ok(f.payload),
                WsOpcode::Close => {
                    return Err(f.payload.get(..2).map(|c| u16::from_be_bytes([c[0], c[1]])));
                }
                _ => {}
            },
            Ok(None) | Err(_) => return Err(None),
        }
    }
}

pub(super) fn crand() -> ClientRand {
    let mut seed = [0u8; 96];
    getrandom::getrandom(&mut seed).expect("rng");
    ClientRand::from_seed(&seed)
}

struct Client {
    rd: Rd,
    wr: Wr,
    sealer: Sealer,
    opener: Opener,
    k_sas: Option<[u8; 32]>,
    stash: HashMap<u32, VecDeque<Record>>,
}

/// Handshake on a fresh socket; `Err(close code)` when the host rejects.
async fn connect(addr: SocketAddr, mode: Mode, secret: &[u8]) -> std::result::Result<Client, u16> {
    let secret = ClientSecret::from_slice(mode, secret).expect("secret");
    let (hs, ch) = ClientHs::start(&secret, &crand());
    connect_with_ch(addr, hs, ch).await
}

async fn connect_with_ch(
    addr: SocketAddr,
    hs: ClientHs,
    ch: Vec<u8>,
) -> std::result::Result<Client, u16> {
    let (mut rd, mut wr) = ws_open(addr).await;
    wr.send_binary(&ch).await.expect("send ch");
    let sh = next_frame(&mut rd).await.map_err(|c| c.unwrap_or(0))?;
    let (cf, keys) = hs.finish(&sh).expect("finish");
    wr.send_binary(&cf).await.expect("send cf");
    let (sealer, opener) = keys.client_records();
    Ok(Client {
        rd,
        wr,
        sealer,
        opener,
        k_sas: keys.k_sas.as_ref().map(|k| **k),
        stash: HashMap::new(),
    })
}

impl Client {
    async fn send(&mut self, kind: u8, stream: u32, payload: &[u8]) {
        let frame = self.sealer.seal(kind, stream, payload).expect("seal");
        self.wr.send_binary(&frame).await.expect("send");
    }

    async fn event(&mut self) -> Ev {
        match next_frame(&mut self.rd).await {
            Ok(frame) => Ev::Rec(self.opener.open(&frame).expect("open")),
            Err(code) => Ev::Closed(code),
        }
    }

    async fn rec(&mut self) -> Record {
        match self.event().await {
            Ev::Rec(r) => r,
            Ev::Closed(c) => panic!("closed with {c:?}"),
        }
    }

    async fn closed(&mut self) -> Option<u16> {
        loop {
            if let Ev::Closed(c) = self.event().await {
                return c;
            }
        }
    }

    async fn json(&mut self, want: u8) -> Value {
        let r = self.rec().await;
        assert_eq!(r.kind, want, "{}", String::from_utf8_lossy(&r.payload));
        serde_json::from_slice(&r.payload).expect("json")
    }

    /// Next record of `stream`, keeping other streams' records for later.
    async fn on(&mut self, stream: u32) -> Record {
        if let Some(r) = self.stash.get_mut(&stream).and_then(VecDeque::pop_front) {
            return r;
        }
        loop {
            let r = self.rec().await;
            if r.stream == stream {
                return r;
            }
            if r.stream != 0 {
                self.stash.entry(r.stream).or_default().push_back(r);
            }
        }
    }

    async fn open_req(&mut self, stream: u32, m: &str, p: &str, body: &[u8]) {
        let head = json!({"m": m, "p": p, "h": {"content-type": "application/json"}});
        self.send(kind::REQ, stream, head.to_string().as_bytes())
            .await;
        if !body.is_empty() {
            self.send(kind::REQ_BODY, stream, body).await;
        }
        self.send(kind::REQ_END, stream, &[]).await;
    }

    /// Next non-WINDOW record of `stream`.
    async fn on_data(&mut self, stream: u32) -> Record {
        loop {
            let r = self.on(stream).await;
            if r.kind != kind::WINDOW {
                return r;
            }
        }
    }

    /// Whole response of `stream`, returning credit as data arrives.
    async fn response(&mut self, stream: u32) -> (u16, Vec<u8>) {
        let head = self.on_data(stream).await;
        if head.kind == kind::RES_ERR {
            let v: Value = serde_json::from_slice(&head.payload).expect("err");
            panic!("RES_ERR {v}");
        }
        assert_eq!(head.kind, kind::RES_HEAD);
        let status = serde_json::from_slice::<Value>(&head.payload).expect("head")["s"]
            .as_u64()
            .and_then(|s| u16::try_from(s).ok())
            .expect("s");
        let mut body = Vec::new();
        loop {
            let r = self.on_data(stream).await;
            match r.kind {
                kind::RES_DATA => {
                    let n = u32::try_from(r.payload.len()).expect("len");
                    body.extend_from_slice(&r.payload);
                    self.send(kind::WINDOW, stream, &n.to_be_bytes()).await;
                }
                kind::RES_END => return (status, body),
                other => panic!("unexpected kind {other:#x}"),
            }
        }
    }

    async fn call(&mut self, stream: u32, m: &str, p: &str, body: &[u8]) -> (u16, Value) {
        self.open_req(stream, m, p, body).await;
        let (s, b) = self.response(stream).await;
        (s, serde_json::from_slice(&b).unwrap_or(Value::Null))
    }
}

// ---------------------------------------------------------------------------------------------
// Pairing helpers

struct Phone {
    client: Client,
    code: u32,
}

fn pair_secret(p: &PairingDto) -> [u8; 16] {
    hrn_edge_e2ee::pairing::parse_pair_url(&p.url)
        .expect("pair link")
        .pair_secret
}

/// Pairing handshake through HELLO, `PAIR_NONCE`, `PAIR_REVEAL` up to `PAIR_STATE` confirm.
async fn phone_to_confirm(addr: SocketAddr, p: &PairingDto, label: &str) -> Phone {
    let mut client = connect(addr, Mode::Pairing, &pair_secret(p))
        .await
        .expect("pairing handshake");
    let session = client.json(kind::SESSION).await;
    assert_eq!(session["pairing"], true);
    assert_eq!(session["host_name"], "test-host");
    let mut n_c = [0u8; 16];
    getrandom::getrandom(&mut n_c).expect("rng");
    let commit = hrn_edge_e2ee::pairing::commit(&n_c);
    let hello = json!({"label": label, "platform": "ios-pwa", "commit": b64::encode(&commit)});
    client
        .send(kind::HELLO, 0, hello.to_string().as_bytes())
        .await;
    let nonce = client.json(kind::PAIR_NONCE).await;
    let n_h: [u8; 16] = b64::decode_array(nonce["n_h"].as_str().expect("n_h")).expect("b64");
    let reveal = json!({ "n_c": b64::encode(&n_c) });
    client
        .send(kind::PAIR_REVEAL, 0, reveal.to_string().as_bytes())
        .await;
    let state = client.json(kind::PAIR_STATE).await;
    assert_eq!(state, json!({"state": "confirm"}));
    let k_sas = client.k_sas.expect("k_sas");
    let code = hrn_edge_e2ee::pairing::sas(&k_sas, &n_c, &n_h);
    Phone { client, code }
}

/// The desk side: long-poll until `confirm`, check the code, decide.
async fn desk_decide(d: &Daemon, id: &str, code: u32, allow: bool) -> Value {
    let st = d
        .ctrl
        .pairing_status(id, T, None)
        .await
        .expect("pairing known");
    assert_eq!(st.state, "confirm");
    let req = st.request.expect("request");
    assert_eq!(req.code, format!("{code:06}"), "both screens show one code");
    assert_eq!(req.label, "iPhone - Safari");
    assert_eq!(req.platform, "ios-pwa");
    let state = d
        .ctrl
        .decide_pairing(
            id,
            &DecidePairingRequest {
                req_id: req.req_id.clone(),
                allow,
            },
        )
        .await
        .expect("decide");
    json!({"confirm": serde_json::to_value(&req).expect("req"), "decided": state})
}

struct Paired {
    dev_id: String,
    psk: [u8; 32],
}

async fn pair_ok(d: &Daemon, role: MobileRole) -> Paired {
    let p = d.pairing(role).await;
    let mut phone = phone_to_confirm(d.addr, &p, "iPhone - Safari").await;
    desk_decide(d, &p.id, phone.code, true).await;
    let grant = phone.client.json(kind::GRANT).await;
    assert_eq!(phone.client.closed().await, Some(close::NORMAL));
    assert_eq!(grant["role"], role.as_str());
    assert_eq!(grant["host_name"], "test-host");
    assert_eq!(grant["routes"]["v"], 1);
    Paired {
        dev_id: grant["dev_id"].as_str().expect("dev").to_owned(),
        psk: b64::decode_array(grant["psk"].as_str().expect("psk")).expect("psk"),
    }
}

async fn paired_session(d: &Daemon, dev: &Paired) -> Client {
    let mut c = connect(d.addr, Mode::Paired, &dev.psk)
        .await
        .expect("paired handshake");
    let session = c.json(kind::SESSION).await;
    assert_eq!(session["dev_id"], dev.dev_id.as_str());
    assert_eq!(session["max_streams"], 16);
    assert_eq!(session["window"], 262_144);
    let routes = c.json(kind::ROUTES).await;
    assert_eq!(routes["routes"][0]["k"], "lan");
    c
}

fn sse_ids(body: &[u8]) -> Vec<u64> {
    String::from_utf8_lossy(body)
        .lines()
        .filter_map(|l| l.strip_prefix("id: "))
        .filter_map(|v| v.trim().parse().ok())
        .collect()
}

/// Read SSE records of `stream` until event `seq` arrived; returns every id seen.
async fn sse_until(c: &mut Client, stream: u32, seq: u64) -> Vec<u64> {
    let head = c.on_data(stream).await;
    assert_eq!(head.kind, kind::RES_HEAD);
    let mut ids = Vec::new();
    while !ids.contains(&seq) {
        let r = c.on_data(stream).await;
        assert_eq!(r.kind, kind::RES_DATA);
        ids.extend(sse_ids(&r.payload));
    }
    ids
}

// ---------------------------------------------------------------------------------------------
// Acceptance

#[tokio::test]
#[expect(
    clippy::many_single_char_names,
    reason = "d/p/c/r/s read as daemon, pairing, client"
)]
async fn pair_reconnect_resume_after_seq_revoke_then_unknown_key() {
    let d = daemon().await;
    let p = d.pairing(MobileRole::Control).await;
    assert_eq!(p.route, "lan");
    let st = d
        .ctrl
        .pairing_status(&p.id, Duration::ZERO, None)
        .await
        .expect("st");
    assert_eq!(st.state, "waiting");

    let mut phone = phone_to_confirm(d.addr, &p, "iPhone - Safari").await;
    let decided = desk_decide(&d, &p.id, phone.code, true).await;
    let grant = phone.client.json(kind::GRANT).await;
    assert_eq!(phone.client.closed().await, Some(close::NORMAL));
    let dev = Paired {
        dev_id: grant["dev_id"].as_str().expect("dev").to_owned(),
        psk: b64::decode_array(grant["psk"].as_str().expect("psk")).expect("psk"),
    };
    let granted = d
        .ctrl
        .pairing_status(&p.id, T, Some("confirm"))
        .await
        .expect("st");
    assert_eq!(granted.state, "granted");
    assert_eq!(granted.device_id.as_deref(), Some(dev.dev_id.as_str()));
    assert_eq!(decided["decided"], "granted");
    let pending = d.ctrl.devices();
    assert_eq!(pending[0].state.as_deref(), Some("pending"));
    assert!(
        connect(d.addr, Mode::Pairing, &pair_secret(&p))
            .await
            .is_err_and(|c| c == close::REJECTED),
        "the QR is burned"
    );

    // Paired reconnect: the stored key works, the device becomes active.
    d.mux.push_event(1);
    d.mux.push_event(2);
    let mut c = paired_session(&d, &dev).await;
    let active = d.ctrl.devices();
    assert_eq!(active[0].state.as_deref(), Some("active"));
    assert_eq!(active[0].last_route.as_deref(), Some("lan"));
    assert_eq!(active[0].kind, "e2ee");
    let (s, me) = c.call(1, "GET", "/api/me", b"").await;
    assert_eq!(s, 200);
    assert_eq!(me["device_id"], dev.dev_id.as_str());

    c.open_req(3, "GET", "/api/mux/tabs/t1/events?after_seq=0", b"")
        .await;
    let first = sse_until(&mut c, 3, 2).await;
    assert_eq!(first, vec![1, 2]);
    drop(c);

    // Events while the phone was away, then resume from the last id it saw.
    d.mux.push_event(3);
    d.mux.push_event(4);
    let mut c = paired_session(&d, &dev).await;
    c.open_req(1, "GET", "/api/mux/tabs/t1/events?after_seq=2", b"")
        .await;
    let resumed = sse_until(&mut c, 1, 4).await;
    assert_eq!(resumed, vec![3, 4], "no gap, no repeat");
    d.mux.push_event(5);
    let r = c.on_data(1).await;
    assert_eq!(sse_ids(&r.payload), vec![5]);

    // Revoke ends the live session with REVOKED, and the key is dead afterwards.
    assert!(d.ctrl.revoke(&dev.dev_id).expect("revoke"));
    loop {
        match c.event().await {
            Ev::Rec(r) if r.kind == kind::REVOKED => break,
            Ev::Rec(_) => {}
            Ev::Closed(code) => panic!("closed {code:?} before REVOKED"),
        }
    }
    assert_eq!(c.closed().await, Some(close::GONE));
    assert_eq!(d.ctrl.devices(), Vec::new());
    let again = connect(d.addr, Mode::Paired, &dev.psk).await;
    assert!(
        matches!(again, Err(code) if code == close::REJECTED),
        "UNKNOWN_KEY"
    );
    d.ctrl.shutdown().await;
}

// ---------------------------------------------------------------------------------------------
// Pairing machine

#[tokio::test]
async fn deny_burns_the_qr() {
    let d = daemon().await;
    let p = d.pairing(MobileRole::View).await;
    let mut phone = phone_to_confirm(d.addr, &p, "iPhone - Safari").await;
    desk_decide(&d, &p.id, phone.code, false).await;
    assert_eq!(
        phone.client.json(kind::DENIED).await,
        json!({"reason":"denied"})
    );
    assert_eq!(phone.client.closed().await, Some(close::NORMAL));
    let st = d
        .ctrl
        .pairing_status(&p.id, T, Some("confirm"))
        .await
        .expect("st");
    assert_eq!(st.state, "denied");
    assert_eq!(d.ctrl.devices(), Vec::new());
    assert!(matches!(
        connect(d.addr, Mode::Pairing, &pair_secret(&p)).await,
        Err(close::REJECTED)
    ));
    d.ctrl.shutdown().await;
}

#[tokio::test]
async fn decision_timeout_denies() {
    let d = daemon().await;
    d.ctrl.tunnel().set_timeouts(Timeouts {
        decision: Duration::from_millis(300),
        ..Timeouts::default()
    });
    let p = d.pairing(MobileRole::View).await;
    let mut phone = phone_to_confirm(d.addr, &p, "iPhone - Safari").await;
    assert_eq!(
        phone.client.json(kind::DENIED).await,
        json!({"reason":"timeout"})
    );
    let st = d.ctrl.pairing_status(&p.id, T, None).await.expect("st");
    assert_eq!(st.state, "denied");
    d.ctrl.shutdown().await;
}

#[tokio::test]
async fn second_device_contests_the_qr() {
    let d = daemon().await;
    let p = d.pairing(MobileRole::Control).await;
    let mut first = connect(d.addr, Mode::Pairing, &pair_secret(&p))
        .await
        .expect("first");
    first.json(kind::SESSION).await;
    let second = connect(d.addr, Mode::Pairing, &pair_secret(&p)).await;
    assert!(matches!(second, Err(close::BUSY)), "second gets BUSY");
    assert_eq!(
        first.json(kind::DENIED).await,
        json!({"reason":"contested"})
    );
    let st = d.ctrl.pairing_status(&p.id, T, None).await.expect("st");
    assert_eq!(st.state, "contested");
    assert!(matches!(
        connect(d.addr, Mode::Pairing, &pair_secret(&p)).await,
        Err(close::REJECTED)
    ));
    d.ctrl.shutdown().await;
}

#[tokio::test]
async fn interrupted_pairing_can_be_scanned_again() {
    let d = daemon().await;
    let p = d.pairing(MobileRole::Control).await;
    let mut gone = connect(d.addr, Mode::Pairing, &pair_secret(&p))
        .await
        .expect("first");
    gone.json(kind::SESSION).await;
    drop(gone);
    let st = d.ctrl.pairing_status(&p.id, T, None).await.expect("st");
    assert_eq!(st.state, "interrupted");
    let mut phone = phone_to_confirm(d.addr, &p, "iPhone - Safari").await;
    desk_decide(&d, &p.id, phone.code, true).await;
    phone.client.json(kind::GRANT).await;
    d.ctrl.shutdown().await;
}

#[tokio::test]
async fn reveal_that_misses_the_commit_fails_the_pairing() {
    let d = daemon().await;
    let p = d.pairing(MobileRole::Control).await;
    let mut c = connect(d.addr, Mode::Pairing, &pair_secret(&p))
        .await
        .expect("handshake");
    c.json(kind::SESSION).await;
    let commit = hrn_edge_e2ee::pairing::commit(&[1u8; 16]);
    let hello = json!({"label":"x","platform":"android","commit": b64::encode(&commit)});
    c.send(kind::HELLO, 0, hello.to_string().as_bytes()).await;
    c.json(kind::PAIR_NONCE).await;
    let reveal = json!({ "n_c": b64::encode(&[2u8; 16]) });
    c.send(kind::PAIR_REVEAL, 0, reveal.to_string().as_bytes())
        .await;
    assert_eq!(c.json(kind::CLOSE).await, json!({"code":"PAIR_FAIL"}));
    let st = d.ctrl.pairing_status(&p.id, T, None).await.expect("st");
    assert_eq!(st.state, "denied");
    d.ctrl.shutdown().await;
}

#[tokio::test]
async fn hello_timeout_closes_and_returns_the_qr() {
    let d = daemon().await;
    d.ctrl.tunnel().set_timeouts(Timeouts {
        step: Duration::from_millis(200),
        ..Timeouts::default()
    });
    let p = d.pairing(MobileRole::Control).await;
    let mut c = connect(d.addr, Mode::Pairing, &pair_secret(&p))
        .await
        .expect("handshake");
    c.json(kind::SESSION).await;
    assert_eq!(c.json(kind::CLOSE).await, json!({"code":"IDLE"}));
    assert_eq!(c.closed().await, Some(close::TIMEOUT));
    let st = d.ctrl.pairing_status(&p.id, T, None).await.expect("st");
    assert_eq!(st.state, "interrupted");
    d.ctrl.shutdown().await;
}

// ---------------------------------------------------------------------------------------------
// Handshake admission

async fn ws_status(addr: SocketAddr) -> (TcpStream, Vec<u8>) {
    let mut tcp = TcpStream::connect(addr).await.expect("connect");
    let req = format!(
        "GET /ws/c HTTP/1.1\r\nHost: {addr}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n"
    );
    tcp.write_all(req.as_bytes()).await.expect("write");
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        tcp.read_exact(&mut byte).await.expect("read head");
        head.push(byte[0]);
    }
    (tcp, head)
}

#[tokio::test]
async fn direct_upgrades_are_capped_per_address() {
    let d = daemon().await;
    let mut sockets = Vec::new();
    for _ in 0..direct::MAX_SOCKETS_PER_IP {
        let (tcp, head) = ws_status(d.addr).await;
        assert!(head.starts_with(b"HTTP/1.1 101"));
        sockets.push(tcp);
    }
    let (_, head) = ws_status(d.addr).await;
    assert!(
        head.starts_with(b"HTTP/1.1 503"),
        "{}",
        String::from_utf8_lossy(&head)
    );
    drop(sockets.pop());
    let deadline = tokio::time::Instant::now() + T;
    loop {
        let (tcp, head) = ws_status(d.addr).await;
        if head.starts_with(b"HTTP/1.1 101") {
            drop(tcp);
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "slot never freed");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    drop(sockets);
    d.ctrl.shutdown().await;
}

#[tokio::test]
async fn handshake_rejects_garbage_version_unknown_and_replayed_ch() {
    let d = daemon().await;
    let (mut rd, mut wr) = ws_open(d.addr).await;
    wr.send_binary(b"nope").await.expect("send");
    assert_eq!(next_frame(&mut rd).await, Err(Some(close::PROTOCOL)));

    let secret = ClientSecret::from_slice(Mode::Paired, &[9u8; 32]).expect("secret");
    let (_, mut ch) = ClientHs::start(&secret, &crand());
    ch[1] = 2;
    let (mut rd, mut wr) = ws_open(d.addr).await;
    wr.send_binary(&ch).await.expect("send");
    assert_eq!(next_frame(&mut rd).await, Err(Some(close::VERSION)));

    assert!(matches!(
        connect(d.addr, Mode::Paired, &[9u8; 32]).await,
        Err(close::REJECTED)
    ));

    let dev = pair_ok(&d, MobileRole::Control).await;
    let secret = ClientSecret::from_slice(Mode::Paired, &dev.psk).expect("secret");
    let (hs, ch) = ClientHs::start(&secret, &crand());
    let replay = ch.clone();
    let c = connect_with_ch(d.addr, hs, ch).await.expect("first use");
    drop(c);
    let (mut rd, mut wr) = ws_open(d.addr).await;
    wr.send_binary(&replay).await.expect("send");
    assert_eq!(next_frame(&mut rd).await, Err(Some(close::DUPLICATE)));
    d.ctrl.shutdown().await;
}

// ---------------------------------------------------------------------------------------------
// Multiplexer

#[tokio::test]
async fn big_body_does_not_hold_back_a_small_request() {
    let d = daemon().await;
    let dev = pair_ok(&d, MobileRole::Control).await;
    let mut c = paired_session(&d, &dev).await;
    c.open_req(1, "GET", "/api/mux/panes/big/snapshot", b"")
        .await;
    let head = c.on(1).await;
    assert_eq!(head.kind, kind::RES_HEAD);
    // Stream 1 sends no WINDOW yet, so the host stops at the initial credit.
    let approve = json!({"id":"a1","decision":"approve"});
    c.open_req(
        3,
        "POST",
        "/api/mux/tabs/t1/approve",
        approve.to_string().as_bytes(),
    )
    .await;
    let mut big_before = 0usize;
    let small_status = loop {
        let r = c.rec().await;
        match (r.stream, r.kind) {
            (1, kind::RES_DATA) => {
                assert!(r.payload.len() <= flow::CHUNK);
                big_before += r.payload.len();
                c.stash.entry(1).or_default().push_back(r);
            }
            (3, kind::RES_HEAD) => {
                break serde_json::from_slice::<Value>(&r.payload).expect("head")["s"].clone();
            }
            (3, kind::WINDOW) => {}
            other => panic!("unexpected {other:?}"),
        }
    };
    assert!(
        big_before <= flow::STREAM_WINDOW as usize,
        "{big_before} bytes of the big body went first"
    );
    assert!(small_status.as_u64().is_some(), "{small_status}");
    loop {
        let r = c.on_data(3).await;
        if r.kind == kind::RES_END {
            break;
        }
    }
    // Now drain stream 1 with credit returned.
    let mut body = Vec::new();
    loop {
        let r = c.on(1).await;
        match r.kind {
            kind::RES_DATA => {
                body.extend_from_slice(&r.payload);
                let n = u32::try_from(r.payload.len()).expect("len");
                c.send(kind::WINDOW, 1, &n.to_be_bytes()).await;
            }
            kind::RES_END => break,
            other => panic!("kind {other:#x}"),
        }
    }
    let snap: Value = serde_json::from_slice(&body).expect("snapshot json");
    assert_eq!(snap["screen_text"].as_str().expect("text").len(), BIG);
    d.ctrl.shutdown().await;
}

#[tokio::test]
async fn refused_streams_are_bounded_and_overflow_closes_the_session() {
    let d = daemon().await;
    let dev = pair_ok(&d, MobileRole::Control).await;
    let mut c = paired_session(&d, &dev).await;
    let head = json!({"m":"POST","p":"/api/mux/tabs/t1/prompt"}).to_string();
    let mut id = 1u32;
    for _ in 0..server::MAX_TRACKED_STREAMS {
        c.send(kind::REQ, id, head.as_bytes()).await;
        id += 2;
    }
    let refused = c.on_data(id - 2).await;
    assert_eq!(refused.kind, kind::RES_ERR);
    c.send(kind::REQ, id, head.as_bytes()).await;
    assert_eq!(c.closed().await, Some(close::PROTOCOL));

    let mut c = paired_session(&d, &dev).await;
    c.send(kind::REQ, 1, b"{not json").await;
    assert_eq!(c.closed().await, Some(close::PROTOCOL));
    d.ctrl.shutdown().await;
}

#[tokio::test]
#[expect(
    clippy::many_single_char_names,
    reason = "d/c/r/s/v read as daemon, client, record"
)]
async fn tunnel_rules_roles_stream_cap_and_body_cap() {
    let d = daemon().await;
    let dev = pair_ok(&d, MobileRole::Control).await;
    let mut c = paired_session(&d, &dev).await;

    let (s, body) = c
        .call(1, "POST", "/api/mux/tabs/t1/prompt", br#"{"prompt":"hi"}"#)
        .await;
    assert_eq!(s, 400, "{body}");
    let (s, _) = c
        .call(
            3,
            "POST",
            "/api/mux/tabs/t1/prompt",
            br#"{"prompt":"hi","client_msg_id":"m1"}"#,
        )
        .await;
    assert_eq!(s, 202);
    assert_eq!(d.mux.prompts.lock().expect("lock").len(), 1);
    let (s, _) = c.call(5, "POST", "/api/mux/tabs/t1/cancel", b"").await;
    assert_eq!(s, 400);
    let (s, body) = c
        .call(7, "POST", "/api/mux/tabs/t1/cancel", br#"{"turn_id":"x"}"#)
        .await;
    assert_eq!((s, body["noop"].clone()), (200, json!(true)));

    c.send(kind::PING, 0, &7u64.to_be_bytes()).await;
    let pong = c.on(0).await;
    assert_eq!(
        (pong.kind, pong.payload),
        (kind::PONG, 7u64.to_be_bytes().to_vec())
    );

    // 16 open streams, the 17th is refused.
    for i in 0..16u32 {
        let head = json!({"m":"POST","p":"/api/mux/tabs/t1/prompt"});
        c.send(kind::REQ, 101 + 2 * i, head.to_string().as_bytes())
            .await;
    }
    c.send(kind::REQ, 201, br#"{"m":"GET","p":"/api/mux/tabs"}"#)
        .await;
    let err = c.on_data(201).await;
    assert_eq!(err.kind, kind::RES_ERR);
    let v: Value = serde_json::from_slice(&err.payload).expect("err");
    assert_eq!(v["code"], "too_many_streams");
    for i in 0..16u32 {
        c.send(kind::CANCEL, 101 + 2 * i, &[]).await;
        let r = c.on_data(101 + 2 * i).await;
        assert_eq!(r.kind, kind::RES_ERR);
    }

    // Body over 8 MiB: RES_ERR too_large, the session stays up.
    let head = json!({"m":"POST","p":"/api/mux/tabs/t1/prompt"});
    c.send(kind::REQ, 301, head.to_string().as_bytes()).await;
    let chunk = vec![b'a'; 60_000];
    let mut sent = 0usize;
    let mut credit = flow::STREAM_WINDOW as usize;
    let mut too_large = false;
    while sent <= server::MAX_REQ_BODY && !too_large {
        while credit < chunk.len() {
            let r = c.on(301).await;
            match r.kind {
                kind::WINDOW => {
                    credit += u32::from_be_bytes(r.payload.try_into().expect("u32")) as usize;
                }
                kind::RES_ERR => {
                    too_large = true;
                    break;
                }
                other => panic!("kind {other:#x}"),
            }
        }
        if too_large {
            break;
        }
        c.send(kind::REQ_BODY, 301, &chunk).await;
        sent += chunk.len();
        credit -= chunk.len();
    }
    if !too_large {
        loop {
            let r = c.on(301).await;
            if r.kind == kind::RES_ERR {
                let v: Value = serde_json::from_slice(&r.payload).expect("err");
                assert_eq!(v["code"], "too_large");
                break;
            }
        }
    }
    let (s, _) = c.call(401, "GET", "/api/mux/tabs", b"").await;
    assert_eq!(s, 200);

    // Pairing kinds on a paired session are a protocol error.
    c.send(kind::HELLO, 0, b"{}").await;
    assert_eq!(c.json(kind::CLOSE).await, json!({"code":"PROTOCOL"}));
    d.ctrl.shutdown().await;
}

#[tokio::test]
async fn view_role_cannot_mutate_over_the_tunnel() {
    let d = daemon().await;
    let dev = pair_ok(&d, MobileRole::View).await;
    let mut c = paired_session(&d, &dev).await;
    let (s, _) = c
        .call(
            1,
            "POST",
            "/api/mux/tabs/t1/prompt",
            br#"{"prompt":"hi","client_msg_id":"m1"}"#,
        )
        .await;
    assert_eq!(s, 403);
    let (s, _) = c.call(3, "GET", "/api/mux/tabs", b"").await;
    assert_eq!(s, 200);
    d.ctrl.shutdown().await;
}

#[tokio::test]
async fn pty_over_the_tunnel() {
    let d = daemon().await;
    let dev = pair_ok(&d, MobileRole::Control).await;
    let mut c = paired_session(&d, &dev).await;
    let head = json!({"m":"GET","p":"/ws/pty/p1?cols=80&rows=24","up":"pty"});
    c.send(kind::REQ, 1, head.to_string().as_bytes()).await;
    let r = c.on(1).await;
    assert_eq!(
        (r.kind, r.payload.as_slice()),
        (kind::RES_HEAD, &br#"{"s":101}"#[..])
    );
    let r = c.on(1).await;
    assert_eq!(r.payload, b"\x02screen");

    c.send(kind::REQ_BODY, 1, b"\x02ls\r").await;
    let w = c.on(1).await;
    assert_eq!(
        (w.kind, w.payload),
        (kind::WINDOW, 4u32.to_be_bytes().to_vec())
    );
    tokio::time::timeout(T, async {
        while d.mux.pty_input.lock().expect("lock").is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("pty input reached the pane");
    assert_eq!(
        d.mux.pty_input.lock().expect("lock").as_slice(),
        &[b"ls\r".to_vec()]
    );
    d.mux.pty_out.send(b"output".to_vec()).expect("out");
    let r = c.on(1).await;
    assert_eq!(
        (r.kind, r.payload),
        (kind::RES_DATA, b"\x02output".to_vec())
    );

    c.send(kind::REQ_END, 1, &[]).await;
    loop {
        let r = c.on(1).await;
        if r.kind == kind::RES_END {
            break;
        }
    }
    d.ctrl.shutdown().await;
}

#[tokio::test]
async fn revoke_all_closes_every_session() {
    let d = daemon().await;
    let a = pair_ok(&d, MobileRole::Control).await;
    let b = pair_ok(&d, MobileRole::View).await;
    let mut ca = paired_session(&d, &a).await;
    let mut cb = paired_session(&d, &b).await;
    assert_eq!(d.ctrl.status().await.devices_active, 2);
    let open = d.pairing(MobileRole::Control).await;
    let mut contender = phone_to_confirm(d.addr, &open, "late").await;
    assert_eq!(d.ctrl.revoke_all().await.expect("all"), 2);
    let st = d.ctrl.pairing_status(&open.id, T, None).await.expect("st");
    assert_eq!(st.state, "expired");
    assert_eq!(
        contender.client.json(kind::DENIED).await,
        json!({"reason":"denied"})
    );
    for c in [&mut ca, &mut cb] {
        assert_eq!(c.rec().await.kind, kind::REVOKED);
        assert_eq!(c.closed().await, Some(close::GONE));
    }
    for dev in [&a, &b] {
        assert!(matches!(
            connect(d.addr, Mode::Paired, &dev.psk).await,
            Err(close::REJECTED)
        ));
    }
    d.ctrl.shutdown().await;
}

// ---------------------------------------------------------------------------------------------
// Admin API samples for hrn-desk (D2/D3): `HRN_H4_FIXTURES_DIR=<dir>` writes them.

#[tokio::test]
#[expect(clippy::too_many_lines, reason = "one sample per admin call, in order")]
async fn admin_api_samples() {
    let daemon = crate::server::DaemonServer::bind(
        "127.0.0.1:0".parse().expect("addr"),
        "admin".to_owned(),
        "SHA256:00ff".to_owned(),
        Arc::new(Backend(TestMux::new())),
    )
    .await
    .expect("daemon");
    let d = self::daemon().await;
    assert!(daemon.attach_remote(Arc::clone(&d.ctrl)));
    let admin = daemon.addr();
    let mut samples: Vec<(&str, Value)> = Vec::new();

    let (_, status) = admin_call(admin, "GET", "/v1/remote", None).await;
    assert_eq!(status["relay"], json!({"url": null, "state": "off"}));
    assert_eq!(status["legacy_bearer"], false);
    samples.push(("status", status));
    let put = json!({"enabled":true,"bind":"loopback","port":d.addr.port(),
        "routes":{"lan":true,"tailscale":true,"relay":false},"legacy_bearer":false});
    samples.push(("config_put_request", put.clone()));
    let (s, put_resp) = admin_call(admin, "PUT", "/v1/remote/config", Some(&put)).await;
    assert_eq!(s, 200, "{put_resp}");
    assert_eq!(put_resp["config"]["routes"]["relay"], false);
    samples.push(("config_put_response", put_resp));

    let create = json!({"role":"control","ttl_secs":300});
    samples.push(("pairing_create_request", create.clone()));
    let (s, pairing) = admin_call(admin, "POST", "/v1/remote/pairings", Some(&create)).await;
    assert_eq!(s, 201, "{pairing}");
    for key in [
        "id",
        "url",
        "alt_urls",
        "deep_link",
        "expires_ms",
        "role",
        "qr",
        "route",
    ] {
        assert!(pairing.get(key).is_some(), "{key} in {pairing}");
    }
    let id = pairing["id"].as_str().expect("id").to_owned();
    let p: PairingDto = serde_json::from_value(pairing.clone()).expect("dto");
    samples.push(("pairing_create_response", pairing));
    let (_, waiting) = admin_call(
        admin,
        "GET",
        &format!("/v1/remote/pairings/{id}?wait_ms=0"),
        None,
    )
    .await;
    samples.push(("pairing_waiting", waiting));

    let mut phone = phone_to_confirm(d.addr, &p, "iPhone - Safari").await;
    let (_, confirm) = admin_call(
        admin,
        "GET",
        &format!("/v1/remote/pairings/{id}?wait_ms=25000"),
        None,
    )
    .await;
    assert_eq!(confirm["state"], "confirm");
    assert_eq!(
        confirm["request"]["code"],
        format!("{:06}", phone.code).as_str()
    );
    samples.push(("pairing_confirm", confirm.clone()));
    let decide = json!({"req_id": confirm["request"]["req_id"], "allow": true});
    samples.push(("pairing_decide_request", decide.clone()));
    let (s, decided) = admin_call(
        admin,
        "POST",
        &format!("/v1/remote/pairings/{id}/decide"),
        Some(&decide),
    )
    .await;
    assert_eq!(s, 200, "{decided}");
    assert_eq!(decided, json!({"state":"granted"}));
    samples.push(("pairing_decide_response", decided));
    phone.client.json(kind::GRANT).await;
    let (_, granted) = admin_call(
        admin,
        "GET",
        &format!("/v1/remote/pairings/{id}?wait_ms=25000&seen=confirm"),
        None,
    )
    .await;
    assert_eq!(granted["state"], "granted");
    samples.push(("pairing_granted", granted));

    for (name, state) in [
        ("pairing_denied", "denied"),
        ("pairing_expired", "expired"),
        ("pairing_contested", "contested"),
        ("pairing_interrupted", "interrupted"),
    ] {
        samples.push((name, json!({ "state": state })));
    }
    let (_, devices) = admin_call(admin, "GET", "/v1/remote/devices", None).await;
    assert_eq!(devices[0]["kind"], "e2ee");
    assert_eq!(devices[0]["state"], "pending");
    assert!(devices[0].get("expires_ms").is_none());
    samples.push(("devices", devices));
    let (_, ok) = admin_call(admin, "POST", "/v1/remote/devices/revoke-all", None).await;
    samples.push(("revoke_all_response", ok));

    if let Some(dir) = std::env::var_os("HRN_H4_FIXTURES_DIR") {
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).expect("dir");
        let candidates = json!([
            {"ip": "127.0.0.1", "kind": "loopback"},
            {"ip": "192.168.1.20", "kind": "lan"},
            {"ip": "100.64.0.7", "kind": "tailscale"}
        ]);
        for (name, value) in &mut samples {
            if let Some(c) = value.get_mut("candidates") {
                c.clone_from(&candidates);
            }
            let text = serde_json::to_string_pretty(value).expect("json");
            std::fs::write(dir.join(format!("{name}.json")), text + "\n").expect("write");
        }
    }
    d.ctrl.shutdown().await;
    daemon.shutdown().await;
}

async fn admin_call(
    addr: SocketAddr,
    method: &str,
    path: &str,
    body: Option<&Value>,
) -> (u16, Value) {
    let body = body.map(Value::to_string).unwrap_or_default();
    let mut sock = TcpStream::connect(addr).await.expect("connect");
    let req = format!(
        "{method} {path} HTTP/1.0\r\nHost: 127.0.0.1\r\nAuthorization: Bearer admin\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    sock.write_all(req.as_bytes()).await.expect("write");
    let mut buf = Vec::new();
    tokio::time::timeout(Duration::from_secs(40), sock.read_to_end(&mut buf))
        .await
        .expect("timeout")
        .expect("read");
    let text = String::from_utf8_lossy(&buf);
    let status = text
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .expect("status");
    let (_, raw) = text.split_once("\r\n\r\n").expect("head");
    (status, serde_json::from_str(raw).unwrap_or(Value::Null))
}
