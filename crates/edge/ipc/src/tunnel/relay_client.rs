//! Relay v2 client (5.3): the daemon's control socket to one relay, and one pipe socket per
//! phone the tunnel accepts. A pipe is dialed only when the session sends SH; a session that
//! closes before that becomes a REJECT on the control socket.

use super::TunnelHost;
use super::pipe::{PipeSink, PipeSource, RecordPipe, close};
use hrn_edge_e2ee::b64;
use hrn_edge_e2ee::relay_id::{CONN_ID_LEN, PEER_LEN, conn_id_b64, hid_b64};
use hrn_edge_e2ee::relay_wire::{ControlFrame, MAX_CONTROL_FRAME, MAX_PIPE_FRAME, RejectReason};
use hrn_edge_http::{CLOSE_ABNORMAL, WsClient, WsClientReader, WsClientWriter, WsMsg};
use hrn_kernel::{HrnError, Result};
use std::collections::HashMap;
use std::sync::{Arc, PoisonError, Weak};
use std::time::Duration;
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{Instant, Interval};
use zeroize::Zeroizing;

/// Connect and WebSocket handshake deadline for control and pipe sockets.
pub const DIAL_TIMEOUT: Duration = Duration::from_secs(10);
/// READY must follow HELLO this soon.
pub const READY_TIMEOUT: Duration = Duration::from_secs(10);
/// Protocol Ping cadence on control and pipe sockets (5.5).
pub const PING_EVERY: Duration = Duration::from_secs(30);
/// A Ping without Pong this long closes the socket.
pub const PONG_TIMEOUT: Duration = Duration::from_secs(10);
/// Reconnect delays in seconds, before the 20% jitter.
const BACKOFF_SECS: [u64; 6] = [1, 2, 4, 8, 15, 30];
const MSG_DEPTH: usize = 64;
/// Relay close code for a bad operator token or relay key.
const CLOSE_AUTH: u16 = 4401;
/// Relay close code for a newer control socket of the same room.
const CLOSE_REPLACED: u16 = 4409;
const GOING_AWAY: u16 = 1001;
/// INCOMING phones whose handshake has not sent SH yet; more are rejected `Busy`.
pub const MAX_PENDING: usize = 16;
/// INCOMING burst per relay peer id.
const PEER_BURST: f64 = 10.0;
/// INCOMING per relay peer id per minute, sustained.
const PEER_PER_MIN: f64 = 20.0;
/// Peer ids tracked; the stalest is evicted.
const MAX_PEERS: usize = 1024;

/// The daemon PWA as the relay serves it (9.2): the gzip the daemon serves, its hash and CSP.
pub struct PwaBundle {
    /// `SHA256(gzip)`, sent in HELLO and `PWA_PUT`.
    pub sha256: [u8; 32],
    /// CSP header value for the page.
    pub csp: &'static str,
    /// Gzipped page.
    pub gzip: &'static [u8],
}

/// The daemon's own assembled page.
pub fn pwa_bundle() -> PwaBundle {
    PwaBundle {
        sha256: crate::mobile_web::mobile_pwa_sha256(),
        csp: crate::mobile_web::mobile_pwa_csp(),
        gzip: crate::mobile_web::mobile_pwa_gzip(),
    }
}

/// One configured relay.
#[derive(Clone, PartialEq, Eq)]
pub struct RelayTarget {
    /// Origin, `https://relay.example.net`.
    pub origin: String,
    /// Operator token (base64url).
    pub op_token: String,
    /// `relay_key` for this origin (5.1).
    pub relay_key: Zeroizing<[u8; 32]>,
}

impl std::fmt::Debug for RelayTarget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RelayTarget")
            .field("origin", &self.origin)
            .finish_non_exhaustive()
    }
}

impl RelayTarget {
    /// `ws(s)://host/h/<hid>/`.
    pub fn room_url(&self) -> String {
        let ws = self
            .origin
            .strip_prefix("https://")
            .map(|r| format!("wss://{r}"))
            .or_else(|| {
                self.origin
                    .strip_prefix("http://")
                    .map(|r| format!("ws://{r}"))
            })
            .unwrap_or_else(|| self.origin.clone());
        format!(
            "{ws}/h/{}/",
            hid_b64(self.op_token.as_bytes(), &self.relay_key)
        )
    }

    fn dialer(&self) -> Dialer {
        Dialer {
            room: self.room_url(),
            auth: format!("Bearer {}", self.op_token),
            key: b64::encode(self.relay_key.as_slice()),
            pipes: std::sync::Mutex::new(Vec::new()),
            pending: Arc::new(Semaphore::new(MAX_PENDING)),
            peers: std::sync::Mutex::new(PeerLimiter::default()),
        }
    }
}

/// Token bucket per relay peer id (the relay's keyed hash of the phone IP).
#[derive(Default)]
struct PeerLimiter {
    peers: HashMap<[u8; PEER_LEN], (f64, Instant)>,
}

impl PeerLimiter {
    fn admit(&mut self, peer: [u8; PEER_LEN], now: Instant) -> bool {
        if !self.peers.contains_key(&peer) && self.peers.len() >= MAX_PEERS {
            let stalest = self
                .peers
                .iter()
                .min_by_key(|(_, (_, t))| *t)
                .map(|(k, _)| *k);
            if let Some(k) = stalest {
                self.peers.remove(&k);
            }
        }
        let (tokens, at) = self.peers.entry(peer).or_insert((PEER_BURST, now));
        let refill = now.saturating_duration_since(*at).as_secs_f64() * PEER_PER_MIN / 60.0;
        *tokens = (*tokens + refill).min(PEER_BURST);
        *at = now;
        if *tokens < 1.0 {
            return false;
        }
        *tokens -= 1.0;
        true
    }
}

/// Owner credentials for `/ws/host` and `/ws/pipe/*`, and the pipes dialed with them.
struct Dialer {
    room: String,
    auth: String,
    key: String,
    pipes: std::sync::Mutex<Vec<Weak<Mutex<WsClientWriter>>>>,
    pending: Arc<Semaphore>,
    peers: std::sync::Mutex<PeerLimiter>,
}

impl Dialer {
    /// A pending-handshake slot for an INCOMING from `peer`, or `None` to reject it `Busy`.
    fn admit(&self, peer: [u8; PEER_LEN]) -> Option<OwnedSemaphorePermit> {
        let ok = self
            .peers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .admit(peer, Instant::now());
        if !ok {
            return None;
        }
        Arc::clone(&self.pending).try_acquire_owned().ok()
    }

    fn track(&self, writer: &Writer) {
        let mut pipes = self.pipes.lock().unwrap_or_else(PoisonError::into_inner);
        pipes.retain(|w| w.strong_count() > 0);
        pipes.push(Arc::downgrade(writer));
    }

    /// Session tasks outlive an aborted client, so their sockets are closed here.
    async fn close_pipes(&self) {
        let pipes: Vec<Writer> = self
            .pipes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .drain(..)
            .filter_map(|w| w.upgrade())
            .collect();
        for w in pipes {
            let _ = w.lock().await.close(GOING_AWAY).await;
        }
    }

    async fn dial(&self, tail: &str, max_message: usize) -> Result<WsClient> {
        hrn_edge_http::connect_ws_client(
            &format!("{}{tail}", self.room),
            &[
                ("Authorization", self.auth.as_str()),
                ("X-Hrn-Relay-Key", self.key.as_str()),
            ],
            DIAL_TIMEOUT,
            max_message,
        )
        .await
    }
}

/// What the client reports for `GET /v1/remote`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RelayState {
    /// Dialing or waiting for READY.
    Connecting,
    /// READY received; phones can reach this daemon.
    Connected,
    /// The last attempt failed; a retry is scheduled.
    Error(String),
}

/// Receives every state change.
pub type RelayReport = Arc<dyn Fn(RelayState) + Send + Sync>;

/// A running relay client; dropping it stops the client and its pipes.
pub struct RelayClient {
    target: RelayTarget,
    stop: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl RelayClient {
    /// Connect to `target` and keep reconnecting with backoff until stopped. `boot_id` must
    /// change on every daemon start (the relay drops old bridges when it does).
    pub fn spawn(
        host: Arc<TunnelHost>,
        target: RelayTarget,
        boot_id: [u8; 16],
        report: RelayReport,
    ) -> Self {
        let (stop, stop_rx) = watch::channel(false);
        let task = tokio::spawn(run(
            host,
            Arc::new(target.dialer()),
            boot_id,
            report,
            stop_rx,
        ));
        Self { target, stop, task }
    }

    /// The relay this client serves.
    pub fn target(&self) -> &RelayTarget {
        &self.target
    }

    /// Close the control socket with 1000 and end every relayed session.
    pub async fn shutdown(mut self) {
        let _ = self.stop.send(true);
        let _ = (&mut self.task).await;
    }
}

impl Drop for RelayClient {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// A fresh `boot_id`.
pub fn new_boot_id() -> [u8; 16] {
    let mut id = [0u8; 16];
    if getrandom::getrandom(&mut id).is_err() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        id = nanos.to_be_bytes();
    }
    id
}

enum Ended {
    Stopped,
    Lost { ready: bool, error: String },
}

async fn run(
    host: Arc<TunnelHost>,
    dialer: Arc<Dialer>,
    boot_id: [u8; 16],
    report: RelayReport,
    mut stop: watch::Receiver<bool>,
) {
    let mut sessions = JoinSet::new();
    let mut attempt = 0usize;
    loop {
        report(RelayState::Connecting);
        let ended = control(&host, &dialer, boot_id, &report, &mut sessions, &mut stop).await;
        let Ended::Lost { ready, error } = ended else {
            dialer.close_pipes().await;
            return;
        };
        if ready {
            attempt = 0;
        }
        report(RelayState::Error(error));
        let delay = tokio::time::sleep(backoff(attempt));
        tokio::pin!(delay);
        attempt = attempt.saturating_add(1);
        loop {
            tokio::select! {
                () = &mut delay => break,
                () = stopped(&mut stop) => {
                    dialer.close_pipes().await;
                    return;
                }
                Some(_) = sessions.join_next(), if !sessions.is_empty() => {}
            }
        }
    }
}

async fn stopped(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|s| *s).await;
}

fn backoff(attempt: usize) -> Duration {
    let base = BACKOFF_SECS
        .get(attempt)
        .or(BACKOFF_SECS.last())
        .copied()
        .unwrap_or(30)
        * 1000;
    let mut r = [0u8; 2];
    let jitter = if getrandom::getrandom(&mut r).is_ok() {
        u64::from(u16::from_be_bytes(r)) % 401
    } else {
        200
    };
    Duration::from_millis(base * (800 + jitter) / 1000)
}

fn dial_error(e: &HrnError) -> String {
    match e {
        HrnError::Auth(_) => "relay_auth",
        HrnError::NotFound(_) => "relay_not_found",
        _ => "relay_unreachable",
    }
    .to_owned()
}

fn close_error(code: u16) -> String {
    match code {
        CLOSE_AUTH => "relay_auth",
        CLOSE_REPLACED => "relay_replaced",
        close::TIMEOUT => "relay_timeout",
        _ => "relay_lost",
    }
    .to_owned()
}

fn lost(ready: bool, error: &str) -> Ended {
    Ended::Lost {
        ready,
        error: error.to_owned(),
    }
}

/// Dial `/ws/host`, HELLO, READY, and `PWA_PUT` when the relay asks for it.
async fn open_control(
    dialer: &Dialer,
    boot_id: [u8; 16],
    stop: &mut watch::Receiver<bool>,
) -> std::result::Result<(mpsc::Receiver<WsMsg>, WsClientWriter), Ended> {
    let ws = tokio::select! {
        ws = dialer.dial("ws/host", MAX_CONTROL_FRAME) => ws,
        () = stopped(stop) => return Err(Ended::Stopped),
    };
    let ws = ws.map_err(|e| Ended::Lost {
        ready: false,
        error: dial_error(&e),
    })?;
    let (reader, mut writer) = ws.into_split();
    let mut inbound = spawn_msg_reader(reader);
    let bundle = pwa_bundle();
    let hello = ControlFrame::Hello {
        boot_id,
        pwa_sha256: bundle.sha256,
    };
    if send_frame(&mut writer, &hello).await.is_err() {
        return Err(lost(false, "relay_lost"));
    }
    let ready = tokio::select! {
        r = tokio::time::timeout(READY_TIMEOUT, next_control(&mut inbound, &mut writer)) => r,
        () = stopped(stop) => {
            let _ = writer.close(close::NORMAL).await;
            return Err(Ended::Stopped);
        }
    };
    let need_pwa = match ready {
        Err(_) => {
            let _ = writer.close(close::TIMEOUT).await;
            return Err(lost(false, "relay_timeout"));
        }
        Ok(Err(code)) => return Err(lost(false, &close_error(code))),
        Ok(Ok(ControlFrame::Ready { need_pwa })) => need_pwa,
        Ok(Ok(_)) => {
            let _ = writer.close(close::PROTOCOL).await;
            return Err(lost(false, "relay_protocol"));
        }
    };
    if need_pwa {
        let put = ControlFrame::PwaPut {
            pwa_sha256: bundle.sha256,
            csp: bundle.csp.to_owned(),
            gzip: bundle.gzip.to_vec(),
        };
        if send_frame(&mut writer, &put).await.is_err() {
            return Err(lost(true, "relay_lost"));
        }
    }
    Ok((inbound, writer))
}

/// One control connection, from dial until it ends.
async fn control(
    host: &Arc<TunnelHost>,
    dialer: &Arc<Dialer>,
    boot_id: [u8; 16],
    report: &RelayReport,
    sessions: &mut JoinSet<()>,
    stop: &mut watch::Receiver<bool>,
) -> Ended {
    let (mut inbound, mut writer) = match open_control(dialer, boot_id, stop).await {
        Ok(open) => open,
        Err(ended) => return ended,
    };
    report(RelayState::Connected);

    let (reject_tx, mut reject_rx) = mpsc::channel::<ControlFrame>(MSG_DEPTH);
    let mut keepalive = Keepalive::new();
    loop {
        tokio::select! {
            () = stopped(stop) => {
                let _ = writer.close(close::NORMAL).await;
                return Ended::Stopped;
            }
            msg = inbound.recv() => match msg.unwrap_or(WsMsg::Close(CLOSE_ABNORMAL)) {
                WsMsg::Binary(b) => match ControlFrame::decode(&b) {
                    Ok(ControlFrame::Incoming { conn_id, peer, ch }) => {
                        let Some(slot) = dialer.admit(peer) else {
                            let busy = ControlFrame::Reject { conn_id, reason: RejectReason::Busy };
                            if send_frame(&mut writer, &busy).await.is_err() {
                                return lost(true, "relay_lost");
                            }
                            continue;
                        };
                        let pipe = RelayPipe {
                            ch: ch.to_vec(),
                            conn_id,
                            dialer: Arc::clone(dialer),
                            reject: reject_tx.clone(),
                            slot: Some(slot),
                        };
                        let host = Arc::clone(host);
                        sessions.spawn(async move { host.serve(pipe, super::routes::KIND_RELAY).await });
                    }
                    Ok(ControlFrame::Ready { .. }) => {}
                    _ => {
                        let _ = writer.close(close::PROTOCOL).await;
                        return lost(true, "relay_protocol");
                    }
                },
                WsMsg::Ping(p) => {
                    if writer.send_pong(&p).await.is_err() {
                        return lost(true, "relay_lost");
                    }
                }
                WsMsg::Pong(_) => keepalive.pong(),
                WsMsg::Text(t) => {
                    if t == "ping" && writer.send_text("pong").await.is_err() {
                        return lost(true, "relay_lost");
                    }
                }
                WsMsg::Close(code) => return lost(true, &close_error(code)),
            },
            Some(frame) = reject_rx.recv() => {
                if send_frame(&mut writer, &frame).await.is_err() {
                    return lost(true, "relay_lost");
                }
            }
            due = keepalive.tick() => {
                if due == Tick::Dead {
                    let _ = writer.close(close::NORMAL).await;
                    return lost(true, "relay_timeout");
                }
                if writer.send_ping(b"hrn").await.is_err() {
                    return lost(true, "relay_lost");
                }
            }
            Some(_) = sessions.join_next(), if !sessions.is_empty() => {}
        }
    }
}

/// Next control frame before READY; pings are answered. `Err(close code)` when the socket ended.
async fn next_control(
    inbound: &mut mpsc::Receiver<WsMsg>,
    writer: &mut WsClientWriter,
) -> std::result::Result<ControlFrame, u16> {
    loop {
        match inbound.recv().await.unwrap_or(WsMsg::Close(CLOSE_ABNORMAL)) {
            WsMsg::Binary(b) => return ControlFrame::decode(&b).map_err(|_| close::PROTOCOL),
            WsMsg::Ping(p) => {
                let _ = writer.send_pong(&p).await;
            }
            WsMsg::Close(code) => return Err(code),
            WsMsg::Pong(_) | WsMsg::Text(_) => {}
        }
    }
}

async fn send_frame(writer: &mut WsClientWriter, frame: &ControlFrame) -> Result<()> {
    let bytes = frame
        .encode()
        .map_err(|e| HrnError::Internal(format!("relay frame: {e:?}")))?;
    writer.send_binary(&bytes).await
}

/// Reads on its own task so callers can select on a channel; ends with `Close` and when the
/// receiver is dropped, which releases the socket.
fn spawn_msg_reader(mut reader: WsClientReader) -> mpsc::Receiver<WsMsg> {
    let (tx, rx) = mpsc::channel(MSG_DEPTH);
    tokio::spawn(async move {
        loop {
            let msg = tokio::select! {
                m = reader.next() => m.unwrap_or(WsMsg::Close(CLOSE_ABNORMAL)),
                () = tx.closed() => return,
            };
            let end = matches!(msg, WsMsg::Close(_));
            if tx.send(msg).await.is_err() || end {
                return;
            }
        }
    });
    rx
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Tick {
    Ping,
    Dead,
}

/// Protocol Ping every [`PING_EVERY`]; no Pong within [`PONG_TIMEOUT`] is [`Tick::Dead`].
struct Keepalive {
    every: Interval,
    pong_due: Option<Instant>,
}

impl Keepalive {
    fn new() -> Self {
        Self {
            every: tokio::time::interval_at(Instant::now() + PING_EVERY, PING_EVERY),
            pong_due: None,
        }
    }

    fn pong(&mut self) {
        self.pong_due = None;
    }

    async fn tick(&mut self) -> Tick {
        if let Some(due) = self.pong_due {
            tokio::time::sleep_until(due).await;
            return Tick::Dead;
        }
        self.every.tick().await;
        self.pong_due = Some(Instant::now() + PONG_TIMEOUT);
        Tick::Ping
    }
}

/// The pipe for one INCOMING phone.
struct RelayPipe {
    ch: Vec<u8>,
    conn_id: [u8; CONN_ID_LEN],
    dialer: Arc<Dialer>,
    reject: mpsc::Sender<ControlFrame>,
    slot: Option<OwnedSemaphorePermit>,
}

type Writer = Arc<Mutex<WsClientWriter>>;

impl RecordPipe for RelayPipe {
    type Source = RelaySource;
    type Sink = RelaySink;

    fn split(self) -> (RelaySource, RelaySink) {
        let (opened_tx, opened_rx) = oneshot::channel();
        (
            RelaySource {
                ch: Some(self.ch),
                opened: Some(opened_rx),
                conn: None,
            },
            RelaySink {
                conn_id: self.conn_id,
                dialer: self.dialer,
                reject: self.reject,
                slot: self.slot,
                opened: Some(opened_tx),
                writer: None,
                closed: false,
            },
        )
    }
}

/// Receiving half: the INCOMING CH first, then the pipe socket once the sink dialed it.
struct RelaySource {
    ch: Option<Vec<u8>>,
    opened: Option<oneshot::Receiver<(mpsc::Receiver<WsMsg>, Writer)>>,
    conn: Option<(mpsc::Receiver<WsMsg>, Writer, Keepalive)>,
}

impl PipeSource for RelaySource {
    async fn recv(&mut self) -> Result<Option<Vec<u8>>> {
        if let Some(ch) = self.ch.take() {
            return Ok(Some(ch));
        }
        if self.conn.is_none() {
            let Some(opened) = self.opened.take() else {
                return Ok(None);
            };
            let Ok((rx, writer)) = opened.await else {
                return Ok(None);
            };
            self.conn = Some((rx, writer, Keepalive::new()));
        }
        let Some((rx, writer, keepalive)) = self.conn.as_mut() else {
            return Ok(None);
        };
        loop {
            tokio::select! {
                msg = rx.recv() => match msg.unwrap_or(WsMsg::Close(CLOSE_ABNORMAL)) {
                    WsMsg::Binary(frame) => return Ok(Some(frame)),
                    WsMsg::Ping(p) => writer.lock().await.send_pong(&p).await?,
                    WsMsg::Pong(_) => keepalive.pong(),
                    WsMsg::Text(t) if t == "ping" => writer.lock().await.send_text("pong").await?,
                    WsMsg::Text(_) => {
                        return Err(HrnError::Tool("text frame on a relay pipe".to_owned()));
                    }
                    WsMsg::Close(_) => return Ok(None),
                },
                due = keepalive.tick() => {
                    let mut w = writer.lock().await;
                    if due == Tick::Dead {
                        let _ = w.close(close::NORMAL).await;
                        return Ok(None);
                    }
                    w.send_ping(b"hrn").await?;
                }
            }
        }
    }
}

/// Sending half: dials `/ws/pipe/<conn_id>` on the first send (SH).
struct RelaySink {
    conn_id: [u8; CONN_ID_LEN],
    dialer: Arc<Dialer>,
    reject: mpsc::Sender<ControlFrame>,
    /// Held until SH is sent or the session closes.
    slot: Option<OwnedSemaphorePermit>,
    opened: Option<oneshot::Sender<(mpsc::Receiver<WsMsg>, Writer)>>,
    writer: Option<Writer>,
    closed: bool,
}

impl RelaySink {
    async fn reject(&mut self, reason: RejectReason) {
        let _ = self
            .reject
            .send(ControlFrame::Reject {
                conn_id: self.conn_id,
                reason,
            })
            .await;
    }
}

/// Reject reason for a handshake that closed with `code` before SH (4.7).
fn reject_reason(code: u16) -> RejectReason {
    match code {
        close::REJECTED => RejectReason::UnknownKey,
        close::PROTOCOL => RejectReason::BadKey,
        close::VERSION => RejectReason::Version,
        close::DUPLICATE => RejectReason::Duplicate,
        _ => RejectReason::Busy,
    }
}

impl PipeSink for RelaySink {
    async fn send(&mut self, frame: Vec<u8>) -> Result<()> {
        if self.closed {
            return Err(HrnError::Io("pipe closed".to_owned()));
        }
        if self.writer.is_none() {
            let tail = format!("ws/pipe/{}", conn_id_b64(&self.conn_id));
            let ws = match self.dialer.dial(&tail, MAX_PIPE_FRAME).await {
                Ok(ws) => ws,
                Err(e) => {
                    self.closed = true;
                    self.reject(RejectReason::Busy).await;
                    return Err(e);
                }
            };
            let (reader, writer) = ws.into_split();
            let writer = Arc::new(Mutex::new(writer));
            self.dialer.track(&writer);
            if let Some(opened) = self.opened.take() {
                let _ = opened.send((spawn_msg_reader(reader), Arc::clone(&writer)));
            }
            self.writer = Some(writer);
            self.slot = None;
        }
        match self.writer.as_ref() {
            Some(w) => w.lock().await.send_binary(&frame).await,
            None => Err(HrnError::Io("pipe closed".to_owned())),
        }
    }

    async fn close(&mut self, code: u16) {
        if self.closed {
            return;
        }
        self.closed = true;
        self.slot = None;
        match self.writer.as_ref() {
            Some(w) => {
                let _ = w.lock().await.close(code).await;
            }
            None => self.reject(reject_reason(code)).await,
        }
    }
}

#[cfg(test)]
#[path = "relay_client_tests.rs"]
mod tests;
