//! One tunnel session: the host side of the handshake (3.2), the pairing protocol (3.4) and the
//! REQ/RES multiplexer in front of `dispatch()` (4.1-4.3).

use super::TunnelHost;
use super::flow::{CHUNK, MAX_STREAMS, OutRecord, Outbox, STREAM_WINDOW};
use super::pipe::{PipeSink, PipeSource, RecordPipe, close};
use crate::http_util::{HeaderProfile, RespBody, err_to_response, json_error};
use crate::mobile_web::{DispatchRequest, ServerState, dispatch};
use crate::mobile_web_auth::AuthedDevice;
use crate::mux_server::{PtyMsg, bridge_pty, open_pty};
use crate::remote_e2ee::devices::parse_role;
use crate::remote_e2ee::pairing::{Begin, DenyReason, Outcome, PairingBook, Phase, Ticket};
use bytes::Bytes;
use hrn_edge_e2ee::record::kind;
use hrn_edge_e2ee::suite::PAIR_NONCE_LEN;
use hrn_edge_e2ee::{
    ClientHello, Error as E2eeError, HostHs, HostRand, Mode, Opener, Record, Sealer, SessionKeys,
    b64, find_key, pairing,
};
use http::{HeaderMap, HeaderName, HeaderValue, Method, Response, StatusCode};
use http_body_util::{BodyExt as _, Full};
use serde::Deserialize;
use serde_json::json;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio::task::{AbortHandle, JoinSet};

/// CH must arrive this soon after the pipe opens.
pub const HELLO_TIMEOUT: Duration = Duration::from_secs(8);
/// CF must arrive this soon after SH.
pub const CF_TIMEOUT: Duration = Duration::from_secs(10);
/// Request body cap per REQ.
pub const MAX_REQ_BODY: usize = 8 * 1024 * 1024;
const PROFILE: HeaderProfile = HeaderProfile::Web;
const INBOUND_DEPTH: usize = 64;
const PTY_DEPTH: usize = 64;
const MAX_LABEL: usize = 64;
const MAX_PLATFORM: usize = 32;
const WRITER_DRAIN: Duration = Duration::from_secs(2);

pub(crate) async fn serve<P: RecordPipe>(host: Arc<TunnelHost>, pipe: P, route: String) {
    let (src, mut sink) = pipe.split();
    let mut inbound = spawn_reader(src);
    match handshake(&host, &mut inbound, &mut sink).await {
        Err(Some(code)) => sink.close(code).await,
        Err(None) => {}
        Ok(Accepted::Paired { dev_id, keys }) => {
            paired_session(host, inbound, sink, dev_id, keys, route).await;
        }
        Ok(Accepted::Pairing { ticket, keys }) => {
            pairing_session(host, inbound, sink, ticket, keys).await;
        }
    }
}

enum Accepted {
    Paired {
        dev_id: String,
        keys: SessionKeys,
    },
    Pairing {
        ticket: TicketGuard,
        keys: SessionKeys,
    },
}

/// Gives the pairing back (`CREATED`, interrupted) unless the session finished it.
pub(crate) struct TicketGuard {
    book: Arc<PairingBook>,
    ticket: Ticket,
}

impl Drop for TicketGuard {
    fn drop(&mut self) {
        self.book.dropped(&self.ticket);
    }
}

/// Reads the pipe on its own task, so the session can select on a channel instead of on a
/// read that is not cancel-safe.
fn spawn_reader<S: PipeSource>(mut src: S) -> mpsc::Receiver<Vec<u8>> {
    let (tx, rx) = mpsc::channel(INBOUND_DEPTH);
    tokio::spawn(async move {
        while let Ok(Some(frame)) = src.recv().await {
            if tx.send(frame).await.is_err() {
                break;
            }
        }
    });
    rx
}

/// `Err(Some(code))`: close with `code`; `Err(None)`: the peer is already gone.
async fn handshake<K: PipeSink>(
    host: &Arc<TunnelHost>,
    inbound: &mut mpsc::Receiver<Vec<u8>>,
    sink: &mut K,
) -> Result<Accepted, Option<u16>> {
    let timeouts = host.timeouts();
    let first = match tokio::time::timeout(timeouts.hello, inbound.recv()).await {
        Err(_) => return Err(Some(close::TIMEOUT)),
        Ok(None) => return Err(None),
        Ok(Some(f)) => f,
    };
    let ch = ClientHello::parse(&first).map_err(|e| {
        Some(if e == E2eeError::Version {
            close::VERSION
        } else {
            close::PROTOCOL
        })
    })?;
    let candidates = match ch.mode {
        Mode::Paired => host.devices.candidates(),
        Mode::Pairing => host.pairings.candidates(),
    };
    let idx =
        find_key(&ch, candidates.iter().map(|(_, k)| k.as_ref())).ok_or(Some(close::REJECTED))?;
    let (id, key) = candidates.get(idx).ok_or(Some(close::REJECTED))?;
    if !host.remember_tag(ch.tag) {
        return Err(Some(close::DUPLICATE));
    }
    let mut ticket = None;
    let slot_key = match ch.mode {
        Mode::Paired => format!("dev:{id}"),
        Mode::Pairing => {
            match host.pairings.begin(id) {
                Begin::Session(t) => {
                    ticket = Some(TicketGuard {
                        book: Arc::clone(&host.pairings),
                        ticket: t,
                    });
                }
                Begin::Contested => return Err(Some(close::BUSY)),
                Begin::Gone => return Err(Some(close::REJECTED)),
            }
            format!("pair:{id}")
        }
    };
    let mut slot = host.acquire_slot(&slot_key).ok_or(Some(close::BUSY))?;
    let rand = host_rand().map_err(|()| Some(close::PROTOCOL))?;
    let (hs, sh) = HostHs::respond(&ch, key, &rand).map_err(|e| {
        Some(if e == E2eeError::UnknownKey {
            close::REJECTED
        } else {
            close::PROTOCOL
        })
    })?;
    drop(rand);
    sink.send(sh).await.map_err(|_| None)?;
    let cf = tokio::select! {
        cf = tokio::time::timeout(timeouts.cf, inbound.recv()) => match cf {
            Err(_) => return Err(Some(close::TIMEOUT)),
            Ok(None) => return Err(None),
            Ok(Some(cf)) => cf,
        },
        _ = &mut slot.cancelled => return Err(Some(close::BUSY)),
    };
    let keys = hs.finish(&cf).map_err(|_| Some(close::REJECTED))?;
    drop(slot);
    Ok(match ticket {
        Some(ticket) => {
            if !host.pairings.advance(&ticket.ticket, Phase::AwaitHello) {
                return Err(Some(close::BUSY));
            }
            Accepted::Pairing { ticket, keys }
        }
        None => Accepted::Paired {
            dev_id: id.clone(),
            keys,
        },
    })
}

fn host_rand() -> Result<HostRand, ()> {
    let mut rand = HostRand {
        e_h: [0; 32],
        m: [0; 32],
    };
    getrandom::getrandom(&mut rand.e_h).map_err(|_| ())?;
    getrandom::getrandom(&mut rand.m).map_err(|_| ())?;
    Ok(rand)
}

/// Seals records straight onto the pipe; used before the multiplexer runs.
struct Direct<K> {
    sealer: Sealer,
    sink: K,
}

impl<K: PipeSink> Direct<K> {
    async fn send(&mut self, kind: u8, payload: &[u8]) -> bool {
        match self.sealer.seal(kind, 0, payload) {
            Ok(frame) => self.sink.send(frame).await.is_ok(),
            Err(_) => false,
        }
    }

    async fn close_with(&mut self, code: &str, ws: u16) {
        let _ = self
            .send(kind::CLOSE, json!({ "code": code }).to_string().as_bytes())
            .await;
        self.sink.close(ws).await;
    }
}

#[derive(Deserialize)]
struct HelloMsg {
    #[serde(default)]
    label: String,
    #[serde(default)]
    platform: String,
    commit: String,
}

#[derive(Deserialize)]
struct RevealMsg {
    n_c: String,
}

enum Step {
    Record(Record),
    Kicked(DenyReason),
    Timeout,
    Gone,
    Fatal,
}

/// Next stream-0 record of a pairing session, answering PING on the way.
async fn pairing_step<K: PipeSink>(
    inbound: &mut mpsc::Receiver<Vec<u8>>,
    opener: &mut Opener,
    out: &mut Direct<K>,
    kick: &mut oneshot::Receiver<DenyReason>,
    deadline: tokio::time::Instant,
) -> Step {
    loop {
        let frame = tokio::select! {
            f = inbound.recv() => f,
            r = &mut *kick => return r.map_or(Step::Gone, Step::Kicked),
            () = tokio::time::sleep_until(deadline) => return Step::Timeout,
        };
        let Some(frame) = frame else {
            return Step::Gone;
        };
        let Ok(rec) = opener.open(&frame) else {
            return Step::Fatal;
        };
        match rec.kind {
            kind::PING => {
                if !out.send(kind::PONG, &rec.payload).await {
                    return Step::Gone;
                }
            }
            kind::CLOSE => return Step::Gone,
            _ => return Step::Record(rec),
        }
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "one linear walk through the 3.4 pairing steps"
)]
async fn pairing_session<K: PipeSink>(
    host: Arc<TunnelHost>,
    mut inbound: mpsc::Receiver<Vec<u8>>,
    sink: K,
    mut guard: TicketGuard,
    keys: SessionKeys,
) {
    let Some(k_sas) = keys.k_sas.as_ref().map(|k| zeroize::Zeroizing::new(**k)) else {
        return;
    };
    let (sealer, mut opener) = keys.host_records();
    drop(keys);
    let mut out = Direct { sealer, sink };
    let info = host.info().clone();
    let session = json!({"v":1,"pairing":true,"host_name":info.host_name,
        "host_uuid":info.host_uuid,"build":info.build});
    if !out
        .send(kind::SESSION, session.to_string().as_bytes())
        .await
    {
        return;
    }
    let book = Arc::clone(&host.pairings);
    let timeouts = host.timeouts();

    let deadline = tokio::time::Instant::now() + timeouts.step;
    let hello = match pairing_step(
        &mut inbound,
        &mut opener,
        &mut out,
        &mut guard.ticket.kick,
        deadline,
    )
    .await
    {
        Step::Record(r) if r.kind == kind::HELLO => r,
        other => return end_pairing(&book, &guard, &mut out, other).await,
    };
    let Some((label, platform, commit)) = parse_hello(&hello.payload) else {
        return out.close_with("PROTOCOL", close::PROTOCOL).await;
    };
    let mut n_h = [0u8; PAIR_NONCE_LEN];
    if getrandom::getrandom(&mut n_h).is_err() {
        return out.close_with("SHUTDOWN", close::PROTOCOL).await;
    }
    let nonce = json!({ "n_h": b64::encode(&n_h) });
    if !out
        .send(kind::PAIR_NONCE, nonce.to_string().as_bytes())
        .await
        || !book.advance(&guard.ticket, Phase::AwaitReveal)
    {
        return;
    }

    let deadline = tokio::time::Instant::now() + timeouts.step;
    let reveal = match pairing_step(
        &mut inbound,
        &mut opener,
        &mut out,
        &mut guard.ticket.kick,
        deadline,
    )
    .await
    {
        Step::Record(r) if r.kind == kind::PAIR_REVEAL => r,
        other => return end_pairing(&book, &guard, &mut out, other).await,
    };
    let Some(n_c) = serde_json::from_slice::<RevealMsg>(&reveal.payload)
        .ok()
        .and_then(|m| decode_b64::<PAIR_NONCE_LEN>(&m.n_c))
    else {
        return out.close_with("PROTOCOL", close::PROTOCOL).await;
    };
    if pairing::verify_commit(&commit, &n_c).is_err() {
        book.finish(&guard.ticket, Outcome::Failed);
        return out.close_with("PAIR_FAIL", close::REJECTED).await;
    }
    let code = pairing::sas(&k_sas, &n_c, &n_h);
    let Ok(decision) = book.await_decision(&guard.ticket, &label, &platform, code) else {
        return;
    };
    if !out.send(kind::PAIR_STATE, br#"{"state":"confirm"}"#).await {
        return;
    }

    let deadline = tokio::time::Instant::now() + timeouts.decision;
    let allow = tokio::select! {
        d = decision => d.unwrap_or(false),
        r = &mut guard.ticket.kick => {
            return deny(&book, &guard, &mut out, r.unwrap_or(DenyReason::Denied)).await;
        }
        () = tokio::time::sleep_until(deadline) => {
            return deny(&book, &guard, &mut out, DenyReason::Timeout).await;
        }
        step = wait_gone(&mut inbound, &mut opener, &mut out, deadline) => {
            return end_pairing(&book, &guard, &mut out, step).await;
        }
    };
    if !allow {
        return deny(&book, &guard, &mut out, DenyReason::Denied).await;
    }
    let role = guard.ticket.role;
    let Ok((dev_id, psk)) = host.devices.add_pending(&label, &platform, role) else {
        return deny(&book, &guard, &mut out, DenyReason::Denied).await;
    };
    let grant = json!({"dev_id":dev_id,"psk":b64::encode(psk.as_slice()),"role":role.as_str(),
        "host_uuid":info.host_uuid,"host_name":info.host_name,"routes":host.routes()});
    let sent = out.send(kind::GRANT, grant.to_string().as_bytes()).await;
    if sent {
        book.finish(&guard.ticket, Outcome::Granted(dev_id));
        out.sink.close(close::NORMAL).await;
    } else {
        let _ = host.devices.revoke(&dev_id);
    }
}

/// While waiting for the decision: answer pings, report when the phone leaves.
async fn wait_gone<K: PipeSink>(
    inbound: &mut mpsc::Receiver<Vec<u8>>,
    opener: &mut Opener,
    out: &mut Direct<K>,
    decision_deadline: tokio::time::Instant,
) -> Step {
    let (_never_tx, mut never) = oneshot::channel();
    let far = decision_deadline + Duration::from_mins(1);
    loop {
        match pairing_step(inbound, opener, out, &mut never, far).await {
            Step::Record(_) => return Step::Fatal,
            Step::Timeout => {}
            other => return other,
        }
    }
}

async fn end_pairing<K: PipeSink>(
    book: &PairingBook,
    guard: &TicketGuard,
    out: &mut Direct<K>,
    step: Step,
) {
    match step {
        Step::Kicked(reason) => deny(book, guard, out, reason).await,
        Step::Timeout => out.close_with("IDLE", close::TIMEOUT).await,
        Step::Record(_) | Step::Fatal => out.close_with("PROTOCOL", close::PROTOCOL).await,
        Step::Gone => {}
    }
}

async fn deny<K: PipeSink>(
    book: &PairingBook,
    guard: &TicketGuard,
    out: &mut Direct<K>,
    reason: DenyReason,
) {
    book.finish(&guard.ticket, Outcome::Denied(reason));
    let msg = json!({ "reason": reason.as_str() });
    let _ = out.send(kind::DENIED, msg.to_string().as_bytes()).await;
    out.sink.close(close::NORMAL).await;
}

fn parse_hello(payload: &[u8]) -> Option<(String, String, [u8; 32])> {
    let msg: HelloMsg = serde_json::from_slice(payload).ok()?;
    let commit = decode_b64::<32>(&msg.commit)?;
    let label: String = msg
        .label
        .chars()
        .filter(|c| !c.is_control())
        .take(MAX_LABEL)
        .collect();
    let label = label.trim();
    let platform: String = msg
        .platform
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .take(MAX_PLATFORM)
        .collect();
    let label = if label.is_empty() { "Phone" } else { label };
    Some((label.to_owned(), platform, commit))
}

/// Unpadded base64url as the pair link uses, or standard base64 with padding.
fn decode_b64<const N: usize>(s: &str) -> Option<[u8; N]> {
    use base64::Engine as _;
    b64::decode_array::<N>(s).ok().or_else(|| {
        base64::engine::general_purpose::STANDARD
            .decode(s)
            .ok()
            .and_then(|v| v.try_into().ok())
    })
}

/// Streams tracked at once, refused ones included; one more closes the session.
pub const MAX_TRACKED_STREAMS: usize = MAX_STREAMS * 2;

/// REQ head.
#[derive(Deserialize)]
struct ReqHead {
    m: String,
    p: String,
    #[serde(default)]
    h: HashMap<String, String>,
    #[serde(default)]
    up: Option<String>,
}

enum InStream {
    Body {
        head: ReqHead,
        body: Vec<u8>,
    },
    Discard,
    Pty {
        input: mpsc::UnboundedSender<Vec<u8>>,
        unacked: Arc<AtomicU64>,
        task: AbortHandle,
    },
    Running(AbortHandle),
}

impl InStream {
    fn is_done(&self, out: &Outbox, id: u32) -> bool {
        match self {
            Self::Running(_) => !out.has_stream(id),
            Self::Body { .. } | Self::Discard | Self::Pty { .. } => false,
        }
    }
}

struct Mux {
    state: Arc<ServerState>,
    authed: AuthedDevice,
    out: Arc<Outbox>,
    streams: HashMap<u32, InStream>,
    tasks: JoinSet<()>,
}

/// Why the multiplexer stopped.
enum Stop {
    /// Close the pipe with this code after the queued control records went out.
    Close(u16),
}

async fn paired_session<K: PipeSink>(
    host: Arc<TunnelHost>,
    mut inbound: mpsc::Receiver<Vec<u8>>,
    sink: K,
    dev_id: String,
    keys: SessionKeys,
    route: String,
) {
    let (sealer, mut opener) = keys.host_records();
    drop(keys);
    let Some(state) = host.server() else {
        let mut d = Direct { sealer, sink };
        return d.close_with("SHUTDOWN", close::NORMAL).await;
    };
    let Ok(Some(device)) = host.devices.handshake_ok(&dev_id, &route) else {
        let mut d = Direct { sealer, sink };
        return d.close_with("REVOKED", close::GONE).await;
    };
    let role = parse_role(&device.role);
    let _live = host.devices.session_opened(&dev_id);
    let mut revoked = host.devices.revocation_watch(&dev_id);
    let mut shutdown = state.shutdown_watch();
    let mut routes = host.subscribe_routes();

    let out = Arc::new(Outbox::new());
    let info = host.info();
    let session = json!({"v":1,"host_uuid":info.host_uuid,"host_name":info.host_name,
        "dev_id":dev_id,"role":role.as_str(),"build":info.build,"api":2,"pwa":host.pwa_hash(),
        "max_streams":MAX_STREAMS,"window":STREAM_WINDOW});
    out.control(OutRecord::new(kind::SESSION, 0, session.to_string()));
    let book = routes.borrow_and_update().clone();
    out.control(OutRecord::new(kind::ROUTES, 0, to_json(&book)));

    let code = Arc::new(AtomicU16::new(close::NORMAL));
    let mut writer = tokio::spawn(write_loop(
        Arc::clone(&out),
        sealer,
        sink,
        Arc::clone(&code),
    ));
    let mut mux = Mux {
        state,
        authed: AuthedDevice {
            device_id: dev_id,
            role,
        },
        out: Arc::clone(&out),
        streams: HashMap::new(),
        tasks: JoinSet::new(),
    };

    let stop = loop {
        tokio::select! {
            frame = inbound.recv() => {
                let Some(frame) = frame else { break Stop::Close(close::NORMAL) };
                let rec = match opener.open(&frame) {
                    Ok(rec) => rec,
                    Err(e) => {
                        out.control(close_record(if e == E2eeError::RecAuth { "REC_AUTH" } else { "PROTOCOL" }));
                        break Stop::Close(close::PROTOCOL);
                    }
                };
                if let Some(stop) = mux.on_record(rec) {
                    break stop;
                }
            }
            _ = revoked.wait_for(|r| *r) => {
                out.control(OutRecord::new(kind::REVOKED, 0, Vec::new()));
                break Stop::Close(close::GONE);
            }
            _ = shutdown.wait_for(|s| *s) => {
                out.control(close_record("SHUTDOWN"));
                break Stop::Close(close::NORMAL);
            }
            changed = routes.changed() => {
                if changed.is_ok() {
                    let book = routes.borrow_and_update().clone();
                    out.control(OutRecord::new(kind::ROUTES, 0, to_json(&book)));
                }
            }
            _ = &mut writer => return,
            Some(_) = mux.tasks.join_next(), if !mux.tasks.is_empty() => {}
        }
    };
    let Stop::Close(c) = stop;
    code.store(c, Ordering::Relaxed);
    mux.tasks.abort_all();
    out.close();
    if tokio::time::timeout(WRITER_DRAIN, &mut writer)
        .await
        .is_err()
    {
        writer.abort();
    }
}

async fn write_loop<K: PipeSink>(
    out: Arc<Outbox>,
    mut sealer: Sealer,
    mut sink: K,
    code: Arc<AtomicU16>,
) {
    while let Some(rec) = out.next().await {
        if sealer.must_rotate() {
            if let Ok(frame) = sealer.seal(kind::CLOSE, 0, br#"{"code":"ROTATE"}"#) {
                let _ = sink.send(frame).await;
            }
            break;
        }
        let Ok(frame) = sealer.seal(rec.kind, rec.stream, &rec.payload) else {
            break;
        };
        if sink.send(frame).await.is_err() {
            out.close();
            return;
        }
    }
    out.close();
    sink.close(code.load(Ordering::Relaxed)).await;
}

fn close_record(code: &str) -> OutRecord {
    OutRecord::new(kind::CLOSE, 0, json!({ "code": code }).to_string())
}

fn to_json<T: serde::Serialize>(v: &T) -> Vec<u8> {
    serde_json::to_vec(v).unwrap_or_default()
}

fn res_err(code: &str, msg: &str) -> Vec<u8> {
    json!({ "code": code, "msg": msg }).to_string().into_bytes()
}

impl Mux {
    fn on_record(&mut self, rec: Record) -> Option<Stop> {
        let id = rec.stream;
        match rec.kind {
            kind::REQ => return self.on_req(id, &rec.payload),
            kind::REQ_BODY => return self.on_body(id, rec.payload),
            kind::REQ_END => self.on_end(id),
            kind::CANCEL => {
                if let Some(s) = self.streams.remove(&id) {
                    match s {
                        InStream::Running(task) | InStream::Pty { task, .. } => task.abort(),
                        InStream::Body { .. } | InStream::Discard => {}
                    }
                    self.out.forget(id);
                    self.out
                        .reject(id, res_err("cancelled", "cancelled by the client"));
                }
            }
            kind::WINDOW => {
                let n = <[u8; 4]>::try_from(rec.payload.as_slice())
                    .map(u32::from_be_bytes)
                    .ok()?;
                if id != 0 {
                    self.out.credit(id, n);
                }
            }
            kind::PING => self.out.control(OutRecord::new(kind::PONG, 0, rec.payload)),
            kind::PONG => {}
            kind::CLOSE => return Some(Stop::Close(close::NORMAL)),
            _ => {
                self.out.control(close_record("PROTOCOL"));
                return Some(Stop::Close(close::PROTOCOL));
            }
        }
        None
    }

    fn protocol(&self) -> Stop {
        self.out.control(close_record("PROTOCOL"));
        Stop::Close(close::PROTOCOL)
    }

    fn on_req(&mut self, id: u32, payload: &[u8]) -> Option<Stop> {
        self.streams.retain(|sid, s| !s.is_done(&self.out, *sid));
        if self.streams.contains_key(&id) || self.out.has_stream(id) {
            return Some(self.protocol());
        }
        let Ok(head) = serde_json::from_slice::<ReqHead>(payload) else {
            return Some(self.protocol());
        };
        if self.streams.len() >= MAX_TRACKED_STREAMS {
            return Some(self.protocol());
        }
        if self.streams.len() >= MAX_STREAMS {
            self.out.reject(
                id,
                res_err("too_many_streams", "too many concurrent streams"),
            );
            self.streams.insert(id, InStream::Discard);
            return None;
        }
        if head.up.as_deref() == Some("pty") {
            self.start_pty(id, &head);
        } else {
            self.streams.insert(
                id,
                InStream::Body {
                    head,
                    body: Vec::new(),
                },
            );
        }
        None
    }

    fn on_body(&mut self, id: u32, payload: Vec<u8>) -> Option<Stop> {
        let len = u32::try_from(payload.len()).unwrap_or(u32::MAX);
        match self.streams.get_mut(&id) {
            Some(InStream::Body { body, .. }) => {
                if body.len() + payload.len() > MAX_REQ_BODY {
                    self.out
                        .reject(id, res_err("too_large", "request body over 8 MiB"));
                    self.streams.insert(id, InStream::Discard);
                } else {
                    body.extend_from_slice(&payload);
                }
                self.out.control(window(id, len));
            }
            Some(InStream::Discard) => self.out.control(window(id, len)),
            Some(InStream::Pty { input, unacked, .. }) => {
                let pending = unacked.fetch_add(u64::from(len), Ordering::Relaxed);
                if pending + u64::from(len) > u64::from(STREAM_WINDOW) {
                    return Some(self.protocol());
                }
                let _ = input.send(payload);
            }
            Some(InStream::Running(_)) => return Some(self.protocol()),
            None => {}
        }
        None
    }

    fn on_end(&mut self, id: u32) {
        match self.streams.remove(&id) {
            Some(InStream::Body { head, body }) => {
                self.out.open(id, false);
                let task = self.tasks.spawn(run_request(
                    Arc::clone(&self.state),
                    self.authed.clone(),
                    Arc::clone(&self.out),
                    id,
                    head,
                    body,
                ));
                self.streams.insert(id, InStream::Running(task));
            }
            Some(InStream::Pty { input, task, .. }) => {
                drop(input);
                self.streams.insert(id, InStream::Running(task));
            }
            Some(other @ InStream::Running(_)) => {
                self.streams.insert(id, other);
            }
            Some(InStream::Discard) | None => {}
        }
    }

    fn start_pty(&mut self, id: u32, head: &ReqHead) {
        self.out.open(id, true);
        let (input, input_rx) = mpsc::unbounded_channel();
        let unacked = Arc::new(AtomicU64::new(0));
        let task = self.tasks.spawn(run_pty(
            Arc::clone(&self.state),
            self.authed.clone(),
            Arc::clone(&self.out),
            id,
            head.p.clone(),
            input_rx,
            Arc::clone(&unacked),
        ));
        self.streams.insert(
            id,
            InStream::Pty {
                input,
                unacked,
                task,
            },
        );
    }
}

fn window(id: u32, n: u32) -> OutRecord {
    OutRecord::new(kind::WINDOW, id, n.to_be_bytes().to_vec())
}

fn split_path(p: &str) -> (&str, Option<&str>) {
    match p.split_once('?') {
        Some((path, q)) => (path, Some(q)),
        None => (p, None),
    }
}

/// Retry rules the tunnel adds on top of the HTTP routes (4.4).
fn tunnel_rule(method: &Method, segs: &[&str], body: &[u8]) -> Option<&'static str> {
    if *method != Method::POST {
        return None;
    }
    let field = match segs {
        ["api", "mux", "tabs", _, "prompt"] => "client_msg_id",
        ["api", "mux", "tabs", _, "cancel"] => "turn_id",
        _ => return None,
    };
    let present = serde_json::from_slice::<serde_json::Value>(body)
        .ok()
        .and_then(|v| v.get(field).and_then(|f| f.as_str()).map(str::to_owned))
        .is_some_and(|s| !s.is_empty());
    if present {
        None
    } else if field == "turn_id" {
        Some("tunnel clients must send turn_id")
    } else {
        Some("tunnel clients must send client_msg_id")
    }
}

async fn run_request(
    state: Arc<ServerState>,
    authed: AuthedDevice,
    out: Arc<Outbox>,
    id: u32,
    head: ReqHead,
    body: Vec<u8>,
) {
    let (path, query) = split_path(&head.p);
    let segs: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    let Ok(method) = Method::from_bytes(head.m.as_bytes()) else {
        out.forget(id);
        out.reject(id, res_err("bad_request", "bad method"));
        return;
    };
    if let Some(msg) = tunnel_rule(&method, &segs, &body) {
        let resp = json_error(PROFILE, StatusCode::BAD_REQUEST, msg);
        return send_response(&out, id, resp).await;
    }
    let mut headers = HeaderMap::new();
    for (k, v) in &head.h {
        if let (Ok(k), Ok(v)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(v),
        ) {
            headers.insert(k, v);
        }
    }
    let req = DispatchRequest {
        method: &method,
        segs: &segs,
        query,
        headers: &headers,
        body: Full::new(Bytes::from(body))
            .map_err(|never| match never {})
            .boxed_unsync(),
        sse_keepalive: false,
    };
    let resp = dispatch(&state, &authed, req).await;
    send_response(&out, id, resp).await;
}

async fn send_response(out: &Outbox, id: u32, resp: Response<RespBody>) {
    let (parts, body) = resp.into_parts();
    let mut h = serde_json::Map::new();
    if let Some(ct) = parts
        .headers
        .get(http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
    {
        h.insert("content-type".to_owned(), ct.into());
    }
    let head = json!({ "s": parts.status.as_u16(), "h": h });
    out.head(id, head.to_string().into_bytes());
    match body {
        RespBody::Once(Some(bytes)) => {
            if !out.data(id, bytes).await {
                return;
            }
        }
        RespBody::Once(None) => {}
        RespBody::Stream(mut rx) => {
            while let Some(chunk) = rx.recv().await {
                if !out.data(id, chunk).await {
                    return;
                }
            }
        }
    }
    out.end(id, None);
}

async fn run_pty(
    state: Arc<ServerState>,
    authed: AuthedDevice,
    out: Arc<Outbox>,
    id: u32,
    p: String,
    mut input_rx: mpsc::UnboundedReceiver<Vec<u8>>,
    unacked: Arc<AtomicU64>,
) {
    let (path, query) = split_path(&p);
    let segs: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    let ["ws", "pty", pane_id] = segs.as_slice() else {
        return send_response(
            &out,
            id,
            json_error(PROFILE, StatusCode::NOT_FOUND, "unknown PTY route"),
        )
        .await;
    };
    let pane_id = (*pane_id).to_owned();
    let Some(mux) = state.backend_mux() else {
        return send_response(
            &out,
            id,
            json_error(PROFILE, StatusCode::NOT_FOUND, "mux backend unavailable"),
        )
        .await;
    };
    let param = |name: &str| {
        query.and_then(|q| {
            q.split('&')
                .find_map(|kv| kv.strip_prefix(name)?.strip_prefix('='))
                .and_then(|v| v.parse::<u16>().ok())
        })
    };
    let size = param("cols").zip(param("rows"));
    let open = match open_pty(&mux, &pane_id, authed.role.can_control(), size).await {
        Ok(open) => open,
        Err(err) => return send_response(&out, id, err_to_response(PROFILE, &err)).await,
    };
    out.head(id, br#"{"s":101}"#.to_vec());
    let (in_tx, in_rx) = mpsc::channel(PTY_DEPTH);
    let (out_tx, mut out_rx) = mpsc::channel::<PtyMsg>(PTY_DEPTH);
    let stop = state.stream_stop(&authed.device_id);
    let feed = async {
        while let Some(payload) = input_rx.recv().await {
            let len = u32::try_from(payload.len()).unwrap_or(u32::MAX);
            let msg = match payload.split_first() {
                Some((1, text)) => String::from_utf8(text.to_vec()).ok().map(PtyMsg::Text),
                Some((2, data)) => Some(PtyMsg::Binary(Bytes::copy_from_slice(data))),
                _ => None,
            };
            if let Some(msg) = msg
                && in_tx.send(msg).await.is_err()
            {
                break;
            }
            unacked.fetch_sub(u64::from(len), Ordering::Relaxed);
            out.control(window(id, len));
        }
        drop(in_tx);
    };
    let pump = async {
        while let Some(msg) = out_rx.recv().await {
            let (op, data): (u8, Bytes) = match msg {
                PtyMsg::Text(t) => (1, Bytes::from(t)),
                PtyMsg::Binary(b) => (2, b),
            };
            for piece in data.chunks(CHUNK - 1) {
                let mut rec = Vec::with_capacity(piece.len() + 1);
                rec.push(op);
                rec.extend_from_slice(piece);
                if !out.data(id, Bytes::from(rec)).await {
                    return;
                }
            }
        }
    };
    tokio::join!(
        bridge_pty(mux, pane_id, open, stop, in_rx, out_tx),
        feed,
        pump
    );
    out.end(id, None);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tunnel_requires_retry_keys() {
        let prompt = ["api", "mux", "tabs", "t1", "prompt"];
        let cancel = ["api", "mux", "tabs", "t1", "cancel"];
        assert!(tunnel_rule(&Method::POST, &prompt, br#"{"prompt":"hi"}"#).is_some());
        assert!(
            tunnel_rule(
                &Method::POST,
                &prompt,
                br#"{"prompt":"hi","client_msg_id":"m1"}"#
            )
            .is_none()
        );
        assert!(tunnel_rule(&Method::POST, &cancel, b"").is_some());
        assert!(tunnel_rule(&Method::POST, &cancel, br#"{"turn_id":"t"}"#).is_none());
        assert!(tunnel_rule(&Method::GET, &prompt, b"").is_none());
    }

    #[test]
    fn hello_is_sanitized() {
        let commit = b64::encode(&[7u8; 32]);
        let raw =
            json!({"label":"iPhone\u{0007} - Safari","platform":"ios-pwa<script>","commit":commit});
        let (label, platform, c) = parse_hello(raw.to_string().as_bytes()).expect("hello");
        assert_eq!(label, "iPhone - Safari");
        assert_eq!(platform, "ios-pwascript");
        assert_eq!(c, [7u8; 32]);
        assert!(parse_hello(br#"{"label":"x","commit":"short"}"#).is_none());
    }
}
