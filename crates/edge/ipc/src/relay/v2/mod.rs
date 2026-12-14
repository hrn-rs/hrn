//! Relay v2 (section 5): a single-owner blind relay for `pq-e2ee-v1`. A phone's `ClientHello` is
//! its admission ticket; the daemon answers on a dedicated pipe socket and the relay bridges
//! the two sockets 1:1 without parsing, dropping or merging frames.

mod limits;
mod pwa;
mod room;

pub use limits::{Cidr, IpLimits, IpTable, ProxyTrust, Refusal, client_ip, ip_key};

use bytes::Bytes;
use hrn_edge_e2ee::relay_id::{parse_conn_id, relay_key_matches, verify_hid};
use hrn_edge_e2ee::relay_wire::{ControlFrame, MAX_CONTROL_FRAME, MAX_PIPE_FRAME};
use hrn_edge_http::{
    UpgradedWsWriter, WsMsg, WsMsgReader, ct_eq, is_too_large, send_close_code, split_upgraded_ws,
    ws_upgrade_response,
};
use http::{HeaderMap, Request, Response, StatusCode, header};
use http_body_util::Full;
use hyper::body::Incoming;
use pwa::{Pwa, asset_response, manifest_response, text};
use room::{
    CLOSE_LIMIT, CLOSE_PROTOCOL, CLOSE_TIMEOUT, CLOSE_TOO_LARGE, Hub, Link, LinkRx, Out, PhoneAct,
    partner_code,
};
use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

pub(crate) use room::Hub as V2Hub;

/// Default relay buffer per bridged direction: the 4 MiB flow-control bound plus 128 KiB.
pub const DEFAULT_BRIDGE_BUFFER_BYTES: usize = 4 * 1024 * 1024 + 128 * 1024;

/// Relay v2 settings. Without `op_token` every `/h/` path answers 404.
#[derive(Clone, Debug)]
pub struct RelayV2Config {
    /// Operator token (43-char base64url); `None` disables v2.
    pub op_token: Option<Arc<str>>,
    /// Take the phone IP from `X-Forwarded-For` when the TCP peer is loopback (Caddy or nginx
    /// on the same machine).
    pub trust_proxy: bool,
    /// Proxies on other machines whose `X-Forwarded-For` is taken as well.
    pub trusted_proxy_cidrs: Vec<Cidr>,
    /// Per-IP phone limits.
    pub ip: IpLimits,
    /// Phone first frame and host HELLO deadline.
    pub first_frame_timeout: Duration,
    /// Bridged pair with no frame either way.
    pub idle_timeout: Duration,
    /// Waiting phones per room.
    pub max_waiting: usize,
    /// Pending phones per room (oldest evicted).
    pub max_pending: usize,
    /// Bridged pairs per room.
    pub max_bridged: usize,
    /// Byte queue cap per bridged direction; overflow closes both sockets with 4507.
    pub bridge_buffer_bytes: usize,
}

impl Default for RelayV2Config {
    fn default() -> Self {
        Self {
            op_token: None,
            trust_proxy: false,
            trusted_proxy_cidrs: Vec::new(),
            ip: IpLimits::default(),
            first_frame_timeout: Duration::from_secs(5),
            idle_timeout: Duration::from_mins(10),
            max_waiting: 16,
            max_pending: 8,
            max_bridged: 64,
            bridge_buffer_bytes: DEFAULT_BRIDGE_BUFFER_BYTES,
        }
    }
}

/// A fresh operator token: 32 random bytes as 43 base64url characters.
pub fn generate_op_token() -> hrn_kernel::Result<String> {
    let mut raw = [0u8; 32];
    getrandom::getrandom(&mut raw)
        .map_err(|e| hrn_kernel::HrnError::Internal(format!("rng: {e}")))?;
    Ok(hrn_edge_e2ee::b64::encode(&raw))
}

type Resp = Response<Full<Bytes>>;

/// Routes `/h/<hid>/...`.
pub(crate) fn route(req: Request<Incoming>, path: &str, peer: IpAddr, hub: &Arc<Hub>) -> Resp {
    let not_found = || text(StatusCode::NOT_FOUND, "not found");
    let Some(token) = hub.cfg.op_token.clone() else {
        return not_found();
    };
    let rest = path.strip_prefix("/h/").unwrap_or_default();
    let (hid_s, tail) = rest
        .split_once('/')
        .map_or((rest, None), |(h, t)| (h, Some(t)));
    let Ok(hid) = verify_hid(token.as_bytes(), hid_s) else {
        return not_found();
    };
    let Some(tail) = tail else {
        let mut moved = text(StatusCode::MOVED_PERMANENTLY, "moved");
        if let Ok(v) = http::HeaderValue::from_str(&format!("/h/{hid_s}/")) {
            moved.headers_mut().insert(header::LOCATION, v);
        }
        return moved;
    };
    match tail {
        "" | "index.html" => hub.pwa(hid).map_or_else(
            || text(StatusCode::NOT_FOUND, "this computer has not connected yet"),
            |p| p.response(),
        ),
        "manifest.json" => manifest_response(),
        "sw.js"
        | "apple-touch-icon.png"
        | "icons/icon-192.png"
        | "icons/icon-512.png"
        | "icons/maskable-512.png" => match crate::mobile_web::pwa_asset(tail) {
            Some((ct, bytes, cache)) => asset_response(ct, bytes, cache),
            None => text(StatusCode::NOT_FOUND, "not found"),
        },
        "ws/c" => {
            let Some(key) = ws_key(req.headers()) else {
                return text(StatusCode::BAD_REQUEST, "expected WebSocket upgrade");
            };
            let ip = client_ip(peer, req.headers(), hub.proxy_trust());
            if hub.ip_table().admit(ip, Instant::now()).is_err() {
                return text(StatusCode::TOO_MANY_REQUESTS, "rate limited");
            }
            let on_upgrade = hyper::upgrade::on(req);
            let hub = Arc::clone(hub);
            tokio::spawn(async move {
                if let Ok(up) = on_upgrade.await {
                    run_phone(&hub, hid, ip, up).await;
                }
                hub.ip_table().release(ip);
            });
            ws_upgrade_response(&key, Full::new(Bytes::new()))
        }
        "ws/host" => owner_upgrade(req, hub, hid, &token, None),
        t => match t.strip_prefix("ws/pipe/").map(parse_conn_id) {
            Some(Ok(conn)) => owner_upgrade(req, hub, hid, &token, Some(conn)),
            _ => not_found(),
        },
    }
}

fn ws_key(h: &HeaderMap) -> Option<String> {
    let upgrade = h
        .get(header::UPGRADE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("websocket"));
    let key = h
        .get("sec-websocket-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())?;
    upgrade.then(|| key.to_owned())
}

fn owner_upgrade(
    req: Request<Incoming>,
    hub: &Arc<Hub>,
    hid: [u8; 16],
    token: &str,
    pipe: Option<[u8; 16]>,
) -> Resp {
    let Some(key) = ws_key(req.headers()) else {
        return text(StatusCode::BAD_REQUEST, "expected WebSocket upgrade");
    };
    let auth = req
        .headers()
        .get(header::AUTHORIZATION)
        .map(http::HeaderValue::as_bytes)
        .unwrap_or_default();
    let token_ok = ct_eq(auth, format!("Bearer {token}").as_bytes());
    let key_ok = req
        .headers()
        .get("x-hrn-relay-key")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| hrn_edge_e2ee::b64::decode_array::<32>(s.trim()).ok())
        .is_some_and(|k| relay_key_matches(&hid, &k));
    if !(token_ok && key_ok) {
        return text(StatusCode::UNAUTHORIZED, "unauthorized");
    }
    let on_upgrade = hyper::upgrade::on(req);
    let hub = Arc::clone(hub);
    tokio::spawn(async move {
        let Ok(up) = on_upgrade.await else {
            return;
        };
        match pipe {
            Some(conn) => run_pipe(&hub, hid, conn, up).await,
            None => run_host(&hub, hid, up).await,
        }
    });
    ws_upgrade_response(&key, Full::new(Bytes::new()))
}

async fn killed(rx: &mut tokio::sync::watch::Receiver<Option<u16>>) -> u16 {
    let code = rx.wait_for(Option::is_some).await.ok().and_then(|g| *g);
    code.unwrap_or(CLOSE_PROTOCOL)
}

/// Writes queued frames until the link closes or is killed.
async fn write_loop(mut w: UpgradedWsWriter, mut link: LinkRx) {
    let mut kill_rx = link.kill.subscribe();
    loop {
        let out = tokio::select! {
            biased;
            code = killed(&mut kill_rx) => {
                let _ = tokio::time::timeout(Duration::from_secs(1), send_close_code(&mut w, code)).await;
                return;
            }
            out = link.rx.recv() => out,
        };
        let Some(out) = out else {
            return;
        };
        let counted = match &out {
            Out::Bin(b, true) => b.len(),
            Out::Pong(_) => {
                link.pong_queued.store(false, Ordering::Release);
                0
            }
            Out::Text(_) => {
                link.text_queued.store(false, Ordering::Release);
                0
            }
            _ => 0,
        };
        let (res, killed_with) = {
            let mut write = Box::pin(async {
                match &out {
                    Out::Bin(b, _) => w.send_binary(b).await,
                    Out::Text(t) => w.send_text(t).await,
                    Out::Pong(p) => w.send_pong(p).await,
                    Out::Close(c) => send_close_code(&mut w, *c).await,
                }
            });
            tokio::select! {
                biased;
                r = &mut write => (r, None),
                code = killed(&mut kill_rx) => {
                    // Finish the frame on the wire so the close frame can follow it.
                    let done = tokio::time::timeout(Duration::from_secs(1), &mut write).await;
                    (done.unwrap_or(Err(hrn_kernel::HrnError::Cancelled)), Some(code))
                }
            }
        };
        if let Some(code) = killed_with {
            if res.is_ok() {
                let _ = tokio::time::timeout(Duration::from_secs(1), send_close_code(&mut w, code))
                    .await;
            }
            return;
        }
        link.queued.fetch_sub(counted, Ordering::AcqRel);
        if let Out::Close(c) = out {
            let _ = link.kill.send_if_modified(|k| {
                let fresh = k.is_none();
                if fresh {
                    *k = Some(c);
                }
                fresh
            });
            return;
        }
        if res.is_err() {
            link.kill.send_replace(Some(room::CLOSE_PARTNER_GONE));
            return;
        }
    }
}

/// How a socket's read loop ended.
enum Exit {
    /// Peer closed with this code (1006 for EOF or a read error).
    Peer(u16),
    /// The relay closed it with this code.
    Relay(u16),
}

impl Exit {
    const fn code(&self) -> u16 {
        match self {
            Self::Peer(c) | Self::Relay(c) => *c,
        }
    }
}

struct Sock {
    reader: WsMsgReader<tokio::io::ReadHalf<hyper_util::rt::TokioIo<hyper::upgrade::Upgraded>>>,
    link: Link,
    kill_rx: tokio::sync::watch::Receiver<Option<u16>>,
    writer: tokio::task::JoinHandle<()>,
}

impl Sock {
    fn new(up: hyper::upgrade::Upgraded, max: usize) -> Self {
        let (r, w) = split_upgraded_ws(up, max);
        let (link, rx) = Link::new();
        let kill_rx = rx.kill.subscribe();
        let writer = tokio::spawn(write_loop(w, rx));
        Self {
            reader: WsMsgReader::new(r, max),
            link,
            kill_rx,
            writer,
        }
    }

    /// Next data message; answers pings itself. `Err` ends the loop.
    async fn next(
        &mut self,
        deadline: Option<Instant>,
        on_any: &(dyn Fn() + Sync),
    ) -> Result<Vec<u8>, Exit> {
        loop {
            let msg = tokio::select! {
                biased;
                code = killed(&mut self.kill_rx) => return Err(Exit::Relay(code)),
                () = sleep_until(deadline) => return Err(Exit::Relay(CLOSE_TIMEOUT)),
                m = self.reader.next() => m,
            };
            on_any();
            match msg {
                Ok(WsMsg::Binary(b)) => return Ok(b),
                Ok(WsMsg::Ping(p)) => self.link.pong(p),
                Ok(WsMsg::Pong(_)) => {}
                Ok(WsMsg::Text(t)) if t == "ping" => self.link.text("pong"),
                Ok(WsMsg::Text(_)) => return Err(Exit::Relay(CLOSE_PROTOCOL)),
                Ok(WsMsg::Close(c)) => return Err(Exit::Peer(c)),
                Err(e) if is_too_large(&e) => return Err(Exit::Relay(CLOSE_TOO_LARGE)),
                Err(_) => return Err(Exit::Peer(hrn_edge_http::CLOSE_ABNORMAL)),
            }
        }
    }

    async fn finish(self, exit: &Exit) {
        match exit {
            Exit::Relay(c) => self.link.kill(*c),
            Exit::Peer(c) => self.link.close(match *c {
                hrn_edge_http::CLOSE_NO_STATUS => room::CLOSE_NORMAL,
                hrn_edge_http::CLOSE_ABNORMAL => room::CLOSE_PARTNER_GONE,
                c => c,
            }),
        }
        let mut writer = self.writer;
        if tokio::time::timeout(Duration::from_secs(3), &mut writer)
            .await
            .is_err()
        {
            writer.abort();
        }
        if let Exit::Relay(_) = exit {
            // Dropping a socket with unread input resets it on Windows and the peer loses the
            // close frame, so read until the peer answers or goes away. Frame errors consume
            // input; a failed read repeats at once and would spin.
            let mut reader = self.reader;
            let _ = tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    match reader.next().await {
                        Ok(WsMsg::Close(_)) => break,
                        Err(e) if is_read_failure(&e) => break,
                        Ok(_) | Err(_) => {}
                    }
                }
            })
            .await;
        }
    }
}

fn is_read_failure(e: &hrn_kernel::HrnError) -> bool {
    matches!(e, hrn_kernel::HrnError::Tool(m) if m.starts_with("ws read failed"))
}

async fn sleep_until(deadline: Option<Instant>) {
    match deadline {
        Some(d) => tokio::time::sleep_until(d.into()).await,
        None => std::future::pending().await,
    }
}

async fn run_phone(hub: &Arc<Hub>, hid: [u8; 16], ip: IpAddr, up: hyper::upgrade::Upgraded) {
    let mut sock = Sock::new(up, MAX_PIPE_FRAME);
    let id = hub.next_id();
    if !hub.phone_open(hid, id, ip, sock.link.clone()) {
        sock.finish(&Exit::Relay(CLOSE_LIMIT)).await;
        return;
    }
    let mut deadline = Some(Instant::now() + hub.cfg.first_frame_timeout);
    let mut bridge: Option<(Link, Arc<room::Activity>)> = None;
    let cap = hub.cfg.bridge_buffer_bytes;
    let exit = loop {
        let touch = || {
            if let Some((_, act)) = &bridge {
                act.touch(hub);
            }
        };
        let frame = match sock.next(deadline, &touch).await {
            Ok(f) => f,
            Err(e) => break e,
        };
        deadline = None;
        if bridge.is_none() {
            match hub.phone_frame(hid, id, &frame) {
                PhoneAct::Continue => continue,
                PhoneAct::Close(c) => break Exit::Relay(c),
                PhoneAct::Forward(pipe, act) => bridge = Some((pipe, act)),
            }
        }
        if let Some((pipe, act)) = &bridge {
            act.touch(hub);
            if !pipe.data(frame, cap) {
                if let Some(conn) = hub.phone_conn(hid, id) {
                    hub.kill_bridge(hid, conn, room::CLOSE_OVERFLOW);
                }
                break Exit::Relay(room::CLOSE_OVERFLOW);
            }
        }
    };
    if exit.code() == CLOSE_TOO_LARGE
        && let Some(conn) = hub.phone_conn(hid, id)
    {
        hub.kill_bridge(hid, conn, CLOSE_TOO_LARGE);
    }
    hub.phone_gone(hid, id, exit.code());
    sock.finish(&exit).await;
}

async fn run_pipe(hub: &Arc<Hub>, hid: [u8; 16], conn: [u8; 16], up: hyper::upgrade::Upgraded) {
    let mut sock = Sock::new(up, MAX_PIPE_FRAME);
    let (phone, act) = match hub.pipe_open(hid, conn, sock.link.clone()) {
        Ok(v) => v,
        Err(code) => {
            sock.finish(&Exit::Relay(code)).await;
            return;
        }
    };
    let cap = hub.cfg.bridge_buffer_bytes;
    let exit = loop {
        let touch = || act.touch(hub);
        let frame = match sock.next(None, &touch).await {
            Ok(f) => f,
            Err(e) => break e,
        };
        if !phone.data(frame, cap) {
            hub.kill_bridge(hid, conn, room::CLOSE_OVERFLOW);
            break Exit::Relay(room::CLOSE_OVERFLOW);
        }
    };
    if exit.code() == CLOSE_TOO_LARGE {
        hub.kill_bridge(hid, conn, CLOSE_TOO_LARGE);
    }
    hub.pipe_gone(hid, conn, exit.code());
    sock.finish(&exit).await;
}

async fn run_host(hub: &Arc<Hub>, hid: [u8; 16], up: hyper::upgrade::Upgraded) {
    let mut sock = Sock::new(up, MAX_CONTROL_FRAME);
    let id = hub.next_id();
    let deadline = Some(Instant::now() + hub.cfg.first_frame_timeout);
    let first = match sock.next(deadline, &|| {}).await {
        Ok(f) => f,
        Err(e) => {
            sock.finish(&e).await;
            return;
        }
    };
    let Ok(ControlFrame::Hello {
        boot_id,
        pwa_sha256,
    }) = ControlFrame::decode(&first)
    else {
        sock.finish(&Exit::Relay(CLOSE_PROTOCOL)).await;
        return;
    };
    let Some(need_pwa) = hub.host_hello(hid, id, boot_id, pwa_sha256, sock.link.clone()) else {
        sock.finish(&Exit::Relay(CLOSE_LIMIT)).await;
        return;
    };
    if let Ok(b) = (ControlFrame::Ready { need_pwa }).encode() {
        sock.link.ctl(b);
    }
    let exit = loop {
        let frame = match sock.next(None, &|| {}).await {
            Ok(f) => f,
            Err(e) => break e,
        };
        match ControlFrame::decode(&frame) {
            Ok(ControlFrame::PwaPut {
                pwa_sha256,
                csp,
                gzip,
            }) => match Pwa::new(pwa_sha256, &csp, gzip) {
                Some(p) => hub.pwa_put(hid, p),
                None => break Exit::Relay(CLOSE_PROTOCOL),
            },
            Ok(ControlFrame::Reject { conn_id, reason }) => hub.reject(hid, conn_id, reason),
            _ => break Exit::Relay(CLOSE_PROTOCOL),
        }
    };
    hub.host_gone(hid, id);
    sock.finish(&exit).await;
}

/// The bridge partner code for a closing side; exposed for tests of the mapping.
#[must_use]
pub const fn bridge_partner_code(code: u16) -> u16 {
    partner_code(code)
}

#[cfg(test)]
mod tests;
