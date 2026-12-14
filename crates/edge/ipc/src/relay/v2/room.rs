//! Room state and every admission transition of section 5.3. All of it runs under one lock
//! with no awaits; sockets are reached only through their [`Link`].

use super::RelayV2Config;
use super::limits::{IpTable, ProxyTrust, ip_key};
use super::pwa::Pwa;
use hrn_edge_e2ee::relay_id::{CONN_ID_LEN, HID_ID_LEN, peer_id};
use hrn_edge_e2ee::relay_wire::{ControlFrame, HOST_DOWN, HOST_UP, RejectReason};
use hrn_edge_e2ee::suite::CH_LEN;
use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, watch};

pub(crate) const CLOSE_NORMAL: u16 = 1000;
pub(crate) const CLOSE_PROTOCOL: u16 = 4400;
pub(crate) const CLOSE_UNKNOWN: u16 = 4404;
pub(crate) const CLOSE_TIMEOUT: u16 = 4408;
pub(crate) const CLOSE_REPLACED: u16 = 4409;
pub(crate) const CLOSE_PARTNER_GONE: u16 = 4410;
pub(crate) const CLOSE_TOO_LARGE: u16 = 4413;
pub(crate) const CLOSE_LIMIT: u16 = 4429;
pub(crate) const CLOSE_HOST_RESTARTED: u16 = 4502;
pub(crate) const CLOSE_OVERFLOW: u16 = 4507;

const CH_TYPE: u8 = 0x01;

/// Frames one socket may have queued. Bridged bytes have their own cap; this bounds the
/// per-frame overhead of tiny frames and everything the relay queues itself.
pub(crate) const LINK_QUEUE_FRAMES: usize = 8192;

/// The close code a bridge partner gets when the other side closes with `code`.
pub(crate) const fn partner_code(code: u16) -> u16 {
    if code == CLOSE_NORMAL {
        CLOSE_NORMAL
    } else {
        CLOSE_PARTNER_GONE
    }
}

pub(crate) enum Out {
    Bin(Vec<u8>, bool),
    Text(&'static str),
    Pong(Vec<u8>),
    Close(u16),
}

/// Sender side of one socket. `close` goes out after queued frames; `kill` preempts them.
/// A full queue kills the socket with 4507.
#[derive(Clone)]
pub(crate) struct Link {
    tx: mpsc::Sender<Out>,
    queued: Arc<AtomicUsize>,
    pong_queued: Arc<AtomicBool>,
    text_queued: Arc<AtomicBool>,
    kill: Arc<watch::Sender<Option<u16>>>,
}

pub(crate) struct LinkRx {
    pub(crate) rx: mpsc::Receiver<Out>,
    pub(crate) queued: Arc<AtomicUsize>,
    pub(crate) pong_queued: Arc<AtomicBool>,
    pub(crate) text_queued: Arc<AtomicBool>,
    pub(crate) kill: Arc<watch::Sender<Option<u16>>>,
}

impl Link {
    pub(crate) fn new() -> (Self, LinkRx) {
        let (tx, rx) = mpsc::channel(LINK_QUEUE_FRAMES);
        let queued = Arc::new(AtomicUsize::new(0));
        let pong_queued = Arc::new(AtomicBool::new(false));
        let text_queued = Arc::new(AtomicBool::new(false));
        let kill = Arc::new(watch::Sender::new(None));
        (
            Self {
                tx,
                queued: Arc::clone(&queued),
                pong_queued: Arc::clone(&pong_queued),
                text_queued: Arc::clone(&text_queued),
                kill: Arc::clone(&kill),
            },
            LinkRx {
                rx,
                queued,
                pong_queued,
                text_queued,
                kill,
            },
        )
    }

    /// `false` only when the queue is full; the socket is then killed with `full_code`.
    fn push(&self, out: Out, full_code: u16) -> bool {
        match self.tx.try_send(out) {
            Ok(()) | Err(TrySendError::Closed(_)) => true,
            Err(TrySendError::Full(_)) => {
                self.kill(full_code);
                false
            }
        }
    }

    /// Relay-originated frames (control ops, `HOST_DOWN`/`HOST_UP`); not counted against the buffer.
    pub(crate) fn ctl(&self, frame: Vec<u8>) {
        self.push(Out::Bin(frame, false), CLOSE_OVERFLOW);
    }

    /// Bridged data. `false` means the byte queue would pass `cap` or the frame queue is full;
    /// nothing was queued.
    pub(crate) fn data(&self, frame: Vec<u8>, cap: usize) -> bool {
        let n = frame.len();
        let before = self.queued.fetch_add(n, Ordering::AcqRel);
        if before.saturating_add(n) > cap || !self.push(Out::Bin(frame, true), CLOSE_OVERFLOW) {
            self.queued.fetch_sub(n, Ordering::AcqRel);
            return false;
        }
        true
    }

    /// At most one text reply waits in the queue; more are dropped.
    pub(crate) fn text(&self, t: &'static str) {
        if !self.text_queued.swap(true, Ordering::AcqRel) {
            self.push(Out::Text(t), CLOSE_OVERFLOW);
        }
    }

    /// At most one Pong waits in the queue; more are dropped.
    pub(crate) fn pong(&self, p: Vec<u8>) {
        if !self.pong_queued.swap(true, Ordering::AcqRel) {
            self.push(Out::Pong(p), CLOSE_OVERFLOW);
        }
    }

    pub(crate) fn close(&self, code: u16) {
        self.push(Out::Close(code), code);
    }

    pub(crate) fn kill(&self, code: u16) {
        self.kill.send_if_modified(|c| {
            if c.is_none() {
                *c = Some(code);
                true
            } else {
                false
            }
        });
    }
}

/// Last frame time of a bridged pair, in ms since the hub started.
pub(crate) struct Activity(AtomicU64);

impl Activity {
    pub(crate) fn touch(&self, hub: &Hub) {
        self.0.store(hub.now_ms(), Ordering::Relaxed);
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PhoneState {
    Open,
    Waiting,
    Pending {
        conn: [u8; CONN_ID_LEN],
        since: Instant,
        boot: [u8; 16],
    },
    Bridged {
        conn: [u8; CONN_ID_LEN],
    },
}

struct Phone {
    state: PhoneState,
    link: Link,
    ip: IpAddr,
}

struct Host {
    id: u64,
    boot: [u8; 16],
    link: Link,
}

struct Bridge {
    phone: u64,
    phone_link: Link,
    pipe_link: Link,
    act: Arc<Activity>,
    boot: [u8; 16],
}

#[derive(Default)]
struct Room {
    host: Option<Host>,
    last_boot: Option<[u8; 16]>,
    phones: HashMap<u64, Phone>,
    pending: HashMap<[u8; CONN_ID_LEN], u64>,
    bridges: HashMap<[u8; CONN_ID_LEN], Bridge>,
    pwa: Option<Arc<Pwa>>,
}

impl Room {
    fn is_empty(&self) -> bool {
        self.host.is_none()
            && self.phones.is_empty()
            && self.bridges.is_empty()
            && self.pwa.is_none()
    }

    fn count(&self, f: impl Fn(&PhoneState) -> bool) -> usize {
        self.phones.values().filter(|p| f(&p.state)).count()
    }

    fn drop_bridge(&mut self, conn: &[u8; CONN_ID_LEN]) -> Option<Bridge> {
        let b = self.bridges.remove(conn)?;
        self.phones.remove(&b.phone);
        Some(b)
    }

    fn drop_pending(&mut self, conn: &[u8; CONN_ID_LEN]) -> Option<Phone> {
        let id = self.pending.remove(conn)?;
        self.phones.remove(&id)
    }
}

/// What a phone task does with a frame.
pub(crate) enum PhoneAct {
    Continue,
    Forward(Link, Arc<Activity>),
    Close(u16),
}

/// All v2 rooms of one relay.
pub(crate) struct Hub {
    pub(crate) cfg: RelayV2Config,
    max_rooms: usize,
    local_key: [u8; 32],
    epoch: Instant,
    next_id: AtomicU64,
    rooms: Mutex<HashMap<[u8; HID_ID_LEN], Room>>,
    pub(crate) ips: Mutex<IpTable>,
    trust: ProxyTrust,
}

type Rooms<'a> = MutexGuard<'a, HashMap<[u8; HID_ID_LEN], Room>>;

impl Hub {
    pub(crate) fn new(cfg: RelayV2Config, max_rooms: usize) -> Self {
        let mut local_key = [0u8; 32];
        let _ = getrandom::getrandom(&mut local_key);
        let ips = IpTable::new(cfg.ip.clone());
        let trust = ProxyTrust {
            loopback: cfg.trust_proxy,
            cidrs: cfg.trusted_proxy_cidrs.clone(),
        };
        Self {
            cfg,
            max_rooms: max_rooms.max(1),
            local_key,
            epoch: Instant::now(),
            next_id: AtomicU64::new(1),
            rooms: Mutex::new(HashMap::new()),
            ips: Mutex::new(ips),
            trust,
        }
    }

    fn rooms(&self) -> Rooms<'_> {
        self.rooms
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn ip_table(&self) -> MutexGuard<'_, IpTable> {
        self.ips
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) const fn proxy_trust(&self) -> &ProxyTrust {
        &self.trust
    }

    pub(crate) fn now_ms(&self) -> u64 {
        u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    pub(crate) fn next_id(&self) -> u64 {
        self.next_id.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) fn room_count(&self) -> usize {
        self.rooms().len()
    }

    fn room_mut<'a>(
        &self,
        rooms: &'a mut Rooms<'_>,
        hid: [u8; HID_ID_LEN],
    ) -> Option<&'a mut Room> {
        if !rooms.contains_key(&hid) && rooms.len() >= self.max_rooms {
            return None;
        }
        Some(rooms.entry(hid).or_default())
    }

    /// A new phone socket. `false`: rooms are full.
    pub(crate) fn phone_open(
        &self,
        hid: [u8; HID_ID_LEN],
        id: u64,
        ip: IpAddr,
        link: Link,
    ) -> bool {
        let mut rooms = self.rooms();
        let Some(room) = self.room_mut(&mut rooms, hid) else {
            return false;
        };
        room.phones.insert(
            id,
            Phone {
                state: PhoneState::Open,
                link,
                ip,
            },
        );
        true
    }

    pub(crate) fn phone_frame(&self, hid: [u8; HID_ID_LEN], id: u64, frame: &[u8]) -> PhoneAct {
        let cfg = &self.cfg;
        let mut rooms = self.rooms();
        let Some(room) = rooms.get_mut(&hid) else {
            return PhoneAct::Close(CLOSE_PARTNER_GONE);
        };
        let Some(state) = room.phones.get(&id).map(|p| p.state) else {
            return PhoneAct::Close(CLOSE_PARTNER_GONE);
        };
        match state {
            PhoneState::Bridged { conn } => match room.bridges.get(&conn) {
                Some(b) => PhoneAct::Forward(b.pipe_link.clone(), Arc::clone(&b.act)),
                None => PhoneAct::Close(CLOSE_PARTNER_GONE),
            },
            // A waiting phone sends its fresh CH only after HOST_UP.
            PhoneState::Pending { .. } | PhoneState::Waiting => PhoneAct::Close(CLOSE_PROTOCOL),
            PhoneState::Open => {
                if frame.len() != CH_LEN || frame.first() != Some(&CH_TYPE) {
                    return PhoneAct::Close(CLOSE_PROTOCOL);
                }
                let Some(host) = room.host.as_ref() else {
                    if room.count(|s| *s == PhoneState::Waiting) >= cfg.max_waiting {
                        return PhoneAct::Close(CLOSE_LIMIT);
                    }
                    if let Some(p) = room.phones.get_mut(&id) {
                        p.state = PhoneState::Waiting;
                        p.link.ctl(vec![HOST_DOWN]);
                    }
                    return PhoneAct::Continue;
                };
                if room.bridges.len() >= cfg.max_bridged {
                    return PhoneAct::Close(CLOSE_LIMIT);
                }
                let (host_link, boot) = (host.link.clone(), host.boot);
                let pending: Vec<(Instant, [u8; CONN_ID_LEN])> = room
                    .phones
                    .values()
                    .filter_map(|p| match p.state {
                        PhoneState::Pending { conn, since, .. } => Some((since, conn)),
                        _ => None,
                    })
                    .collect();
                if pending.len() >= cfg.max_pending
                    && let Some((_, oldest)) = pending.iter().min_by_key(|(t, _)| *t)
                    && let Some(old) = room.drop_pending(oldest)
                {
                    old.link.kill(CLOSE_LIMIT);
                }
                let mut conn = [0u8; CONN_ID_LEN];
                let _ = getrandom::getrandom(&mut conn);
                let Some(p) = room.phones.get_mut(&id) else {
                    return PhoneAct::Close(CLOSE_PARTNER_GONE);
                };
                let Ok(ch) = <[u8; CH_LEN]>::try_from(frame) else {
                    return PhoneAct::Close(CLOSE_PROTOCOL);
                };
                let peer = peer_id(&self.local_key, &ip_octets(ip_key(p.ip)));
                p.state = PhoneState::Pending {
                    conn,
                    since: Instant::now(),
                    boot,
                };
                room.pending.insert(conn, id);
                if let Ok(b) = (ControlFrame::Incoming {
                    conn_id: conn,
                    peer,
                    ch: Box::new(ch),
                })
                .encode()
                {
                    host_link.ctl(b);
                }
                PhoneAct::Continue
            }
        }
    }

    /// The phone socket ended with `code` (its own close or the code it was killed with).
    pub(crate) fn phone_gone(&self, hid: [u8; HID_ID_LEN], id: u64, code: u16) {
        let mut rooms = self.rooms();
        let Some(room) = rooms.get_mut(&hid) else {
            return;
        };
        let Some(phone) = room.phones.remove(&id) else {
            return;
        };
        match phone.state {
            PhoneState::Pending { conn, .. } => {
                room.pending.remove(&conn);
            }
            PhoneState::Bridged { conn } => {
                if let Some(b) = room.bridges.remove(&conn) {
                    b.pipe_link.close(partner_code(code));
                }
            }
            PhoneState::Open | PhoneState::Waiting => {}
        }
    }

    /// A pipe dial for `conn`. Ok: the phone's link and the pair's activity clock.
    pub(crate) fn pipe_open(
        &self,
        hid: [u8; HID_ID_LEN],
        conn: [u8; CONN_ID_LEN],
        pipe_link: Link,
    ) -> Result<(Link, Arc<Activity>), u16> {
        let mut rooms = self.rooms();
        let room = rooms.get_mut(&hid).ok_or(CLOSE_UNKNOWN)?;
        let id = *room.pending.get(&conn).ok_or(CLOSE_UNKNOWN)?;
        if room.bridges.len() >= self.cfg.max_bridged {
            return Err(CLOSE_LIMIT);
        }
        room.pending.remove(&conn);
        let phone = room.phones.get_mut(&id).ok_or(CLOSE_UNKNOWN)?;
        let PhoneState::Pending { boot, .. } = phone.state else {
            return Err(CLOSE_UNKNOWN);
        };
        phone.state = PhoneState::Bridged { conn };
        let act = Arc::new(Activity(AtomicU64::new(self.now_ms())));
        let phone_link = phone.link.clone();
        room.bridges.insert(
            conn,
            Bridge {
                phone: id,
                phone_link: phone_link.clone(),
                pipe_link,
                act: Arc::clone(&act),
                boot,
            },
        );
        Ok((phone_link, act))
    }

    pub(crate) fn pipe_gone(&self, hid: [u8; HID_ID_LEN], conn: [u8; CONN_ID_LEN], code: u16) {
        let mut rooms = self.rooms();
        if let Some(b) = rooms.get_mut(&hid).and_then(|r| r.drop_bridge(&conn)) {
            b.phone_link.close(partner_code(code));
        }
    }

    /// Closes both sides of a bridge now with `code` (overflow, oversize frame).
    pub(crate) fn kill_bridge(&self, hid: [u8; HID_ID_LEN], conn: [u8; CONN_ID_LEN], code: u16) {
        let mut rooms = self.rooms();
        if let Some(b) = rooms.get_mut(&hid).and_then(|r| r.drop_bridge(&conn)) {
            b.phone_link.kill(code);
            b.pipe_link.kill(code);
        }
    }

    /// The bridge a phone is in, if any.
    pub(crate) fn phone_conn(&self, hid: [u8; HID_ID_LEN], id: u64) -> Option<[u8; CONN_ID_LEN]> {
        let rooms = self.rooms();
        match rooms.get(&hid)?.phones.get(&id)?.state {
            PhoneState::Bridged { conn } => Some(conn),
            _ => None,
        }
    }

    /// A valid HELLO. Returns `need_pwa`, or `None` when rooms are full.
    pub(crate) fn host_hello(
        &self,
        hid: [u8; HID_ID_LEN],
        id: u64,
        boot: [u8; 16],
        pwa_sha: [u8; 32],
        link: Link,
    ) -> Option<bool> {
        let mut rooms = self.rooms();
        let room = self.room_mut(&mut rooms, hid)?;
        if let Some(old) = room.host.take() {
            old.link.kill(CLOSE_REPLACED);
        }
        if room.last_boot.is_some_and(|b| b != boot) {
            let stale: Vec<[u8; CONN_ID_LEN]> = room
                .bridges
                .iter()
                .filter(|(_, b)| b.boot != boot)
                .map(|(c, _)| *c)
                .collect();
            for conn in stale {
                if let Some(b) = room.drop_bridge(&conn) {
                    b.phone_link.kill(CLOSE_HOST_RESTARTED);
                    b.pipe_link.kill(CLOSE_HOST_RESTARTED);
                }
            }
            let stale: Vec<[u8; CONN_ID_LEN]> = room
                .phones
                .values()
                .filter_map(|p| match p.state {
                    PhoneState::Pending { conn, boot: b, .. } if b != boot => Some(conn),
                    _ => None,
                })
                .collect();
            for conn in stale {
                if let Some(p) = room.drop_pending(&conn) {
                    p.link.kill(CLOSE_HOST_RESTARTED);
                }
            }
        }
        room.last_boot = Some(boot);
        room.host = Some(Host { id, boot, link });
        for p in room.phones.values_mut() {
            if p.state == PhoneState::Waiting {
                p.state = PhoneState::Open;
                p.link.ctl(vec![HOST_UP]);
            }
        }
        Some(room.pwa.as_ref().is_none_or(|p| p.sha != pwa_sha))
    }

    pub(crate) fn host_gone(&self, hid: [u8; HID_ID_LEN], id: u64) {
        let mut rooms = self.rooms();
        let Some(room) = rooms.get_mut(&hid) else {
            return;
        };
        if room.host.as_ref().is_none_or(|h| h.id != id) {
            return;
        }
        room.host = None;
        room.pending.clear();
        for p in room.phones.values_mut() {
            if matches!(p.state, PhoneState::Pending { .. }) {
                p.state = PhoneState::Waiting;
                p.link.ctl(vec![HOST_DOWN]);
            }
        }
    }

    pub(crate) fn pwa_put(&self, hid: [u8; HID_ID_LEN], pwa: Pwa) {
        if let Some(room) = self.rooms().get_mut(&hid) {
            room.pwa = Some(Arc::new(pwa));
        }
    }

    pub(crate) fn pwa(&self, hid: [u8; HID_ID_LEN]) -> Option<Arc<Pwa>> {
        self.rooms().get(&hid)?.pwa.clone()
    }

    pub(crate) fn reject(
        &self,
        hid: [u8; HID_ID_LEN],
        conn: [u8; CONN_ID_LEN],
        reason: RejectReason,
    ) {
        let ip = {
            let mut rooms = self.rooms();
            let Some(phone) = rooms.get_mut(&hid).and_then(|r| r.drop_pending(&conn)) else {
                return;
            };
            phone.link.kill(reason.close_code());
            phone.ip
        };
        self.ip_table().strike(ip, Instant::now());
    }

    /// Idle bridges close with 1000; empty rooms go away.
    pub(crate) fn reap(&self, idle: Duration) {
        let now = self.now_ms();
        let idle_ms = u64::try_from(idle.as_millis()).unwrap_or(u64::MAX);
        let mut rooms = self.rooms();
        for room in rooms.values_mut() {
            let stale: Vec<[u8; CONN_ID_LEN]> = room
                .bridges
                .iter()
                .filter(|(_, b)| now.saturating_sub(b.act.0.load(Ordering::Relaxed)) >= idle_ms)
                .map(|(c, _)| *c)
                .collect();
            for conn in stale {
                if let Some(b) = room.drop_bridge(&conn) {
                    b.phone_link.close(CLOSE_NORMAL);
                    b.pipe_link.close(CLOSE_NORMAL);
                }
            }
        }
        rooms.retain(|_, r| !r.is_empty());
    }
}

pub(crate) fn ip_octets(ip: IpAddr) -> Vec<u8> {
    match ip {
        IpAddr::V4(v4) => v4.octets().to_vec(),
        IpAddr::V6(v6) => v6.octets().to_vec(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn drain(rx: &mut LinkRx) -> Vec<Out> {
        let mut v = Vec::new();
        while let Ok(o) = rx.rx.try_recv() {
            v.push(o);
        }
        v
    }

    #[test]
    fn pongs_and_text_pongs_coalesce_to_one_each() {
        let (link, mut rx) = Link::new();
        for i in 0..1000u32 {
            link.pong(i.to_be_bytes().to_vec());
            link.text("pong");
        }
        let out = drain(&mut rx);
        assert_eq!(out.len(), 2);
        assert!(matches!(&out[0], Out::Pong(p) if p == &0u32.to_be_bytes()));
        assert!(matches!(out[1], Out::Text("pong")));
        assert!(rx.kill.borrow().is_none());

        rx.pong_queued.store(false, Ordering::Release);
        rx.text_queued.store(false, Ordering::Release);
        link.pong(vec![1]);
        link.text("pong");
        assert_eq!(drain(&mut rx).len(), 2);
    }

    #[test]
    fn a_full_frame_queue_refuses_data_and_kills_with_4507() {
        let (link, mut rx) = Link::new();
        for _ in 0..LINK_QUEUE_FRAMES {
            assert!(link.data(vec![0], usize::MAX));
        }
        assert!(rx.kill.borrow().is_none());
        assert!(!link.data(vec![0], usize::MAX));
        assert_eq!(*rx.kill.borrow(), Some(CLOSE_OVERFLOW));
        assert_eq!(rx.queued.load(Ordering::Acquire), LINK_QUEUE_FRAMES);
        assert_eq!(drain(&mut rx).len(), LINK_QUEUE_FRAMES);

        let (link, rx) = Link::new();
        for _ in 0..=LINK_QUEUE_FRAMES {
            link.ctl(vec![HOST_DOWN]);
        }
        assert_eq!(*rx.kill.borrow(), Some(CLOSE_OVERFLOW));
    }

    #[test]
    fn byte_cap_still_applies() {
        let (link, rx) = Link::new();
        assert!(link.data(vec![0; 10], 15));
        assert!(!link.data(vec![0; 10], 15));
        assert_eq!(rx.queued.load(Ordering::Acquire), 10);
        assert!(rx.kill.borrow().is_none());
    }
}
