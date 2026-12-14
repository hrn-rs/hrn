//! `pq-e2ee-v1` tunnel server (section 4): handshakes on any [`pipe::RecordPipe`], the pairing
//! protocol, and the REQ/RES multiplexer that feeds the phone API `dispatch()`.

pub mod direct;
pub mod flow;
pub mod pipe;
pub mod relay_client;
pub mod routes;
pub mod server;

use crate::mobile_web::ServerState;
use crate::remote_e2ee::devices::DeviceRegistry;
use crate::remote_e2ee::pairing::PairingBook;
use hrn_edge_e2ee::suite::TAG_LEN;
use routes::RouteBook;
use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::time::Duration;
use tokio::sync::{oneshot, watch};
use tokio::time::Instant;

/// How long a matched CH tag is remembered.
pub const TAG_TTL: Duration = Duration::from_mins(10);
/// Tags remembered at most.
pub const TAG_CAP: usize = 4096;
/// Handshakes waiting for CF across the host.
pub const MAX_SLOTS: usize = 16;
/// Handshakes waiting for CF per device or pairing.
pub const MAX_SLOTS_PER_KEY: usize = 2;

/// Handshake and pairing deadlines.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Timeouts {
    /// CH after the pipe opens.
    pub hello: Duration,
    /// CF after SH.
    pub cf: Duration,
    /// HELLO and `PAIR_REVEAL`.
    pub step: Duration,
    /// Allow or Deny.
    pub decision: Duration,
}

impl Default for Timeouts {
    fn default() -> Self {
        Self {
            hello: server::HELLO_TIMEOUT,
            cf: server::CF_TIMEOUT,
            step: crate::remote_e2ee::pairing::STEP_TIMEOUT,
            decision: crate::remote_e2ee::pairing::DECISION_TIMEOUT,
        }
    }
}

/// Who this host is, as SESSION and GRANT say.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HostInfo {
    /// Stable id the phone files its PSK under.
    pub host_uuid: String,
    /// Display name.
    pub host_name: String,
    /// Daemon version.
    pub build: String,
}

impl HostInfo {
    /// `host_uuid` derived from the daemon host-key fingerprint, UUID-shaped.
    pub fn uuid_from_host_key(host_key: &str) -> String {
        let h = crate::auth::sha256(host_key.as_bytes());
        let hex: String = h.iter().take(16).fold(String::new(), |mut acc, b| {
            use std::fmt::Write as _;
            let _ = write!(acc, "{b:02x}");
            acc
        });
        let part = |a: usize, b: usize| hex.get(a..b).unwrap_or_default().to_owned();
        format!(
            "{}-{}-{}-{}-{}",
            part(0, 8),
            part(8, 12),
            part(12, 16),
            part(16, 20),
            part(20, 32)
        )
    }
}

/// Everything the tunnel shares across sessions of one daemon.
pub struct TunnelHost {
    /// Paired devices.
    pub devices: Arc<DeviceRegistry>,
    /// Live pairings.
    pub pairings: Arc<PairingBook>,
    info: HostInfo,
    pwa: String,
    routes: watch::Sender<RouteBook>,
    tags: Mutex<TagCache>,
    slots: Arc<Mutex<SlotTable>>,
    server: Mutex<Weak<ServerState>>,
    timeouts: Mutex<Timeouts>,
}

impl TunnelHost {
    /// A tunnel host over `devices` and `pairings`.
    pub fn new(
        devices: Arc<DeviceRegistry>,
        pairings: Arc<PairingBook>,
        info: HostInfo,
    ) -> Arc<Self> {
        Arc::new(Self {
            devices,
            pairings,
            info,
            pwa: relay_client::pwa_bundle()
                .sha256
                .iter()
                .fold(String::new(), |mut acc, b| {
                    use std::fmt::Write as _;
                    let _ = write!(acc, "{b:02x}");
                    acc
                }),
            routes: watch::channel(RouteBook::default()).0,
            tags: Mutex::new(TagCache::default()),
            slots: Arc::new(Mutex::new(SlotTable::default())),
            server: Mutex::new(Weak::new()),
            timeouts: Mutex::new(Timeouts::default()),
        })
    }

    /// Current deadlines.
    pub fn timeouts(&self) -> Timeouts {
        *lock(&self.timeouts)
    }

    /// Replace the deadlines (tests, slow links).
    pub fn set_timeouts(&self, timeouts: Timeouts) {
        *lock(&self.timeouts) = timeouts;
    }

    /// Host identity.
    pub fn info(&self) -> &HostInfo {
        &self.info
    }

    /// Replace the route book; live sessions get a fresh ROUTES record.
    pub fn set_routes(&self, book: RouteBook) {
        self.routes.send_if_modified(|cur| {
            let changed = *cur != book;
            *cur = book;
            changed
        });
    }

    /// Current route book.
    pub fn routes(&self) -> RouteBook {
        self.routes.borrow().clone()
    }

    pub(crate) fn subscribe_routes(&self) -> watch::Receiver<RouteBook> {
        self.routes.subscribe()
    }

    pub(crate) fn pwa_hash(&self) -> &str {
        &self.pwa
    }

    pub(crate) fn attach_server(&self, state: &Arc<ServerState>) {
        *lock(&self.server) = Arc::downgrade(state);
    }

    pub(crate) fn server(&self) -> Option<Arc<ServerState>> {
        lock(&self.server).upgrade()
    }

    /// Run one tunnel session on `pipe`, reached over route kind `route`.
    pub async fn serve<P: pipe::RecordPipe>(self: Arc<Self>, pipe: P, route: &str) {
        server::serve(self, pipe, route.to_owned()).await;
    }

    /// `false` when `tag` was matched in the last 10 minutes (reject `DUPLICATE`).
    pub(crate) fn remember_tag(&self, tag: [u8; TAG_LEN]) -> bool {
        lock(&self.tags).insert(tag, Instant::now())
    }

    /// Claim a handshake slot for `key`, dropping the oldest of its own when it has too many.
    pub(crate) fn acquire_slot(&self, key: &str) -> Option<Slot> {
        let mut table = lock(&self.slots);
        let own: Vec<u64> = table
            .entries
            .iter()
            .filter(|e| e.key == key)
            .map(|e| e.id)
            .collect();
        if own.len() >= MAX_SLOTS_PER_KEY
            && let Some(oldest) = own.first()
            && let Some(pos) = table.entries.iter().position(|e| e.id == *oldest)
            && let Some(e) = table.entries.remove(pos)
        {
            let _ = e.cancel.send(());
        }
        if table.entries.len() >= MAX_SLOTS {
            return None;
        }
        table.next += 1;
        let id = table.next;
        let (tx, rx) = oneshot::channel();
        table.entries.push_back(SlotEntry {
            id,
            key: key.to_owned(),
            cancel: tx,
        });
        Some(Slot {
            table: Arc::clone(&self.slots),
            id,
            cancelled: rx,
        })
    }
}

#[derive(Default)]
struct TagCache {
    order: VecDeque<([u8; TAG_LEN], Instant)>,
    seen: HashSet<[u8; TAG_LEN]>,
}

impl TagCache {
    fn insert(&mut self, tag: [u8; TAG_LEN], now: Instant) -> bool {
        while let Some((old, at)) = self.order.front()
            && (now.duration_since(*at) >= TAG_TTL || self.order.len() >= TAG_CAP)
        {
            self.seen.remove(old);
            self.order.pop_front();
        }
        if !self.seen.insert(tag) {
            return false;
        }
        self.order.push_back((tag, now));
        true
    }
}

#[derive(Default)]
struct SlotTable {
    next: u64,
    entries: VecDeque<SlotEntry>,
}

struct SlotEntry {
    id: u64,
    key: String,
    cancel: oneshot::Sender<()>,
}

/// A handshake in `AWAIT_CF`; released on drop.
pub(crate) struct Slot {
    table: Arc<Mutex<SlotTable>>,
    id: u64,
    /// Fires when a newer handshake of the same key took this slot.
    pub(crate) cancelled: oneshot::Receiver<()>,
}

impl Drop for Slot {
    fn drop(&mut self) {
        lock(&self.table).entries.retain(|e| e.id != self.id);
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod unit {
    use super::*;

    #[test]
    fn tag_cache_rejects_repeats_and_forgets_after_ttl() {
        let mut c = TagCache::default();
        let now = Instant::now();
        assert!(c.insert([1; 16], now));
        assert!(!c.insert([1; 16], now));
        assert!(c.insert([2; 16], now));
        assert!(c.insert([1; 16], now + TAG_TTL));
    }

    #[test]
    fn tag_cache_is_bounded() {
        let mut c = TagCache::default();
        let now = Instant::now();
        for i in 0..=TAG_CAP {
            let mut t = [0u8; 16];
            t[..8].copy_from_slice(&(i as u64).to_be_bytes());
            assert!(c.insert(t, now));
        }
        assert_eq!(c.order.len(), TAG_CAP);
        assert!(c.insert([0; 16], now), "oldest was evicted");
    }

    #[tokio::test]
    async fn slots_drop_the_oldest_per_key_and_cap_globally() {
        let host = TunnelHost::new(
            Arc::new(DeviceRegistry::in_memory()),
            Arc::new(PairingBook::new()),
            HostInfo {
                host_uuid: "u".into(),
                host_name: "h".into(),
                build: "0".into(),
            },
        );
        let mut a1 = host.acquire_slot("dev:a").expect("a1");
        let _a2 = host.acquire_slot("dev:a").expect("a2");
        let _a3 = host.acquire_slot("dev:a").expect("a3");
        (&mut a1.cancelled).await.expect("oldest dropped");
        let mut held = Vec::new();
        for i in 0..(MAX_SLOTS - 2) {
            held.push(host.acquire_slot(&format!("dev:{i}")).expect("slot"));
        }
        assert!(host.acquire_slot("dev:z").is_none());
        held.pop();
        assert!(host.acquire_slot("dev:z").is_some());
    }

    #[test]
    fn host_uuid_is_stable_and_uuid_shaped() {
        let a = HostInfo::uuid_from_host_key("SHA256:abc");
        assert_eq!(a, HostInfo::uuid_from_host_key("SHA256:abc"));
        assert_eq!(a.len(), 36);
        assert_eq!(a.matches('-').count(), 4);
    }
}
