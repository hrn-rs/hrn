//! Pairing code lifecycle, bearer session authentication, and LAN/Tailscale address discovery
//! for the opt-in Mobile Pocket Supervision web server.

use crate::auth::{encode_hex, now_unix_ms, sha256, write_secret_json};
use hrn_edge_http::{ct_eq, encode_key, generate_key};
use hrn_kernel::{HrnError, Result};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::net::{IpAddr, Ipv4Addr, UdpSocket};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant};
use tokio::sync::watch;

const MAX_ACTIVE_PAIRINGS: usize = 32;
const MAX_ACTIVE_SESSIONS: usize = 64;
const DEFAULT_SESSION_TTL: Duration = Duration::from_hours(24);
const DEVICE_NAME_MAX_CHARS: usize = 64;
const LAST_SEEN_FLUSH_MS: u64 = 60_000;
const DEVICE_FILE_VERSION: u32 = 1;

pub(crate) const PAIR_FAIL_WINDOW: Duration = Duration::from_mins(1);
pub(crate) const GLOBAL_FAIL_LIMIT: usize = 30;
pub(crate) const PER_PEER_FAIL_LIMIT: usize = 5;
const MAX_TRACKED_PEERS: usize = 256;

/// Authorization level granted to a paired mobile browser session.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MobileRole {
    /// Read-only observer: can inspect host info, sessions, transcripts, and live SSE streams.
    View,
    /// Full controller: can also create sessions, send prompts, steer, interrupt, approve, and ask.
    Control,
}

impl MobileRole {
    /// Whether this role permits mutating operations (`turns`, `steer`, `interrupt`, `approve`, `ask`).
    pub const fn can_control(self) -> bool {
        matches!(self, Self::Control)
    }

    /// Canonical lowercase role label (`"view"` or `"control"`).
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::View => "view",
            Self::Control => "control",
        }
    }
}

/// Lifetime rules for bearer sessions: `idle_ttl` slides forward on every authenticated request,
/// `max_ttl` caps the total lifetime from pairing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SessionPolicy {
    /// Session ends this long after its last authenticated use.
    pub idle_ttl: Duration,
    /// Session ends this long after pairing, however often it is used.
    pub max_ttl: Duration,
}

impl SessionPolicy {
    /// Paired phones of the daemon remote listener: 30 days sliding, 90 days hard cap.
    pub const DEVICE: Self = Self {
        idle_ttl: Duration::from_hours(24 * 30),
        max_ttl: Duration::from_hours(24 * 90),
    };

    /// Non-sliding sessions that end `ttl` after pairing.
    pub const fn fixed(ttl: Duration) -> Self {
        Self {
            idle_ttl: ttl,
            max_ttl: ttl,
        }
    }
}

/// Public view of one paired device (never carries the bearer token).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeviceInfo {
    /// Stable public device identifier (`dev_<hex>`).
    pub id: String,
    /// Display name chosen at pairing time or renamed later.
    pub name: String,
    /// Authorized role.
    pub role: MobileRole,
    /// Pairing time in Unix milliseconds.
    pub created_ms: u64,
    /// Last authenticated request in Unix milliseconds.
    pub last_seen_ms: u64,
    /// When the session ends if unused, in Unix milliseconds.
    pub expires_ms: u64,
    /// Remote address of the last authenticated request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_ip: Option<String>,
}

/// Result of a successful pairing-code redemption.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RedeemedDevice {
    /// Fresh 256-bit bearer token, returned to the phone exactly once.
    pub token: String,
    /// Authorized role.
    pub role: MobileRole,
    /// New device identifier.
    pub device_id: String,
    /// Normalized device name.
    pub name: String,
}

/// Identity behind a verified bearer token.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthedDevice {
    /// Device identifier the token belongs to.
    pub device_id: String,
    /// Authorized role.
    pub role: MobileRole,
}

struct PairingEntry {
    code: String,
    role: MobileRole,
    expires_at: Instant,
}

#[derive(Clone, Serialize, Deserialize)]
struct SessionEntry {
    #[serde(flatten)]
    info: DeviceInfo,
    token_sha256: String,
}

#[derive(Serialize, Deserialize)]
struct DeviceFile {
    version: u32,
    devices: Vec<SessionEntry>,
}

#[derive(Default)]
struct PairingState {
    pairings: Vec<PairingEntry>,
    sessions: Vec<SessionEntry>,
    watchers: HashMap<String, watch::Sender<bool>>,
    last_flush_ms: u64,
}

/// Thread-safe, bounded store for single-use pairing codes and revocable per-device bearer
/// sessions, optionally persisted (token hashes only) to a `0600` JSON file.
pub struct PairingStore {
    state: Mutex<PairingState>,
    policy: SessionPolicy,
    path: Option<PathBuf>,
}

impl Default for PairingStore {
    fn default() -> Self {
        Self::new()
    }
}

impl PairingStore {
    /// Create a new empty in-memory store with fixed 24-hour sessions.
    pub fn new() -> Self {
        Self::with_session_ttl(DEFAULT_SESSION_TTL)
    }

    /// Create a new empty in-memory store with fixed sessions of `session_ttl`.
    pub fn with_session_ttl(session_ttl: Duration) -> Self {
        Self::with_policy(SessionPolicy::fixed(session_ttl))
    }

    /// Create a new empty in-memory store with `policy`.
    pub fn with_policy(policy: SessionPolicy) -> Self {
        Self {
            state: Mutex::new(PairingState::default()),
            policy,
            path: None,
        }
    }

    /// Open (or start) a store persisted at `path`. A missing file is an empty store; an
    /// unreadable or malformed one is an error so a typo never silently unpairs every phone.
    pub fn persistent(path: &Path, policy: SessionPolicy) -> Result<Self> {
        let mut state = PairingState::default();
        match std::fs::read_to_string(path) {
            Ok(raw) => {
                let file: DeviceFile = serde_json::from_str(&raw).map_err(|e| {
                    HrnError::Config(format!("malformed device file `{}`: {e}", path.display()))
                })?;
                state.sessions = file.devices;
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        Ok(Self {
            state: Mutex::new(state),
            policy,
            path: Some(path.to_path_buf()),
        })
    }

    /// Mint a fresh 256-bit base64url single-use pairing code valid for `ttl`.
    ///
    /// Keeps at most 32 active pairing codes, evicting expired or oldest entries first.
    pub fn create_pairing(&self, role: MobileRole, ttl: Duration) -> Result<String> {
        let code = encode_key(&generate_key()?);
        let now = Instant::now();
        let mut guard = self.lock_state();
        guard.pairings.retain(|p| p.expires_at > now);
        while guard.pairings.len() >= MAX_ACTIVE_PAIRINGS {
            guard.pairings.remove(0);
        }
        guard.pairings.push(PairingEntry {
            code: code.clone(),
            role,
            expires_at: now + ttl,
        });
        Ok(code)
    }

    /// Redeem a single-use pairing code and mint an unnamed device session.
    pub fn redeem_pairing(&self, code: &str) -> Option<(String, MobileRole)> {
        self.redeem_device(code, "", None)
            .map(|d| (d.token, d.role))
    }

    /// Redeem a single-use pairing code in constant time and register a device named `name`.
    pub fn redeem_device(
        &self,
        code: &str,
        name: &str,
        ip: Option<IpAddr>,
    ) -> Option<RedeemedDevice> {
        self.redeem_device_at(code, name, ip, now_unix_ms())
    }

    pub(crate) fn redeem_device_at(
        &self,
        code: &str,
        name: &str,
        ip: Option<IpAddr>,
        now_ms: u64,
    ) -> Option<RedeemedDevice> {
        let candidate = code.trim().as_bytes();
        if candidate.is_empty() {
            return None;
        }
        let now = Instant::now();
        let mut guard = self.lock_state();
        guard.pairings.retain(|p| p.expires_at > now);
        prune_sessions(&mut guard, now_ms);

        let mut matched: Option<usize> = None;
        for (idx, entry) in guard.pairings.iter().enumerate() {
            if ct_eq(entry.code.as_bytes(), candidate) {
                matched = Some(idx);
            }
        }
        let entry = guard.pairings.remove(matched?);

        let token = encode_key(&generate_key().ok()?);
        let mut id_raw = [0u8; 8];
        getrandom::getrandom(&mut id_raw).ok()?;
        let device_id = format!("dev_{}", encode_hex(&id_raw));
        let name = normalize_device_name(name);
        while guard.sessions.len() >= MAX_ACTIVE_SESSIONS {
            let evicted = guard.sessions.remove(0);
            signal_revoked(&mut guard, &evicted.info.id);
        }
        let info = DeviceInfo {
            id: device_id.clone(),
            name: name.clone(),
            role: entry.role,
            created_ms: now_ms,
            last_seen_ms: now_ms,
            expires_ms: self.expiry_from(now_ms, now_ms),
            last_ip: ip.map(|i| i.to_string()),
        };
        guard.sessions.push(SessionEntry {
            info,
            token_sha256: encode_hex(&sha256(token.as_bytes())),
        });
        self.persist(&mut guard, now_ms);
        Some(RedeemedDevice {
            token,
            role: entry.role,
            device_id,
            name,
        })
    }

    /// Verify an active session bearer token in constant time and return its [`MobileRole`].
    pub fn verify_session(&self, bearer: &str) -> Option<MobileRole> {
        self.authenticate(bearer, None).map(|a| a.role)
    }

    /// Verify `bearer`, slide its expiry, and record `ip` as the last address seen.
    pub fn authenticate(&self, bearer: &str, ip: Option<IpAddr>) -> Option<AuthedDevice> {
        self.authenticate_ip_at(bearer, ip, now_unix_ms())
    }

    #[cfg(test)]
    pub(crate) fn authenticate_at(&self, bearer: &str, now_ms: u64) -> Option<AuthedDevice> {
        self.authenticate_ip_at(bearer, None, now_ms)
    }

    fn authenticate_ip_at(
        &self,
        bearer: &str,
        ip: Option<IpAddr>,
        now_ms: u64,
    ) -> Option<AuthedDevice> {
        let candidate = bearer.trim();
        if candidate.is_empty() {
            return None;
        }
        let hash = encode_hex(&sha256(candidate.as_bytes()));
        let mut guard = self.lock_state();
        prune_sessions(&mut guard, now_ms);

        let mut matched: Option<usize> = None;
        for (idx, entry) in guard.sessions.iter().enumerate() {
            if ct_eq(entry.token_sha256.as_bytes(), hash.as_bytes()) {
                matched = Some(idx);
            }
        }
        let created_ms = guard.sessions.get(matched?)?.info.created_ms;
        let expires = self.expiry_from(created_ms, now_ms);
        let entry = guard.sessions.get_mut(matched?)?;
        entry.info.last_seen_ms = now_ms;
        entry.info.expires_ms = expires;
        if let Some(ip) = ip {
            entry.info.last_ip = Some(ip.to_string());
        }
        let authed = AuthedDevice {
            device_id: entry.info.id.clone(),
            role: entry.info.role,
        };
        if now_ms.saturating_sub(guard.last_flush_ms) >= LAST_SEEN_FLUSH_MS {
            self.persist(&mut guard, now_ms);
        }
        Some(authed)
    }

    /// Paired devices, oldest first.
    pub fn list_devices(&self) -> Vec<DeviceInfo> {
        self.list_devices_at(now_unix_ms())
    }

    pub(crate) fn list_devices_at(&self, now_ms: u64) -> Vec<DeviceInfo> {
        let mut guard = self.lock_state();
        prune_sessions(&mut guard, now_ms);
        guard.sessions.iter().map(|s| s.info.clone()).collect()
    }

    /// Rename device `id`; `false` when unknown.
    pub fn rename_device(&self, id: &str, name: &str) -> bool {
        let mut guard = self.lock_state();
        let Some(entry) = guard.sessions.iter_mut().find(|s| s.info.id == id) else {
            return false;
        };
        entry.info.name = normalize_device_name(name);
        self.persist(&mut guard, now_unix_ms());
        true
    }

    /// Revoke device `id` and end its open streams; `false` when unknown.
    pub fn revoke_device(&self, id: &str) -> bool {
        let mut guard = self.lock_state();
        let before = guard.sessions.len();
        guard.sessions.retain(|s| s.info.id != id);
        if guard.sessions.len() == before {
            return false;
        }
        signal_revoked(&mut guard, id);
        self.persist(&mut guard, now_unix_ms());
        true
    }

    /// Watch that flips to `true` when `device_id` is revoked, evicted, or already gone.
    pub fn revocation_watch(&self, device_id: &str) -> watch::Receiver<bool> {
        let mut guard = self.lock_state();
        let known = guard.sessions.iter().any(|s| s.info.id == device_id);
        if !known {
            return watch::channel(true).1;
        }
        guard
            .watchers
            .entry(device_id.to_owned())
            .or_insert_with(|| watch::channel(false).0)
            .subscribe()
    }

    /// Number of currently active non-expired paired mobile sessions.
    pub fn connected_count(&self) -> usize {
        let mut guard = self.lock_state();
        prune_sessions(&mut guard, now_unix_ms());
        guard.sessions.len()
    }

    /// Immediately invalidate all outstanding pairing codes and active mobile sessions.
    pub fn revoke_all(&self) -> usize {
        let mut guard = self.lock_state();
        guard.pairings.clear();
        let revoked = guard.sessions.len();
        guard.sessions.clear();
        for (_, tx) in guard.watchers.drain() {
            let _ = tx.send(true);
        }
        self.persist(&mut guard, now_unix_ms());
        revoked
    }

    fn expiry_from(&self, created_ms: u64, now_ms: u64) -> u64 {
        let idle = now_ms.saturating_add(duration_ms(self.policy.idle_ttl));
        let cap = created_ms.saturating_add(duration_ms(self.policy.max_ttl));
        idle.min(cap)
    }

    fn persist(&self, guard: &mut PairingState, now_ms: u64) {
        let Some(path) = self.path.as_deref() else {
            return;
        };
        let file = DeviceFile {
            version: DEVICE_FILE_VERSION,
            devices: guard.sessions.clone(),
        };
        if write_secret_json(path, &file).is_ok() {
            guard.last_flush_ms = now_ms;
        }
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, PairingState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

fn duration_ms(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

fn normalize_device_name(raw: &str) -> String {
    let cleaned: String = raw
        .trim()
        .chars()
        .filter(|c| !c.is_control())
        .take(DEVICE_NAME_MAX_CHARS)
        .collect();
    if cleaned.trim().is_empty() {
        "Phone".to_owned()
    } else {
        cleaned
    }
}

fn signal_revoked(state: &mut PairingState, id: &str) {
    if let Some(tx) = state.watchers.remove(id) {
        let _ = tx.send(true);
    }
}

fn prune_sessions(state: &mut PairingState, now_ms: u64) {
    let mut gone = Vec::new();
    state.sessions.retain(|s| {
        let live = s.info.expires_ms > now_ms;
        if !live {
            gone.push(s.info.id.clone());
        }
        live
    });
    for id in gone {
        signal_revoked(state, &id);
    }
}

/// Failed-pairing limiter: a global window plus a tighter per-peer one, so one noisy address is
/// throttled on its own before it can lock everyone out.
#[derive(Default)]
pub(crate) struct PairLimiter {
    inner: Mutex<LimiterState>,
}

#[derive(Default)]
struct LimiterState {
    global: VecDeque<Instant>,
    peers: HashMap<IpAddr, VecDeque<Instant>>,
}

impl PairLimiter {
    pub(crate) fn is_limited(&self, peer: Option<IpAddr>) -> bool {
        self.is_limited_at(peer, Instant::now())
    }

    pub(crate) fn record_failure(&self, peer: Option<IpAddr>) {
        self.record_failure_at(peer, Instant::now());
    }

    pub(crate) fn is_limited_at(&self, peer: Option<IpAddr>, now: Instant) -> bool {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        prune_window(&mut guard.global, now);
        if guard.global.len() >= GLOBAL_FAIL_LIMIT {
            return true;
        }
        let Some(ip) = peer else {
            return false;
        };
        let Some(q) = guard.peers.get_mut(&ip) else {
            return false;
        };
        prune_window(q, now);
        q.len() >= PER_PEER_FAIL_LIMIT
    }

    pub(crate) fn record_failure_at(&self, peer: Option<IpAddr>, now: Instant) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.global.push_back(now);
        let Some(ip) = peer else {
            return;
        };
        if !guard.peers.contains_key(&ip) && guard.peers.len() >= MAX_TRACKED_PEERS {
            guard.peers.retain(|_, q| {
                prune_window(q, now);
                !q.is_empty()
            });
            if guard.peers.len() >= MAX_TRACKED_PEERS {
                let oldest = guard
                    .peers
                    .iter()
                    .min_by_key(|(_, q)| q.back().copied())
                    .map(|(ip, _)| *ip);
                if let Some(oldest) = oldest {
                    guard.peers.remove(&oldest);
                }
            }
        }
        guard.peers.entry(ip).or_default().push_back(now);
    }
}

fn prune_window(q: &mut VecDeque<Instant>, now: Instant) {
    while q
        .front()
        .is_some_and(|t| now.saturating_duration_since(*t) >= PAIR_FAIL_WINDOW)
    {
        q.pop_front();
    }
}

/// Return `true` when `ip` is an IPv4 address in the Tailscale CGNAT range (`100.64.0.0/10`).
pub const fn is_tailscale_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let octets = v4.octets();
            octets[0] == 100 && octets[1] >= 64 && octets[1] <= 127
        }
        IpAddr::V6(_) => false,
    }
}

/// Discover reachable Tailscale and primary LAN IPv4 addresses using non-sending UDP route probes.
///
/// Tailscale addresses (`100.64.0.0/10`) are ordered first, followed by private/routable LAN
/// interface addresses, deduplicated and excluding loopback, unspecified, and link-local ranges.
pub fn discover_lan_addrs() -> Vec<IpAddr> {
    const PROBES: &[&str] = &[
        "100.100.100.100:80",
        "1.1.1.1:80",
        "8.8.8.8:80",
        "192.168.1.1:80",
        "10.0.0.1:80",
    ];
    let mut tailscale = Vec::new();
    let mut lan = Vec::new();

    for target in PROBES {
        let Ok(sock) = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)) else {
            continue;
        };
        if sock.connect(target).is_err() {
            continue;
        }
        let Ok(local) = sock.local_addr() else {
            continue;
        };
        let ip = local.ip();
        if !is_usable_lan_ip(ip) {
            continue;
        }
        if is_tailscale_ip(ip) {
            if !tailscale.contains(&ip) {
                tailscale.push(ip);
            }
        } else if !lan.contains(&ip) {
            lan.push(ip);
        }
    }

    tailscale.extend(lan);
    tailscale
}

fn is_usable_lan_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            !v4.is_loopback() && !v4.is_unspecified() && !v4.is_link_local() && !v4.is_multicast()
        }
        IpAddr::V6(v6) => !v6.is_loopback() && !v6.is_unspecified() && !v6.is_multicast(),
    }
}

#[cfg(test)]
#[path = "mobile_web_auth_tests.rs"]
mod tests;
