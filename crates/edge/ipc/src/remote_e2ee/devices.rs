//! Paired `pq-e2ee-v1` devices in memory: the sealed store (8.1) plus precomputed handshake keys,
//! revocation watches and the 120 s expiry of devices that never confirmed their PSK (3.4).

use super::store::{self, DeviceRecord, E2eeStore, RelayRecord};
use crate::auth::now_unix_ms;
use crate::mobile_web_auth::MobileRole;
use hrn_edge_e2ee::HostKey;
use hrn_edge_e2ee::b64;
use hrn_edge_e2ee::suite::PSK_LEN;
use hrn_kernel::{HrnError, Result};
use std::collections::HashMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::watch;
use zeroize::Zeroizing;

/// Paired devices scanned per `mode = paired` CH (3.2 step 2).
pub const MAX_DEVICES: usize = 32;
/// A device still `pending` after this long never stored its PSK and is deleted.
pub const PENDING_TTL_MS: u64 = 120_000;
/// Device states as stored.
pub const STATE_PENDING: &str = "pending";
/// Device states as stored.
pub const STATE_ACTIVE: &str = "active";

/// The device registry behind `remote-e2ee.bin`.
pub struct DeviceRegistry {
    path: Option<PathBuf>,
    warning: Option<&'static str>,
    inner: Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    store: E2eeStore,
    keys: HashMap<String, Arc<HostKey>>,
    watches: HashMap<String, watch::Sender<bool>>,
    live: HashMap<String, usize>,
}

impl DeviceRegistry {
    /// Load `path`; an unreadable file is moved aside and reported by [`Self::warning`].
    pub fn open(path: &Path) -> Result<Self> {
        let loaded = store::load(path)?;
        Ok(Self::with_store(
            Some(path.to_path_buf()),
            loaded.store,
            loaded.warning,
        ))
    }

    /// A registry that never touches disk (tests, `hrn remote pair` foreground mode).
    pub fn in_memory() -> Self {
        Self::with_store(None, E2eeStore::default(), None)
    }

    fn with_store(path: Option<PathBuf>, store: E2eeStore, warning: Option<&'static str>) -> Self {
        let mut inner = Inner {
            store,
            ..Inner::default()
        };
        let ids: Vec<String> = inner.store.devices.iter().map(|d| d.id.clone()).collect();
        for id in ids {
            refresh_key(&mut inner, &id);
        }
        Self {
            path,
            warning,
            inner: Mutex::new(inner),
        }
    }

    /// `phones_need_repair` when the store had to be reset at load.
    pub fn warning(&self) -> Option<&'static str> {
        self.warning
    }

    /// Handshake candidates for `mode = paired`: every `pending` or `active` device.
    pub fn candidates(&self) -> Vec<(String, Arc<HostKey>)> {
        let mut inner = self.lock();
        self.prune_pending(&mut inner, now_unix_ms());
        inner
            .store
            .devices
            .iter()
            .filter(|d| d.state == STATE_PENDING || d.state == STATE_ACTIVE)
            .take(MAX_DEVICES)
            .filter_map(|d| inner.keys.get(&d.id).map(|k| (d.id.clone(), Arc::clone(k))))
            .collect()
    }

    /// Persist a new `pending` device (fsync) and return its id and `psk_dev`. Called on Allow,
    /// before GRANT leaves the host.
    pub fn add_pending(
        &self,
        label: &str,
        platform: &str,
        role: MobileRole,
    ) -> Result<(String, Zeroizing<[u8; PSK_LEN]>)> {
        let mut psk = Zeroizing::new([0u8; PSK_LEN]);
        getrandom::getrandom(psk.as_mut_slice())
            .map_err(|e| HrnError::Internal(format!("psk rng: {e}")))?;
        let id = random_id("dev_")?;
        let now = now_unix_ms();
        let mut inner = self.lock();
        self.prune_pending(&mut inner, now);
        if inner.store.devices.len() >= MAX_DEVICES {
            return Err(HrnError::Conflict(format!(
                "at most {MAX_DEVICES} phones can be paired; remove one first"
            )));
        }
        let mut next = inner.store.clone();
        next.devices.push(DeviceRecord {
            id: id.clone(),
            name: label.to_owned(),
            label: label.to_owned(),
            platform: platform.to_owned(),
            role: role.as_str().to_owned(),
            psk: b64::encode(psk.as_slice()),
            state: STATE_PENDING.to_owned(),
            created_ms: now,
            last_seen_ms: 0,
            last_route: String::new(),
        });
        self.persist(&next)?;
        inner.store = next;
        refresh_key(&mut inner, &id);
        Ok((id, psk))
    }

    /// A `mode = paired` handshake for `id` succeeded over `route`: `pending` becomes `active`.
    pub fn handshake_ok(&self, id: &str, route: &str) -> Result<Option<DeviceRecord>> {
        let mut inner = self.lock();
        let Some(pos) = inner.store.devices.iter().position(|d| d.id == id) else {
            return Ok(None);
        };
        let mut next = inner.store.clone();
        let Some(dev) = next.devices.get_mut(pos) else {
            return Ok(None);
        };
        STATE_ACTIVE.clone_into(&mut dev.state);
        dev.last_seen_ms = now_unix_ms();
        route.clone_into(&mut dev.last_route);
        let record = dev.clone();
        self.persist(&next)?;
        inner.store = next;
        Ok(Some(record))
    }

    /// One device by id.
    pub fn get(&self, id: &str) -> Option<DeviceRecord> {
        self.lock()
            .store
            .devices
            .iter()
            .find(|d| d.id == id)
            .cloned()
    }

    /// Every device, oldest first; expired `pending` devices are dropped first.
    pub fn list(&self) -> Vec<DeviceRecord> {
        let mut inner = self.lock();
        self.prune_pending(&mut inner, now_unix_ms());
        inner.store.devices.clone()
    }

    /// Delete `id` (fsync), then end its sessions; `false` when unknown.
    pub fn revoke(&self, id: &str) -> Result<bool> {
        let mut inner = self.lock();
        if !inner.store.devices.iter().any(|d| d.id == id) {
            return Ok(false);
        }
        let mut next = inner.store.clone();
        next.devices.retain(|d| d.id != id);
        self.persist(&next)?;
        inner.store = next;
        forget(&mut inner, id);
        Ok(true)
    }

    /// Delete every device and rotate `relay_secret` (3.7, "laptop stolen").
    pub fn revoke_all(&self) -> Result<usize> {
        let mut secret = Zeroizing::new([0u8; 32]);
        getrandom::getrandom(secret.as_mut_slice())
            .map_err(|e| HrnError::Internal(format!("relay secret rng: {e}")))?;
        let mut inner = self.lock();
        let mut next = inner.store.clone();
        let ids: Vec<String> = next.devices.drain(..).map(|d| d.id).collect();
        next.relay_secret = b64::encode(secret.as_slice());
        self.persist(&next)?;
        inner.store = next;
        for id in &ids {
            forget(&mut inner, id);
        }
        Ok(ids.len())
    }

    /// Relay origin and operator token, if one is configured.
    pub fn relay(&self) -> Option<RelayRecord> {
        self.lock().store.relays.first().cloned()
    }

    /// Store the relay (8.1 `relays`); `None` clears it.
    pub fn set_relay(&self, relay: Option<RelayRecord>) -> Result<()> {
        let mut inner = self.lock();
        let mut next = inner.store.clone();
        next.relays = relay.into_iter().collect();
        self.persist(&next)?;
        inner.store = next;
        Ok(())
    }

    /// `relay_secret`, generated and persisted on first use.
    pub fn relay_secret(&self) -> Result<Zeroizing<[u8; 32]>> {
        let mut inner = self.lock();
        if let Ok(secret) = b64::decode_array::<32>(&inner.store.relay_secret) {
            return Ok(Zeroizing::new(secret));
        }
        let mut secret = Zeroizing::new([0u8; 32]);
        getrandom::getrandom(secret.as_mut_slice())
            .map_err(|e| HrnError::Internal(format!("relay secret rng: {e}")))?;
        let mut next = inner.store.clone();
        next.relay_secret = b64::encode(secret.as_slice());
        self.persist(&next)?;
        inner.store = next;
        Ok(secret)
    }

    /// Flips to `true` when `id` is revoked; already `true` for an unknown device.
    pub fn revocation_watch(&self, id: &str) -> watch::Receiver<bool> {
        let mut inner = self.lock();
        if !inner.store.devices.iter().any(|d| d.id == id) {
            return watch::channel(true).1;
        }
        inner
            .watches
            .entry(id.to_owned())
            .or_insert_with(|| watch::channel(false).0)
            .subscribe()
    }

    /// Whether `id` is a paired e2ee device.
    pub fn contains(&self, id: &str) -> bool {
        self.lock().store.devices.iter().any(|d| d.id == id)
    }

    /// Count a live tunnel session for `id`; the guard uncounts it on drop.
    pub fn session_opened(self: &Arc<Self>, id: &str) -> LiveSession {
        *self.lock().live.entry(id.to_owned()).or_default() += 1;
        LiveSession {
            registry: Arc::clone(self),
            id: id.to_owned(),
        }
    }

    /// Devices with at least one live tunnel session.
    pub fn live_count(&self) -> usize {
        self.lock().live.values().filter(|n| **n > 0).count()
    }

    /// Whether `id` has a live tunnel session.
    pub fn is_live(&self, id: &str) -> bool {
        self.lock().live.get(id).is_some_and(|n| *n > 0)
    }

    fn prune_pending(&self, inner: &mut Inner, now: u64) {
        let stale: Vec<String> = inner
            .store
            .devices
            .iter()
            .filter(|d| {
                d.state == STATE_PENDING && now.saturating_sub(d.created_ms) > PENDING_TTL_MS
            })
            .map(|d| d.id.clone())
            .collect();
        if stale.is_empty() {
            return;
        }
        let mut next = inner.store.clone();
        next.devices.retain(|d| !stale.contains(&d.id));
        // A failed write keeps the stale entries; the next call tries again.
        if self.persist(&next).is_ok() {
            inner.store = next;
            for id in &stale {
                forget(inner, id);
            }
        }
    }

    fn persist(&self, next: &E2eeStore) -> Result<()> {
        match &self.path {
            Some(path) => store::save(path, next),
            None => Ok(()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Live-session counter guard from [`DeviceRegistry::session_opened`].
pub struct LiveSession {
    registry: Arc<DeviceRegistry>,
    id: String,
}

impl Drop for LiveSession {
    fn drop(&mut self) {
        let mut inner = self.registry.lock();
        if let Some(n) = inner.live.get_mut(&self.id) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                inner.live.remove(&self.id);
            }
        }
    }
}

/// Parse a stored role; anything unknown is read-only.
pub fn parse_role(role: &str) -> MobileRole {
    if role == MobileRole::Control.as_str() {
        MobileRole::Control
    } else {
        MobileRole::View
    }
}

/// `<prefix><16 random hex>`.
pub fn random_id(prefix: &str) -> Result<String> {
    let mut raw = [0u8; 8];
    getrandom::getrandom(&mut raw).map_err(|e| HrnError::Internal(format!("id rng: {e}")))?;
    let mut id = String::with_capacity(prefix.len() + 16);
    id.push_str(prefix);
    for b in raw {
        let _ = write!(id, "{b:02x}");
    }
    Ok(id)
}

fn refresh_key(inner: &mut Inner, id: &str) {
    let key = inner
        .store
        .devices
        .iter()
        .find(|d| d.id == id)
        .and_then(|d| b64::decode_array::<PSK_LEN>(&d.psk).ok())
        .map(Zeroizing::new)
        .map(|psk| Arc::new(HostKey::paired(&psk)));
    match key {
        Some(key) => {
            inner.keys.insert(id.to_owned(), key);
        }
        None => {
            inner.keys.remove(id);
        }
    }
}

fn forget(inner: &mut Inner, id: &str) {
    inner.keys.remove(id);
    if let Some(tx) = inner.watches.remove(id) {
        let _ = tx.send(true);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pending_device_becomes_active_and_revoke_fires_the_watch() {
        let reg = Arc::new(DeviceRegistry::in_memory());
        let (id, _psk) = reg
            .add_pending("iPhone - Safari", "ios-pwa", MobileRole::Control)
            .expect("add");
        assert_eq!(reg.candidates().len(), 1);
        assert_eq!(reg.get(&id).expect("dev").state, STATE_PENDING);
        let dev = reg.handshake_ok(&id, "lan").expect("ok").expect("known");
        assert_eq!(dev.state, STATE_ACTIVE);
        assert_eq!(dev.last_route, "lan");
        let watch = reg.revocation_watch(&id);
        assert!(!*watch.borrow());
        assert!(reg.revoke(&id).expect("revoke"));
        assert!(*watch.borrow());
        assert!(reg.candidates().is_empty());
        assert!(*reg.revocation_watch(&id).borrow());
        assert!(!reg.revoke(&id).expect("again"));
    }

    #[test]
    fn stale_pending_devices_are_dropped() {
        let reg = DeviceRegistry::in_memory();
        let (id, _psk) = reg
            .add_pending("Pixel", "android", MobileRole::View)
            .expect("add");
        {
            let mut inner = reg.lock();
            let dev = inner.store.devices.first_mut().expect("dev");
            dev.created_ms = now_unix_ms() - PENDING_TTL_MS - 1;
        }
        assert!(reg.candidates().is_empty());
        assert!(reg.get(&id).is_none());
    }

    #[test]
    fn revoke_all_rotates_the_relay_secret_and_persists() {
        let dir = std::env::temp_dir().join(format!(
            "hrn_e2ee_devices_{}_{}",
            std::process::id(),
            now_unix_ms()
        ));
        let path = store::store_path(&dir);
        let reg = DeviceRegistry::open(&path).expect("open");
        reg.add_pending("a", "ios-pwa", MobileRole::Control)
            .expect("a");
        reg.add_pending("b", "android", MobileRole::View)
            .expect("b");
        let reopened = DeviceRegistry::open(&path).expect("reopen");
        assert_eq!(reopened.list().len(), 2);
        assert_eq!(reopened.candidates().len(), 2);
        assert_eq!(reg.revoke_all().expect("all"), 2);
        let after = store::load(&path).expect("load").store;
        assert_eq!(after.devices.len(), 0);
        assert_eq!(after.relay_secret.len(), 43);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
