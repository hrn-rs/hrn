//! Sealed `pq-e2ee-v1` device store: `<data_dir>/remote-e2ee.bin`, JSON sealed with
//! `hrn-edge-seal` (DPAPI on Windows, a 0600 file in a 0700 dir on Unix).

use crate::auth::{now_unix_ms, write_secret_bytes};
use hrn_kernel::{HrnError, Result};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};
use zeroize::Zeroizing;

/// File name of the sealed store inside the daemon data dir.
pub const STORE_FILE: &str = "remote-e2ee.bin";
/// Plaintext schema version.
pub const STORE_VERSION: u32 = 1;
/// `status.warning` value set when an unreadable store was moved aside.
pub const WARNING_PHONES_NEED_REPAIR: &str = "phones_need_repair";

/// One paired `pq-e2ee-v1` device.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeviceRecord {
    /// Device id (`dev_...`).
    pub id: String,
    /// Display name.
    pub name: String,
    /// Display label (`iPhone - Safari`).
    #[serde(default)]
    pub label: String,
    /// Client platform (`ios-pwa`, `android`, ...).
    #[serde(default)]
    pub platform: String,
    /// Granted role (`control`, ...).
    #[serde(default)]
    pub role: String,
    /// 32 random bytes, base64url without padding.
    pub psk: String,
    /// `active`, `pending`, ...
    #[serde(default)]
    pub state: String,
    /// Pairing time in Unix milliseconds.
    #[serde(default)]
    pub created_ms: u64,
    /// Last successful handshake in Unix milliseconds.
    #[serde(default)]
    pub last_seen_ms: u64,
    /// Route of the last handshake (`direct`, `relay`).
    #[serde(default)]
    pub last_route: String,
}

/// A relay the daemon connects to as the operator.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RelayRecord {
    /// Relay origin (`https://relay.example.net`).
    pub origin: String,
    /// Operator token, base64url.
    pub op_token: String,
}

/// Plaintext of `remote-e2ee.bin`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct E2eeStore {
    /// Schema version, [`STORE_VERSION`].
    pub v: u32,
    /// Paired devices.
    #[serde(default)]
    pub devices: Vec<DeviceRecord>,
    /// Relay secret, base64url (empty until first generated).
    #[serde(default)]
    pub relay_secret: String,
    /// Configured relays.
    #[serde(default)]
    pub relays: Vec<RelayRecord>,
}

impl Default for E2eeStore {
    fn default() -> Self {
        Self {
            v: STORE_VERSION,
            devices: Vec::new(),
            relay_secret: String::new(),
            relays: Vec::new(),
        }
    }
}

/// Result of [`load`].
#[derive(Debug, Default)]
pub struct Loaded {
    /// The store, empty when the file was missing or unreadable.
    pub store: E2eeStore,
    /// [`WARNING_PHONES_NEED_REPAIR`] when an unreadable file was moved aside.
    pub warning: Option<&'static str>,
    /// Where the unreadable file was moved.
    pub moved_to: Option<PathBuf>,
}

/// Path of the store inside `data_dir`.
pub fn store_path(data_dir: &Path) -> PathBuf {
    data_dir.join(STORE_FILE)
}

/// Load the store. A file that cannot be unsealed or parsed (profile migration, corruption) is
/// renamed to `<name>.unreadable-<ms>` and an empty store is returned with a warning.
pub fn load(path: &Path) -> Result<Loaded> {
    let sealed = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Loaded::default()),
        Err(e) => return Err(e.into()),
    };
    if let Some(store) = decode(&sealed) {
        return Ok(Loaded {
            store,
            warning: None,
            moved_to: None,
        });
    }
    let aside = unreadable_path(path);
    fs::rename(path, &aside)?;
    Ok(Loaded {
        store: E2eeStore::default(),
        warning: Some(WARNING_PHONES_NEED_REPAIR),
        moved_to: Some(aside),
    })
}

/// Seal and atomically replace the store (temp file, fsync, rename).
pub fn save(path: &Path, store: &E2eeStore) -> Result<()> {
    ensure_private_dir(path)?;
    let plain = Zeroizing::new(serde_json::to_vec(store)?);
    let sealed = hrn_edge_seal::seal(&plain)
        .map_err(|e| HrnError::Internal(format!("seal {}: {e}", path.display())))?;
    write_secret_bytes(path, &sealed)
}

fn decode(sealed: &[u8]) -> Option<E2eeStore> {
    let plain = hrn_edge_seal::open(sealed).ok()?;
    let store: E2eeStore = serde_json::from_slice(&plain).ok()?;
    (store.v == STORE_VERSION).then_some(store)
}

fn unreadable_path(path: &Path) -> PathBuf {
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or(STORE_FILE);
    let mut ms = now_unix_ms();
    loop {
        let candidate = path.with_file_name(format!("{name}.unreadable-{ms}"));
        if !candidate.exists() {
            return candidate;
        }
        ms += 1;
    }
}

fn ensure_private_dir(path: &Path) -> Result<()> {
    let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) else {
        return Ok(());
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt as _, PermissionsExt as _};
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(parent)?;
        fs::set_permissions(parent, fs::Permissions::from_mode(0o700))?;
    }
    #[cfg(not(unix))]
    fs::create_dir_all(parent)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "hrn_e2ee_store_{tag}_{}_{}",
            std::process::id(),
            now_unix_ms()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("scratch dir");
        dir
    }

    fn sample(n: u64) -> E2eeStore {
        E2eeStore {
            v: STORE_VERSION,
            devices: (0..=n % 3)
                .map(|i| DeviceRecord {
                    id: format!("dev_{n}_{i}"),
                    name: "iPhone".into(),
                    label: "iPhone - Safari".into(),
                    platform: "ios-pwa".into(),
                    role: "control".into(),
                    psk: "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8".into(),
                    state: "active".into(),
                    created_ms: n,
                    last_seen_ms: n,
                    last_route: "relay".into(),
                })
                .collect(),
            relay_secret: format!("secret-{n}"),
            relays: vec![RelayRecord {
                origin: "https://relay.example.net".into(),
                op_token: format!("tok-{n}"),
            }],
        }
    }

    #[test]
    fn missing_file_is_empty_without_warning() {
        let dir = scratch("missing");
        let loaded = load(&store_path(&dir)).expect("load");
        assert_eq!(loaded.store, E2eeStore::default());
        assert!(loaded.warning.is_none());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn save_load_roundtrip_and_sealed_on_disk() {
        let dir = scratch("roundtrip");
        let path = store_path(&dir);
        save(&path, &sample(1)).expect("save");
        save(&path, &sample(2)).expect("replace");
        let loaded = load(&path).expect("load");
        assert_eq!(loaded.store, sample(2));
        assert!(loaded.warning.is_none());
        let raw = fs::read(&path).expect("raw");
        if cfg!(windows) {
            assert!(serde_json::from_slice::<serde_json::Value>(&raw).is_err());
            assert!(!raw.windows(8).any(|w| w == b"secret-2"));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let mode = |p: &Path| fs::metadata(p).expect("meta").permissions().mode() & 0o777;
            assert_eq!(mode(&path), 0o600);
            assert_eq!(mode(&dir), 0o700);
        }
        let tmp: Vec<_> = fs::read_dir(&dir)
            .expect("readdir")
            .filter_map(std::result::Result::ok)
            .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
            .collect();
        assert!(tmp.is_empty(), "{tmp:?}");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn unreadable_file_is_renamed_aside() {
        let dir = scratch("unreadable");
        let path = store_path(&dir);
        let cases: [&[u8]; 3] = [b"\x00garbage not sealed", b"", br#"{"v":99}"#];
        for garbage in cases {
            let sealed_garbage;
            let bytes = if garbage.starts_with(b"{") {
                sealed_garbage = hrn_edge_seal::seal(garbage).expect("seal");
                sealed_garbage.as_slice()
            } else {
                garbage
            };
            fs::write(&path, bytes).expect("write garbage");
            let loaded = load(&path).expect("load");
            assert_eq!(loaded.warning, Some(WARNING_PHONES_NEED_REPAIR));
            assert_eq!(loaded.store, E2eeStore::default());
            assert!(!path.exists());
            let aside = loaded.moved_to.expect("moved");
            assert!(
                aside
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("remote-e2ee.bin.unreadable-"))
            );
            assert_eq!(fs::read(&aside).expect("aside"), bytes);
            let again = load(&path).expect("reload");
            assert!(again.warning.is_none());
        }
        save(&path, &sample(5)).expect("save after repair");
        assert_eq!(load(&path).expect("load").store, sample(5));
        let _ = fs::remove_dir_all(&dir);
    }

    const KILL_CHILD_ENV: &str = "IPC_TEST_E2EE_STORE_WRITER";

    #[test]
    fn store_survives_kill_mid_write_loop() {
        if let Some(path) = std::env::var_os(KILL_CHILD_ENV) {
            let path = PathBuf::from(path);
            let mut n = 0;
            loop {
                save(&path, &sample(n)).expect("child save");
                n += 1;
            }
        }
        let dir = scratch("kill");
        let path = store_path(&dir);
        save(&path, &sample(0)).expect("seed");
        crate::auth::kill_mid_write_loop(
            "remote_e2ee::store::tests::store_survives_kill_mid_write_loop",
            KILL_CHILD_ENV,
            &path,
            |p| {
                let loaded = load(p).expect("load after kill");
                assert!(loaded.warning.is_none(), "torn store after kill");
                let n = loaded.store.devices.first().expect("device").created_ms;
                assert_eq!(loaded.store, sample(n));
            },
        );
        let _ = fs::remove_dir_all(&dir);
    }
}
