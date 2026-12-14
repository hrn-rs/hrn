//! Cryptographic primitives and run-file management for daemon IPC:
//! 256-bit `getrandom` bearer tokens, constant-time comparison (re-exported from `hrn-edge-http`),
//! SHA-256 host-key fingerprints (`sha2`), and atomic `run.json` persistence with owner checks.

pub use hrn_edge_http::ct_eq;
use hrn_kernel::{HrnError, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::fs;
use std::io::Write;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

const HEX_LOWER: &[u8; 16] = b"0123456789abcdef";
static SECRET_TMP_SEQ: AtomicU64 = AtomicU64::new(1);

/// Persistent cryptographic identity of a local `hrn` daemon, pinned by remote clients.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostIdentity {
    /// 256-bit random key material (hex-encoded, never printed to stdout).
    pub secret_hex: String,
    /// Public fingerprint (`SHA256:<64 hex chars>`), safe to display and pin.
    pub fingerprint: String,
}

/// Discovery file written by a running `hrn daemon` (`%LOCALAPPDATA%\harness\run.json`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunFile {
    /// Process ID of the daemon that owns this run file.
    pub pid: u32,
    /// Bound loopback socket address (`127.0.0.1:<port>`).
    pub addr: String,
    /// Ephemeral 256-bit bearer token required on every `/v1/*` request.
    pub token: String,
    /// Persistent daemon host-key fingerprint (`SHA256:<hex>`).
    pub host_key: String,
    /// Daemon start timestamp in Unix milliseconds.
    pub started_at_ms: u64,
    /// Wire protocol contract version (defaults to `1` for legacy run files).
    #[serde(default = "crate::protocol::default_protocol_version")]
    pub protocol_version: u32,
    /// Additive feature flags (see [`crate::DAEMON_CAPABILITIES`]); empty for legacy run files.
    #[serde(default)]
    pub capabilities: Vec<String>,
    /// Executable the daemon was started from; absent in run files from older daemons.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exe: Option<String>,
}

impl RunFile {
    /// Parse [`Self::addr`] as a [`SocketAddr`], rejecting non-loopback addresses.
    pub fn loopback_addr(&self) -> Result<SocketAddr> {
        let addr: SocketAddr = self
            .addr
            .parse()
            .map_err(|e| HrnError::Config(format!("invalid daemon addr `{}`: {e}", self.addr)))?;
        if !addr.ip().is_loopback() {
            return Err(HrnError::Auth(format!(
                "refusing non-loopback daemon address `{addr}`"
            )));
        }
        Ok(addr)
    }
}

/// Generate a fresh 256-bit (64 lowercase hex characters) bearer token from the OS CSPRNG.
pub fn generate_token() -> Result<String> {
    let mut raw = [0u8; 32];
    getrandom::getrandom(&mut raw)
        .map_err(|e| HrnError::Internal(format!("OS CSPRNG failure: {e}")))?;
    Ok(encode_hex(&raw))
}

/// Load or initialize the persistent daemon [`HostIdentity`] at `path`.
pub fn ensure_host_identity(path: &Path) -> Result<HostIdentity> {
    if path.exists() {
        let raw = fs::read_to_string(path)?;
        let identity: HostIdentity = serde_json::from_str(&raw).map_err(|e| {
            HrnError::Config(format!("invalid host key file `{}`: {e}", path.display()))
        })?;
        let expected = format!("SHA256:{}", sha256_hex(identity.secret_hex.as_bytes()));
        if !ct_eq(identity.fingerprint.as_bytes(), expected.as_bytes()) {
            return Err(HrnError::Auth(format!(
                "host key file `{}` has mismatched fingerprint",
                path.display()
            )));
        }
        return Ok(identity);
    }
    let secret_hex = generate_token()?;
    let fingerprint = format!("SHA256:{}", sha256_hex(secret_hex.as_bytes()));
    let identity = HostIdentity {
        secret_hex,
        fingerprint,
    };
    write_secret_json(path, &identity)?;
    Ok(identity)
}

/// Atomically persist `run_file` at `path` with restrictive permissions.
pub fn write_run_file(path: &Path, run_file: &RunFile) -> Result<()> {
    write_secret_json(path, run_file)
}

/// Read and parse a [`RunFile`] from `path`.
pub fn read_run_file(path: &Path) -> Result<RunFile> {
    let raw = fs::read_to_string(path).map_err(|e| {
        HrnError::Config(format!(
            "cannot read daemon run file `{}` (is `hrn daemon` running?): {e}",
            path.display()
        ))
    })?;
    serde_json::from_str(&raw).map_err(|e| {
        HrnError::Config(format!(
            "malformed daemon run file `{}`: {e}",
            path.display()
        ))
    })
}

/// Remove `path` only if its stored `pid` still matches `expected_pid`, preventing a shutting-down
/// daemon from clobbering a newer instance's run file.
pub fn remove_run_file_if_owned(path: &Path, expected_pid: u32) {
    if let Ok(existing) = read_run_file(path)
        && existing.pid == expected_pid
    {
        let _ = fs::remove_file(path);
    }
}

/// Current wall-clock time in Unix milliseconds.
pub fn now_unix_ms() -> u64 {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    u64::try_from(dur.as_millis()).unwrap_or(u64::MAX)
}

pub(crate) fn write_secret_json<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    write_secret_bytes(path, &serde_json::to_vec_pretty(value)?)
}

/// Write `data` to a private temp file next to `path`, fsync it, then rename it over `path`.
/// `std::fs::rename` replaces atomically on Windows too (`MOVEFILE_REPLACE_EXISTING`), so a
/// reader or a crash sees either the old file or the new one.
pub(crate) fn write_secret_bytes(path: &Path, data: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    let seq = SECRET_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_name = format!(
        "{}.{}.{seq}.tmp",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("hrn-secret"),
        std::process::id()
    );
    let tmp_path = path.with_file_name(tmp_name);
    if let Err(err) = write_private_temp_file(&tmp_path, data) {
        let _ = fs::remove_file(&tmp_path);
        return Err(err.into());
    }
    if let Err(err) = fs::rename(&tmp_path, path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(err.into());
    }
    Ok(())
}

fn write_private_temp_file(tmp_path: &Path, data: &[u8]) -> std::io::Result<()> {
    let mut opts = fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut file = opts.open(tmp_path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        // Defense-in-depth on the open descriptor before writing a single secret byte.
        file.set_permissions(fs::Permissions::from_mode(0o600))?;
    }
    file.write_all(data)?;
    file.sync_all()
}

/// Encode raw bytes as lowercase hex.
pub fn encode_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        let hi = usize::from(b >> 4);
        let lo = usize::from(b & 0x0f);
        out.push(char::from(HEX_LOWER.get(hi).copied().unwrap_or(b'0')));
        out.push(char::from(HEX_LOWER.get(lo).copied().unwrap_or(b'0')));
    }
    out
}

/// Compute FIPS 180-4 SHA-256 digest of `data` as lowercase hex.
pub fn sha256_hex(data: &[u8]) -> String {
    encode_hex(&sha256(data))
}

/// Compute FIPS 180-4 SHA-256 digest of `data` using the workspace `sha2` crate.
pub fn sha256(data: &[u8]) -> [u8; 32] {
    Sha256::digest(data).into()
}

/// Test helper: re-run the calling test as a child process (with `child_env` set to `path`) that
/// rewrites `path` in a loop, kill it at varying points, and run `check` on the survivor.
#[cfg(test)]
pub(crate) fn kill_mid_write_loop(
    test_name: &str,
    child_env: &str,
    path: &Path,
    check: impl Fn(&Path),
) {
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};
    struct KillOnDrop(std::process::Child);
    impl Drop for KillOnDrop {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let exe = std::env::current_exe().expect("test exe");
    for round in 0..40u64 {
        let mut cmd = Command::new(&exe);
        cmd.args([test_name, "--exact", "--test-threads=1", "--nocapture"])
            .env(child_env, path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        for (key, _) in std::env::vars_os() {
            let key_str = key.to_string_lossy();
            if key_str.starts_with("HRN_") || key_str.starts_with("CLAUDE") {
                cmd.env_remove(&key);
            }
        }
        let child = KillOnDrop(cmd.spawn().expect("spawn writer"));
        let before = fs::metadata(path).and_then(|m| m.modified()).ok();
        let deadline = Instant::now() + Duration::from_secs(20);
        while fs::metadata(path).and_then(|m| m.modified()).ok() == before {
            assert!(Instant::now() < deadline, "writer never wrote");
            check(path);
            std::thread::sleep(Duration::from_millis(1));
        }
        let until = Instant::now() + Duration::from_millis(3 + (round * 7) % 40);
        while Instant::now() < until {
            check(path);
        }
        drop(child);
        check(path);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha256_matches_nist_vectors() {
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(
            sha256_hex(b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
            "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"
        );
    }

    #[test]
    fn token_and_ct_eq_behave_correctly() {
        let t1 = generate_token().expect("token1");
        let t2 = generate_token().expect("token2");
        assert_eq!(t1.len(), 64);
        assert_ne!(t1, t2);
        assert!(ct_eq(t1.as_bytes(), t1.as_bytes()));
        assert!(!ct_eq(t1.as_bytes(), t2.as_bytes()));
        assert!(!ct_eq(b"short", b"longer"));
    }

    #[test]
    fn host_identity_and_run_file_roundtrip() {
        let dir = std::env::temp_dir().join(format!("hrn_ipc_auth_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let key_path = dir.join("host-key.json");
        let id1 = ensure_host_identity(&key_path).expect("create");
        let id2 = ensure_host_identity(&key_path).expect("reload");
        assert_eq!(id1, id2);
        assert!(id1.fingerprint.starts_with("SHA256:"));
        assert_eq!(id1.fingerprint.len(), 7 + 64);

        let run_path = dir.join("run.json");
        let rf = RunFile {
            pid: 42,
            addr: "127.0.0.1:9999".to_owned(),
            token: generate_token().expect("tok"),
            host_key: id1.fingerprint.clone(),
            started_at_ms: 123,
            protocol_version: crate::IPC_PROTOCOL_VERSION,
            capabilities: crate::daemon_capabilities(),
            exe: None,
        };
        write_run_file(&run_path, &rf).expect("write");
        assert_eq!(read_run_file(&run_path).expect("read"), rf);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let key_mode = fs::metadata(&key_path)
                .expect("key meta")
                .permissions()
                .mode()
                & 0o777;
            let run_mode = fs::metadata(&run_path)
                .expect("run meta")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(key_mode, 0o600, "host-key.json must be mode 0600");
            assert_eq!(run_mode, 0o600, "run.json must be mode 0600");
        }

        // Replacing an existing run.json updates it cleanly without leaving temp files behind.
        let rf2 = RunFile {
            pid: 99,
            token: generate_token().expect("tok2"),
            ..rf.clone()
        };
        write_run_file(&run_path, &rf2).expect("overwrite");
        assert_eq!(read_run_file(&run_path).expect("read2"), rf2);
        let leftovers: Vec<_> = fs::read_dir(&dir)
            .expect("readdir")
            .filter_map(std::result::Result::ok)
            .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty(), "stale tmp files left: {leftovers:?}");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let run_mode = fs::metadata(&run_path)
                .expect("run meta2")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(run_mode, 0o600, "replaced run.json must remain mode 0600");
        }

        remove_run_file_if_owned(&run_path, 42);
        assert!(run_path.exists());
        remove_run_file_if_owned(&run_path, 99);
        assert!(!run_path.exists());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn legacy_run_file_without_protocol_version_defaults_to_v1() {
        let legacy = r#"{"pid":7,"addr":"127.0.0.1:4321","token":"abc","host_key":"SHA256:00","started_at_ms":1}"#;
        let parsed: RunFile = serde_json::from_str(legacy).expect("parse legacy run file");
        assert_eq!(parsed.protocol_version, crate::IPC_PROTOCOL_VERSION);
        assert!(parsed.capabilities.is_empty(), "{:?}", parsed.capabilities);
    }

    const RUN_JSON_CHILD_ENV: &str = "IPC_TEST_RUN_JSON_WRITER";

    fn numbered_run_file(n: u32) -> RunFile {
        RunFile {
            pid: n,
            addr: "127.0.0.1:9999".to_owned(),
            token: format!("{n:064}"),
            host_key: "SHA256:00".to_owned(),
            started_at_ms: u64::from(n),
            protocol_version: crate::IPC_PROTOCOL_VERSION,
            capabilities: crate::daemon_capabilities(),
            exe: None,
        }
    }

    #[test]
    fn run_json_survives_kill_mid_write_loop() {
        if let Some(path) = std::env::var_os(RUN_JSON_CHILD_ENV) {
            let path = std::path::PathBuf::from(path);
            let mut n = 0;
            loop {
                write_run_file(&path, &numbered_run_file(n)).expect("child write");
                n += 1;
            }
        }
        let dir = std::env::temp_dir().join(format!(
            "hrn_ipc_run_kill_{}_{}",
            std::process::id(),
            now_unix_ms()
        ));
        let _ = fs::remove_dir_all(&dir);
        let path = dir.join("run.json");
        write_run_file(&path, &numbered_run_file(0)).expect("seed");
        kill_mid_write_loop(
            "auth::tests::run_json_survives_kill_mid_write_loop",
            RUN_JSON_CHILD_ENV,
            &path,
            |p| {
                let rf = read_run_file(p).expect("run.json readable after kill");
                assert_eq!(rf, numbered_run_file(rf.pid));
            },
        );
        let _ = fs::remove_dir_all(&dir);
    }
}
