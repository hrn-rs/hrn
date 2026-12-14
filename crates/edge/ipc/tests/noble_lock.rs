//! The vendored noble build must match the hash and size pinned in `data/pwa/NOBLE.lock`.

use std::fmt::Write as _;
use std::path::PathBuf;

use sha2::{Digest, Sha256};

fn pwa_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("data/pwa")
}

fn lock_value(lock: &str, key: &str) -> String {
    let mut found = lock
        .lines()
        .filter_map(|l| l.strip_prefix(key)?.strip_prefix(' '))
        .map(str::trim);
    let value = found.next();
    assert!(value.is_some(), "NOBLE.lock has no `{key}` line");
    assert!(found.next().is_none(), "NOBLE.lock has two `{key}` lines");
    value.unwrap_or_default().to_owned()
}

#[test]
fn noble_lock_matches_vendored_file() {
    let dir = pwa_dir();
    let lock = std::fs::read_to_string(dir.join("NOBLE.lock")).unwrap();
    let file = lock_value(&lock, "file");
    let bytes = std::fs::read(dir.join(&file)).unwrap();

    let digest = Sha256::digest(&bytes);
    let hex = digest.iter().fold(String::new(), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    });
    assert_eq!(
        hex,
        lock_value(&lock, "sha256"),
        "{file} differs from NOBLE.lock"
    );
    assert_eq!(bytes.len().to_string(), lock_value(&lock, "bytes"));
}

#[test]
fn noble_lock_pins_exact_versions() {
    let lock = std::fs::read_to_string(pwa_dir().join("NOBLE.lock")).unwrap();
    let packages: Vec<&str> = lock
        .lines()
        .filter_map(|l| l.strip_prefix("package "))
        .collect();
    for name in [
        "@noble/post-quantum",
        "@noble/curves",
        "@noble/hashes",
        "@noble/ciphers",
        "esbuild",
    ] {
        let line = packages.iter().find(|p| p.split(' ').next() == Some(name));
        assert!(line.is_some(), "{name} not pinned");
        let mut parts = line.copied().unwrap_or_default().split(' ').skip(1);
        let version = parts.next().unwrap_or_default();
        assert!(
            !version.is_empty() && version.chars().all(|c| c.is_ascii_digit() || c == '.'),
            "{name} version {version:?} is not exact"
        );
        assert!(
            parts.next().is_some_and(|i| i.starts_with("sha512-")),
            "{name} has no integrity hash"
        );
    }
}

#[test]
fn pwa_scripts_are_ascii() {
    for name in ["noble.min.js", "e2ee.js"] {
        let bytes = std::fs::read(pwa_dir().join(name)).unwrap();
        assert!(bytes.is_ascii(), "{name} has non-ASCII bytes");
    }
}
