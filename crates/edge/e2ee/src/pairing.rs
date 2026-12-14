//! Pairing helpers: pair link (3.5), commit-reveal and the 6-digit code (3.4).

use crate::b64;
use crate::error::{Error, Result};
use crate::kdf;
use crate::suite::{LABEL_COMMIT, PAIR_NONCE_LEN, PAIR_SECRET_LEN};

pub use crate::kdf::pair_psk;

/// Pair link fragment version byte.
pub const LINK_VERSION: u8 = 0x01;
/// Fragment length in base64url characters.
pub const FRAGMENT_LEN: usize = 23;

/// `b64url(0x01 || pair_secret)`, 23 characters.
pub fn fragment(pair_secret: &[u8; PAIR_SECRET_LEN]) -> String {
    let mut raw = [0u8; 1 + PAIR_SECRET_LEN];
    let (v, s) = raw.split_at_mut(1);
    v.copy_from_slice(&[LINK_VERSION]);
    s.copy_from_slice(pair_secret);
    b64::encode(&raw)
}

/// Parses a fragment (without `#`).
pub fn parse_fragment(frag: &str) -> Result<[u8; PAIR_SECRET_LEN]> {
    if frag.len() != FRAGMENT_LEN {
        return Err(Error::Parse);
    }
    let raw: [u8; 1 + PAIR_SECRET_LEN] = b64::decode_array(frag)?;
    let (v, s) = raw.split_first().ok_or(Error::Parse)?;
    if *v != LINK_VERSION {
        return Err(Error::Version);
    }
    s.try_into().map_err(|_| Error::Parse)
}

/// The pair link: the bootstrap route URL (ending in `/`) plus `#` and the fragment.
pub fn pair_url(route: &str, pair_secret: &[u8; PAIR_SECRET_LEN]) -> String {
    format!("{route}#{}", fragment(pair_secret))
}

/// A parsed pair link.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PairLink {
    /// URL before `#`: the bootstrap route.
    pub route: String,
    /// QR secret.
    pub pair_secret: [u8; PAIR_SECRET_LEN],
}

/// Parses an `http(s)://...#<fragment>` pair link.
pub fn parse_pair_url(url: &str) -> Result<PairLink> {
    let (route, frag) = url.split_once('#').ok_or(Error::Parse)?;
    if !(route.starts_with("https://") || route.starts_with("http://")) || !route.ends_with('/') {
        return Err(Error::Parse);
    }
    Ok(PairLink {
        route: route.to_owned(),
        pair_secret: parse_fragment(frag)?,
    })
}

/// `SHA256("hrn/v1 commit" || n_c)`, sent in HELLO.
pub fn commit(n_c: &[u8; PAIR_NONCE_LEN]) -> [u8; 32] {
    kdf::sha256(&[LABEL_COMMIT, n_c])
}

/// Host check of `PAIR_REVEAL` against the HELLO commit, in constant time.
pub fn verify_commit(commit_bytes: &[u8; 32], n_c: &[u8; PAIR_NONCE_LEN]) -> Result<()> {
    let want = commit(n_c);
    let diff = want
        .iter()
        .zip(commit_bytes)
        .fold(0u8, |acc, (a, b)| acc | (a ^ b));
    if diff == 0 {
        Ok(())
    } else {
        Err(Error::PairFail)
    }
}

/// `u32be(HMAC(K_sas, n_c || n_h)[0..4]) mod 1_000_000`.
pub fn sas(k_sas: &[u8; 32], n_c: &[u8; PAIR_NONCE_LEN], n_h: &[u8; PAIR_NONCE_LEN]) -> u32 {
    let [a, b, c, d, ..] = kdf::hmac(k_sas, &[n_c, n_h]);
    u32::from_be_bytes([a, b, c, d]) % 1_000_000
}

/// Display form, `"482 913"`; leading zeros kept.
pub fn format_sas(code: u32) -> String {
    let code = code % 1_000_000;
    format!("{:03} {:03}", code / 1000, code % 1000)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn link_roundtrip() {
        let s = [0xabu8; 16];
        let url = pair_url("http://192.168.100.200:48787/", &s);
        assert_eq!(url.len(), 53);
        let link = parse_pair_url(&url).unwrap();
        assert_eq!(link.pair_secret, s);
        assert_eq!(link.route, "http://192.168.100.200:48787/");
    }

    #[test]
    fn link_rejects() {
        let s = [1u8; 16];
        let f = fragment(&s);
        assert!(parse_pair_url(&format!("http://h/{f}")).is_err());
        assert!(parse_pair_url(&format!("ftp://h/#{f}")).is_err());
        assert!(parse_pair_url(&format!("http://h#{f}")).is_err());
        assert!(parse_fragment(&f[..22]).is_err());
        let mut raw = [2u8; 17];
        raw[0] = 2;
        assert_eq!(
            parse_fragment(&b64::encode(&raw)).err(),
            Some(Error::Version)
        );
    }

    #[test]
    fn commit_and_sas() {
        let n_c = [1u8; 16];
        let c = commit(&n_c);
        assert!(verify_commit(&c, &n_c).is_ok());
        assert_eq!(verify_commit(&c, &[2; 16]).err(), Some(Error::PairFail));
        assert!(sas(&[0; 32], &n_c, &[3; 16]) < 1_000_000);
        assert_eq!(format_sas(482_913), "482 913");
        assert_eq!(format_sas(7), "000 007");
    }
}
