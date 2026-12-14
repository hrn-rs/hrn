//! SHA-256, HMAC-SHA256 and the HKDF-SHA256 steps of section 3.3.

use hmac::digest::KeyInit;
use hmac::{Mac, SimpleHmac};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use crate::suite::{
    HASH_LEN, LABEL_PAIR, LABEL_PAIR_PSK, LABEL_TAG, PAIR_SECRET_LEN, PROTO, PSK_LEN, TAG_LEN,
};

type HmacSha256 = SimpleHmac<Sha256>;

/// A 32-byte secret that is wiped on drop.
pub type Key32 = Zeroizing<[u8; 32]>;

/// `SHA256(parts[0] || parts[1] || ...)`.
pub fn sha256(parts: &[&[u8]]) -> [u8; HASH_LEN] {
    let mut h = Sha256::new();
    for p in parts {
        h.update(p);
    }
    h.finalize().into()
}

fn mac(key: &[u8], parts: &[&[u8]]) -> HmacSha256 {
    // RFC 2104 key block: hashed when longer than the block, zero-padded otherwise. Building it
    // here keeps HMAC construction infallible.
    let mut block = Zeroizing::new([0u8; 64]);
    if key.len() > block.len() {
        for (b, k) in block.iter_mut().zip(sha256(&[key])) {
            *b = k;
        }
    } else {
        for (b, k) in block.iter_mut().zip(key) {
            *b = *k;
        }
    }
    let mut m = <HmacSha256 as KeyInit>::new(&(*block).into());
    for p in parts {
        m.update(p);
    }
    m
}

/// `HMAC-SHA256(key, parts[0] || parts[1] || ...)`.
pub fn hmac(key: &[u8], parts: &[&[u8]]) -> [u8; HASH_LEN] {
    mac(key, parts).finalize().into_bytes().into()
}

/// Constant-time check that `tag` equals the leftmost `tag.len()` bytes of the HMAC.
pub fn hmac_verify_left(key: &[u8], parts: &[&[u8]], tag: &[u8]) -> bool {
    !tag.is_empty() && mac(key, parts).verify_truncated_left(tag).is_ok()
}

/// RFC 5869 HKDF-Extract with SHA-256.
pub fn extract(salt: &[u8], ikm: &[&[u8]]) -> Key32 {
    Zeroizing::new(hmac(salt, ikm))
}

/// RFC 5869 HKDF-Expand with SHA-256 for `L = 32`, which is the single block
/// `HMAC(prk, info || 0x01)`. `info` is the concatenation of `info`.
pub fn expand(prk: &[u8; 32], info: &[&[u8]]) -> Key32 {
    let mut m = mac(prk, info);
    m.update(&[0x01]);
    Zeroizing::new(m.finalize().into_bytes().into())
}

/// Pairing-mode PSK: `HKDF-Expand(HKDF-Extract("hrn/v1 pair", pair_secret), "hrn/v1 pair psk", 32)`.
pub fn pair_psk(pair_secret: &[u8; PAIR_SECRET_LEN]) -> Key32 {
    let prk = extract(LABEL_PAIR, &[pair_secret]);
    expand(&prk, &[LABEL_PAIR_PSK])
}

/// `PRK_0 = HKDF-Extract(SHA256(PROTO), psk)`.
pub fn prk0(psk: &[u8; PSK_LEN]) -> Key32 {
    extract(&sha256(&[PROTO]), &[psk])
}

/// `K_tag = HKDF-Expand(PRK_0, "hrn/v1 tag", 32)`.
pub fn k_tag(prk0: &[u8; 32]) -> Key32 {
    expand(prk0, &[LABEL_TAG])
}

/// The CH tag: `HMAC(K_tag, header || e_c || SHA256(ek_c))[0..16]`, `header` = CH bytes 0..3.
pub fn ch_tag(k_tag: &[u8; 32], header: &[u8; 3], x_pub: &[u8], kem_ek: &[u8]) -> [u8; TAG_LEN] {
    let full = hmac(k_tag, &[header, x_pub, &sha256(&[kem_ek])]);
    let mut out = [0u8; TAG_LEN];
    for (o, b) in out.iter_mut().zip(full) {
        *o = b;
    }
    out
}

/// Constant-time CH tag check.
pub fn ch_tag_ok(
    k_tag: &[u8; 32],
    header: &[u8; 3],
    x_pub: &[u8],
    kem_ek: &[u8],
    tag: &[u8; TAG_LEN],
) -> bool {
    hmac_verify_left(k_tag, &[header, x_pub, &sha256(&[kem_ek])], tag)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hkdf_matches_the_hkdf_crate() {
        let salt = b"salt value";
        let ikm = b"input keying material";
        let (prk, hk) = hkdf::Hkdf::<Sha256>::extract(Some(salt), ikm);
        let ours = extract(salt, &[ikm]);
        assert_eq!(prk.as_slice(), ours.as_slice());
        let mut okm = [0u8; 32];
        hk.expand_multi_info(&[b"a", b"bc"], &mut okm).unwrap();
        assert_eq!(okm, *expand(&ours, &[b"a", b"bc"]));
    }

    #[test]
    fn rfc5869_case_1_first_block() {
        let ikm = [0x0bu8; 22];
        let salt: Vec<u8> = (0x00..=0x0c).collect();
        let info: Vec<u8> = (0xf0..=0xf9).collect();
        let prk = extract(&salt, &[&ikm]);
        assert_eq!(
            hex(prk.as_slice()),
            "077709362c2e32df0ddc3f0dc47bba6390b6c73bb50f9c3122ec844ad7c2b3e5"
        );
        assert_eq!(
            hex(expand(&prk, &[&info]).as_slice()),
            "3cb25f25faacd57a90434f64d0362f2a2d2d0a90cf1a5a4c5db02d56ecc4c5bf"
        );
    }

    #[test]
    fn long_keys_match_the_hmac_crate() {
        for len in [0usize, 1, 32, 64, 65, 200] {
            let key = vec![0x5au8; len];
            let mut m = <hmac::Hmac<Sha256> as Mac>::new_from_slice(&key).unwrap();
            m.update(b"msg");
            let want: [u8; 32] = m.finalize().into_bytes().into();
            assert_eq!(hmac(&key, &[b"m", b"sg"]), want, "key len {len}");
        }
    }

    #[test]
    fn truncated_verify_rejects_wrong_tag() {
        let full = hmac(b"k", &[b"m"]);
        assert!(hmac_verify_left(b"k", &[b"m"], &full[..16]));
        let mut bad = full;
        bad[15] ^= 1;
        assert!(!hmac_verify_left(b"k", &[b"m"], &bad[..16]));
        assert!(!hmac_verify_left(b"k", &[b"m"], &[]));
    }

    fn hex(b: &[u8]) -> String {
        use std::fmt::Write;
        b.iter().fold(String::new(), |mut s, x| {
            let _ = write!(s, "{x:02x}");
            s
        })
    }
}
