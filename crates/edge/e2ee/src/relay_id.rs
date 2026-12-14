//! Relay v2 identity and admission secrets (section 5.1).

use crate::b64;
use crate::error::{Error, Result};
use crate::kdf;
use crate::suite::{LABEL_HID, LABEL_HID_MAC, LABEL_RELAY_KEY};

/// `hid_id` size.
pub const HID_ID_LEN: usize = 16;
/// `hid_mac` size.
pub const HID_MAC_LEN: usize = 8;
/// `hid = hid_id || hid_mac`.
pub const HID_LEN: usize = HID_ID_LEN + HID_MAC_LEN;
/// `hid` in base64url, as it appears in `/h/<hid>/` paths.
pub const HID_B64_LEN: usize = 32;
/// Pipe `conn_id` size.
pub const CONN_ID_LEN: usize = 16;
/// Relay `peer` id size.
pub const PEER_LEN: usize = 8;

/// `HMAC(relay_secret, "hrn/v1 relay key" || origin)`; `origin` is ASCII-lowercased here.
pub fn relay_key(relay_secret: &[u8; 32], origin: &str) -> [u8; 32] {
    let origin = origin.to_ascii_lowercase();
    kdf::hmac(relay_secret, &[LABEL_RELAY_KEY, origin.as_bytes()])
}

/// `SHA256("hrn/v1 hid" || relay_key)[0..16]`.
pub fn hid_id(relay_key: &[u8; 32]) -> [u8; HID_ID_LEN] {
    let full = kdf::sha256(&[LABEL_HID, relay_key]);
    let mut out = [0u8; HID_ID_LEN];
    for (o, b) in out.iter_mut().zip(full) {
        *o = b;
    }
    out
}

/// `HMAC(op_token, "hrn/v1 hid mac" || hid_id)[0..8]`.
pub fn hid_mac(op_token: &[u8], hid_id: &[u8; HID_ID_LEN]) -> [u8; HID_MAC_LEN] {
    let full = kdf::hmac(op_token, &[LABEL_HID_MAC, hid_id]);
    let mut out = [0u8; HID_MAC_LEN];
    for (o, b) in out.iter_mut().zip(full) {
        *o = b;
    }
    out
}

/// `hid_id || hid_mac`.
pub fn hid(op_token: &[u8], relay_key: &[u8; 32]) -> [u8; HID_LEN] {
    let id = hid_id(relay_key);
    let mut out = [0u8; HID_LEN];
    for (o, b) in out
        .iter_mut()
        .zip(id.iter().chain(hid_mac(op_token, &id).iter()))
    {
        *o = *b;
    }
    out
}

/// The 32-character path form of [`hid`].
pub fn hid_b64(op_token: &[u8], relay_key: &[u8; 32]) -> String {
    b64::encode(&hid(op_token, relay_key))
}

/// Relay-side stateless admission: decodes a path hid and checks its MAC in constant time.
/// Returns `hid_id` on success.
pub fn verify_hid(op_token: &[u8], hid_path: &str) -> Result<[u8; HID_ID_LEN]> {
    if hid_path.len() != HID_B64_LEN {
        return Err(Error::Parse);
    }
    let raw: [u8; HID_LEN] = b64::decode_array(hid_path)?;
    let (id, mac) = raw.split_at(HID_ID_LEN);
    if !kdf::hmac_verify_left(op_token, &[LABEL_HID_MAC, id], mac) {
        return Err(Error::UnknownKey);
    }
    id.try_into().map_err(|_| Error::Parse)
}

/// The daemon's check that a relay key belongs to a hid: `hid_id == SHA256(.. relay_key)[0..16]`.
pub fn relay_key_matches(hid_id_bytes: &[u8; HID_ID_LEN], relay_key: &[u8; 32]) -> bool {
    let want = hid_id(relay_key);
    want.iter()
        .zip(hid_id_bytes)
        .fold(0u8, |acc, (a, b)| acc | (a ^ b))
        == 0
}

/// `peer = HMAC(relay_local_key, ip)[0..8]` for INCOMING.
pub fn peer_id(relay_local_key: &[u8], ip: &[u8]) -> [u8; PEER_LEN] {
    let full = kdf::hmac(relay_local_key, &[ip]);
    let mut out = [0u8; PEER_LEN];
    for (o, b) in out.iter_mut().zip(full) {
        *o = b;
    }
    out
}

/// `conn_id` in its 22-character path form.
pub fn conn_id_b64(conn_id: &[u8; CONN_ID_LEN]) -> String {
    b64::encode(conn_id)
}

/// Parses a 22-character `conn_id`.
pub fn parse_conn_id(s: &str) -> Result<[u8; CONN_ID_LEN]> {
    if s.len() != 22 {
        return Err(Error::Parse);
    }
    b64::decode_array(s)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hid_roundtrip_and_reject() {
        let key = relay_key(&[1; 32], "HTTPS://Relay.Example.net");
        assert_eq!(key, relay_key(&[1; 32], "https://relay.example.net"));
        let path = hid_b64(&[2; 32], &key);
        assert_eq!(path.len(), HID_B64_LEN);
        let id = verify_hid(&[2; 32], &path).unwrap();
        assert!(relay_key_matches(&id, &key));
        assert!(!relay_key_matches(&id, &[0; 32]));
        assert_eq!(verify_hid(&[3; 32], &path).err(), Some(Error::UnknownKey));
        assert!(verify_hid(&[2; 32], &path[1..]).is_err());
    }

    #[test]
    fn conn_id_roundtrip() {
        let c = [9u8; 16];
        let s = conn_id_b64(&c);
        assert_eq!(s.len(), 22);
        assert_eq!(parse_conn_id(&s).unwrap(), c);
    }
}
