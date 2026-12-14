//! Unpadded base64url (RFC 4648 sec. 5), used in pair links, GRANT and relay paths.

use crate::error::{Error, Result};

const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

fn sym(i: u32) -> char {
    ALPHABET
        .get((i & 63) as usize)
        .map_or('A', |&b| char::from(b))
}

fn val(c: u8) -> Option<u32> {
    Some(u32::from(match c {
        b'A'..=b'Z' => c - b'A',
        b'a'..=b'z' => c - b'a' + 26,
        b'0'..=b'9' => c - b'0' + 52,
        b'-' => 62,
        b'_' => 63,
        _ => return None,
    }))
}

/// Encodes without padding.
pub fn encode(data: &[u8]) -> String {
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let mut n = 0u32;
        for (i, b) in chunk.iter().enumerate() {
            n |= u32::from(*b) << (16 - 8 * i);
        }
        let chars = chunk.len() + 1;
        for i in 0..chars {
            out.push(sym(n >> (18 - 6 * i)));
        }
    }
    out
}

/// Decodes unpadded base64url. Rejects padding, other alphabets and non-canonical trailing bits.
pub fn decode(s: &str) -> Result<Vec<u8>> {
    let bytes = s.as_bytes();
    if bytes.len() % 4 == 1 {
        return Err(Error::Parse);
    }
    let mut out = Vec::with_capacity(bytes.len() * 3 / 4);
    for chunk in bytes.chunks(4) {
        let mut n = 0u32;
        for (i, c) in chunk.iter().enumerate() {
            n |= val(*c).ok_or(Error::Parse)? << (18 - 6 * i);
        }
        let len = chunk.len() - 1;
        let unused = n & ((1u32 << (24 - 8 * len)) - 1);
        if unused != 0 {
            return Err(Error::Parse);
        }
        for i in 0..len {
            out.push(((n >> (16 - 8 * i)) & 0xff) as u8);
        }
    }
    Ok(out)
}

/// Decodes into exactly `N` bytes.
pub fn decode_array<const N: usize>(s: &str) -> Result<[u8; N]> {
    decode(s)?.try_into().map_err(|_| Error::Parse)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc4648_vectors() {
        for (raw, enc) in [
            ("", ""),
            ("f", "Zg"),
            ("fo", "Zm8"),
            ("foo", "Zm9v"),
            ("foob", "Zm9vYg"),
            ("fooba", "Zm9vYmE"),
            ("foobar", "Zm9vYmFy"),
        ] {
            assert_eq!(encode(raw.as_bytes()), enc);
            assert_eq!(decode(enc).unwrap(), raw.as_bytes());
        }
        assert_eq!(encode(&[0xfb, 0xff]), "-_8");
    }

    #[test]
    fn rejects_bad_input() {
        assert!(decode("Zg==").is_err());
        assert!(decode("Z").is_err());
        assert!(decode("Zh").is_err());
        assert!(decode("+/8").is_err());
        assert!(decode_array::<2>("Zm9v").is_err());
    }
}
