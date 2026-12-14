//! Record layer (section 3.6): AES-256-GCM with implicit counter nonces.

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Nonce};

use crate::error::{Error, Result};
use zeroize::Zeroizing;

/// Largest record payload.
pub const MAX_PAYLOAD: usize = 65_531;
/// Plaintext header: kind(1) || stream(4).
pub const HEADER_LEN: usize = 5;
/// AES-GCM tag.
pub const AEAD_TAG_LEN: usize = 16;
/// Frame bytes added to a payload.
pub const OVERHEAD: usize = HEADER_LEN + AEAD_TAG_LEN;
/// Largest frame.
pub const MAX_FRAME: usize = MAX_PAYLOAD + OVERHEAD;
/// Records per direction before `ROTATE`. The record with counter `CTR_LIMIT` may only be CLOSE.
pub const CTR_LIMIT: u64 = 1 << 32;

/// Record direction; the byte is the first nonce byte.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Dir {
    /// Client to host.
    C2h,
    /// Host to client.
    H2c,
}

impl Dir {
    /// Nonce prefix byte.
    pub const fn to_byte(self) -> u8 {
        match self {
            Self::C2h => 0x01,
            Self::H2c => 0x02,
        }
    }
}

/// Record kinds.
pub mod kind {
    /// Request head (JSON).
    pub const REQ: u8 = 0x10;
    /// Request body bytes.
    pub const REQ_BODY: u8 = 0x11;
    /// End of request body.
    pub const REQ_END: u8 = 0x12;
    /// Response head (JSON).
    pub const RES_HEAD: u8 = 0x20;
    /// Response body bytes.
    pub const RES_DATA: u8 = 0x21;
    /// End of response.
    pub const RES_END: u8 = 0x22;
    /// Response error (JSON).
    pub const RES_ERR: u8 = 0x23;
    /// Cancel a stream.
    pub const CANCEL: u8 = 0x30;
    /// Flow-control credit, u32 BE.
    pub const WINDOW: u8 = 0x31;
    /// Ping, u64 echo.
    pub const PING: u8 = 0x40;
    /// Pong, u64 echo.
    pub const PONG: u8 = 0x41;
    /// Session caps (JSON).
    pub const SESSION: u8 = 0x50;
    /// Route book (JSON).
    pub const ROUTES: u8 = 0x51;
    /// Pairing: phone hello with commit.
    pub const HELLO: u8 = 0x52;
    /// Pairing: host nonce.
    pub const PAIR_NONCE: u8 = 0x53;
    /// Pairing: phone reveal.
    pub const PAIR_REVEAL: u8 = 0x54;
    /// Pairing: state.
    pub const PAIR_STATE: u8 = 0x55;
    /// Pairing: grant with `psk_dev`.
    pub const GRANT: u8 = 0x56;
    /// Pairing: denied.
    pub const DENIED: u8 = 0x57;
    /// Close (JSON code).
    pub const CLOSE: u8 = 0x60;
    /// Device revoked.
    pub const REVOKED: u8 = 0x61;
}

#[derive(Clone, Copy)]
enum Streams {
    Odd,
    Zero,
    Any,
}

/// `(allowed from client, allowed from host, stream rule)` per kind, `None` if unknown.
fn kind_rule(k: u8) -> Option<(bool, bool, Streams)> {
    use kind::{
        CANCEL, CLOSE, DENIED, GRANT, HELLO, PAIR_NONCE, PAIR_REVEAL, PAIR_STATE, PING, PONG, REQ,
        REQ_BODY, REQ_END, RES_DATA, RES_END, RES_ERR, RES_HEAD, REVOKED, ROUTES, SESSION, WINDOW,
    };
    Some(match k {
        REQ | REQ_BODY | REQ_END | CANCEL => (true, false, Streams::Odd),
        RES_HEAD | RES_DATA | RES_END | RES_ERR => (false, true, Streams::Odd),
        WINDOW => (true, true, Streams::Any),
        PING | PONG | CLOSE => (true, true, Streams::Zero),
        SESSION | ROUTES | PAIR_NONCE | PAIR_STATE | GRANT | DENIED | REVOKED => {
            (false, true, Streams::Zero)
        }
        HELLO | PAIR_REVEAL => (true, false, Streams::Zero),
        _ => return None,
    })
}

/// Whether `kind` may travel in `dir` on `stream`. Pairing kinds on a paired session are the
/// tunnel's check, since this layer does not know the mode.
pub fn kind_allowed(dir: Dir, kind: u8, stream: u32) -> bool {
    let Some((c2h, h2c, streams)) = kind_rule(kind) else {
        return false;
    };
    let dir_ok = match dir {
        Dir::C2h => c2h,
        Dir::H2c => h2c,
    };
    let stream_ok = match streams {
        Streams::Odd => stream % 2 == 1,
        Streams::Zero => stream == 0,
        Streams::Any => true,
    };
    dir_ok && stream_ok
}

/// An opened record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    /// Kind byte.
    pub kind: u8,
    /// Stream id.
    pub stream: u32,
    /// Payload.
    pub payload: Vec<u8>,
}

fn nonce(dir: Dir, ctr: u64) -> [u8; 12] {
    let mut n = [0u8; 12];
    let (head, tail) = n.split_at_mut(4);
    if let Some(b) = head.first_mut() {
        *b = dir.to_byte();
    }
    tail.copy_from_slice(&ctr.to_be_bytes());
    n
}

fn cipher(key: &[u8; 32]) -> Aes256Gcm {
    Aes256Gcm::new(&(*key).into())
}

fn counter_ok(ctr: u64, kind: u8) -> Result<()> {
    if ctr < CTR_LIMIT || (ctr == CTR_LIMIT && kind == kind::CLOSE) {
        Ok(())
    } else {
        Err(Error::Exhausted)
    }
}

fn plaintext(kind: u8, stream: u32, payload: &[u8]) -> Zeroizing<Vec<u8>> {
    let mut pt = Zeroizing::new(Vec::with_capacity(HEADER_LEN + payload.len()));
    pt.push(kind);
    pt.extend_from_slice(&stream.to_be_bytes());
    pt.extend_from_slice(payload);
    pt
}

fn seal_with(
    aead: &Aes256Gcm,
    dir: Dir,
    ctr: u64,
    kind: u8,
    stream: u32,
    payload: &[u8],
) -> Result<Vec<u8>> {
    if payload.len() > MAX_PAYLOAD {
        return Err(Error::TooLarge);
    }
    counter_ok(ctr, kind)?;
    let pt = plaintext(kind, stream, payload);
    aead.encrypt(
        Nonce::from_slice(&nonce(dir, ctr)),
        Payload { msg: &pt, aad: b"" },
    )
    .map_err(|_| Error::TooLarge)
}

fn open_with(aead: &Aes256Gcm, dir: Dir, ctr: u64, frame: &[u8]) -> Result<Record> {
    if frame.len() > MAX_FRAME {
        return Err(Error::TooLarge);
    }
    if frame.len() < OVERHEAD {
        return Err(Error::RecAuth);
    }
    if ctr > CTR_LIMIT {
        return Err(Error::Exhausted);
    }
    let pt = Zeroizing::new(
        aead.decrypt(
            Nonce::from_slice(&nonce(dir, ctr)),
            Payload {
                msg: frame,
                aad: b"",
            },
        )
        .map_err(|_| Error::RecAuth)?,
    );
    let (head, payload) = pt.split_first_chunk::<HEADER_LEN>().ok_or(Error::RecAuth)?;
    let [kind, s0, s1, s2, s3] = *head;
    let stream = u32::from_be_bytes([s0, s1, s2, s3]);
    counter_ok(ctr, kind).map_err(|_| Error::Protocol)?;
    if !kind_allowed(dir, kind, stream) {
        return Err(Error::Protocol);
    }
    Ok(Record {
        kind,
        stream,
        payload: payload.to_vec(),
    })
}

/// Seals one record at an explicit counter. Used by test vectors; sessions use [`Sealer`].
pub fn seal_at(
    key: &[u8; 32],
    dir: Dir,
    ctr: u64,
    kind: u8,
    stream: u32,
    payload: &[u8],
) -> Result<Vec<u8>> {
    seal_with(&cipher(key), dir, ctr, kind, stream, payload)
}

/// Opens one record at an explicit counter. Used by test vectors; sessions use [`Opener`].
pub fn open_at(key: &[u8; 32], dir: Dir, ctr: u64, frame: &[u8]) -> Result<Record> {
    open_with(&cipher(key), dir, ctr, frame)
}

/// Sending half of a session.
pub struct Sealer {
    aead: Aes256Gcm,
    dir: Dir,
    ctr: u64,
}

impl Sealer {
    /// New sealer at counter 0.
    pub fn new(key: &[u8; 32], dir: Dir) -> Self {
        Self {
            aead: cipher(key),
            dir,
            ctr: 0,
        }
    }

    /// Counter of the next record.
    pub fn counter(&self) -> u64 {
        self.ctr
    }

    /// True once only `CLOSE {"code":"ROTATE"}` may still be sent.
    pub fn must_rotate(&self) -> bool {
        self.ctr >= CTR_LIMIT
    }

    /// Seals the next record. The kind is not checked against the direction; the peer's
    /// opener rejects a wrong one with `PROTOCOL`.
    pub fn seal(&mut self, kind: u8, stream: u32, payload: &[u8]) -> Result<Vec<u8>> {
        let frame = seal_with(&self.aead, self.dir, self.ctr, kind, stream, payload)?;
        self.ctr += 1;
        Ok(frame)
    }
}

/// Receiving half of a session. Any error is fatal for the session.
pub struct Opener {
    aead: Aes256Gcm,
    dir: Dir,
    ctr: u64,
}

impl Opener {
    /// New opener at counter 0.
    pub fn new(key: &[u8; 32], dir: Dir) -> Self {
        Self {
            aead: cipher(key),
            dir,
            ctr: 0,
        }
    }

    /// Counter of the next expected record.
    pub fn counter(&self) -> u64 {
        self.ctr
    }

    /// Opens the next record and checks kind, direction and stream.
    pub fn open(&mut self, frame: &[u8]) -> Result<Record> {
        let rec = open_with(&self.aead, self.dir, self.ctr, frame)?;
        self.ctr += 1;
        Ok(rec)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const K: [u8; 32] = [7; 32];

    #[test]
    fn plaintext_buffers_wipe_on_drop() {
        let pt: Zeroizing<Vec<u8>> = plaintext(kind::REQ, 7, b"secret");
        assert_eq!(pt.as_slice(), b"\x10\0\0\0\x07secret".as_slice());
        let manifest = include_str!("../../../../Cargo.toml");
        assert!(
            manifest
                .lines()
                .any(|l| l.starts_with("aes-gcm =") && l.contains("\"zeroize\"")),
            "aes-gcm must keep its zeroize feature"
        );
    }

    #[test]
    fn nonce_layout() {
        assert_eq!(
            nonce(Dir::H2c, 0x0102),
            [2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 2]
        );
    }

    #[test]
    fn reorder_replay_and_drop_fail() {
        let mut s = Sealer::new(&K, Dir::C2h);
        let a = s.seal(kind::REQ, 1, b"a").unwrap();
        let b = s.seal(kind::REQ, 1, b"b").unwrap();
        let mut o = Opener::new(&K, Dir::C2h);
        assert_eq!(o.open(&b).err(), Some(Error::RecAuth));
        let mut o = Opener::new(&K, Dir::C2h);
        assert_eq!(o.open(&a).unwrap().payload, b"a");
        assert_eq!(o.open(&a).err(), Some(Error::RecAuth));
    }

    #[test]
    fn reflection_fails() {
        let f = seal_at(&K, Dir::C2h, 0, kind::PING, 0, &[0; 8]).unwrap();
        assert_eq!(open_at(&K, Dir::H2c, 0, &f).err(), Some(Error::RecAuth));
    }

    #[test]
    fn sizes() {
        let f = seal_at(&K, Dir::H2c, 0, kind::RES_DATA, 1, &vec![0; MAX_PAYLOAD]).unwrap();
        assert_eq!(f.len(), MAX_FRAME);
        assert_eq!(MAX_FRAME, 65_552);
        assert_eq!(
            open_at(&K, Dir::H2c, 0, &f).unwrap().payload.len(),
            MAX_PAYLOAD
        );
        assert_eq!(
            seal_at(
                &K,
                Dir::H2c,
                0,
                kind::RES_DATA,
                1,
                &vec![0; MAX_PAYLOAD + 1]
            )
            .err(),
            Some(Error::TooLarge)
        );
        assert_eq!(
            open_at(&K, Dir::H2c, 0, &[0; 20]).err(),
            Some(Error::RecAuth)
        );
    }

    #[test]
    fn counter_limit_allows_only_close() {
        let last = CTR_LIMIT - 1;
        assert!(seal_at(&K, Dir::C2h, last, kind::REQ, 1, b"").is_ok());
        assert_eq!(
            seal_at(&K, Dir::C2h, CTR_LIMIT, kind::REQ, 1, b"").err(),
            Some(Error::Exhausted)
        );
        let close = seal_at(
            &K,
            Dir::C2h,
            CTR_LIMIT,
            kind::CLOSE,
            0,
            b"{\"code\":\"ROTATE\"}",
        )
        .unwrap();
        assert_eq!(
            open_at(&K, Dir::C2h, CTR_LIMIT, &close).unwrap().kind,
            kind::CLOSE
        );
        assert_eq!(
            seal_at(&K, Dir::C2h, CTR_LIMIT + 1, kind::CLOSE, 0, b"").err(),
            Some(Error::Exhausted)
        );
        assert_eq!(
            open_at(&K, Dir::C2h, CTR_LIMIT + 1, &close).err(),
            Some(Error::Exhausted)
        );
    }

    #[test]
    fn protocol_checks() {
        for (dir, k, stream) in [
            (Dir::H2c, kind::REQ, 1),
            (Dir::C2h, kind::REQ, 2),
            (Dir::C2h, kind::SESSION, 0),
            (Dir::C2h, kind::PING, 1),
            (Dir::H2c, 0x7f, 0),
        ] {
            let f = seal_at(&K, dir, 0, k, stream, b"").unwrap();
            assert_eq!(
                open_at(&K, dir, 0, &f).err(),
                Some(Error::Protocol),
                "{k:#x}"
            );
        }
        assert!(kind_allowed(Dir::C2h, kind::WINDOW, 4));
        assert!(kind_allowed(Dir::H2c, kind::WINDOW, 0));
    }
}
