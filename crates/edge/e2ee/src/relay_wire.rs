//! Relay v2 binary frames (section 5.3) and reject reasons (section 4.7).

use crate::error::{Error, Result};
use crate::relay_id::{CONN_ID_LEN, PEER_LEN};
use crate::suite::CH_LEN;
use crate::wire::take;

/// Control socket frame cap (`PWA_PUT`).
pub const MAX_CONTROL_FRAME: usize = 524_288;
/// Phone and pipe socket frame cap.
pub const MAX_PIPE_FRAME: usize = 65_600;

/// Relay op to the phone before the bridge: no host control socket.
pub const HOST_DOWN: u8 = 0xF1;
/// Relay op to the phone before the bridge: host registered, send a fresh CH.
pub const HOST_UP: u8 = 0xF2;

const OP_HELLO: u8 = 0x01;
const OP_PWA_PUT: u8 = 0x02;
const OP_REJECT: u8 = 0x03;
const OP_READY: u8 = 0x81;
const OP_INCOMING: u8 = 0x82;

/// Host reject reason, 1 byte in REJECT.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RejectReason {
    /// No PSK matched.
    UnknownKey,
    /// `ek_c` failed the modulus check.
    BadKey,
    /// Slots full or contested pairing.
    Busy,
    /// Unsupported version.
    Version,
    /// Tag already seen.
    Duplicate,
}

impl RejectReason {
    /// Wire byte.
    pub const fn to_byte(self) -> u8 {
        match self {
            Self::UnknownKey => 1,
            Self::BadKey => 2,
            Self::Busy => 3,
            Self::Version => 4,
            Self::Duplicate => 5,
        }
    }

    /// Parses the wire byte.
    pub const fn from_byte(b: u8) -> Option<Self> {
        Some(match b {
            1 => Self::UnknownKey,
            2 => Self::BadKey,
            3 => Self::Busy,
            4 => Self::Version,
            5 => Self::Duplicate,
            _ => return None,
        })
    }

    /// WebSocket close code the relay sends the phone.
    pub const fn close_code(self) -> u16 {
        match self {
            Self::UnknownKey => 4403,
            Self::BadKey => 4400,
            Self::Busy => 4429,
            Self::Version => 4426,
            Self::Duplicate => 4409,
        }
    }

    /// Reject reason for a host-side handshake error, if the error is a reject at all.
    pub const fn from_error(e: Error) -> Option<Self> {
        match e {
            Error::UnknownKey => Some(Self::UnknownKey),
            Error::BadKey | Error::ZeroSharedSecret | Error::Parse => Some(Self::BadKey),
            Error::Version => Some(Self::Version),
            _ => None,
        }
    }
}

/// A control socket frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ControlFrame {
    /// Daemon -> relay, first frame.
    Hello {
        /// Changes on every daemon start.
        boot_id: [u8; 16],
        /// Hash of the daemon's PWA bundle.
        pwa_sha256: [u8; 32],
    },
    /// Daemon -> relay, only after `need_pwa`.
    PwaPut {
        /// Bundle hash.
        pwa_sha256: [u8; 32],
        /// CSP header value.
        csp: String,
        /// Gzipped bundle.
        gzip: Vec<u8>,
    },
    /// Daemon -> relay: refuse a pending phone.
    Reject {
        /// Pending connection.
        conn_id: [u8; CONN_ID_LEN],
        /// Reason byte.
        reason: RejectReason,
    },
    /// Relay -> daemon, reply to HELLO.
    Ready {
        /// The relay lacks the PWA bundle for `pwa_sha256`.
        need_pwa: bool,
    },
    /// Relay -> daemon: a phone sent CH.
    Incoming {
        /// Pending connection.
        conn_id: [u8; CONN_ID_LEN],
        /// `HMAC(relay_local_key, ip)[0..8]`.
        peer: [u8; PEER_LEN],
        /// The phone's CH.
        ch: Box<[u8; CH_LEN]>,
    },
}

impl ControlFrame {
    /// Wire bytes.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        match self {
            Self::Hello {
                boot_id,
                pwa_sha256,
            } => {
                out.push(OP_HELLO);
                out.extend_from_slice(boot_id);
                out.extend_from_slice(pwa_sha256);
            }
            Self::PwaPut {
                pwa_sha256,
                csp,
                gzip,
            } => {
                let csp_len = u16::try_from(csp.len()).map_err(|_| Error::TooLarge)?;
                out.push(OP_PWA_PUT);
                out.extend_from_slice(pwa_sha256);
                out.extend_from_slice(&csp_len.to_be_bytes());
                out.extend_from_slice(csp.as_bytes());
                out.extend_from_slice(gzip);
            }
            Self::Reject { conn_id, reason } => {
                out.push(OP_REJECT);
                out.extend_from_slice(conn_id);
                out.push(reason.to_byte());
            }
            Self::Ready { need_pwa } => {
                out.push(OP_READY);
                out.push(u8::from(*need_pwa));
            }
            Self::Incoming { conn_id, peer, ch } => {
                out.push(OP_INCOMING);
                out.extend_from_slice(conn_id);
                out.extend_from_slice(peer);
                out.extend_from_slice(ch.as_slice());
            }
        }
        if out.len() > MAX_CONTROL_FRAME {
            return Err(Error::TooLarge);
        }
        Ok(out)
    }

    /// Parses a control frame. Fixed-size frames must be exact.
    pub fn decode(b: &[u8]) -> Result<Self> {
        if b.len() > MAX_CONTROL_FRAME {
            return Err(Error::TooLarge);
        }
        let mut cur = b;
        let [op] = take::<1>(&mut cur)?;
        let frame = match op {
            OP_HELLO => Self::Hello {
                boot_id: take(&mut cur)?,
                pwa_sha256: take(&mut cur)?,
            },
            OP_PWA_PUT => {
                let pwa_sha256 = take(&mut cur)?;
                let csp_len = usize::from(u16::from_be_bytes(take(&mut cur)?));
                let (csp, gzip) = cur.split_at_checked(csp_len).ok_or(Error::Parse)?;
                let csp = std::str::from_utf8(csp)
                    .map_err(|_| Error::Parse)?
                    .to_owned();
                let gzip = gzip.to_vec();
                cur = &[];
                Self::PwaPut {
                    pwa_sha256,
                    csp,
                    gzip,
                }
            }
            OP_REJECT => {
                let conn_id = take(&mut cur)?;
                let [r] = take::<1>(&mut cur)?;
                Self::Reject {
                    conn_id,
                    reason: RejectReason::from_byte(r).ok_or(Error::Parse)?,
                }
            }
            OP_READY => {
                let [n] = take::<1>(&mut cur)?;
                if n > 1 {
                    return Err(Error::Parse);
                }
                Self::Ready { need_pwa: n == 1 }
            }
            OP_INCOMING => Self::Incoming {
                conn_id: take(&mut cur)?,
                peer: take(&mut cur)?,
                ch: Box::new(take(&mut cur)?),
            },
            _ => return Err(Error::Parse),
        };
        if !cur.is_empty() {
            return Err(Error::Parse);
        }
        Ok(frame)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrips() {
        let frames = [
            ControlFrame::Hello {
                boot_id: [1; 16],
                pwa_sha256: [2; 32],
            },
            ControlFrame::PwaPut {
                pwa_sha256: [3; 32],
                csp: "default-src 'self'".into(),
                gzip: vec![0x1f, 0x8b],
            },
            ControlFrame::Reject {
                conn_id: [4; 16],
                reason: RejectReason::Duplicate,
            },
            ControlFrame::Ready { need_pwa: true },
            ControlFrame::Incoming {
                conn_id: [5; 16],
                peer: [6; 8],
                ch: Box::new([7; CH_LEN]),
            },
        ];
        for f in frames {
            let b = f.encode().unwrap();
            assert_eq!(ControlFrame::decode(&b).unwrap(), f);
            assert!(
                ControlFrame::decode(&[b.as_slice(), &[0]].concat()).is_err()
                    || matches!(f, ControlFrame::PwaPut { .. })
            );
        }
    }

    #[test]
    fn rejects_bad_frames() {
        assert!(ControlFrame::decode(&[]).is_err());
        assert!(ControlFrame::decode(&[0x81, 2]).is_err());
        assert!(
            ControlFrame::decode(&[0x03, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 9])
                .is_err()
        );
        assert!(ControlFrame::decode(&[0x99]).is_err());
        let mut put = vec![0x02];
        put.extend_from_slice(&[0; 32]);
        put.extend_from_slice(&10u16.to_be_bytes());
        put.extend_from_slice(b"short");
        assert!(ControlFrame::decode(&put).is_err());
        assert_eq!(
            ControlFrame::decode(&vec![0x02; MAX_CONTROL_FRAME + 1]).err(),
            Some(Error::TooLarge)
        );
    }

    #[test]
    fn reason_codes() {
        for b in 1..=5 {
            let r = RejectReason::from_byte(b).unwrap();
            assert_eq!(r.to_byte(), b);
        }
        assert_eq!(RejectReason::UnknownKey.close_code(), 4403);
        assert_eq!(
            RejectReason::from_error(Error::Version),
            Some(RejectReason::Version)
        );
    }
}
