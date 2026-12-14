//! Fixed-size handshake messages CH, SH and CF (section 3.2).

use crate::error::{Error, Result};
use crate::suite::{
    CF_LEN, CH_LEN, CT_LEN, EK_LEN, HASH_LEN, Mode, SH_LEN, TAG_LEN, TYPE_CF, TYPE_CH, TYPE_SH,
    VERSION, X25519_LEN,
};

/// Reads the next `N` bytes off a cursor.
pub(crate) fn take<const N: usize>(cur: &mut &[u8]) -> Result<[u8; N]> {
    let (head, rest) = cur.split_first_chunk::<N>().ok_or(Error::Parse)?;
    *cur = rest;
    Ok(*head)
}

/// CH, 1235 B.
#[derive(Clone, PartialEq, Eq)]
pub struct ClientHello {
    /// Mode byte.
    pub mode: Mode,
    /// Truncated HMAC over the header, `e_c` and `SHA256(ek_c)`.
    pub tag: [u8; TAG_LEN],
    /// X25519 ephemeral public key.
    pub e_c: [u8; X25519_LEN],
    /// ML-KEM-768 encapsulation key.
    pub ek_c: Box<[u8; EK_LEN]>,
}

impl ClientHello {
    /// Bytes 0..3: type, version, mode. The tag covers them.
    pub fn header(&self) -> [u8; 3] {
        [TYPE_CH, VERSION, self.mode.to_byte()]
    }

    /// Wire bytes.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(CH_LEN);
        out.extend_from_slice(&self.header());
        out.extend_from_slice(&self.tag);
        out.extend_from_slice(&self.e_c);
        out.extend_from_slice(self.ek_c.as_slice());
        out
    }

    /// Host step 1 of 3.2: exact length and type, then version, then mode.
    pub fn parse(b: &[u8]) -> Result<Self> {
        if b.len() != CH_LEN {
            return Err(Error::Parse);
        }
        let mut cur = b;
        let [ty, version, mode] = take::<3>(&mut cur)?;
        if ty != TYPE_CH {
            return Err(Error::Parse);
        }
        if version != VERSION {
            return Err(Error::Version);
        }
        let mode = Mode::from_byte(mode).ok_or(Error::Parse)?;
        Ok(Self {
            mode,
            tag: take(&mut cur)?,
            e_c: take(&mut cur)?,
            ek_c: Box::new(take(&mut cur)?),
        })
    }
}

/// SH, 1153 B.
#[derive(Clone, PartialEq, Eq)]
pub struct ServerHello {
    /// X25519 ephemeral public key.
    pub e_h: [u8; X25519_LEN],
    /// ML-KEM-768 ciphertext to `ek_c`.
    pub ct: Box<[u8; CT_LEN]>,
    /// `HMAC(K_fin_h, th1)`.
    pub fin_h: [u8; HASH_LEN],
}

impl ServerHello {
    /// The first 1121 bytes, which `th1` covers.
    pub fn th1_part(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(SH_LEN);
        out.push(TYPE_SH);
        out.extend_from_slice(&self.e_h);
        out.extend_from_slice(self.ct.as_slice());
        out
    }

    /// Wire bytes.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = self.th1_part();
        out.extend_from_slice(&self.fin_h);
        out
    }

    /// Exact length and type.
    pub fn parse(b: &[u8]) -> Result<Self> {
        if b.len() != SH_LEN {
            return Err(Error::Parse);
        }
        let mut cur = b;
        if take::<1>(&mut cur)? != [TYPE_SH] {
            return Err(Error::Parse);
        }
        Ok(Self {
            e_h: take(&mut cur)?,
            ct: Box::new(take(&mut cur)?),
            fin_h: take(&mut cur)?,
        })
    }
}

/// CF, 33 B.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct ClientFinished {
    /// `HMAC(K_fin_c, th2)`.
    pub fin_c: [u8; HASH_LEN],
}

impl ClientFinished {
    /// Wire bytes.
    pub fn encode(&self) -> [u8; CF_LEN] {
        let mut out = [0u8; CF_LEN];
        let mut it = out.iter_mut();
        if let Some(t) = it.next() {
            *t = TYPE_CF;
        }
        for (o, b) in it.zip(self.fin_c) {
            *o = b;
        }
        out
    }

    /// Exact length and type.
    pub fn parse(b: &[u8]) -> Result<Self> {
        if b.len() != CF_LEN {
            return Err(Error::Parse);
        }
        let mut cur = b;
        if take::<1>(&mut cur)? != [TYPE_CF] {
            return Err(Error::Parse);
        }
        Ok(Self {
            fin_c: take(&mut cur)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ch() -> ClientHello {
        ClientHello {
            mode: Mode::Pairing,
            tag: [1; TAG_LEN],
            e_c: [2; X25519_LEN],
            ek_c: Box::new([3; EK_LEN]),
        }
    }

    #[test]
    fn ch_roundtrip_and_rejects() {
        let b = ch().encode();
        assert_eq!(b.len(), CH_LEN);
        assert!(ClientHello::parse(&b).unwrap() == ch());
        assert_eq!(
            ClientHello::parse(&b[..CH_LEN - 1]).err(),
            Some(Error::Parse)
        );
        let mut v = b.clone();
        v[1] = 2;
        assert_eq!(ClientHello::parse(&v).err(), Some(Error::Version));
        let mut t = b.clone();
        t[0] = 0x02;
        assert_eq!(ClientHello::parse(&t).err(), Some(Error::Parse));
        let mut m = b;
        m[2] = 7;
        assert_eq!(ClientHello::parse(&m).err(), Some(Error::Parse));
    }

    #[test]
    fn sh_and_cf_roundtrip() {
        let sh = ServerHello {
            e_h: [4; 32],
            ct: Box::new([5; CT_LEN]),
            fin_h: [6; 32],
        };
        let b = sh.encode();
        assert_eq!(b.len(), SH_LEN);
        assert!(ServerHello::parse(&b).unwrap() == sh);
        assert_eq!(ServerHello::parse(&b[1..]).err(), Some(Error::Parse));
        let cf = ClientFinished { fin_c: [7; 32] };
        assert!(ClientFinished::parse(&cf.encode()).unwrap() == cf);
        assert_eq!(ClientFinished::parse(&[TYPE_CF]).err(), Some(Error::Parse));
    }
}
