//! Sans-IO handshake state machines (sections 3.2 and 3.3).
//!
//! Every random input is injected by the caller, so test vectors run the production path.

use ml_kem::kem::{Decapsulate, KeyExport};
use ml_kem::{B32, DecapsulationKey768, EncapsulationKey768, Seed};
use x25519_dalek::{PublicKey, StaticSecret};
use zeroize::{Zeroize, Zeroizing};

use crate::error::{Error, Result};
use crate::kdf::{self, Key32};
use crate::record::{Dir, Opener, Sealer};
use crate::suite::{
    EK_LEN, EK_POLY_LEN, LABEL_C2H, LABEL_FIN_C, LABEL_FIN_H, LABEL_H2C, LABEL_SAS, Mode,
    PAIR_SECRET_LEN, PROTO, PSK_LEN,
};
use crate::wire::{ClientFinished, ClientHello, ServerHello};

/// ML-KEM modulus.
const Q: u16 = 3329;

/// The client's long-term secret for one handshake.
pub enum ClientSecret {
    /// `psk_dev` of a paired device.
    Paired([u8; PSK_LEN]),
    /// The 16-byte QR pair secret.
    Pairing([u8; PAIR_SECRET_LEN]),
}

impl ClientSecret {
    /// Builds from a caller buffer: 32 B for paired, 16 B for pairing.
    pub fn from_slice(mode: Mode, secret: &[u8]) -> Result<Self> {
        match mode {
            Mode::Paired => secret.try_into().map(Self::Paired).map_err(|_| Error::Arg),
            Mode::Pairing => secret.try_into().map(Self::Pairing).map_err(|_| Error::Arg),
        }
    }

    /// Handshake mode.
    pub fn mode(&self) -> Mode {
        match self {
            Self::Paired(_) => Mode::Paired,
            Self::Pairing(_) => Mode::Pairing,
        }
    }

    fn psk(&self) -> Key32 {
        match self {
            Self::Paired(p) => Zeroizing::new(*p),
            Self::Pairing(s) => kdf::pair_psk(s),
        }
    }
}

impl Drop for ClientSecret {
    fn drop(&mut self) {
        match self {
            Self::Paired(p) => p.zeroize(),
            Self::Pairing(s) => s.zeroize(),
        }
    }
}

/// Client randomness: X25519 private key and the ML-KEM-768 key generation seed `(d, z)`.
pub struct ClientRand {
    /// X25519 ephemeral private key.
    pub e_c: [u8; 32],
    /// ML-KEM `d`.
    pub d: [u8; 32],
    /// ML-KEM `z`.
    pub z: [u8; 32],
}

impl ClientRand {
    /// Splits the 96-byte C ABI seed `e_c || d || z`.
    pub fn from_seed(seed: &[u8; 96]) -> Self {
        let mut r = Self {
            e_c: [0; 32],
            d: [0; 32],
            z: [0; 32],
        };
        let (e_c, rest) = seed.split_at(32);
        let (d, z) = rest.split_at(32);
        r.e_c.copy_from_slice(e_c);
        r.d.copy_from_slice(d);
        r.z.copy_from_slice(z);
        r
    }
}

impl Drop for ClientRand {
    fn drop(&mut self) {
        self.e_c.zeroize();
        self.d.zeroize();
        self.z.zeroize();
    }
}

/// Host randomness: X25519 private key and the ML-KEM encapsulation message `m`.
pub struct HostRand {
    /// X25519 ephemeral private key.
    pub e_h: [u8; 32],
    /// ML-KEM `m`.
    pub m: [u8; 32],
}

impl Drop for HostRand {
    fn drop(&mut self) {
        self.e_h.zeroize();
        self.m.zeroize();
    }
}

/// A candidate PSK on the host, with `PRK_0` and `K_tag` precomputed.
pub struct HostKey {
    mode: Mode,
    prk0: Key32,
    k_tag: Key32,
}

impl HostKey {
    /// From a paired device's `psk_dev`.
    pub fn paired(psk: &[u8; PSK_LEN]) -> Self {
        Self::from_psk(Mode::Paired, psk)
    }

    /// From a live pairing's QR secret.
    pub fn pairing(pair_secret: &[u8; PAIR_SECRET_LEN]) -> Self {
        Self::from_psk(Mode::Pairing, &kdf::pair_psk(pair_secret))
    }

    fn from_psk(mode: Mode, psk: &[u8; PSK_LEN]) -> Self {
        let prk0 = kdf::prk0(psk);
        let k_tag = kdf::k_tag(&prk0);
        Self { mode, prk0, k_tag }
    }

    /// Mode this key is valid for.
    pub fn mode(&self) -> Mode {
        self.mode
    }

    /// `PRK_0`, for test vectors.
    pub fn prk0(&self) -> &[u8; 32] {
        &self.prk0
    }

    /// `K_tag`, for test vectors and for building CHs in tests.
    pub fn k_tag(&self) -> &[u8; 32] {
        &self.k_tag
    }

    fn tag_ok(&self, ch: &ClientHello) -> bool {
        self.mode == ch.mode
            && kdf::ch_tag_ok(
                &self.k_tag,
                &ch.header(),
                &ch.e_c,
                ch.ek_c.as_slice(),
                &ch.tag,
            )
    }
}

/// Host step 2 of 3.2: the index of the first candidate whose tag matches. Every candidate is
/// checked, with no early exit; candidates of the other mode never match.
pub fn find_key<'a>(
    ch: &ClientHello,
    keys: impl IntoIterator<Item = &'a HostKey>,
) -> Option<usize> {
    let mut found = None;
    for (i, key) in keys.into_iter().enumerate() {
        let ok = key.tag_ok(ch);
        if ok && found.is_none() {
            found = Some(i);
        }
    }
    found
}

/// FIPS 203 sec. 7.2 modulus check: `ByteEncode12(ByteDecode12(ek)) == ek` on the polynomial part.
/// `ByteDecode12` reduces each 12-bit value mod q, so the round trip holds exactly when every
/// value is below q.
pub fn ek_check(ek: &[u8; EK_LEN]) -> bool {
    let mut bad = 0u16;
    let (triples, _) = ek.as_chunks::<3>();
    for &[b0, b1, b2] in triples.iter().take(EK_POLY_LEN / 3) {
        let a = u16::from(b0) | (u16::from(b1 & 0x0f) << 8);
        let b = u16::from(b1 >> 4) | (u16::from(b2) << 4);
        bad |= u16::from(a >= Q) | u16::from(b >= Q);
    }
    bad == 0
}

fn x25519(private: &[u8; 32], public: &[u8; 32]) -> Result<Key32> {
    let s = StaticSecret::from(*private);
    let shared = s.diffie_hellman(&PublicKey::from(*public));
    if !shared.was_contributory() {
        return Err(Error::ZeroSharedSecret);
    }
    Ok(Zeroizing::new(shared.to_bytes()))
}

fn x25519_public(private: &[u8; 32]) -> [u8; 32] {
    PublicKey::from(&StaticSecret::from(*private)).to_bytes()
}

/// Keys and transcript hashes of a finished handshake.
pub struct SessionKeys {
    /// Handshake mode.
    pub mode: Mode,
    /// `SHA256(PROTO || CH || SH[0..1121])`.
    pub th1: [u8; 32],
    /// `SHA256(th1 || fin_h)`.
    pub th2: [u8; 32],
    /// `SHA256(th2 || fin_c)`.
    pub th3: [u8; 32],
    /// Client to host record key.
    pub k_c2h: Key32,
    /// Host to client record key.
    pub k_h2c: Key32,
    /// SAS key, pairing mode only.
    pub k_sas: Option<Key32>,
}

impl SessionKeys {
    /// Record layer for the client: seals c2h, opens h2c.
    pub fn client_records(&self) -> (Sealer, Opener) {
        (
            Sealer::new(&self.k_c2h, Dir::C2h),
            Opener::new(&self.k_h2c, Dir::H2c),
        )
    }

    /// Record layer for the host: seals h2c, opens c2h.
    pub fn host_records(&self) -> (Sealer, Opener) {
        (
            Sealer::new(&self.k_h2c, Dir::H2c),
            Opener::new(&self.k_c2h, Dir::C2h),
        )
    }
}

/// `PRK_1` and the transcript up to `fin_h`, shared by both sides.
struct Middle {
    mode: Mode,
    prk1: Key32,
    th1: [u8; 32],
    fin_h: [u8; 32],
}

impl Middle {
    fn new(
        mode: Mode,
        prk0: &[u8; 32],
        ss_k: &[u8],
        ss_x: &[u8; 32],
        ch: &[u8],
        sh_head: &[u8],
    ) -> Self {
        let th1 = kdf::sha256(&[PROTO, ch, sh_head]);
        let prk1 = kdf::extract(prk0, &[ss_k, ss_x, &th1]);
        let k_fin_h = kdf::expand(&prk1, &[LABEL_FIN_H]);
        let fin_h = kdf::hmac(k_fin_h.as_slice(), &[&th1]);
        Self {
            mode,
            prk1,
            th1,
            fin_h,
        }
    }

    fn th2(&self) -> [u8; 32] {
        kdf::sha256(&[&self.th1, &self.fin_h])
    }

    fn k_fin_c(&self) -> Key32 {
        kdf::expand(&self.prk1, &[LABEL_FIN_C])
    }

    fn finish(&self, fin_c: &[u8; 32]) -> SessionKeys {
        let th2 = self.th2();
        let th3 = kdf::sha256(&[&th2, fin_c]);
        SessionKeys {
            mode: self.mode,
            th1: self.th1,
            th2,
            th3,
            k_c2h: kdf::expand(&self.prk1, &[LABEL_C2H, &th3]),
            k_h2c: kdf::expand(&self.prk1, &[LABEL_H2C, &th3]),
            k_sas: (self.mode == Mode::Pairing)
                .then(|| kdf::expand(&self.prk1, &[LABEL_SAS, &th3])),
        }
    }
}

/// Client side: holds the ephemeral keys between CH and SH.
pub struct ClientHs {
    mode: Mode,
    prk0: Key32,
    e_c: Zeroizing<[u8; 32]>,
    dk: Box<DecapsulationKey768>,
    ch: Vec<u8>,
}

impl ClientHs {
    /// Builds CH. Returns the state and the 1235 CH bytes.
    pub fn start(secret: &ClientSecret, rand: &ClientRand) -> (Self, Vec<u8>) {
        let mode = secret.mode();
        let prk0 = kdf::prk0(&secret.psk());
        let k_tag = kdf::k_tag(&prk0);

        let mut seed = Zeroizing::new([0u8; 64]);
        let (d, z) = seed.split_at_mut(32);
        d.copy_from_slice(&rand.d);
        z.copy_from_slice(&rand.z);
        let dk = Box::new(DecapsulationKey768::from_seed(Seed::from(*seed)));
        let ek_bytes: [u8; EK_LEN] = dk.encapsulation_key().to_bytes().into();
        let e_c = x25519_public(&rand.e_c);

        let mut ch = ClientHello {
            mode,
            tag: [0; 16],
            e_c,
            ek_c: Box::new(ek_bytes),
        };
        ch.tag = kdf::ch_tag(&k_tag, &ch.header(), &ch.e_c, ch.ek_c.as_slice());
        let bytes = ch.encode();
        (
            Self {
                mode,
                prk0,
                e_c: Zeroizing::new(rand.e_c),
                dk,
                ch: bytes.clone(),
            },
            bytes,
        )
    }

    /// Handshake mode.
    pub fn mode(&self) -> Mode {
        self.mode
    }

    /// Processes SH. On success returns CF and the session keys; the ephemeral keys are
    /// dropped (and wiped) either way.
    pub fn finish(self, sh: &[u8]) -> Result<([u8; 33], SessionKeys)> {
        let sh = ServerHello::parse(sh)?;
        let ct = ml_kem::Ciphertext::<ml_kem::MlKem768>::from(*sh.ct);
        let ss_k = Zeroizing::new(<[u8; 32]>::from(self.dk.decapsulate(&ct)));
        let ss_x = x25519(&self.e_c, &sh.e_h)?;
        let mid = Middle::new(
            self.mode,
            &self.prk0,
            ss_k.as_slice(),
            &ss_x,
            &self.ch,
            &sh.th1_part(),
        );
        let k_fin_h = kdf::expand(&mid.prk1, &[LABEL_FIN_H]);
        if !kdf::hmac_verify_left(k_fin_h.as_slice(), &[&mid.th1], &sh.fin_h) {
            return Err(Error::HsAuth);
        }
        let fin_c = kdf::hmac(mid.k_fin_c().as_slice(), &[&mid.th2()]);
        Ok((ClientFinished { fin_c }.encode(), mid.finish(&fin_c)))
    }
}

/// Host side: waits for CF.
pub struct HostHs {
    mid: Middle,
}

impl HostHs {
    /// Host step 5 of 3.2: re-checks the tag, validates `ek_c`, encapsulates, runs X25519 and
    /// builds SH. `key` is the candidate [`find_key`] matched.
    pub fn respond(ch: &ClientHello, key: &HostKey, rand: &HostRand) -> Result<(Self, Vec<u8>)> {
        if !key.tag_ok(ch) {
            return Err(Error::UnknownKey);
        }
        if !ek_check(&ch.ek_c) {
            return Err(Error::BadKey);
        }
        let ek_arr = ml_kem::Key::<EncapsulationKey768>::from(*ch.ek_c);
        let ek = EncapsulationKey768::new(&ek_arr).map_err(|_| Error::BadKey)?;
        let ss_x = x25519(&rand.e_h, &ch.e_c)?;
        let (ct, ss_k) = ek.encapsulate_deterministic(&B32::from(rand.m));
        let ss_k = Zeroizing::new(<[u8; 32]>::from(ss_k));

        let mut sh = ServerHello {
            e_h: x25519_public(&rand.e_h),
            ct: Box::new(ct.into()),
            fin_h: [0; 32],
        };
        let head = sh.th1_part();
        let mid = Middle::new(
            ch.mode,
            &key.prk0,
            ss_k.as_slice(),
            &ss_x,
            &ch.encode(),
            &head,
        );
        sh.fin_h = mid.fin_h;
        Ok((Self { mid }, sh.encode()))
    }

    /// Handshake mode.
    pub fn mode(&self) -> Mode {
        self.mid.mode
    }

    /// Verifies CF and returns the session keys.
    pub fn finish(self, cf: &[u8]) -> Result<SessionKeys> {
        let cf = ClientFinished::parse(cf)?;
        if !kdf::hmac_verify_left(self.mid.k_fin_c().as_slice(), &[&self.mid.th2()], &cf.fin_c) {
            return Err(Error::HsAuth);
        }
        Ok(self.mid.finish(&cf.fin_c))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn crand(b: u8) -> ClientRand {
        ClientRand {
            e_c: [b; 32],
            d: [b.wrapping_add(1); 32],
            z: [b.wrapping_add(2); 32],
        }
    }

    fn hrand(b: u8) -> HostRand {
        HostRand {
            e_h: [b; 32],
            m: [b.wrapping_add(1); 32],
        }
    }

    #[test]
    fn paired_roundtrip_and_records() {
        let psk = [9u8; 32];
        let (c, ch) = ClientHs::start(&ClientSecret::Paired(psk), &crand(1));
        let ch = ClientHello::parse(&ch).unwrap();
        let other = HostKey::paired(&[8; 32]);
        let mine = HostKey::paired(&psk);
        assert_eq!(find_key(&ch, [&other, &mine]), Some(1));
        let (h, sh) = HostHs::respond(&ch, &mine, &hrand(5)).unwrap();
        let (cf, ck) = c.finish(&sh).unwrap();
        let hk = h.finish(&cf).unwrap();
        assert_eq!(ck.th3, hk.th3);
        assert_eq!(*ck.k_c2h, *hk.k_c2h);
        assert!(ck.k_sas.is_none());

        let (mut cs, mut co) = ck.client_records();
        let (mut hs, mut ho) = hk.host_records();
        let f = cs.seal(0x10, 1, b"hi").unwrap();
        let r = ho.open(&f).unwrap();
        assert_eq!(
            (r.kind, r.stream, r.payload.as_slice()),
            (0x10, 1, &b"hi"[..])
        );
        let f = hs.seal(0x50, 0, b"{}").unwrap();
        assert_eq!(co.open(&f).unwrap().payload, b"{}");
    }

    #[test]
    fn pairing_mode_has_sas_and_mode_mismatch_fails() {
        let secret = [3u8; 16];
        let (c, ch) = ClientHs::start(&ClientSecret::Pairing(secret), &crand(7));
        let ch = ClientHello::parse(&ch).unwrap();
        let as_paired = HostKey::paired(&kdf::pair_psk(&secret));
        assert_eq!(find_key(&ch, [&as_paired]), None);
        let key = HostKey::pairing(&secret);
        let (h, sh) = HostHs::respond(&ch, &key, &hrand(2)).unwrap();
        let (cf, ck) = c.finish(&sh).unwrap();
        let hk = h.finish(&cf).unwrap();
        assert_eq!(*ck.k_sas.unwrap(), *hk.k_sas.unwrap());
    }

    #[test]
    fn tampered_sh_and_cf_fail() {
        let psk = [1u8; 32];
        let key = HostKey::paired(&psk);
        let (c, ch) = ClientHs::start(&ClientSecret::Paired(psk), &crand(1));
        let ch = ClientHello::parse(&ch).unwrap();
        let (_, mut sh) = HostHs::respond(&ch, &key, &hrand(1)).unwrap();
        sh[1152] ^= 1;
        assert_eq!(c.finish(&sh).err(), Some(Error::HsAuth));

        let (c, _) = ClientHs::start(&ClientSecret::Paired(psk), &crand(1));
        let (h, sh) = HostHs::respond(&ch, &key, &hrand(1)).unwrap();
        let (mut cf, _) = c.finish(&sh).unwrap();
        cf[32] ^= 1;
        assert_eq!(h.finish(&cf).err(), Some(Error::HsAuth));
    }

    #[test]
    fn ek_check_matches_ml_kem() {
        let dk = DecapsulationKey768::from_seed(Seed::from([4u8; 64]));
        let mut ek: [u8; EK_LEN] = dk.encapsulation_key().to_bytes().into();
        assert!(ek_check(&ek));
        // second coefficient of the last triple = 0xFFF
        ek[EK_POLY_LEN - 1] = 0xff;
        ek[EK_POLY_LEN - 2] |= 0xf0;
        assert!(!ek_check(&ek));
        assert!(EncapsulationKey768::new(&ml_kem::Key::<EncapsulationKey768>::from(ek)).is_err());
        // rho is not checked
        let mut ok: [u8; EK_LEN] = dk.encapsulation_key().to_bytes().into();
        ok[EK_LEN - 1] = 0xff;
        assert!(ek_check(&ok));
    }

    #[test]
    fn client_secret_lengths() {
        assert!(ClientSecret::from_slice(Mode::Paired, &[0; 32]).is_ok());
        assert_eq!(
            ClientSecret::from_slice(Mode::Paired, &[0; 16]).err(),
            Some(Error::Arg)
        );
        assert_eq!(
            ClientSecret::from_slice(Mode::Pairing, &[0; 32]).err(),
            Some(Error::Arg)
        );
    }
}
