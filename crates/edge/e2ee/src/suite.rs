//! Suite constants: protocol name, KDF labels and fixed message sizes.

/// Protocol name, hashed into `PRK_0` and `th1`.
pub const PROTO: &[u8] = b"hrn-pq-e2ee-v1";
/// The only protocol version.
pub const VERSION: u8 = 0x01;

/// HKDF-Extract salt that turns a QR pair secret into a PSK.
pub const LABEL_PAIR: &[u8] = b"hrn/v1 pair";
/// HKDF-Expand info for the pairing PSK.
pub const LABEL_PAIR_PSK: &[u8] = b"hrn/v1 pair psk";
/// `K_tag` label.
pub const LABEL_TAG: &[u8] = b"hrn/v1 tag";
/// `K_fin_h` label.
pub const LABEL_FIN_H: &[u8] = b"hrn/v1 fin h";
/// `K_fin_c` label.
pub const LABEL_FIN_C: &[u8] = b"hrn/v1 fin c";
/// `K_c2h` label prefix (followed by `th3`).
pub const LABEL_C2H: &[u8] = b"hrn/v1 c2h";
/// `K_h2c` label prefix (followed by `th3`).
pub const LABEL_H2C: &[u8] = b"hrn/v1 h2c";
/// `K_sas` label prefix (followed by `th3`).
pub const LABEL_SAS: &[u8] = b"hrn/v1 sas";
/// Pairing commit prefix: `SHA256(LABEL_COMMIT || n_c)`.
pub const LABEL_COMMIT: &[u8] = b"hrn/v1 commit";
/// Relay key label: `HMAC(relay_secret, LABEL_RELAY_KEY || origin)`.
pub const LABEL_RELAY_KEY: &[u8] = b"hrn/v1 relay key";
/// Host id label: `SHA256(LABEL_HID || relay_key)`.
pub const LABEL_HID: &[u8] = b"hrn/v1 hid";
/// Host id MAC label: `HMAC(op_token, LABEL_HID_MAC || hid_id)`.
pub const LABEL_HID_MAC: &[u8] = b"hrn/v1 hid mac";

/// X25519 public key / secret size.
pub const X25519_LEN: usize = 32;
/// ML-KEM-768 encapsulation key size.
pub const EK_LEN: usize = 1184;
/// Polynomial part of the ML-KEM-768 encapsulation key (3 x 384 B), the rest is `rho`.
pub const EK_POLY_LEN: usize = 1152;
/// ML-KEM-768 ciphertext size.
pub const CT_LEN: usize = 1088;
/// Truncated CH tag size.
pub const TAG_LEN: usize = 16;
/// HMAC-SHA256 / SHA-256 output size.
pub const HASH_LEN: usize = 32;

/// CH (`ClientHello`) size.
pub const CH_LEN: usize = 3 + TAG_LEN + X25519_LEN + EK_LEN;
/// SH (`ServerHello`) size.
pub const SH_LEN: usize = 1 + X25519_LEN + CT_LEN + HASH_LEN;
/// Part of SH covered by `th1` (everything before `fin_h`).
pub const SH_TH1_LEN: usize = SH_LEN - HASH_LEN;
/// CF (`ClientFinished`) size.
pub const CF_LEN: usize = 1 + HASH_LEN;

/// CH message type.
pub const TYPE_CH: u8 = 0x01;
/// SH message type.
pub const TYPE_SH: u8 = 0x02;
/// CF message type.
pub const TYPE_CF: u8 = 0x03;

/// QR pair secret size.
pub const PAIR_SECRET_LEN: usize = 16;
/// Paired device PSK size.
pub const PSK_LEN: usize = 32;
/// Pairing nonce size (`n_c`, `n_h`).
pub const PAIR_NONCE_LEN: usize = 16;

/// Handshake mode, byte 2 of CH.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Mode {
    /// Device already holds `psk_dev`.
    Paired,
    /// First contact with a QR pair secret.
    Pairing,
}

impl Mode {
    /// Wire byte.
    pub const fn to_byte(self) -> u8 {
        match self {
            Self::Paired => 0x00,
            Self::Pairing => 0x01,
        }
    }

    /// Parses the wire byte.
    pub const fn from_byte(b: u8) -> Option<Self> {
        match b {
            0x00 => Some(Self::Paired),
            0x01 => Some(Self::Pairing),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes_match_spec() {
        assert_eq!(CH_LEN, 1235);
        assert_eq!(SH_LEN, 1153);
        assert_eq!(SH_TH1_LEN, 1121);
        assert_eq!(CF_LEN, 33);
    }
}
