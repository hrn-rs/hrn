//! Error type shared by every module.

use std::fmt;

/// Every failure the crate reports. Each maps onto one reject reason, close code or C ABI code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Error {
    /// Wrong message size or type, bad mode byte, malformed link or frame.
    Parse,
    /// CH version is not 1 (reject `VERSION`).
    Version,
    /// No candidate PSK matched the CH tag (reject `UNKNOWN_KEY`).
    UnknownKey,
    /// `ek_c` failed the FIPS 203 modulus check (reject `BAD_KEY`).
    BadKey,
    /// X25519 produced the all-zero shared secret (`HS_BAD_KEY`).
    ZeroSharedSecret,
    /// `fin_h` or `fin_c` mismatch (`HS_AUTH`).
    HsAuth,
    /// Record tag mismatch: tampered, dropped, replayed or reordered (`REC_AUTH`).
    RecAuth,
    /// Record counter reached 2^32 (`ROTATE`).
    Exhausted,
    /// Record payload above 65 531 B.
    TooLarge,
    /// Unknown record kind, wrong direction or wrong stream (`PROTOCOL`).
    Protocol,
    /// Pairing reveal does not match the commit (`PAIR_FAIL`).
    PairFail,
    /// Wrong length of a caller-supplied secret.
    Arg,
}

impl Error {
    /// Stable upper-case name, as used in close records and test vectors.
    pub const fn code(self) -> &'static str {
        match self {
            Self::Parse => "PARSE",
            Self::Version => "VERSION",
            Self::UnknownKey => "UNKNOWN_KEY",
            Self::BadKey => "BAD_KEY",
            Self::ZeroSharedSecret => "HS_BAD_KEY",
            Self::HsAuth => "HS_AUTH",
            Self::RecAuth => "REC_AUTH",
            Self::Exhausted => "ROTATE",
            Self::TooLarge => "TOO_LARGE",
            Self::Protocol => "PROTOCOL",
            Self::PairFail => "PAIR_FAIL",
            Self::Arg => "ARG",
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code())
    }
}

impl std::error::Error for Error {}

/// Crate result alias.
pub type Result<T> = std::result::Result<T, Error>;
