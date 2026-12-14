//! Seals bytes at rest for the current OS user: DPAPI on Windows, identity on Unix (where the
//! file mode is the protection).

use std::fmt;
use zeroize::Zeroizing;

#[cfg(windows)]
#[expect(
    unsafe_code,
    reason = "DPAPI FFI: CryptProtectData, CryptUnprotectData, LocalFree"
)]
mod dpapi;

/// DPAPI optional entropy bound into every blob this crate seals.
pub const ENTROPY: &[u8] = b"hrn remote-e2ee v1";

/// Sealing or opening failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SealError {
    op: &'static str,
    code: u32,
}

impl SealError {
    /// OS error code (`GetLastError` on Windows), or `0` when the input was rejected up front.
    pub fn code(&self) -> u32 {
        self.code
    }
}

impl fmt::Display for SealError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} failed (os error {})", self.op, self.code)
    }
}

impl std::error::Error for SealError {}

/// Seal `plain` so that only the current OS user on this machine can [`open`] it.
pub fn seal(plain: &[u8]) -> Result<Vec<u8>, SealError> {
    #[cfg(windows)]
    {
        dpapi::protect(plain, ENTROPY)
    }
    #[cfg(not(windows))]
    {
        Ok(plain.to_vec())
    }
}

/// Open a blob produced by [`seal`]. Fails for garbage, tampered blobs and blobs sealed by
/// another user or on another machine (Windows).
pub fn open(sealed: &[u8]) -> Result<Zeroizing<Vec<u8>>, SealError> {
    #[cfg(windows)]
    {
        dpapi::unprotect(sealed, ENTROPY)
    }
    #[cfg(not(windows))]
    {
        Ok(Zeroizing::new(sealed.to_vec()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let big = vec![0xa5; 70_000];
        for plain in [&b""[..], b"x", br#"{"v":1,"devices":[]}"#, &big] {
            let sealed = seal(plain).expect("seal");
            assert_eq!(open(&sealed).expect("open").as_slice(), plain);
        }
    }

    #[cfg(windows)]
    #[test]
    fn windows_blob_is_opaque_and_rejects_garbage() {
        let plain = br#"{"v":1,"psk":"secret-material"}"#;
        let sealed = seal(plain).expect("seal");
        assert_ne!(sealed.as_slice(), plain.as_slice());
        assert!(!contains(&sealed, b"secret-material"));
        assert!(open(b"not a dpapi blob").is_err());
        assert!(open(&[]).is_err());
        let mut tampered = sealed.clone();
        if let Some(last) = tampered.last_mut() {
            *last ^= 0x01;
        }
        assert!(open(&tampered).is_err());
        assert!(open(&sealed[..sealed.len() / 2]).is_err());
    }

    #[cfg(windows)]
    #[test]
    fn windows_blob_bound_to_entropy() {
        let sealed = dpapi::protect(b"psk", b"other context").expect("seal");
        assert!(open(&sealed).is_err());
        assert_eq!(
            dpapi::unprotect(&sealed, b"other context")
                .expect("open")
                .as_slice(),
            b"psk"
        );
    }

    #[cfg(windows)]
    fn contains(hay: &[u8], needle: &[u8]) -> bool {
        hay.windows(needle.len()).any(|w| w == needle)
    }
}
