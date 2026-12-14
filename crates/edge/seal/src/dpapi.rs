use crate::SealError;
use std::ptr;
use windows_sys::Win32::Foundation::{GetLastError, LocalFree};
use windows_sys::Win32::Security::Cryptography::{
    CRYPT_INTEGER_BLOB, CRYPTPROTECT_UI_FORBIDDEN, CryptProtectData, CryptUnprotectData,
};
use zeroize::{Zeroize as _, Zeroizing};

pub(crate) fn protect(plain: &[u8], entropy: &[u8]) -> Result<Vec<u8>, SealError> {
    let input = blob_in(plain, "CryptProtectData")?;
    let entropy = blob_in(entropy, "CryptProtectData")?;
    let mut out = CRYPT_INTEGER_BLOB {
        cbData: 0,
        pbData: ptr::null_mut(),
    };
    // SAFETY: input and entropy borrow live slices for the duration of the call and DPAPI only
    // reads them; out is a valid out-pointer that DPAPI fills with a LocalAlloc buffer.
    let ok = unsafe {
        CryptProtectData(
            &raw const input,
            ptr::null(),
            &raw const entropy,
            ptr::null(),
            ptr::null(),
            CRYPTPROTECT_UI_FORBIDDEN,
            &raw mut out,
        )
    };
    if ok == 0 {
        return Err(last_error("CryptProtectData"));
    }
    Ok(LocalBuf(out).to_vec())
}

pub(crate) fn unprotect(sealed: &[u8], entropy: &[u8]) -> Result<Zeroizing<Vec<u8>>, SealError> {
    let input = blob_in(sealed, "CryptUnprotectData")?;
    let entropy = blob_in(entropy, "CryptUnprotectData")?;
    let mut out = CRYPT_INTEGER_BLOB {
        cbData: 0,
        pbData: ptr::null_mut(),
    };
    // SAFETY: same contract as in protect; the description out-pointer is null, so DPAPI
    // allocates nothing besides out.
    let ok = unsafe {
        CryptUnprotectData(
            &raw const input,
            ptr::null_mut(),
            &raw const entropy,
            ptr::null(),
            ptr::null(),
            CRYPTPROTECT_UI_FORBIDDEN,
            &raw mut out,
        )
    };
    if ok == 0 {
        return Err(last_error("CryptUnprotectData"));
    }
    Ok(Zeroizing::new(LocalBuf(out).to_vec()))
}

fn blob_in(data: &[u8], op: &'static str) -> Result<CRYPT_INTEGER_BLOB, SealError> {
    let cb = u32::try_from(data.len()).map_err(|_| SealError { op, code: 0 })?;
    Ok(CRYPT_INTEGER_BLOB {
        cbData: cb,
        pbData: data.as_ptr().cast_mut(),
    })
}

fn last_error(op: &'static str) -> SealError {
    // SAFETY: GetLastError has no preconditions.
    let code = unsafe { GetLastError() };
    SealError { op, code }
}

/// A DPAPI output buffer, wiped and freed with `LocalFree` on drop.
struct LocalBuf(CRYPT_INTEGER_BLOB);

impl std::ops::Deref for LocalBuf {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        if self.0.pbData.is_null() {
            return &[];
        }
        // SAFETY: DPAPI returned pbData pointing at cbData initialized bytes it allocated, and
        // the buffer lives until drop.
        unsafe { std::slice::from_raw_parts(self.0.pbData, self.0.cbData as usize) }
    }
}

impl Drop for LocalBuf {
    fn drop(&mut self) {
        if !self.0.pbData.is_null() {
            // SAFETY: pbData points at cbData bytes from DPAPI's LocalAlloc; they are wiped and
            // freed exactly once here.
            unsafe {
                std::slice::from_raw_parts_mut(self.0.pbData, self.0.cbData as usize).zeroize();
                LocalFree(self.0.pbData.cast());
            }
        }
    }
}
