//! `CryptProtectData` / `CryptUnprotectData`, and nothing else.
//!
//! DPAPI records the scope inside the blob, so a reader never has to know
//! which scope wrote it: the same call opens a `CurrentUser` and a
//! `LocalMachine` file. Only the writer chooses, through the flag below.

use crate::Scope;
use crate::error::CredentialsError;

/// Says "this blob is machine-scoped, not user-scoped".
const CRYPTPROTECT_LOCAL_MACHINE: u32 = 4;
/// Never prompt for a password: a mount has no console to prompt on.
const CRYPTPROTECT_UI_FORBIDDEN: u32 = 1;

#[cfg(windows)]
pub(crate) fn protect(plain: &[u8], scope: Scope) -> Result<Vec<u8>, CredentialsError> {
    let flag = match scope {
        Scope::CurrentUser => 0,
        Scope::LocalMachine => CRYPTPROTECT_LOCAL_MACHINE,
    };
    blob_call(plain, flag | CRYPTPROTECT_UI_FORBIDDEN, true)
}

#[cfg(windows)]
pub(crate) fn unprotect(blob: &[u8]) -> Result<Vec<u8>, CredentialsError> {
    // the scope is recorded inside the blob; only the UI flag matters here
    blob_call(blob, CRYPTPROTECT_UI_FORBIDDEN, false)
}

/// One DPAPI call. `input` stays borrowed for the whole call; DPAPI hands back
/// a `LocalAlloc`ed buffer that has to be freed with `LocalFree` after copying
/// it out.
#[cfg(windows)]
fn blob_call(input: &[u8], flags: u32, encrypt: bool) -> Result<Vec<u8>, CredentialsError> {
    #![allow(unsafe_code)]

    use windows::Win32::Foundation::{HLOCAL, LocalFree};
    use windows::Win32::Security::Cryptography::{
        CRYPT_INTEGER_BLOB, CryptProtectData, CryptUnprotectData,
    };
    use windows::core::PCWSTR;

    let in_blob = CRYPT_INTEGER_BLOB {
        cbData: u32::try_from(input.len()).map_err(|_| {
            CredentialsError::Protect("the credential blob is larger than DPAPI accepts".to_owned())
        })?,
        pbData: input.as_ptr().cast_mut(),
    };
    let mut out = CRYPT_INTEGER_BLOB::default();

    // SAFETY: both blobs point at live buffers for the duration of the call and
    // DPAPI only writes the out-parameters it is given.
    let result = unsafe {
        if encrypt {
            CryptProtectData(&in_blob, PCWSTR::null(), None, None, None, flags, &mut out)
        } else {
            CryptUnprotectData(&in_blob, None, None, None, None, flags, &mut out)
        }
    };
    result.map_err(|source| {
        if encrypt {
            CredentialsError::Protect(source.to_string())
        } else {
            CredentialsError::Unprotect(source.to_string())
        }
    })?;

    if out.pbData.is_null() {
        return Err(CredentialsError::Protect(
            "DPAPI returned an empty blob".to_owned(),
        ));
    }
    // SAFETY: DPAPI guarantees a readable buffer of cbData bytes.
    let bytes = unsafe { std::slice::from_raw_parts(out.pbData, out.cbData as usize) }.to_vec();
    // SAFETY: the buffer came from DPAPI's LocalAlloc, so it belongs to LocalFree.
    unsafe {
        let _ = LocalFree(Some(HLOCAL(out.pbData.cast())));
    }
    Ok(bytes)
}

#[cfg(not(windows))]
pub(crate) fn protect(_plain: &[u8], _scope: Scope) -> Result<Vec<u8>, CredentialsError> {
    Err(CredentialsError::NotWindows)
}

#[cfg(not(windows))]
pub(crate) fn unprotect(_blob: &[u8]) -> Result<Vec<u8>, CredentialsError> {
    Err(CredentialsError::NotWindows)
}
