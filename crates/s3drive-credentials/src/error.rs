//! Everything that can go wrong around the key file.
//!
//! The text is what a person reads, so each variant says what happened and
//! what to do about it. No variant, and no `Display` of one, ever carries a
//! key value.

use std::path::PathBuf;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum CredentialsError {
    #[error("{path} is missing")]
    Missing { path: PathBuf },

    #[error("could not read {path}: {source}")]
    Read {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error("could not write {path}: {source}")]
    Write {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },

    #[error("invalid {field}: {message}")]
    Invalid {
        field: &'static str,
        message: &'static str,
    },

    #[error("DPAPI could not encrypt the keys: {0}")]
    Protect(String),

    #[error(
        "DPAPI could not decrypt the keys ({0}); they were written by another account \
         or on another machine"
    )]
    Unprotect(String),

    #[error("the decrypted file does not hold an access key and a secret")]
    Malformed,

    #[error("the decrypted file is not text")]
    NotText,

    #[error("DPAPI is a Windows API; credentials cannot be stored on this platform")]
    NotWindows,
}
