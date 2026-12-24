//! S3 keys on disk: one DPAPI-encrypted file, and nothing else.
//!
//! The configuration document is shown, edited and printed by tools that have
//! no reason to see a secret, so the keys never go in there. They live in
//! `credentials.dpapi` next to the config, encrypted with DPAPI so the blob is
//! useless on another machine or to another account.
//!
//! Two programs touch that file: `s3drive setup` writes it, `s3drive mount`
//! reads it. They share this crate so there is exactly one blob format and one
//! DPAPI call between them -- a second implementation would be a second way to
//! get the unwrap or the scope flag wrong.
//!
//! Scope follows who mounts: the service runs as LocalSystem, which cannot open
//! a `CurrentUser` blob, so a service install uses the machine scope (still
//! DPAPI, still bound to this machine). A per-user install uses the user scope,
//! where the blob is bound to that user's profile. Readers never need to know:
//! DPAPI records the scope inside the blob.

mod dpapi;
mod error;

use std::fmt;
use std::path::Path;

pub use error::CredentialsError;

/// Name of the key file inside the data directory.
pub const CREDENTIALS_FILE_NAME: &str = "credentials.dpapi";

/// Which DPAPI scope a blob is bound to. Only matters when writing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scope {
    /// Only the account that wrote it can decrypt it.
    CurrentUser,
    /// Any account on this machine can decrypt it, so the file ACL is the only
    /// gate.
    LocalMachine,
}

/// An access key and its secret. Never in a document, never in a log line:
/// `Debug` is redacted on purpose.
#[derive(Clone, PartialEq, Eq)]
pub struct Keys {
    access_key: String,
    secret_key: String,
}

impl Keys {
    pub fn new(access_key: impl Into<String>, secret_key: impl Into<String>) -> Self {
        Self {
            access_key: access_key.into(),
            secret_key: secret_key.into(),
        }
    }

    pub fn access_key(&self) -> &str {
        &self.access_key
    }

    pub fn secret_key(&self) -> &str {
        &self.secret_key
    }

    /// Access key with everything after the first four characters hidden:
    /// enough to tell two keys apart on screen, not enough to use one.
    pub fn masked_access_key(&self) -> String {
        let visible: String = self.access_key.chars().take(4).collect();
        format!("{visible}\u{2026}")
    }

    /// A key that cannot be signed with is worse than a missing file, because
    /// it fails later and further away.
    pub fn validate(&self) -> Result<(), CredentialsError> {
        validate_value("access key", &self.access_key)?;
        validate_value("secret key", &self.secret_key)
    }

    /// Two lines, so the opaque blob needs no format crate.
    fn to_payload(&self) -> Vec<u8> {
        format!("{}\n{}\n", self.access_key, self.secret_key).into_bytes()
    }

    fn from_payload(text: &str) -> Result<Self, CredentialsError> {
        let mut lines = text.lines();
        let (Some(access), Some(secret)) = (lines.next(), lines.next()) else {
            return Err(CredentialsError::Malformed);
        };
        Ok(Self::new(access, secret))
    }
}

impl fmt::Debug for Keys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Keys")
            .field("access_key", &self.masked_access_key())
            .field("secret_key", &"<redacted>")
            .finish()
    }
}

fn validate_value(what: &'static str, value: &str) -> Result<(), CredentialsError> {
    if value.trim().is_empty() {
        return Err(CredentialsError::Invalid {
            field: what,
            message: "must not be empty",
        });
    }
    if value.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(CredentialsError::Invalid {
            field: what,
            message: "must not contain spaces or control characters",
        });
    }
    Ok(())
}

/// The encrypted bytes for these keys, ready to be written to a file. The
/// caller owns the write itself: setup writes atomically and then cuts the ACL
/// down, and neither belongs in a crypto module.
pub fn encrypt(keys: &Keys, scope: Scope) -> Result<Vec<u8>, CredentialsError> {
    keys.validate()?;
    dpapi::protect(&keys.to_payload(), scope)
}

/// The keys inside an encrypted blob, whatever scope wrote it.
pub fn decrypt(blob: &[u8]) -> Result<Keys, CredentialsError> {
    let plain = dpapi::unprotect(blob)?;
    let text = String::from_utf8(plain).map_err(|_| CredentialsError::NotText)?;
    Keys::from_payload(&text)
}

/// Read the key file back.
///
/// A missing file is [`CredentialsError::Missing`] on purpose: a caller that
/// expected the installer's file must not fall back to whatever credentials
/// the SDK chain finds, because that is a different identity than the one the
/// machine was set up with.
pub fn read_file(path: &Path) -> Result<Keys, CredentialsError> {
    if !path.is_file() {
        return Err(CredentialsError::Missing {
            path: path.to_path_buf(),
        });
    }
    let blob = std::fs::read(path).map_err(|source| CredentialsError::Read {
        path: path.to_path_buf(),
        source,
    })?;
    decrypt(&blob)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn temp_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("s3drive-credentials-{name}"));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn the_payload_round_trips_through_its_line_format() {
        let keys = Keys::new("AKIAEXAMPLE", "s3cr3t-with/slash+==");
        let payload = String::from_utf8(keys.to_payload()).unwrap();
        assert_eq!(Keys::from_payload(&payload).unwrap(), keys);
        assert!(matches!(
            Keys::from_payload("only-one-line"),
            Err(CredentialsError::Malformed)
        ));
    }

    #[test]
    fn a_key_that_cannot_be_signed_with_is_refused() {
        assert!(Keys::new("", "s").validate().is_err());
        assert!(Keys::new("a", "  ").validate().is_err());
        assert!(Keys::new("a key", "s").validate().is_err());
        assert!(Keys::new("AKIA", "s").validate().is_ok());
    }

    #[test]
    fn debug_never_prints_a_secret() {
        let text = format!("{:?}", Keys::new("AKIAEXAMPLEKEY", "top-secret-value"));
        assert!(!text.contains("AKIAEXAMPLEKEY"), "{text}");
        assert!(!text.contains("top-secret-value"), "{text}");
        assert!(text.contains("AKIA\u{2026}"), "{text}");
    }

    #[cfg(windows)]
    #[test]
    fn the_keys_survive_a_dpapi_round_trip_in_both_scopes() {
        let keys = Keys::new("AKIAEXAMPLEKEY", "top-secret-value");
        for scope in [Scope::CurrentUser, Scope::LocalMachine] {
            let blob = encrypt(&keys, scope).unwrap();
            // the blob never holds the plain secret
            assert!(
                !blob.windows(4).any(|window| window == b"AKIA"),
                "the {scope:?} blob looks like plaintext"
            );
            assert_eq!(decrypt(&blob).unwrap(), keys, "{scope:?}");
        }
    }

    #[cfg(windows)]
    #[test]
    fn a_file_written_from_encrypt_reads_back() {
        let dir = temp_dir("file");
        let path = dir.join(CREDENTIALS_FILE_NAME);
        let keys = Keys::new("AKIAEXAMPLEKEY", "top-secret-value");
        std::fs::write(&path, encrypt(&keys, Scope::CurrentUser).unwrap()).unwrap();
        assert_eq!(read_file(&path).unwrap(), keys);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(windows)]
    #[test]
    fn a_tampered_blob_is_refused() {
        let keys = Keys::new("AKIAEXAMPLEKEY", "top-secret-value");
        let mut blob = encrypt(&keys, Scope::LocalMachine).unwrap();
        let last = blob.len() - 1;
        blob[last] ^= 0xff;
        assert!(matches!(
            decrypt(&blob),
            Err(CredentialsError::Unprotect(_))
        ));
    }

    #[test]
    fn a_missing_file_is_not_a_silent_fallback() {
        let dir = temp_dir("missing");
        let path = dir.join(CREDENTIALS_FILE_NAME);
        let error = read_file(&path).unwrap_err();
        assert!(
            matches!(error, CredentialsError::Missing { .. }),
            "{error:?}"
        );
        assert!(!error.to_string().contains("top-secret"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
