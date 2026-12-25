//! S3 keys on disk: one DPAPI-encrypted file per identity, and nothing else.
//!
//! The configuration document is shown, edited and printed by tools that have
//! no reason to see a secret, so the keys never go in there. They live in a
//! DPAPI-sealed file next to the config, encrypted so the bytes are useless on
//! another machine or to another account.
//!
//! Two layouts share that file format:
//!
//! * **the single mount's file**, `credentials.dpapi`, two lines: access then
//!   secret. Every install from before the pool has this one, and it keeps
//!   meaning "the keys of the one mount that points at it";
//! * **a member's file**, `credentials/<member>.dpapi`, five lines: a version
//!   marker, the member id, a fingerprint of the endpoint, then the keys. A
//!   pool has one of these per member, so a leaked backup is one provider's
//!   keys and not every provider's, and the blob names the member and endpoint
//!   it was issued for, so it cannot be moved onto another member or replayed
//!   against a rewritten `endpoint =`.
//!
//! The wire format and its parse rules are in [`payload`]; this module is the
//! seal itself plus the calls a reader makes.
//!
//! Two programs touch these files today: `s3drive setup` writes them, `s3drive
//! mount` reads them. They share this crate so there is exactly one blob format
//! and one DPAPI call between them -- a second implementation would be a second
//! way to get the unwrap or the scope flag wrong.
//!
//! Scope follows who mounts: the service runs as LocalSystem, which cannot open
//! a `CurrentUser` blob, so a service install uses the machine scope (still
//! DPAPI, still bound to this machine). A per-user install uses the user scope,
//! where the blob is bound to that user's profile. Readers never need to know:
//! DPAPI records the scope inside the blob.
//!
//! # Keys in memory
//!
//! [`Keys`] is `Clone`, so an owner that hands a copy to an S3 client does not
//! hand over the only copy -- which also means several copies are alive at once.
//! Every one of them is overwritten on drop (`zeroize` is not in this workspace;
//! this is the same idea in fifteen lines). That shrinks the window in which a
//! process dump holds a plaintext key; it does not close it, and the docs say so.

mod dpapi;
mod error;
mod payload;

use std::fmt;
use std::path::Path;

pub use error::CredentialsError;
pub use payload::{
    CREDENTIALS_DIR_NAME, MAX_MEMBER_ID_LEN, VERSION_MARKER, endpoint_fingerprint,
    member_file_name, member_file_path, validate_member_id,
};

/// Name of the single mount's key file inside the data directory.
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
/// `Debug` is redacted on purpose, and the bytes are wiped when the value goes.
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

    /// Overwrite both strings where they live.
    ///
    /// `String` gives no safe way to write into its buffer, and re-allocating
    /// would leave the old bytes in the heap, so this goes through the one
    /// `as_mut_vec` the standard library offers. NUL is a valid UTF-8 byte, so
    /// the invariant is never broken, and nothing reads these strings again
    /// once [`Drop`] runs.
    fn wipe(&mut self) {
        #![allow(unsafe_code)]

        // SAFETY: we own both strings, we only write into their own buffers, the
        // lengths do not change, and `fill(0)` writes a valid UTF-8 byte.
        unsafe {
            self.access_key.as_mut_vec().fill(0);
            self.secret_key.as_mut_vec().fill(0);
        }
    }
}

impl Drop for Keys {
    fn drop(&mut self) {
        self.wipe();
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

/// The encrypted bytes of the two-line payload, ready to be written to a file.
///
/// This is the single mount's file, unchanged from the first release: an
/// installed machine keeps mounting after an upgrade, because the layout it
/// already holds is still written and still read. A pool member uses
/// [`encrypt_for_member`].
///
/// The caller owns the write itself: setup writes atomically and then cuts the
/// ACL down, and neither belongs in a crypto module.
pub fn encrypt(keys: &Keys, scope: Scope) -> Result<Vec<u8>, CredentialsError> {
    keys.validate()?;
    dpapi::protect(&payload::render_legacy(keys), scope)
}

/// The keys inside a single mount's encrypted blob, whatever scope wrote it.
///
/// A blob sealed for a pool member is refused: it names a member, and a mount
/// that signed as a member whose binding it never checked is exactly the silent
/// substitution the binding exists to stop. Use [`decrypt_for_member`].
pub fn decrypt(blob: &[u8]) -> Result<Keys, CredentialsError> {
    match parse_plaintext(blob)? {
        payload::Payload::Legacy(keys) => Ok(keys),
        payload::Payload::Bound { member, .. } => Err(CredentialsError::Bound { member }),
    }
}

/// Seal these keys for one pool member.
///
/// `endpoint` is the member's endpoint as the configuration holds it; it goes
/// through [`endpoint_fingerprint`] and is stored as that fingerprint, never as
/// text, so the sealed file says what it was issued for without carrying a URL
/// that could have a credential in it.
pub fn encrypt_for_member(
    keys: &Keys,
    member: &str,
    endpoint: &str,
    scope: Scope,
) -> Result<Vec<u8>, CredentialsError> {
    validate_member_id(member)?;
    keys.validate()?;
    let fingerprint = endpoint_fingerprint(endpoint);
    dpapi::protect(&payload::render_bound(member, &fingerprint, keys), scope)
}

/// A pool member's keys, checked against the member and endpoint that asked for
/// them.
///
/// Both checks are refusals, never warnings: a blob sealed for another member
/// would sign as that member, and a blob sealed for another endpoint is what a
/// hijacked member looks like once someone edits `endpoint =` and leaves the
/// keys in place (threat T4). Fatal for pool members on purpose -- a warning on
/// that path is a warning nobody reads before the first upload.
pub fn decrypt_for_member(
    blob: &[u8],
    member: &str,
    endpoint: &str,
) -> Result<Keys, CredentialsError> {
    validate_member_id(member)?;
    let expected = endpoint_fingerprint(endpoint);
    match parse_plaintext(blob)? {
        payload::Payload::Legacy(_) => Err(CredentialsError::Unbound),
        payload::Payload::Bound {
            member: sealed_member,
            endpoint_sha256,
            keys,
        } => {
            if sealed_member != member {
                return Err(CredentialsError::MemberMismatch {
                    expected: member.to_owned(),
                    found: sealed_member,
                });
            }
            if endpoint_sha256 != expected {
                return Err(CredentialsError::EndpointMismatch {
                    member: sealed_member,
                    sealed: endpoint_sha256,
                    expected,
                });
            }
            Ok(keys)
        }
    }
}

fn parse_plaintext(blob: &[u8]) -> Result<payload::Payload, CredentialsError> {
    let plain = dpapi::unprotect(blob)?;
    let text = String::from_utf8(plain).map_err(|_| CredentialsError::NotText)?;
    payload::parse(&text)
}

/// Read the single mount's key file back.
///
/// A missing file is [`CredentialsError::Missing`] on purpose: a caller that
/// expected the installer's file must not fall back to whatever credentials
/// the SDK chain finds, because that is a different identity than the one the
/// machine was set up with.
pub fn read_file(path: &Path) -> Result<Keys, CredentialsError> {
    decrypt(&read_blob(path)?)
}

/// Read one member's sealed file back, with its binding checked.
pub fn read_member_file(
    path: &Path,
    member: &str,
    endpoint: &str,
) -> Result<Keys, CredentialsError> {
    decrypt_for_member(&read_blob(path)?, member, endpoint)
}

fn read_blob(path: &Path) -> Result<Vec<u8>, CredentialsError> {
    if !path.is_file() {
        return Err(CredentialsError::Missing {
            path: path.to_path_buf(),
        });
    }
    std::fs::read(path).map_err(|source| CredentialsError::Read {
        path: path.to_path_buf(),
        source,
    })
}

/// Whether a sealed file is on disk at all.
///
/// Deliberately does not open, decrypt or parse anything: `doctor` asks this to
/// say "this member has no blob" without touching a secret, and a file that is
/// there but will not open is [`SealedFileState::Present`] -- the reader is the
/// one that says why, in its own words.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SealedFileState {
    Missing,
    Present,
}

impl SealedFileState {
    pub fn is_missing(self) -> bool {
        self == Self::Missing
    }
}

pub fn sealed_file_state(path: &Path) -> SealedFileState {
    if path.is_file() {
        SealedFileState::Present
    } else {
        SealedFileState::Missing
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn keys() -> Keys {
        Keys::new("AKIAEXAMPLEKEY", "top-secret-value")
    }

    fn temp_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("s3drive-credentials-{name}"));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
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

    /// The wipe is what `Drop` runs; the buffer is still ours when the test
    /// looks at it, so this reads the same memory without `unsafe` and without
    /// freed-memory tricks. That the drop path calls this one method is the
    /// only thing proven by reading the code, and it is one line.
    #[test]
    fn the_keys_are_overwritten_before_the_buffer_is_freed() {
        let mut wiped = keys();
        wiped.wipe();
        assert!(
            wiped.access_key().bytes().all(|b| b == 0),
            "the access key survived the wipe"
        );
        assert!(
            wiped.secret_key().bytes().all(|b| b == 0),
            "the secret survived the wipe"
        );
        // and a clone wipes its own copy, which is why clones are safe to hand out
        let mut copy = keys().clone();
        copy.wipe();
        assert!(copy.access_key().bytes().all(|b| b == 0));
        assert!(copy.secret_key().bytes().all(|b| b == 0));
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

    #[test]
    fn a_sealed_file_is_reported_present_without_being_opened() {
        let dir = temp_dir("state");
        let path = dir.join("member.dpapi");
        assert!(sealed_file_state(&path).is_missing());
        std::fs::write(&path, b"not a blob, and it does not matter here").unwrap();
        assert_eq!(sealed_file_state(&path), SealedFileState::Present);
        assert!(!sealed_file_state(&path).is_missing());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(windows)]
    #[test]
    fn the_keys_survive_a_dpapi_round_trip_in_both_scopes() {
        let keys = keys();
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

    /// The compatibility contract, end to end and through the file system: a
    /// machine installed before the pool holds two lines in `credentials.dpapi`
    /// and keeps mounting.
    #[cfg(windows)]
    #[test]
    fn a_first_release_file_still_loads_for_a_single_mount() {
        let dir = temp_dir("v1-file");
        let path = dir.join(CREDENTIALS_FILE_NAME);
        std::fs::write(&path, encrypt(&keys(), Scope::CurrentUser).unwrap()).unwrap();
        assert_eq!(read_file(&path).unwrap(), keys());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(windows)]
    #[test]
    fn a_member_blob_round_trips_and_lands_where_the_reader_looks() {
        let dir = temp_dir("member-roundtrip");
        let path = member_file_path(&dir, "aws-primary").unwrap();
        assert_eq!(path, dir.join("credentials/aws-primary.dpapi"));
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(
            &path,
            encrypt_for_member(
                &keys(),
                "aws-primary",
                "https://s3.example",
                Scope::CurrentUser,
            )
            .unwrap(),
        )
        .unwrap();
        // the same endpoint, written three ways a person might type it
        for endpoint in [
            "https://s3.example",
            "https://S3.Example/",
            " https://s3.example ",
        ] {
            assert_eq!(
                read_member_file(&path, "aws-primary", endpoint).unwrap(),
                keys(),
                "{endpoint}"
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(windows)]
    #[test]
    fn a_blob_copied_onto_another_member_names_both_members() {
        let one = encrypt_for_member(
            &keys(),
            "aws-primary",
            "https://s3.example",
            Scope::LocalMachine,
        )
        .unwrap();
        let error = decrypt_for_member(&one, "r2-secondary", "https://s3.example").unwrap_err();
        assert!(
            matches!(&error, CredentialsError::MemberMismatch { expected, found }
                if expected == "r2-secondary" && found == "aws-primary"),
            "{error:?}"
        );
        let text = error.to_string();
        assert!(
            text.contains("aws-primary") && text.contains("r2-secondary"),
            "{text}"
        );
        assert!(!text.contains("top-secret"), "{text}");
    }

    #[cfg(windows)]
    #[test]
    fn a_rewritten_endpoint_is_refused_even_with_the_right_keys() {
        let blob = encrypt_for_member(
            &keys(),
            "aws-primary",
            "https://s3.example",
            Scope::LocalMachine,
        )
        .unwrap();
        let error =
            decrypt_for_member(&blob, "aws-primary", "https://attacker.example").unwrap_err();
        assert!(
            matches!(&error, CredentialsError::EndpointMismatch { member, .. } if member == "aws-primary"),
            "{error:?}"
        );
        let text = error.to_string();
        assert!(text.contains("endpoint changed"), "{text}");
        assert!(!text.contains("top-secret"), "{text}");
    }

    #[cfg(windows)]
    #[test]
    fn a_mount_does_not_read_a_member_blob_and_a_member_does_not_read_a_mount_blob() {
        let bound = encrypt_for_member(
            &keys(),
            "aws-primary",
            "https://s3.example",
            Scope::LocalMachine,
        )
        .unwrap();
        assert!(matches!(
            decrypt(&bound),
            Err(CredentialsError::Bound { member }) if member == "aws-primary"
        ));
        let legacy = encrypt(&keys(), Scope::LocalMachine).unwrap();
        assert!(matches!(
            decrypt_for_member(&legacy, "aws-primary", "https://s3.example"),
            Err(CredentialsError::Unbound)
        ));
    }

    /// The file on disk is opaque: neither key, and not even the header, is
    /// readable without DPAPI.
    #[cfg(windows)]
    #[test]
    fn the_sealed_bytes_hold_neither_key() {
        let dir = temp_dir("opaque");
        let path = dir.join("member.dpapi");
        std::fs::write(
            &path,
            encrypt_for_member(
                &keys(),
                "aws-primary",
                "https://s3.example",
                Scope::LocalMachine,
            )
            .unwrap(),
        )
        .unwrap();
        let on_disk = std::fs::read(&path).unwrap();
        for needle in [
            b"AKIAEXAMPLEKEY".as_slice(),
            b"top-secret-value".as_slice(),
            b"aws-primary".as_slice(),
            VERSION_MARKER.as_bytes(),
        ] {
            assert!(
                !on_disk.windows(needle.len()).any(|window| window == needle),
                "{} is on disk in the clear",
                String::from_utf8_lossy(needle)
            );
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(windows)]
    #[test]
    fn a_tampered_blob_is_refused() {
        let mut blob = encrypt(&keys(), Scope::LocalMachine).unwrap();
        let last = blob.len() - 1;
        blob[last] ^= 0xff;
        assert!(matches!(
            decrypt(&blob),
            Err(CredentialsError::Unprotect(_))
        ));
        let mut bound = encrypt_for_member(
            &keys(),
            "aws-primary",
            "https://s3.example",
            Scope::LocalMachine,
        )
        .unwrap();
        let last = bound.len() - 1;
        bound[last] ^= 0xff;
        assert!(matches!(
            decrypt_for_member(&bound, "aws-primary", "https://s3.example"),
            Err(CredentialsError::Unprotect(_))
        ));
    }

    #[cfg(windows)]
    #[test]
    fn a_file_written_from_encrypt_reads_back() {
        let dir = temp_dir("file");
        let path = dir.join(CREDENTIALS_FILE_NAME);
        std::fs::write(&path, encrypt(&keys(), Scope::CurrentUser).unwrap()).unwrap();
        assert_eq!(read_file(&path).unwrap(), keys());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
