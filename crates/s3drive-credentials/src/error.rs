//! Everything that can go wrong around the key file.
//!
//! The text is what a person reads, so each variant says what happened and
//! what to do about it. No variant, and no `Display` of one, ever carries a
//! key value: a member id and an endpoint fingerprint are the only things named
//! here, and neither is a secret.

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

    #[error("the decrypted file does not hold exactly an access key and a secret")]
    Malformed,

    #[error("the decrypted file is not text")]
    NotText,

    #[error("DPAPI is a Windows API; credentials cannot be stored on this platform")]
    NotWindows,

    #[error("{marker} is a credentials format this build does not know; upgrade S3Drive")]
    UnknownVersion { marker: String },

    #[error(
        "this sealed file belongs to member {found}, not to {expected}: a blob moved onto \
         another member's file is refused, because the keys inside it would sign as the \
         member they came from"
    )]
    MemberMismatch { expected: String, found: String },

    #[error(
        "the sealed file for member {member} was written for a different endpoint \
         (sealed for {sealed}, this configuration says {expected}). The endpoint changed \
         after the keys were stored, and signing the new endpoint with the old keys is how \
         a member is hijacked (T4). Put the endpoint back, or store the keys again with \
         `s3drive setup reconfigure` / `pool member add` once you are sure the new endpoint \
         is the one you meant"
    )]
    EndpointMismatch {
        member: String,
        sealed: String,
        expected: String,
    },

    #[error(
        "this file is sealed for pool member {member}, not for a mount: a mount reads the \
         two-line credentials file, a member reads its own sealed file"
    )]
    Bound { member: String },

    #[error(
        "this file carries no member binding: it is the two-line file a single mount reads. \
         A pool member needs the per-member file setup writes"
    )]
    Unbound,

    #[error(
        "a member id is 1 to {max} characters of a-z, 0-9, '.', '_' and '-', it is not a dot \
         name and it is not a Windows device name"
    )]
    InvalidMemberId { max: usize },
}
