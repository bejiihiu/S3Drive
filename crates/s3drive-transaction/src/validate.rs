//! Shared checks for control-plane records: hex spellings, format probes,
//! id/text/epoch shapes and safe string previews.

use s3drive_manifest::FileRef;
use serde::Deserialize;
use sha2::{Digest as _, Sha256};

use crate::errors::{ControlError, preview};

#[derive(Deserialize)]
struct FormatProbe {
    format: u32,
}

/// Lowercase hex SHA-256 of `bytes`.
pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    let digest: [u8; 32] = Sha256::digest(bytes).into();
    hex32(&digest)
}

/// Lowercase hex of 32 bytes.
pub(crate) fn hex32(bytes: &[u8; 32]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(64);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// True when `value` is exactly 64 lowercase hex characters.
#[must_use]
pub(crate) fn is_lower_hex64(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

pub(crate) fn corrupt(what: &str, reason: impl Into<String>) -> ControlError {
    ControlError::Corrupt {
        what: what.to_owned(),
        reason: reason.into(),
    }
}

pub(crate) fn parse_file_ref(value: &str) -> Result<FileRef, ControlError> {
    FileRef::parse(value)
        .map_err(|error| corrupt("file reference", format!("{:?}: {error}", preview(value))))
}

pub(crate) fn validate_mac(
    what: &'static str,
    value: &str,
    allow_empty: bool,
) -> Result<(), ControlError> {
    if value.is_empty() && allow_empty {
        return Ok(());
    }
    if !is_lower_hex64(value) {
        return Err(corrupt(
            "journal record",
            format!("{what} is not 64 lowercase hex: {:?}", preview(value)),
        ));
    }
    Ok(())
}

/// Refuse a version newer than `supported` before anything else looks at the
/// record, and refuse a zero or unknown version as corrupt.
pub(crate) fn check_format(what: &str, found: u32, supported: u32) -> Result<(), ControlError> {
    if found > supported {
        return Err(ControlError::FormatTooNew { found, supported });
    }
    if found != supported {
        return Err(corrupt(
            what,
            format!("unsupported format {found}: this build reads format {supported}"),
        ));
    }
    Ok(())
}

/// Probe the `format` field leniently so a future record is refused by its
/// version rather than by an unknown field.
pub(crate) fn probe_format(what: &str, bytes: &[u8], supported: u32) -> Result<(), ControlError> {
    let probe: FormatProbe = serde_json::from_slice(bytes)
        .map_err(|error| corrupt(what, format!("cannot read format: {error}")))?;
    check_format(what, probe.format, supported)
}

/// Refuse an id that cannot name one object under a control prefix. Allowed:
/// `[A-Za-z0-9._-]`, 1..=200 bytes, not `.` or `..`.
pub(crate) fn validate_id(what: &'static str, value: &str) -> Result<(), ControlError> {
    let bad = value.is_empty()
        || value.len() > 200
        || value == "."
        || value == ".."
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'));
    if bad {
        return Err(ControlError::InvalidKey {
            what,
            value: preview(value),
            reason: "an id is 1..=200 bytes of [A-Za-z0-9._-] and not a dot segment",
        });
    }
    Ok(())
}

/// Refuse an empty, over-long or control-carrying text field.
pub(crate) fn validate_text(
    what: &'static str,
    value: &str,
    max_bytes: usize,
) -> Result<(), ControlError> {
    let bad = value.is_empty() || value.len() > max_bytes || value.chars().any(char::is_control);
    if bad {
        return Err(ControlError::InvalidKey {
            what,
            value: preview(value),
            reason: "expected 1..=max bytes without control characters",
        });
    }
    Ok(())
}

/// Refuse an epoch that is empty, over-long or carries whitespace/control:
/// the epoch travels in records and messages and must be one printable token.
pub(crate) fn validate_epoch(what: &'static str, value: &str) -> Result<(), ControlError> {
    let bad = value.is_empty()
        || value.len() > 128
        || value.chars().any(|c| c.is_control() || c.is_whitespace());
    if bad {
        return Err(ControlError::InvalidKey {
            what,
            value: preview(value),
            reason: "an epoch is 1..=128 bytes without whitespace or control characters",
        });
    }
    Ok(())
}
