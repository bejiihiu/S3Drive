//! The head record: the small, mutable pointer a file has in the control plane.
//!
//! JSON here is strict on purpose — unknown fields, duplicate fields, trailing
//! data, future versions and off-shape ids are all refused instead of being
//! negotiated. A future head format is refused by its `format` number even if
//! it carries fields this build has never heard of.

use serde::{Deserialize, Serialize};

use crate::error::ManifestError;
use crate::ids::{FileRef, preview, validate_lower_hex64};
use crate::{ALLOWED_CHUNK_SIZES, HEAD_FORMAT_VERSION};

/// A sane head record is well under a kilobyte; anything above this is refused
/// before a parser touches it.
const MAX_HEAD_RECORD_BYTES: usize = 64 * 1024;
/// Longest epoch string accepted (UUIDs are 36 characters).
const MAX_EPOCH_LEN: usize = 128;
/// Longest manifest key accepted (matches the catalog key ceiling).
const MAX_MANIFEST_KEY_LEN: usize = 1024;

/// The control plane's head record for one logical file.
///
/// `manifest_sha256` is lowercase hex of the canonical manifest bytes;
/// `manifest_key` is where those bytes live on the control member. A deleted
/// file keeps `deleted: true`; its manifest fields may be empty or carry the
/// last generation's values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeadRecord {
    /// Head format version; this build reads version 1.
    pub format: u32,
    /// Pool epoch the head belongs to (UUID string).
    pub epoch: String,
    /// `blake3(file_key)` name of the file.
    pub file_ref: FileRef,
    /// Generation this head points at; starts at 1 and only grows.
    pub generation: u64,
    /// Control-plane key of the manifest, empty for a bare tombstone.
    pub manifest_key: String,
    /// Lowercase hex SHA-256 of the canonical manifest bytes.
    pub manifest_sha256: String,
    /// Logical file size in bytes.
    pub size: u64,
    /// Chunk size profile the manifest was written with.
    pub chunk_size: u64,
    /// True when the file was deleted and this head is a tombstone.
    pub deleted: bool,
    /// Commit time, milliseconds since the Unix epoch.
    pub committed_at_ms: i64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct HeadWire {
    format: u32,
    epoch: String,
    file_ref: String,
    generation: u64,
    manifest_key: String,
    manifest_sha256: String,
    size: u64,
    chunk_size: u64,
    deleted: bool,
    committed_at_ms: i64,
}

/// Lenient shape used only to read the version before strict parsing, so a
/// future head format is refused as `FormatTooNew` rather than as an unknown
/// field.
#[derive(Deserialize)]
struct FormatProbe {
    format: u32,
}

impl HeadRecord {
    /// Serialize to compact JSON with a fixed field order.
    ///
    /// # Errors
    ///
    /// [`ManifestError::FormatTooNew`] for a version this build does not read,
    /// [`ManifestError::Malformed`] or [`ManifestError::InvalidId`] when a field
    /// is off-shape.
    pub fn to_json(&self) -> Result<Vec<u8>, ManifestError> {
        self.validate()?;
        let wire = HeadWire {
            format: self.format,
            epoch: self.epoch.clone(),
            file_ref: self.file_ref.as_str().to_owned(),
            generation: self.generation,
            manifest_key: self.manifest_key.clone(),
            manifest_sha256: self.manifest_sha256.clone(),
            size: self.size,
            chunk_size: self.chunk_size,
            deleted: self.deleted,
            committed_at_ms: self.committed_at_ms,
        };
        serde_json::to_vec(&wire).map_err(|error| {
            ManifestError::Malformed(format!("cannot encode head record: {error}"))
        })
    }

    /// Strict parse of a head record.
    ///
    /// # Errors
    ///
    /// [`ManifestError::TooLarge`] over the byte cap,
    /// [`ManifestError::FormatTooNew`] for a newer version,
    /// [`ManifestError::InvalidId`] for an off-shape id/field and
    /// [`ManifestError::Malformed`] for everything else (unknown/duplicate/
    /// missing fields, trailing data, wrong types).
    pub fn from_json(bytes: &[u8]) -> Result<Self, ManifestError> {
        if bytes.len() > MAX_HEAD_RECORD_BYTES {
            return Err(ManifestError::TooLarge {
                bytes: bytes.len(),
                limit: MAX_HEAD_RECORD_BYTES,
            });
        }
        let probe: FormatProbe = serde_json::from_slice(bytes).map_err(|error| {
            ManifestError::Malformed(format!("cannot read head record: {error}"))
        })?;
        check_head_format(probe.format)?;
        let wire: HeadWire = serde_json::from_slice(bytes).map_err(|error| {
            ManifestError::Malformed(format!("cannot read head record: {error}"))
        })?;
        let record = Self {
            format: wire.format,
            epoch: wire.epoch,
            file_ref: FileRef::parse(&wire.file_ref)?,
            generation: wire.generation,
            manifest_key: wire.manifest_key,
            manifest_sha256: wire.manifest_sha256,
            size: wire.size,
            chunk_size: wire.chunk_size,
            deleted: wire.deleted,
            committed_at_ms: wire.committed_at_ms,
        };
        record.validate()?;
        Ok(record)
    }

    fn validate(&self) -> Result<(), ManifestError> {
        check_head_format(self.format)?;
        check_epoch(&self.epoch)?;
        if self.generation == 0 {
            return Err(ManifestError::Malformed(
                "head generation must be at least 1".to_owned(),
            ));
        }
        if self.deleted {
            if !self.manifest_key.is_empty() {
                check_manifest_key(&self.manifest_key)?;
            }
            if !self.manifest_sha256.is_empty() {
                validate_lower_hex64(&self.manifest_sha256, "manifest_sha256")?;
            }
            if self.chunk_size != 0 && !ALLOWED_CHUNK_SIZES.contains(&self.chunk_size) {
                return Err(bad_chunk_size(self.chunk_size));
            }
        } else {
            check_manifest_key(&self.manifest_key)?;
            validate_lower_hex64(&self.manifest_sha256, "manifest_sha256")?;
            if !ALLOWED_CHUNK_SIZES.contains(&self.chunk_size) {
                return Err(bad_chunk_size(self.chunk_size));
            }
        }
        Ok(())
    }
}

fn check_head_format(found: u32) -> Result<(), ManifestError> {
    if found > HEAD_FORMAT_VERSION {
        return Err(ManifestError::FormatTooNew {
            found,
            supported: HEAD_FORMAT_VERSION,
        });
    }
    if found != HEAD_FORMAT_VERSION {
        return Err(ManifestError::Malformed(format!(
            "unsupported head record format {found}: this build reads format {HEAD_FORMAT_VERSION}"
        )));
    }
    Ok(())
}

fn check_epoch(epoch: &str) -> Result<(), ManifestError> {
    let bad = epoch.is_empty()
        || epoch.len() > MAX_EPOCH_LEN
        || epoch.chars().any(|c| c.is_control() || c.is_whitespace());
    if bad {
        return Err(ManifestError::InvalidId {
            what: "epoch",
            value: preview(epoch),
        });
    }
    Ok(())
}

fn check_manifest_key(key: &str) -> Result<(), ManifestError> {
    let bad =
        key.is_empty() || key.len() > MAX_MANIFEST_KEY_LEN || key.chars().any(char::is_control);
    if bad {
        return Err(ManifestError::InvalidId {
            what: "manifest_key",
            value: preview(key),
        });
    }
    Ok(())
}

fn bad_chunk_size(chunk_size: u64) -> ManifestError {
    ManifestError::Malformed(format!(
        "chunk_size {chunk_size} is not one of the allowed profiles ({ALLOWED_CHUNK_SIZES:?})"
    ))
}
