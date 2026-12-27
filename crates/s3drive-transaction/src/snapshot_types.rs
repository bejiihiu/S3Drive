//! The snapshot-shaped records: the immutable file snapshot and the signed
//! catalog snapshot envelope with what a restore reads from it.

use s3drive_catalog::pool::control::MacKey;
use s3drive_manifest::FileRef;
use serde::{Deserialize, Serialize};

use crate::MAX_SNAPSHOT_BYTES;
use crate::errors::{ControlError, preview};
use crate::records::JournalRecord;
use crate::validate::{
    check_format, corrupt, is_lower_hex64, parse_file_ref, probe_format, sha256_hex,
    validate_epoch, validate_id,
};

/// File snapshot record format version written and read by this build.
pub const SNAPSHOT_FORMAT_VERSION: u32 = 1;

/// Catalog snapshot envelope format version written and read by this build.
pub const CATALOG_SNAPSHOT_FORMAT_VERSION: u32 = 1;

/// One file reference a snapshot pins.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotRef {
    /// `blake3(file_key)` name of the file.
    pub file_ref: FileRef,
    /// Generation being kept alive.
    pub generation: u64,
    /// SHA-256 (64 lowercase hex) of that generation's manifest.
    pub manifest_sha256: String,
}

/// The immutable file snapshot record at `<cp>/snapshots/<id>.json`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotRecord {
    /// Format version; this build reads [`SNAPSHOT_FORMAT_VERSION`].
    pub format: u32,
    /// Pool epoch the snapshot was taken in.
    pub epoch: String,
    /// Snapshot id; also names the object key.
    pub id: String,
    /// Operator-visible label.
    pub name: String,
    /// Creation time, milliseconds since the Unix epoch.
    pub created_at_ms: i64,
    /// Pinned generations.
    pub refs: Vec<SnapshotRef>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapshotWire {
    format: u32,
    epoch: String,
    id: String,
    name: String,
    created_at_ms: i64,
    refs: Vec<SnapshotRefWire>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapshotRefWire {
    file_ref: String,
    generation: u64,
    manifest_sha256: String,
}

impl SnapshotRecord {
    /// Check every invariant a snapshot record must hold.
    ///
    /// # Errors
    ///
    /// [`ControlError::FormatTooNew`] / [`ControlError::Corrupt`] for a bad
    /// format, id, name, epoch, reference or duplicate file.
    pub fn validate(&self) -> Result<(), ControlError> {
        check_format("snapshot record", self.format, SNAPSHOT_FORMAT_VERSION)?;
        validate_id("snapshot id", &self.id)?;
        validate_epoch("snapshot epoch", &self.epoch)?;
        if self.name.len() > 1024 || self.name.chars().any(char::is_control) {
            return Err(corrupt(
                "snapshot record",
                "name is over 1024 bytes or carries a control character",
            ));
        }
        let mut seen: Vec<&str> = Vec::with_capacity(self.refs.len());
        for reference in &self.refs {
            if reference.generation == 0 {
                return Err(corrupt("snapshot record", "a reference names generation 0"));
            }
            if !is_lower_hex64(&reference.manifest_sha256) {
                return Err(corrupt(
                    "snapshot record",
                    format!(
                        "manifest_sha256 is not 64 lowercase hex: {:?}",
                        preview(&reference.manifest_sha256)
                    ),
                ));
            }
            let name = reference.file_ref.as_str();
            if seen.contains(&name) {
                return Err(corrupt(
                    "snapshot record",
                    format!("file_ref {} is pinned twice", reference.file_ref),
                ));
            }
            seen.push(name);
        }
        Ok(())
    }

    /// Validate, then encode as compact JSON with a fixed field order.
    ///
    /// # Errors
    ///
    /// Whatever [`SnapshotRecord::validate`] refuses, plus
    /// [`ControlError::TooLarge`] over [`MAX_SNAPSHOT_BYTES`].
    pub fn to_json(&self) -> Result<Vec<u8>, ControlError> {
        self.validate()?;
        let wire = SnapshotWire {
            format: self.format,
            epoch: self.epoch.clone(),
            id: self.id.clone(),
            name: self.name.clone(),
            created_at_ms: self.created_at_ms,
            refs: self
                .refs
                .iter()
                .map(|reference| SnapshotRefWire {
                    file_ref: reference.file_ref.as_str().to_owned(),
                    generation: reference.generation,
                    manifest_sha256: reference.manifest_sha256.clone(),
                })
                .collect(),
        };
        let bytes = serde_json::to_vec(&wire)
            .map_err(|error| corrupt("snapshot record", format!("cannot encode: {error}")))?;
        if bytes.len() > MAX_SNAPSHOT_BYTES {
            return Err(ControlError::TooLarge {
                what: "snapshot record",
                bytes: bytes.len(),
                limit: MAX_SNAPSHOT_BYTES,
            });
        }
        Ok(bytes)
    }

    /// Strict parse of a snapshot record.
    ///
    /// # Errors
    ///
    /// [`ControlError::TooLarge`] over [`MAX_SNAPSHOT_BYTES`],
    /// [`ControlError::FormatTooNew`] for a newer version,
    /// [`ControlError::Corrupt`] for anything off-shape.
    pub fn from_json(bytes: &[u8]) -> Result<Self, ControlError> {
        if bytes.len() > MAX_SNAPSHOT_BYTES {
            return Err(ControlError::TooLarge {
                what: "snapshot record",
                bytes: bytes.len(),
                limit: MAX_SNAPSHOT_BYTES,
            });
        }
        probe_format("snapshot record", bytes, SNAPSHOT_FORMAT_VERSION)?;
        let wire: SnapshotWire = serde_json::from_slice(bytes)
            .map_err(|error| corrupt("snapshot record", format!("cannot parse: {error}")))?;
        let mut refs = Vec::with_capacity(wire.refs.len());
        for reference in wire.refs {
            refs.push(SnapshotRef {
                file_ref: parse_file_ref(&reference.file_ref)?,
                generation: reference.generation,
                manifest_sha256: reference.manifest_sha256,
            });
        }
        let record = Self {
            format: wire.format,
            epoch: wire.epoch,
            id: wire.id,
            name: wire.name,
            created_at_ms: wire.created_at_ms,
            refs,
        };
        record.validate()?;
        Ok(record)
    }
}

/// The signed chunk catalog snapshot envelope at `<cp>/catalog/snapshot.json`.
///
/// `body` is the exact raw JSON bytes the catalog produced; `sha256` is their
/// lowercase hex digest and `mac` binds epoch, seq and that digest under the
/// chain key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogSnapshot {
    /// Format version; this build reads [`CATALOG_SNAPSHOT_FORMAT_VERSION`].
    pub format: u32,
    /// Pool epoch the snapshot was taken in.
    pub epoch: String,
    /// `pool_state.seq` watermark copied as is.
    pub seq: u64,
    /// Lowercase hex SHA-256 of `body`.
    pub sha256: String,
    /// Lowercase hex keyed MAC over domain, epoch, seq and `sha256`.
    pub mac: String,
    /// The raw body bytes, exactly as written.
    pub body: Vec<u8>,
}

/// Domain string the catalog snapshot MAC is keyed with.
pub(crate) const CATALOG_SNAPSHOT_MAC_DOMAIN: &[u8] = b"s3drive chunk catalog snapshot v1";

/// The keyed MAC over one catalog snapshot envelope: domain, epoch, seq and
/// the body's sha256 hex, all under the control chain key.
pub(crate) fn catalog_snapshot_mac(key: &MacKey, epoch: &str, seq: u64, sha256: &str) -> String {
    key.mac(&[
        CATALOG_SNAPSHOT_MAC_DOMAIN,
        epoch.as_bytes(),
        &seq.to_be_bytes(),
        sha256.as_bytes(),
    ])
}

impl CatalogSnapshot {
    /// Seal `body` as the signed catalog snapshot envelope for `epoch` at
    /// `seq` under `key`.
    ///
    /// The body must be one compact JSON object without surrounding whitespace:
    /// its exact bytes go into the envelope and `sha256` covers them, so a read
    /// verifies what was written. The MAC is
    /// `keyed_hash(key, "s3drive chunk catalog snapshot v1" || epoch || seq_be
    /// || sha256_hex)`. This is the one place the envelope's digest and MAC are
    /// computed; the control plane's writer and a local snapshot both call it.
    ///
    /// # Errors
    ///
    /// [`ControlError::Corrupt`] for a body that is not UTF-8, not JSON, not
    /// one compact JSON object, or carries surrounding whitespace.
    pub fn seal(key: &MacKey, epoch: &str, seq: u64, body: &[u8]) -> Result<Self, ControlError> {
        let text = std::str::from_utf8(body)
            .map_err(|error| corrupt("catalog snapshot body", format!("not UTF-8: {error}")))?;
        let raw = serde_json::value::RawValue::from_string(text.to_owned())
            .map_err(|error| corrupt("catalog snapshot body", format!("not JSON: {error}")))?;
        if raw.get().as_bytes() != body {
            return Err(corrupt(
                "catalog snapshot body",
                "the body must be one compact JSON object without surrounding whitespace",
            ));
        }
        let trimmed = raw.get().as_bytes();
        if trimmed.first() != Some(&b'{') || trimmed.last() != Some(&b'}') {
            return Err(corrupt(
                "catalog snapshot body",
                "the body must be a JSON object",
            ));
        }
        let sha256 = sha256_hex(trimmed);
        let mac = catalog_snapshot_mac(key, epoch, seq, &sha256);
        Ok(Self {
            format: CATALOG_SNAPSHOT_FORMAT_VERSION,
            epoch: epoch.to_owned(),
            seq,
            sha256,
            mac,
            body: trimmed.to_vec(),
        })
    }
}

/// What a restore reads from the control plane: the verified catalog snapshot
/// and the verified journal records above its watermark.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreReading {
    /// The signed catalog snapshot the restored file is built from.
    pub snapshot: CatalogSnapshot,
    /// Journal records past `snapshot.seq`, oldest first, verified.
    pub records: Vec<JournalRecord>,
}
