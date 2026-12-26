//! The `file-commit` journal payload and the manifest -> catalog ref
//! conversion publish uses (and restore can reuse).

use s3drive_catalog::pool::{
    Checksum as CatalogChecksum, ChunkEncoding as CatalogEncoding, ChunkId as CatalogChunkId,
    NewChunkRef,
};
use s3drive_core::{Checksum, ChecksumAlgorithm};
use s3drive_manifest::{ChunkEncoding, Manifest, ManifestChunk};
use serde::{Deserialize, Serialize};

use crate::MAX_JOURNAL_PAYLOAD_BYTES;
use crate::errors::TxnError;
use crate::validate::check_format;

/// The payload format a `file-commit` journal record carries.
pub const FILE_COMMIT_PAYLOAD_FORMAT: u32 = 1;

/// The payload format a `file-delete` journal record carries.
pub const FILE_DELETE_PAYLOAD_FORMAT: u32 = 1;

/// The compact payload of a `file-commit` journal record.
///
/// The generation row itself; its refs are derivable from the manifest the
/// record names (`manifest_key` + `manifest_sha256`), which restore fetches
/// and sha-verifies anyway. One record per file commit, never per chunk or
/// piece (design §4.3/§5.3.2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileCommitPayload {
    /// Payload format; this build reads [`FILE_COMMIT_PAYLOAD_FORMAT`].
    pub format: u32,
    /// Logical file key.
    pub file_key: String,
    /// `blake3(file_key)` as 64 lowercase hex.
    pub file_ref: String,
    /// Committed generation.
    pub generation: u64,
    /// Generation the commit replaced, absent for generation 1.
    pub parent_generation: Option<u64>,
    /// Control-plane key of the manifest.
    pub manifest_key: String,
    /// SHA-256 of the manifest (64 lowercase hex).
    pub manifest_sha256: String,
    /// Logical file size.
    pub size: u64,
    /// Chunk size profile.
    pub chunk_size: u64,
    /// When the commit happened, ms since the Unix epoch.
    pub committed_at_ms: u64,
}

impl FileCommitPayload {
    /// Check the payload's own invariants.
    ///
    /// # Errors
    ///
    /// [`TxnError::FormatTooNew`] for a newer format,
    /// [`TxnError::InvalidRequest`] for a bad field.
    pub fn validate(&self) -> Result<(), TxnError> {
        if self.format > FILE_COMMIT_PAYLOAD_FORMAT {
            return Err(TxnError::FormatTooNew {
                found: self.format,
                supported: FILE_COMMIT_PAYLOAD_FORMAT,
            });
        }
        check_format(
            "file commit payload",
            self.format,
            FILE_COMMIT_PAYLOAD_FORMAT,
        )?;
        s3drive_catalog::pool::validate_file_key(&self.file_key)?;
        s3drive_catalog::pool::validate_hex64("file_ref", &self.file_ref)?;
        s3drive_catalog::pool::validate_hex64("manifest_sha256", &self.manifest_sha256)?;
        s3drive_catalog::pool::validate_key("manifest_key", &self.manifest_key)?;
        if self.generation == 0 {
            return Err(TxnError::InvalidRequest {
                reason: "a file commit names a committed generation (at least 1)".to_owned(),
            });
        }
        if let Some(parent) = self.parent_generation
            && parent >= self.generation
        {
            return Err(TxnError::InvalidRequest {
                reason: format!(
                    "parent_generation {parent} must be below generation {}",
                    self.generation
                ),
            });
        }
        Ok(())
    }

    /// Encode as compact JSON.
    ///
    /// # Errors
    ///
    /// [`TxnError::InvalidRequest`] when the encoding fails or is over the
    /// journal payload cap.
    pub fn to_json(&self) -> Result<Vec<u8>, TxnError> {
        self.validate()?;
        let bytes = serde_json::to_vec(self).map_err(|error| TxnError::InvalidRequest {
            reason: format!("cannot encode the file commit payload: {error}"),
        })?;
        if bytes.len() > MAX_JOURNAL_PAYLOAD_BYTES {
            return Err(TxnError::InvalidRequest {
                reason: format!(
                    "the file commit payload is {} bytes, over the {MAX_JOURNAL_PAYLOAD_BYTES}-byte journal cap",
                    bytes.len()
                ),
            });
        }
        Ok(bytes)
    }

    /// Strict parse of a `file-commit` journal payload.
    ///
    /// # Errors
    ///
    /// [`TxnError::InvalidRequest`] over the payload cap or for a bad shape,
    /// plus whatever [`FileCommitPayload::validate`] refuses.
    pub fn from_json(bytes: &[u8]) -> Result<Self, TxnError> {
        if bytes.len() > MAX_JOURNAL_PAYLOAD_BYTES {
            return Err(TxnError::InvalidRequest {
                reason: format!(
                    "the file commit payload is {} bytes, over the {MAX_JOURNAL_PAYLOAD_BYTES}-byte journal cap",
                    bytes.len()
                ),
            });
        }
        let payload: Self =
            serde_json::from_slice(bytes).map_err(|error| TxnError::InvalidRequest {
                reason: format!("cannot parse the file commit payload: {error}"),
            })?;
        payload.validate()?;
        Ok(payload)
    }
}

/// The compact payload of a `file-delete` journal record: the tombstone a
/// delete transaction committed (design §4.3, §5.3.2 Delete).
///
/// The delete commit has no manifest of its own; `manifest_sha256` is the last
/// live manifest the tombstone row keeps so the delete revision
/// `c<generation>-<sha16>` stays computable.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileDeletePayload {
    /// Payload format; this build reads [`FILE_DELETE_PAYLOAD_FORMAT`].
    pub format: u32,
    /// Logical file key.
    pub file_key: String,
    /// `blake3(file_key)` as 64 lowercase hex.
    pub file_ref: String,
    /// Tombstone generation (`base_generation + 1`).
    pub generation: u64,
    /// Generation the delete replaced.
    pub base_generation: u64,
    /// SHA-256 of the last live manifest, when the file had one.
    pub manifest_sha256: Option<String>,
    /// Logical file size at the delete.
    pub size: u64,
    /// Chunk size profile the file was written with.
    pub chunk_size: u64,
    /// When the tombstone was written, ms since the Unix epoch.
    pub deleted_at_ms: u64,
}

impl FileDeletePayload {
    /// Check the payload's own invariants.
    ///
    /// # Errors
    ///
    /// [`TxnError::FormatTooNew`] for a newer format, [`TxnError::InvalidRequest`]
    /// for a bad field.
    pub fn validate(&self) -> Result<(), TxnError> {
        if self.format > FILE_DELETE_PAYLOAD_FORMAT {
            return Err(TxnError::FormatTooNew {
                found: self.format,
                supported: FILE_DELETE_PAYLOAD_FORMAT,
            });
        }
        check_format(
            "file delete payload",
            self.format,
            FILE_DELETE_PAYLOAD_FORMAT,
        )?;
        s3drive_catalog::pool::validate_file_key(&self.file_key)?;
        s3drive_catalog::pool::validate_hex64("file_ref", &self.file_ref)?;
        if let Some(sha) = &self.manifest_sha256 {
            s3drive_catalog::pool::validate_hex64("manifest_sha256", sha)?;
        }
        if self.generation == 0 {
            return Err(TxnError::InvalidRequest {
                reason: "a file delete names a committed generation (at least 1)".to_owned(),
            });
        }
        if self.base_generation.checked_add(1) != Some(self.generation) {
            return Err(TxnError::InvalidRequest {
                reason: format!(
                    "generation {} is not base_generation {} + 1",
                    self.generation, self.base_generation
                ),
            });
        }
        if self.chunk_size == 0 {
            return Err(TxnError::InvalidRequest {
                reason: "chunk_size is zero".to_owned(),
            });
        }
        Ok(())
    }

    /// Encode as compact JSON.
    ///
    /// # Errors
    ///
    /// [`TxnError::InvalidRequest`] when the encoding fails or is over the
    /// journal payload cap.
    pub fn to_json(&self) -> Result<Vec<u8>, TxnError> {
        self.validate()?;
        let bytes = serde_json::to_vec(self).map_err(|error| TxnError::InvalidRequest {
            reason: format!("cannot encode the file delete payload: {error}"),
        })?;
        if bytes.len() > MAX_JOURNAL_PAYLOAD_BYTES {
            return Err(TxnError::InvalidRequest {
                reason: format!(
                    "the file delete payload is {} bytes, over the {MAX_JOURNAL_PAYLOAD_BYTES}-byte journal cap",
                    bytes.len()
                ),
            });
        }
        Ok(bytes)
    }

    /// Strict parse of a `file-delete` journal payload.
    ///
    /// # Errors
    ///
    /// [`TxnError::InvalidRequest`] over the payload cap or for a bad shape,
    /// plus whatever [`FileDeletePayload::validate`] refuses.
    pub fn from_json(bytes: &[u8]) -> Result<Self, TxnError> {
        if bytes.len() > MAX_JOURNAL_PAYLOAD_BYTES {
            return Err(TxnError::InvalidRequest {
                reason: format!(
                    "the file delete payload is {} bytes, over the {MAX_JOURNAL_PAYLOAD_BYTES}-byte journal cap",
                    bytes.len()
                ),
            });
        }
        let payload: Self =
            serde_json::from_slice(bytes).map_err(|error| TxnError::InvalidRequest {
                reason: format!("cannot parse the file delete payload: {error}"),
            })?;
        payload.validate()?;
        Ok(payload)
    }
}

/// The payload format a `snapshot-created` journal record carries.
pub const SNAPSHOT_CREATED_PAYLOAD_FORMAT: u32 = 1;

/// The payload format a `snapshot-deleted` journal record carries.
pub const SNAPSHOT_DELETED_PAYLOAD_FORMAT: u32 = 1;

/// One generation a snapshot pins, as the journal payload spells it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotCreatedRef {
    /// Logical file key the generation belongs to.
    pub file_key: String,
    /// Pinned generation (at least 1).
    pub generation: u64,
    /// SHA-256 of that generation's manifest.
    pub manifest_sha256: String,
}

/// The compact payload of a `snapshot-created` journal record: the snapshot row
/// and all of its refs, so a restore replays the pin without the catalog
/// snapshot having seen it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotCreatedPayload {
    /// Payload format; this build reads [`SNAPSHOT_CREATED_PAYLOAD_FORMAT`].
    pub format: u32,
    /// Snapshot id (also the control record's key).
    pub id: String,
    /// Operator-visible name.
    pub name: String,
    /// Control-plane key of the immutable snapshot record.
    pub record_key: String,
    /// When the snapshot was created, ms since the Unix epoch.
    pub created_at_ms: u64,
    /// Pinned generations, one per file.
    pub refs: Vec<SnapshotCreatedRef>,
}

impl SnapshotCreatedPayload {
    /// Check the payload's own invariants.
    ///
    /// # Errors
    ///
    /// [`TxnError::FormatTooNew`] for a newer format,
    /// [`TxnError::InvalidRequest`] for a bad field.
    pub fn validate(&self) -> Result<(), TxnError> {
        check_format(
            "snapshot created payload",
            self.format,
            SNAPSHOT_CREATED_PAYLOAD_FORMAT,
        )?;
        s3drive_catalog::pool::validate_key("snapshot id", &self.id)?;
        s3drive_catalog::pool::validate_key("snapshot name", &self.name)?;
        s3drive_catalog::pool::validate_key("record key", &self.record_key)?;
        for reference in &self.refs {
            s3drive_catalog::pool::validate_file_key(&reference.file_key)?;
            s3drive_catalog::pool::validate_hex64("manifest_sha256", &reference.manifest_sha256)?;
            if reference.generation == 0 {
                return Err(TxnError::InvalidRequest {
                    reason: "a snapshot ref names generation 0".to_owned(),
                });
            }
        }
        Ok(())
    }

    /// Encode as compact JSON.
    ///
    /// # Errors
    ///
    /// [`TxnError::InvalidRequest`] when encoding fails or the payload is over
    /// the journal payload cap.
    pub fn to_json(&self) -> Result<Vec<u8>, TxnError> {
        self.validate()?;
        let bytes = serde_json::to_vec(self).map_err(|error| TxnError::InvalidRequest {
            reason: format!("cannot encode the snapshot created payload: {error}"),
        })?;
        if bytes.len() > MAX_JOURNAL_PAYLOAD_BYTES {
            return Err(TxnError::InvalidRequest {
                reason: format!(
                    "the snapshot created payload is {} bytes, over the \
                     {MAX_JOURNAL_PAYLOAD_BYTES}-byte journal cap",
                    bytes.len()
                ),
            });
        }
        Ok(bytes)
    }

    /// Strict parse of a `snapshot-created` journal payload.
    ///
    /// # Errors
    ///
    /// [`TxnError::InvalidRequest`] over the payload cap or for a bad shape,
    /// plus whatever [`SnapshotCreatedPayload::validate`] refuses.
    pub fn from_json(bytes: &[u8]) -> Result<Self, TxnError> {
        if bytes.len() > MAX_JOURNAL_PAYLOAD_BYTES {
            return Err(TxnError::InvalidRequest {
                reason: format!(
                    "the snapshot created payload is {} bytes, over the \
                     {MAX_JOURNAL_PAYLOAD_BYTES}-byte journal cap",
                    bytes.len()
                ),
            });
        }
        let payload: Self =
            serde_json::from_slice(bytes).map_err(|error| TxnError::InvalidRequest {
                reason: format!("cannot parse the snapshot created payload: {error}"),
            })?;
        payload.validate()?;
        Ok(payload)
    }
}

/// The compact payload of a `snapshot-deleted` journal record: the snapshot id
/// whose pin was dropped.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotDeletedPayload {
    /// Payload format; this build reads [`SNAPSHOT_DELETED_PAYLOAD_FORMAT`].
    pub format: u32,
    /// Snapshot id that was dropped.
    pub id: String,
}

impl SnapshotDeletedPayload {
    /// Check the payload's own invariants.
    ///
    /// # Errors
    ///
    /// [`TxnError::FormatTooNew`] for a newer format,
    /// [`TxnError::InvalidRequest`] for a bad field.
    pub fn validate(&self) -> Result<(), TxnError> {
        check_format(
            "snapshot deleted payload",
            self.format,
            SNAPSHOT_DELETED_PAYLOAD_FORMAT,
        )?;
        s3drive_catalog::pool::validate_key("snapshot id", &self.id)?;
        Ok(())
    }

    /// Encode as compact JSON.
    ///
    /// # Errors
    ///
    /// [`TxnError::InvalidRequest`] when encoding fails or the payload is over
    /// the journal payload cap.
    pub fn to_json(&self) -> Result<Vec<u8>, TxnError> {
        self.validate()?;
        let bytes = serde_json::to_vec(self).map_err(|error| TxnError::InvalidRequest {
            reason: format!("cannot encode the snapshot deleted payload: {error}"),
        })?;
        if bytes.len() > MAX_JOURNAL_PAYLOAD_BYTES {
            return Err(TxnError::InvalidRequest {
                reason: format!(
                    "the snapshot deleted payload is {} bytes, over the \
                     {MAX_JOURNAL_PAYLOAD_BYTES}-byte journal cap",
                    bytes.len()
                ),
            });
        }
        Ok(bytes)
    }

    /// Strict parse of a `snapshot-deleted` journal payload.
    ///
    /// # Errors
    ///
    /// [`TxnError::InvalidRequest`] over the payload cap or for a bad shape,
    /// plus whatever [`SnapshotDeletedPayload::validate`] refuses.
    pub fn from_json(bytes: &[u8]) -> Result<Self, TxnError> {
        if bytes.len() > MAX_JOURNAL_PAYLOAD_BYTES {
            return Err(TxnError::InvalidRequest {
                reason: format!(
                    "the snapshot deleted payload is {} bytes, over the \
                     {MAX_JOURNAL_PAYLOAD_BYTES}-byte journal cap",
                    bytes.len()
                ),
            });
        }
        let payload: Self =
            serde_json::from_slice(bytes).map_err(|error| TxnError::InvalidRequest {
                reason: format!("cannot parse the snapshot deleted payload: {error}"),
            })?;
        payload.validate()?;
        Ok(payload)
    }
}

/// Build the catalog refs of a manifest: closed ids re-parsed as the
/// catalog's own, SHA-256 digests in the catalog's wire form, the block-digest
/// anchor in hex.
///
/// # Errors
///
/// [`TxnError::Catalog`] when a manifest id or digest cannot be converted
/// (the manifest already validated, so this is a shape mismatch between the
/// two vocabularies) and [`TxnError::InvalidRequest`] for a non-SHA-256
/// checksum tag.
pub fn refs_from_manifest(manifest: &Manifest) -> Result<Vec<NewChunkRef>, TxnError> {
    manifest
        .chunks
        .iter()
        .map(new_chunk_ref)
        .collect::<Result<Vec<_>, _>>()
}

fn new_chunk_ref(chunk: &ManifestChunk) -> Result<NewChunkRef, TxnError> {
    let checksum = manifest_checksum(chunk)?;
    Ok(NewChunkRef {
        chunk_index: chunk.index,
        chunk_id: CatalogChunkId::parse(&chunk.id.to_hex())?,
        size: u64::from(chunk.size),
        checksum,
        encoding: catalog_encoding(chunk.encoding),
        blocks_digest: chunk.blocks_digest.to_hex(),
    })
}

fn manifest_checksum(chunk: &ManifestChunk) -> Result<CatalogChecksum, TxnError> {
    let core = Checksum::from_digest(ChecksumAlgorithm::Sha256, &chunk.checksum.bytes).map_err(
        |error| TxnError::InvalidRequest {
            reason: format!("chunk {} checksum is unusable: {error}", chunk.index),
        },
    )?;
    Ok(CatalogChecksum::from_core(&core))
}

fn catalog_encoding(encoding: ChunkEncoding) -> CatalogEncoding {
    match encoding {
        ChunkEncoding::Raw => CatalogEncoding::Raw,
        ChunkEncoding::Ec42 => CatalogEncoding::Ec42,
    }
}

#[cfg(test)]
mod snapshot_payload_tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn snapshot_payloads_round_trip_and_refuse_bad_values() {
        let created = SnapshotCreatedPayload {
            format: SNAPSHOT_CREATED_PAYLOAD_FORMAT,
            id: "01900000-0000-4000-8000-000000000001".to_owned(),
            name: "pin".to_owned(),
            record_key: ".s3drive/chunks/snapshots/01900000-0000-4000-8000-000000000001.json"
                .to_owned(),
            created_at_ms: 10,
            refs: vec![SnapshotCreatedRef {
                file_key: "s3drive/data/a".to_owned(),
                generation: 1,
                manifest_sha256: "a".repeat(64),
            }],
        };
        let bytes = created.to_json().unwrap();
        assert_eq!(SnapshotCreatedPayload::from_json(&bytes).unwrap(), created);
        let mut bad = created.clone();
        bad.refs[0].generation = 0;
        assert!(bad.to_json().is_err(), "generation 0 is refused");
        let deleted = SnapshotDeletedPayload {
            format: SNAPSHOT_DELETED_PAYLOAD_FORMAT,
            id: created.id.clone(),
        };
        let bytes = deleted.to_json().unwrap();
        assert_eq!(SnapshotDeletedPayload::from_json(&bytes).unwrap(), deleted);
    }
}
