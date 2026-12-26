//! Snapshot and GC rows: pinned generations (`chunk_snapshots`,
//! `chunk_snapshot_refs`) and the sweep candidates (`chunk_gc_candidates`).

use rusqlite::Row;

use super::super::vocabulary::{
    ChunkId, SnapshotState, validate_file_key, validate_hex64, validate_key,
};
use super::common::{corrupt, opt_u64_of, u32_of, u64_of};
use crate::pool::Result;
/// One row of `chunk_snapshots`: a named pin over committed generations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotRow {
    /// Snapshot id.
    pub id: String,
    /// Operator-visible name, when one was given.
    pub name: Option<String>,
    /// Active or being deleted.
    pub state: SnapshotState,
    /// Control-plane key of the immutable snapshot record.
    pub record_key: String,
    /// When the snapshot was created, ms since the epoch.
    pub created_at_ms: u64,
}

impl SnapshotRow {
    /// Read one row of `chunk_snapshots`.
    ///
    /// # Errors
    ///
    /// [`crate::pool::CatalogError::CorruptRow`] for an unusable id/name/record key, an
    /// unknown state, or a sign error.
    pub fn from_row(row: &Row<'_>) -> Result<Self> {
        let id: String = row.get("id")?;
        let bad = |reason: String| corrupt("chunk_snapshots", &id, reason);
        validate_key("snapshot id", &id).map_err(|error| bad(error.to_string()))?;
        let name: Option<String> = row.get("name")?;
        if let Some(name) = &name {
            validate_key("snapshot name", name).map_err(|error| bad(error.to_string()))?;
        }
        let state_text: String = row.get("state")?;
        let state = SnapshotState::from_db(&state_text)
            .ok_or_else(|| bad(format!("unknown snapshot state {state_text:?}")))?;
        let record_key: String = row.get("record_key")?;
        validate_key("record key", &record_key).map_err(|error| bad(error.to_string()))?;
        Ok(Self {
            name,
            state,
            record_key,
            created_at_ms: u64_of(
                row.get("created_at_ms")?,
                "chunk_snapshots",
                &id,
                "created_at_ms",
            )?,
            id,
        })
    }
}

/// One row of `chunk_snapshot_refs`: a generation pinned by a snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotRefRow {
    /// The snapshot holding the pin.
    pub snapshot_id: String,
    /// The pinned file.
    pub file_key: String,
    /// The pinned generation.
    pub generation: u64,
    /// SHA-256 of the pinned manifest (lowercase hex).
    pub manifest_sha256: String,
}

impl SnapshotRefRow {
    /// Read one row of `chunk_snapshot_refs`.
    ///
    /// # Errors
    ///
    /// [`crate::pool::CatalogError::CorruptRow`] for an unusable snapshot id/file key, a
    /// generation below 1, a manifest digest that is not 64 lowercase hex, or a
    /// sign error.
    pub fn from_row(row: &Row<'_>) -> Result<Self> {
        let snapshot_id: String = row.get("snapshot_id")?;
        let file_key: String = row.get("file_key")?;
        let generation = u64_of(
            row.get("generation")?,
            "chunk_snapshot_refs",
            &snapshot_id,
            "generation",
        )?;
        let id_text = format!("{snapshot_id}/{file_key}@{generation}");
        let bad = |reason: String| corrupt("chunk_snapshot_refs", &id_text, reason);
        validate_key("snapshot id", &snapshot_id).map_err(|error| bad(error.to_string()))?;
        validate_file_key(&file_key).map_err(|error| bad(error.to_string()))?;
        if generation == 0 {
            return Err(bad("generation must be at least 1".to_owned()));
        }
        let manifest_sha256: String = row.get("manifest_sha256")?;
        validate_hex64("manifest_sha256", &manifest_sha256)
            .map_err(|error| bad(error.to_string()))?;
        Ok(Self {
            snapshot_id,
            file_key,
            generation,
            manifest_sha256,
        })
    }
}

/// One row of `chunk_gc_candidates`: a chunk the mark phase found unreachable
/// and the sweep will delete after the grace period.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcCandidateRow {
    /// The candidate chunk.
    pub chunk_id: ChunkId,
    /// When the chunk was marked, ms since the epoch.
    pub marked_at_ms: u64,
    /// Last time the sweep re-checked reachability, ms since the epoch.
    pub last_check_ms: Option<u64>,
    /// How many sweeps looked at it.
    pub attempts: u32,
    /// Logical size the mark phase estimated for the report.
    pub bytes_estimate: u64,
}

impl GcCandidateRow {
    /// Read one row of `chunk_gc_candidates`.
    ///
    /// # Errors
    ///
    /// [`crate::pool::CatalogError::CorruptRow`] for an unparseable chunk id or a sign
    /// error.
    pub fn from_row(row: &Row<'_>) -> Result<Self> {
        let raw_chunk: String = row.get("chunk_id")?;
        let bad = |reason: String| corrupt("chunk_gc_candidates", &raw_chunk, reason);
        let chunk_id = ChunkId::parse(&raw_chunk).map_err(|error| bad(error.to_string()))?;
        Ok(Self {
            chunk_id,
            marked_at_ms: u64_of(
                row.get("marked_at_ms")?,
                "chunk_gc_candidates",
                &raw_chunk,
                "marked_at_ms",
            )?,
            last_check_ms: opt_u64_of(
                row.get("last_check_ms")?,
                "chunk_gc_candidates",
                &raw_chunk,
                "last_check_ms",
            )?,
            attempts: u32_of(
                row.get("attempts")?,
                "chunk_gc_candidates",
                &raw_chunk,
                "attempts",
            )?,
            bytes_estimate: u64_of(
                row.get("bytes_estimate")?,
                "chunk_gc_candidates",
                &raw_chunk,
                "bytes_estimate",
            )?,
        })
    }
}
