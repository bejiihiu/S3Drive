//! The catalog snapshot body: wire rows for every chunk table plus the
//! expectations a body has to pass before replay touches anything.
//!
//! The body is the compact JSON object inside the signed envelope. It carries
//! the six sections (`files`, `generations`, `refs`, `chunks`, `snapshots`,
//! `snapshot_refs`) plus two more: `pieces` and `members`. A restored catalog
//! cannot satisfy the foreign keys of `chunk_pieces` without its members, and
//! without its pieces the cross-check "every referenced chunk has its pieces
//! in `chunk_pieces`" would fail on every non-empty snapshot. Both default to
//! empty on parse so a body with only the six keys still parses (and fails the
//! piece check honestly if it references chunks).
//!
//! By role: this module owns the wire rows and their (de)serialization,
//! `build` reads a live catalog into a body, `validate` checks a parsed body's
//! internal shapes and references, and `provenance` re-derives every piece
//! row's key, digest and endpoint fingerprint.

use serde::{Deserialize, Serialize};

use crate::errors::TxnError;

mod build;
mod provenance;
mod validate;

pub(crate) use build::build_body;
pub(crate) use provenance::validate_piece_provenance;
pub(crate) use validate::validate_body;

/// One `members` row as the snapshot body carries it.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MemberWire {
    pub id: String,
    pub provider: String,
    pub endpoint: String,
    pub region: String,
    pub bucket: String,
    pub prefix: String,
    pub mode: String,
    pub weight: i64,
    pub capacity_limit: Option<i64>,
    pub failure_domain: String,
    pub health: String,
    pub lifecycle: String,
    pub health_at_ms: Option<i64>,
    pub added_at_ms: i64,
    pub detached_at_ms: Option<i64>,
}

/// One `chunks` row; `block_digests` travels base64.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ChunkWire {
    pub id: String,
    pub size: i64,
    pub checksum: String,
    pub encoding: String,
    pub copies: i64,
    pub block_size: i64,
    pub block_digests: String,
    pub ready: bool,
    pub created_at_ms: i64,
}

/// One `chunk_files` row.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FileWire {
    pub file_key: String,
    pub file_ref: String,
    pub generation: i64,
    pub size: i64,
    pub chunk_size: i64,
    pub manifest_sha256: Option<String>,
    pub head_etag: Option<String>,
    pub state: String,
    pub created_at_ms: i64,
    pub modified_at_ms: i64,
    pub deleted_at_ms: Option<i64>,
}

/// One `chunk_generations` row.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct GenerationWire {
    pub file_key: String,
    pub generation: i64,
    pub manifest_key: String,
    pub manifest_sha256: String,
    pub size: i64,
    pub chunk_size: i64,
    pub chunk_count: i64,
    pub parent_generation: Option<i64>,
    pub created_at_ms: i64,
}

/// One `chunk_refs` row.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RefWire {
    pub file_key: String,
    pub generation: i64,
    pub chunk_index: i64,
    pub chunk_id: String,
    pub size: i64,
    pub checksum: String,
    pub encoding: String,
    pub blocks_digest: String,
}

/// One `chunk_pieces` row.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PieceWire {
    pub chunk_id: String,
    pub piece_index: i64,
    pub role: String,
    pub member_id: String,
    pub physical_key: String,
    pub key_digest: String,
    pub endpoint_fingerprint: String,
    pub checksum: String,
    pub member_etag: Option<String>,
    pub member_size: Option<i64>,
    pub state: String,
    pub verified_at_ms: Option<i64>,
    pub written_at_ms: i64,
}

/// One `chunk_snapshots` row.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SnapshotRowWire {
    pub id: String,
    pub name: Option<String>,
    pub state: String,
    pub record_key: String,
    pub created_at_ms: i64,
}

/// One `chunk_snapshot_refs` row.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SnapshotRefWire {
    pub snapshot_id: String,
    pub file_key: String,
    pub generation: i64,
    pub manifest_sha256: String,
}

/// The whole catalog snapshot body.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SnapshotBody {
    pub files: Vec<FileWire>,
    pub generations: Vec<GenerationWire>,
    pub refs: Vec<RefWire>,
    pub chunks: Vec<ChunkWire>,
    #[serde(default)]
    pub pieces: Vec<PieceWire>,
    #[serde(default)]
    pub members: Vec<MemberWire>,
    pub snapshots: Vec<SnapshotRowWire>,
    pub snapshot_refs: Vec<SnapshotRefWire>,
}

/// Parse a snapshot body strictly (unknown fields, missing sections, trailing
/// data are all refused).
pub(crate) fn parse_body(bytes: &[u8]) -> Result<SnapshotBody, TxnError> {
    serde_json::from_slice(bytes).map_err(|error| TxnError::InvalidRequest {
        reason: format!("cannot parse the catalog snapshot body: {error}"),
    })
}

/// Serialize a body compactly.
pub(crate) fn encode_body(body: &SnapshotBody) -> Result<Vec<u8>, TxnError> {
    serde_json::to_vec(body).map_err(|error| TxnError::InvalidRequest {
        reason: format!("cannot encode the catalog snapshot body: {error}"),
    })
}
