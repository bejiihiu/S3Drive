//! The catalog snapshot body: wire rows for every chunk table plus the
//! expectations a body has to pass before replay touches anything.
//!
//! The body is the compact JSON object design §4.6 puts inside the signed
//! envelope. It carries the six sections named there (`files`, `generations`,
//! `refs`, `chunks`, `snapshots`, `snapshot_refs`) plus two the design did not
//! name: `pieces` and `members`. A restored catalog cannot satisfy the foreign
//! keys of `chunk_pieces` without its members, and without its pieces the
//! cross-check "every referenced chunk has its pieces in `chunk_pieces`" would
//! fail on every non-empty snapshot. Both default to empty on parse so a body
//! with only the design's six keys still parses (and fails the piece check
//! honestly if it references chunks).

use s3drive_catalog::pool::model::{
    Checksum, ChunkId, FileRef, canonical_piece_key, validate_file_key, validate_hex64,
    validate_key, validate_member_id,
};
use s3drive_core::encoding::base64_encode;
use serde::{Deserialize, Serialize};

use crate::errors::TxnError;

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

/// One `chunks` row; `block_digests` travels base64 per design §4.6.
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

/// Build the catalog snapshot body from a live catalog.
///
/// The caller writes the signed envelope around these bytes (`write_catalog_snapshot`).
/// Same compact JSON, same field order, every row validated as it is read so a
/// corrupt local row fails the snapshot instead of poisoning the bucket.
pub(crate) fn build_body(
    catalog: &s3drive_catalog::pool::PoolCatalog,
) -> Result<Vec<u8>, TxnError> {
    catalog.read_with(|conn| -> Result<Vec<u8>, TxnError> {
        let mut members = Vec::new();
        {
            let mut st = conn.prepare(
                "SELECT id, provider, endpoint, region, bucket, prefix, mode, weight,
                        capacity_limit, failure_domain, health, lifecycle, health_at_ms,
                        added_at_ms, detached_at_ms
                   FROM members ORDER BY id ASC",
            )?;
            let mut rows = st.query([])?;
            while let Some(row) = rows.next()? {
                members.push(MemberWire {
                    id: row.get(0)?,
                    provider: row.get(1)?,
                    endpoint: row.get(2)?,
                    region: row.get(3)?,
                    bucket: row.get(4)?,
                    prefix: row.get(5)?,
                    mode: row.get(6)?,
                    weight: row.get(7)?,
                    capacity_limit: row.get(8)?,
                    failure_domain: row.get(9)?,
                    health: row.get(10)?,
                    lifecycle: row.get(11)?,
                    health_at_ms: row.get(12)?,
                    added_at_ms: row.get(13)?,
                    detached_at_ms: row.get(14)?,
                });
            }
        }

        let mut chunks = Vec::new();
        {
            let mut st = conn.prepare(
                "SELECT id, size, checksum, encoding, copies, block_size, block_digests, ready,
                        created_at_ms
                   FROM chunks ORDER BY id ASC",
            )?;
            let mut rows = st.query([])?;
            while let Some(row) = rows.next()? {
                let digests: Vec<u8> = row.get(6)?;
                chunks.push(ChunkWire {
                    id: row.get(0)?,
                    size: row.get(1)?,
                    checksum: row.get(2)?,
                    encoding: row.get(3)?,
                    copies: row.get(4)?,
                    block_size: row.get(5)?,
                    block_digests: base64_encode(&digests),
                    ready: row.get(7)?,
                    created_at_ms: row.get(8)?,
                });
            }
        }

        let mut files = Vec::new();
        {
            let mut st = conn.prepare(
                "SELECT file_key, file_ref, generation, size, chunk_size, manifest_sha256,
                        head_etag, state, created_at_ms, modified_at_ms, deleted_at_ms
                   FROM chunk_files ORDER BY file_key ASC",
            )?;
            let mut rows = st.query([])?;
            while let Some(row) = rows.next()? {
                files.push(FileWire {
                    file_key: row.get(0)?,
                    file_ref: row.get(1)?,
                    generation: row.get(2)?,
                    size: row.get(3)?,
                    chunk_size: row.get(4)?,
                    manifest_sha256: row.get(5)?,
                    head_etag: row.get(6)?,
                    state: row.get(7)?,
                    created_at_ms: row.get(8)?,
                    modified_at_ms: row.get(9)?,
                    deleted_at_ms: row.get(10)?,
                });
            }
        }

        let mut generations = Vec::new();
        {
            let mut st = conn.prepare(
                "SELECT file_key, generation, manifest_key, manifest_sha256, size, chunk_size,
                        chunk_count, parent_generation, created_at_ms
                   FROM chunk_generations ORDER BY file_key ASC, generation ASC",
            )?;
            let mut rows = st.query([])?;
            while let Some(row) = rows.next()? {
                generations.push(GenerationWire {
                    file_key: row.get(0)?,
                    generation: row.get(1)?,
                    manifest_key: row.get(2)?,
                    manifest_sha256: row.get(3)?,
                    size: row.get(4)?,
                    chunk_size: row.get(5)?,
                    chunk_count: row.get(6)?,
                    parent_generation: row.get(7)?,
                    created_at_ms: row.get(8)?,
                });
            }
        }

        let mut refs = Vec::new();
        {
            let mut st = conn.prepare(
                "SELECT file_key, generation, chunk_index, chunk_id, size, checksum, encoding,
                        blocks_digest
                   FROM chunk_refs ORDER BY file_key ASC, generation ASC, chunk_index ASC",
            )?;
            let mut rows = st.query([])?;
            while let Some(row) = rows.next()? {
                refs.push(RefWire {
                    file_key: row.get(0)?,
                    generation: row.get(1)?,
                    chunk_index: row.get(2)?,
                    chunk_id: row.get(3)?,
                    size: row.get(4)?,
                    checksum: row.get(5)?,
                    encoding: row.get(6)?,
                    blocks_digest: row.get(7)?,
                });
            }
        }

        let mut pieces = Vec::new();
        {
            let mut st = conn.prepare(
                "SELECT chunk_id, piece_index, role, member_id, physical_key, key_digest,
                        endpoint_fingerprint, checksum, member_etag, member_size, state,
                        verified_at_ms, written_at_ms
                   FROM chunk_pieces ORDER BY chunk_id ASC, piece_index ASC, member_id ASC",
            )?;
            let mut rows = st.query([])?;
            while let Some(row) = rows.next()? {
                pieces.push(PieceWire {
                    chunk_id: row.get(0)?,
                    piece_index: row.get(1)?,
                    role: row.get(2)?,
                    member_id: row.get(3)?,
                    physical_key: row.get(4)?,
                    key_digest: row.get(5)?,
                    endpoint_fingerprint: row.get(6)?,
                    checksum: row.get(7)?,
                    member_etag: row.get(8)?,
                    member_size: row.get(9)?,
                    state: row.get(10)?,
                    verified_at_ms: row.get(11)?,
                    written_at_ms: row.get(12)?,
                });
            }
        }

        let mut snapshots = Vec::new();
        {
            let mut st = conn.prepare(
                "SELECT id, name, state, record_key, created_at_ms
                   FROM chunk_snapshots ORDER BY id ASC",
            )?;
            let mut rows = st.query([])?;
            while let Some(row) = rows.next()? {
                snapshots.push(SnapshotRowWire {
                    id: row.get(0)?,
                    name: row.get(1)?,
                    state: row.get(2)?,
                    record_key: row.get(3)?,
                    created_at_ms: row.get(4)?,
                });
            }
        }

        let mut snapshot_refs = Vec::new();
        {
            let mut st = conn.prepare(
                "SELECT snapshot_id, file_key, generation, manifest_sha256
                   FROM chunk_snapshot_refs ORDER BY snapshot_id ASC, file_key ASC",
            )?;
            let mut rows = st.query([])?;
            while let Some(row) = rows.next()? {
                snapshot_refs.push(SnapshotRefWire {
                    snapshot_id: row.get(0)?,
                    file_key: row.get(1)?,
                    generation: row.get(2)?,
                    manifest_sha256: row.get(3)?,
                });
            }
        }

        let body = SnapshotBody {
            files,
            generations,
            refs,
            chunks,
            pieces,
            members,
            snapshots,
            snapshot_refs,
        };
        encode_body(&body)
    })
}

/// Validate a parsed body's internal shapes and references before replay.
///
/// Cross-checks that need the bucket (manifest sha, anchor values, live chunks
/// having pieces) run after replay in `verify`.
pub(crate) fn validate_body(body: &SnapshotBody) -> Result<(), TxnError> {
    let bad = |what: &str, detail: String| TxnError::SnapshotDisagrees {
        what: what.to_owned(),
        detail,
    };

    // members: unique ids, known spellings
    let mut member_ids: Vec<&str> = Vec::new();
    for m in &body.members {
        validate_member_id(&m.id)?;
        if m.mode != "managed" && m.mode != "import" {
            return Err(bad(
                "members",
                format!("member {} has mode {:?}", m.id, m.mode),
            ));
        }
        if member_ids.contains(&m.id.as_str()) {
            return Err(bad("members", format!("member {} is listed twice", m.id)));
        }
        member_ids.push(&m.id);
    }

    // chunks: closed ids, checksums, encodings, digest list length
    let mut chunk_map: Vec<(&str, &ChunkWire)> = Vec::new();
    for chunk in &body.chunks {
        let id = ChunkId::parse(&chunk.id)?;
        Checksum::parse(&chunk.checksum)?;
        check_encoding(&chunk.encoding)?;
        if chunk.size <= 0 || chunk.copies < 1 || chunk.copies > 2 {
            return Err(bad(
                "chunks",
                format!("chunk {id} has size {} copies {}", chunk.size, chunk.copies),
            ));
        }
        if chunk.block_size != i64::from(s3drive_catalog::pool::CHUNK_BLOCK_SIZE) {
            return Err(bad(
                "chunks",
                format!("chunk {id} has block_size {}", chunk.block_size),
            ));
        }
        let digests = s3drive_core::encoding::base64_decode(&chunk.block_digests)
            .map_err(|error| bad("chunks", format!("chunk {id} block_digests: {error}")))?;
        let expected = (chunk.size + chunk.block_size - 1) / chunk.block_size * 32;
        if digests.len() as i64 != expected {
            return Err(bad(
                "chunks",
                format!(
                    "chunk {id} has {} digest bytes, expected {expected}",
                    digests.len()
                ),
            ));
        }
        if chunk_map.iter().any(|(seen, _)| *seen == chunk.id.as_str()) {
            return Err(bad("chunks", format!("chunk {id} is listed twice")));
        }
        chunk_map.push((&chunk.id, chunk));
    }

    // files: id shapes, file_ref == blake3(file_key), unique keys
    let mut file_refs: Vec<(&str, &FileWire)> = Vec::new();
    for file in &body.files {
        validate_file_key(&file.file_key)?;
        let file_ref = FileRef::parse(&file.file_ref)?;
        let derived = s3drive_manifest::FileRef::of_key(&file.file_key);
        if derived.as_str() != file_ref.as_str() {
            return Err(bad(
                "files",
                format!(
                    "file {} carries a foreign file_ref {}",
                    file.file_key, file_ref
                ),
            ));
        }
        if let Some(sha) = &file.manifest_sha256 {
            validate_hex64("manifest_sha256", sha)?;
        }
        if file.state != "live" && file.state != "deleted" {
            return Err(bad(
                "files",
                format!("file {} has state {:?}", file.file_key, file.state),
            ));
        }
        if file_refs
            .iter()
            .any(|(seen, _)| *seen == file.file_key.as_str())
        {
            return Err(bad(
                "files",
                format!("file {} is listed twice", file.file_key),
            ));
        }
        file_refs.push((&file.file_key, file));
    }

    // generations: existing file, sha, parent < generation
    let mut generation_keys: Vec<(&str, i64, &GenerationWire)> = Vec::new();
    for generation in &body.generations {
        let file_ref = file_refs
            .iter()
            .find(|(key, _)| *key == generation.file_key.as_str())
            .map(|(_, file)| file.file_ref.as_str())
            .ok_or_else(|| {
                bad(
                    "generations",
                    format!("file {} is not in the snapshot", generation.file_key),
                )
            })?;
        let _ = file_ref;
        validate_file_key(&generation.file_key)?;
        validate_hex64("manifest_sha256", &generation.manifest_sha256)?;
        validate_key("manifest_key", &generation.manifest_key)?;
        if generation.generation < 1 || generation.chunk_size <= 0 || generation.chunk_count < 0 {
            return Err(bad(
                "generations",
                format!(
                    "file {} has an unusable generation row",
                    generation.file_key
                ),
            ));
        }
        if generation
            .parent_generation
            .is_some_and(|parent| parent >= generation.generation)
        {
            return Err(bad(
                "generations",
                format!(
                    "file {} generation {} has parent >= itself",
                    generation.file_key, generation.generation
                ),
            ));
        }
        if generation_keys.iter().any(|(key, numbered, _)| {
            *key == generation.file_key.as_str() && *numbered == generation.generation
        }) {
            return Err(bad(
                "generations",
                format!(
                    "file {} generation {} is listed twice",
                    generation.file_key, generation.generation
                ),
            ));
        }
        generation_keys.push((&generation.file_key, generation.generation, generation));
    }

    // refs: existing generation + chunk, dense indices per generation
    let mut ref_layout: Vec<(&str, i64, i64)> = Vec::new();
    for reference in &body.refs {
        let Some((_, _, generation)) = generation_keys.iter().find(|(key, numbered, _)| {
            *key == reference.file_key.as_str() && *numbered == reference.generation
        }) else {
            return Err(bad(
                "refs",
                format!(
                    "{}@{}.{} has no generation row",
                    reference.file_key, reference.generation, reference.chunk_index
                ),
            ));
        };
        if !chunk_map
            .iter()
            .any(|(id, _)| *id == reference.chunk_id.as_str())
        {
            return Err(bad(
                "refs",
                format!(
                    "{}@{}.{} references unknown chunk {}",
                    reference.file_key,
                    reference.generation,
                    reference.chunk_index,
                    reference.chunk_id
                ),
            ));
        }
        Checksum::parse(&reference.checksum)?;
        check_encoding(&reference.encoding)?;
        validate_hex64("blocks_digest", &reference.blocks_digest)?;
        if reference.chunk_index < 0 || reference.size <= 0 {
            return Err(bad(
                "refs",
                format!(
                    "{}@{}.{} has a bad index or size",
                    reference.file_key, reference.generation, reference.chunk_index
                ),
            ));
        }
        if reference.chunk_index >= generation.chunk_count {
            return Err(bad(
                "refs",
                format!(
                    "{}@{}.{} is past the generation's {} chunk(s)",
                    reference.file_key,
                    reference.generation,
                    reference.chunk_index,
                    generation.chunk_count
                ),
            ));
        }
        if ref_layout.iter().any(|(key, numbered, idx)| {
            *key == reference.file_key.as_str()
                && *numbered == reference.generation
                && *idx == reference.chunk_index
        }) {
            return Err(bad(
                "refs",
                format!(
                    "{}@{}.{} is listed twice",
                    reference.file_key, reference.generation, reference.chunk_index
                ),
            ));
        }
        ref_layout.push((
            &reference.file_key,
            reference.generation,
            reference.chunk_index,
        ));
    }
    for (key, generation, _) in &generation_keys {
        let count = ref_layout
            .iter()
            .filter(|(file, numbered, _)| *file == *key && numbered == generation)
            .count() as i64;
        let wire = generation_keys
            .iter()
            .find(|(file, numbered, _)| *file == *key && numbered == generation)
            .map(|(_, _, wire)| *wire)
            .ok_or_else(|| bad("refs", "generation vanished mid-check".to_owned()))?;
        if count > wire.chunk_count
            || (generation_is_pinned(body, key, *generation) && count != wire.chunk_count)
        {
            return Err(bad(
                "refs",
                format!(
                    "{key}@{generation} says {} chunks, {count} refs are listed",
                    wire.chunk_count
                ),
            ));
        }
    }

    // pieces: existing chunk + member, known role/state, index window
    for piece in &body.pieces {
        if !chunk_map
            .iter()
            .any(|(id, _)| *id == piece.chunk_id.as_str())
        {
            return Err(bad(
                "pieces",
                format!("piece names unknown chunk {}", piece.chunk_id),
            ));
        }
        if !member_ids.contains(&piece.member_id.as_str()) {
            return Err(bad(
                "pieces",
                format!(
                    "piece on chunk {} names unknown member {}",
                    piece.chunk_id, piece.member_id
                ),
            ));
        }
        if piece.piece_index < 0 || piece.piece_index > 5 {
            return Err(bad(
                "pieces",
                format!(
                    "chunk {} has piece_index {}",
                    piece.chunk_id, piece.piece_index
                ),
            ));
        }
        check_role(&piece.role)?;
        check_piece_state(&piece.state)?;
        Checksum::parse(&piece.checksum)?;
        validate_key("physical_key", &piece.physical_key)?;
        validate_key("key_digest", &piece.key_digest)?;
        validate_key("endpoint_fingerprint", &piece.endpoint_fingerprint)?;
        if piece.state == "present" && piece.verified_at_ms.is_none() {
            return Err(bad(
                "pieces",
                format!(
                    "chunk {} piece {} on {} is present without verified_at_ms",
                    piece.chunk_id, piece.piece_index, piece.member_id
                ),
            ));
        }
    }

    // snapshots and their refs
    let mut snapshot_ids: Vec<&str> = Vec::new();
    for snapshot in &body.snapshots {
        validate_key("snapshot id", &snapshot.id)?;
        if snapshot.state != "active" && snapshot.state != "deleting" {
            return Err(bad(
                "snapshots",
                format!("snapshot {} has state {:?}", snapshot.id, snapshot.state),
            ));
        }
        if snapshot_ids.contains(&snapshot.id.as_str()) {
            return Err(bad(
                "snapshots",
                format!("snapshot {} is listed twice", snapshot.id),
            ));
        }
        snapshot_ids.push(&snapshot.id);
    }
    for reference in &body.snapshot_refs {
        if !snapshot_ids.contains(&reference.snapshot_id.as_str()) {
            return Err(bad(
                "snapshot_refs",
                format!("snapshot {} is not in the snapshot", reference.snapshot_id),
            ));
        }
        let Some((_, _, generation)) = generation_keys.iter().find(|(key, numbered, _)| {
            *key == reference.file_key.as_str() && *numbered == reference.generation
        }) else {
            return Err(bad(
                "snapshot_refs",
                format!(
                    "snapshot {} pins {}@{} which has no generation row",
                    reference.snapshot_id, reference.file_key, reference.generation
                ),
            ));
        };
        validate_hex64("manifest_sha256", &reference.manifest_sha256)?;
        if generation.manifest_sha256 != reference.manifest_sha256 {
            return Err(bad(
                "snapshot_refs",
                format!(
                    "snapshot {} pins {}@{} with a different manifest sha",
                    reference.snapshot_id, reference.file_key, reference.generation
                ),
            ));
        }
    }

    Ok(())
}

/// Re-derive every piece row's provenance from the snapshot's own chunk and
/// member rows and the pool name the catalog will be opened with. A body whose
/// `physical_key`, `key_digest` or `endpoint_fingerprint` does not match the
/// canonical derivation is refused as a disagreement instead of being replayed
/// into a catalog the strict piece doors would later refuse to read.
///
/// # Errors
///
/// [`TxnError::SnapshotDisagrees`] naming the first piece whose provenance does
/// not derive.
pub(crate) fn validate_piece_provenance(
    body: &SnapshotBody,
    pool_name: &str,
) -> Result<(), TxnError> {
    let bad = |detail: String| TxnError::SnapshotDisagrees {
        what: "pieces".to_owned(),
        detail,
    };
    for piece in &body.pieces {
        let Some(chunk) = body.chunks.iter().find(|chunk| chunk.id == piece.chunk_id) else {
            return Err(bad(format!("piece names unknown chunk {}", piece.chunk_id)));
        };
        let Some(member) = body
            .members
            .iter()
            .find(|member| member.id == piece.member_id)
        else {
            return Err(bad(format!(
                "piece on chunk {} names unknown member {}",
                piece.chunk_id, piece.member_id
            )));
        };
        let piece_index = u8::try_from(piece.piece_index).map_err(|_| {
            bad(format!(
                "chunk {} has piece_index {}",
                piece.chunk_id, piece.piece_index
            ))
        })?;
        let shard = if chunk.encoding == "ec-4-2" {
            Some(piece_index)
        } else {
            None
        };
        let chunk_id = ChunkId::parse(&piece.chunk_id)?;
        let canonical = canonical_piece_key(&chunk_id, shard)
            .map_err(|error| bad(format!("chunk {}: {error}", piece.chunk_id)))?;
        if piece.physical_key != canonical {
            return Err(bad(format!(
                "chunk {} piece on {} names {:?}, not the canonical key {:?}",
                piece.chunk_id, piece.member_id, piece.physical_key, canonical
            )));
        }
        let expected_digest =
            s3drive_pool::piece_key_digest(&member.prefix, pool_name, &piece.chunk_id, shard);
        if piece.key_digest != expected_digest {
            return Err(bad(format!(
                "chunk {} piece on {} carries a key digest that is not the derivation for \
                 member prefix {:?}, pool {pool_name:?}, chunk and shard",
                piece.chunk_id, piece.member_id, member.prefix
            )));
        }
        let expected_fingerprint = s3drive_pool::member_endpoint_fingerprint(
            &member.id,
            &member.endpoint,
            &member.bucket,
            &member.prefix,
        );
        if piece.endpoint_fingerprint != expected_fingerprint {
            return Err(bad(format!(
                "chunk {} piece on {} carries an endpoint fingerprint that is not the \
                 derivation for the member's id, endpoint, bucket and prefix",
                piece.chunk_id, piece.member_id
            )));
        }
    }
    Ok(())
}

/// Is this generation kept complete by a live file's current generation or an
/// active snapshot pin? Only such generations must list every manifest ref: GC
/// may prune the refs of an unreachable chunk from older/tombstoned/deleting
/// generations.
fn generation_is_pinned(body: &SnapshotBody, file_key: &str, generation: i64) -> bool {
    let live_current = body.files.iter().any(|file| {
        file.file_key == file_key && file.state == "live" && file.generation == generation
    });
    if live_current {
        return true;
    }
    body.snapshots.iter().any(|snapshot| {
        snapshot.state == "active"
            && body.snapshot_refs.iter().any(|reference| {
                reference.snapshot_id == snapshot.id
                    && reference.file_key == file_key
                    && reference.generation == generation
            })
    })
}

fn check_encoding(text: &str) -> Result<(), TxnError> {
    match text {
        "raw" | "ec-4-2" => Ok(()),
        other => Err(TxnError::SnapshotDisagrees {
            what: "encoding".to_owned(),
            detail: format!("unknown encoding {other:?}"),
        }),
    }
}

fn check_role(text: &str) -> Result<(), TxnError> {
    match text {
        "primary" | "replica" | "shard" => Ok(()),
        other => Err(TxnError::SnapshotDisagrees {
            what: "piece role".to_owned(),
            detail: format!("unknown piece role {other:?}"),
        }),
    }
}

fn check_piece_state(text: &str) -> Result<(), TxnError> {
    match text {
        "present" | "unverified" | "missing" | "stale" => Ok(()),
        other => Err(TxnError::SnapshotDisagrees {
            what: "piece state".to_owned(),
            detail: format!("unknown piece state {other:?}"),
        }),
    }
}
