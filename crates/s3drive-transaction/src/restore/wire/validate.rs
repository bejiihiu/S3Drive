//! Internal shape and reference checks on a parsed snapshot body, before replay.

use s3drive_catalog::pool::model::{
    Checksum, ChunkId, FileRef, validate_file_key, validate_hex64, validate_key, validate_member_id,
};

use super::SnapshotBody;
use super::{ChunkWire, FileWire, GenerationWire};
use crate::errors::TxnError;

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

/// Is this generation kept complete by a live file's current generation or an
/// active snapshot pin? Only such generations must list every manifest ref: GC
/// may prune the refs of an unreachable chunk from older/tombstoned/deleting
/// generations.
fn generation_is_pinned(body: &SnapshotBody, file_key: &str, generation: i64) -> bool {
    let Ok(generation) = u64::try_from(generation) else {
        return false;
    };
    s3drive_catalog::pool::snapshots::generation_is_pinned(
        file_key,
        generation,
        body.files
            .iter()
            .filter(|file| file.state == "live")
            .filter_map(|file| {
                u64::try_from(file.generation)
                    .ok()
                    .map(|current| (file.file_key.as_str(), current))
            }),
        body.snapshots
            .iter()
            .filter(|snapshot| snapshot.state == "active")
            .flat_map(|snapshot| {
                body.snapshot_refs
                    .iter()
                    .filter(move |reference| reference.snapshot_id == snapshot.id)
            })
            .filter_map(|reference| {
                u64::try_from(reference.generation)
                    .ok()
                    .map(|pinned| (reference.file_key.as_str(), pinned))
            }),
    )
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
