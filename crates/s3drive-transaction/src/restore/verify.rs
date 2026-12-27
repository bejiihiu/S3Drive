//! Cross-checks after replay: every generation's manifest is fetched from the
//! control plane and sha-verified, its refs and block-digest anchors match the
//! restored rows, every chunk a live generation or active snapshot references
//! has its piece rows and its piece objects on the members (HEAD through the
//! caller's adapters), and the heads on the control member agree with the
//! restored file rows (a head ahead of the snapshot means the snapshot was
//! rolled back and the restore is refused).

use std::collections::{BTreeMap, BTreeSet};

use s3drive_catalog::pool::model::{ChunkEncoding, FileState, PieceRole};
use s3drive_catalog::pool::{
    ChunkRefRow, ChunkRow, FileRow, GenerationRow, NewChunkRef, PieceRow, PoolCatalog,
    SnapshotRefRow, file_get, refs_of_generation,
};
use s3drive_core::ObjectKey;
use s3drive_manifest::{FileRef as ManifestFileRef, blocks_digest_anchor};
use s3drive_storage::{HeadRequest, StorageError};
use tokio_util::sync::CancellationToken;

use super::RestoreOptions;
use crate::control::ChunkControlPlane;
use crate::errors::{ControlError, TxnError};
use crate::publish::refs_from_manifest;

/// Everything the restored catalog holds, read once for the cross-checks.
struct Restored {
    files: Vec<FileRow>,
    generations: Vec<GenerationRow>,
    refs: BTreeMap<(String, u64), Vec<ChunkRefRow>>,
    chunks: BTreeMap<String, ChunkRow>,
    pieces: BTreeMap<String, Vec<PieceRow>>,
    members: BTreeSet<String>,
    snapshot_refs: Vec<SnapshotRefRow>,
    active_snapshot_refs: Vec<SnapshotRefRow>,
}

/// Run every cross-check; any disagreement is [`TxnError::SnapshotDisagrees`].
pub(crate) async fn verify_restored(
    catalog: &PoolCatalog,
    plane: &ChunkControlPlane,
    opts: &RestoreOptions,
    cancel: &CancellationToken,
) -> Result<(), TxnError> {
    let restored = collect(catalog)?;
    let disagree = |what: String, detail: String| TxnError::SnapshotDisagrees { what, detail };

    let chunk_ids: BTreeSet<String> = restored.chunks.keys().cloned().collect();
    let mut live_chunks: BTreeSet<String> = BTreeSet::new();
    let mut file_by_ref: BTreeMap<String, FileRow> = BTreeMap::new();
    for file in &restored.files {
        if file.file_ref.as_str() != ManifestFileRef::of_key(&file.file_key).as_str() {
            return Err(disagree(
                format!("file {}", file.file_key),
                "file_ref is not blake3(file_key)".to_owned(),
            ));
        }
        file_by_ref.insert(file.file_ref.as_str().to_owned(), file.clone());
        if file.state == FileState::Live && file.generation > 0 {
            if file.manifest_sha256.is_none() {
                return Err(disagree(
                    format!("file {}", file.file_key),
                    "a live generation names no manifest sha".to_owned(),
                ));
            }
            for reference in restored
                .refs
                .get(&(file.file_key.clone(), file.generation))
                .map(Vec::as_slice)
                .unwrap_or(&[])
            {
                live_chunks.insert(reference.chunk_id.to_string());
            }
        }
    }
    for reference in &restored.active_snapshot_refs {
        if let Some(refs) = restored
            .refs
            .get(&(reference.file_key.clone(), reference.generation))
        {
            for row in refs {
                live_chunks.insert(row.chunk_id.to_string());
            }
        } else {
            return Err(disagree(
                format!("snapshot {} ", reference.snapshot_id),
                format!(
                    "pins {}@{} which has no refs",
                    reference.file_key, reference.generation
                ),
            ));
        }
    }

    // every generation's manifest, refs and digest anchor
    for generation in &restored.generations {
        let Some(file) = restored
            .files
            .iter()
            .find(|file| file.file_key == generation.file_key)
        else {
            return Err(disagree(
                format!(
                    "generation {}@{}",
                    generation.file_key, generation.generation
                ),
                "the file row is missing".to_owned(),
            ));
        };
        let manifest_ref = ManifestFileRef::parse(file.file_ref.as_str())?;
        let expected_key = plane.manifest_key(&manifest_ref, generation.generation);
        if generation.manifest_key != expected_key {
            return Err(disagree(
                format!(
                    "generation {}@{}",
                    generation.file_key, generation.generation
                ),
                format!(
                    "manifest_key {:?} is not the derived key {expected_key:?}",
                    generation.manifest_key
                ),
            ));
        }
        let manifest = match plane
            .get_manifest(
                &manifest_ref,
                generation.generation,
                &generation.manifest_sha256,
                cancel.clone(),
            )
            .await
        {
            Ok(manifest) => manifest,
            Err(
                error @ (ControlError::NotFound { .. }
                | ControlError::Corrupt { .. }
                | ControlError::Manifest(_)
                | ControlError::TooLarge { .. }),
            ) => {
                return Err(disagree(
                    format!(
                        "generation {}@{}",
                        generation.file_key, generation.generation
                    ),
                    format!("manifest check failed: {error}"),
                ));
            }
            Err(error) => return Err(error.into()),
        };
        let what = format!(
            "generation {}@{}",
            generation.file_key, generation.generation
        );
        if manifest.generation != generation.generation
            || manifest.size != generation.size
            || manifest.chunk_size != generation.chunk_size
            || manifest.parent_generation != generation.parent_generation
            || manifest.chunks.len() as u64 != generation.chunk_count
        {
            return Err(disagree(
                what,
                "the manifest disagrees with the generation row (generation/size/chunk_size/parent/count)"
                    .to_owned(),
            ));
        }
        let derived = refs_from_manifest(&manifest)?;
        let stored = restored
            .refs
            .get(&(generation.file_key.clone(), generation.generation))
            .cloned()
            .unwrap_or_default();
        // A live current generation or an active snapshot pin keeps every ref:
        // GC prunes refs only from generations no live file or active snapshot
        // reads (older, tombstoned, deleting), so those may be a subset.
        let pinned = generation_is_pinned(&restored, &generation.file_key, generation.generation);
        if pinned {
            if derived.len() != stored.len() {
                return Err(disagree(
                    what.clone(),
                    format!(
                        "the manifest names {} chunks, the snapshot holds {} refs",
                        derived.len(),
                        stored.len()
                    ),
                ));
            }
            for (index, (want, have)) in derived.iter().zip(stored.iter()).enumerate() {
                if !same_ref(want, have) {
                    return Err(disagree(
                        what.clone(),
                        format!("ref {index} disagrees with the manifest"),
                    ));
                }
            }
        } else {
            for have in &stored {
                let Some(want) = derived
                    .iter()
                    .find(|row| row.chunk_index == have.chunk_index)
                else {
                    return Err(disagree(
                        what.clone(),
                        format!("ref {} is not in the manifest", have.chunk_index),
                    ));
                };
                if !same_ref(want, have) {
                    return Err(disagree(
                        what.clone(),
                        format!("ref {} disagrees with the manifest", have.chunk_index),
                    ));
                }
            }
        }
        for chunk in &manifest.chunks {
            let id = chunk.id.to_hex();
            let Some(row) = restored.chunks.get(&id) else {
                if pinned {
                    return Err(disagree(
                        what.clone(),
                        format!("manifest names chunk {id} which is not in the snapshot"),
                    ));
                }
                continue;
            };
            if row.size != u64::from(chunk.size)
                || row.checksum.to_string() != format_chunk_checksum(chunk)?
                || row.encoding != catalog_encoding(chunk.encoding)
            {
                return Err(disagree(
                    what.clone(),
                    format!("chunk {id} row disagrees with the manifest"),
                ));
            }
            if chunk.blocks_digest != anchor_of(row) {
                return Err(disagree(
                    what.clone(),
                    format!("chunk {id} block digest anchor disagrees with the manifest"),
                ));
            }
        }
    }

    // every referenced chunk has its pieces
    for chunk_id in &live_chunks {
        let Some(row) = restored.chunks.get(chunk_id) else {
            return Err(disagree(
                "pieces".to_owned(),
                format!("referenced chunk {chunk_id} is not in the snapshot"),
            ));
        };
        let _ = chunk_ids.contains(chunk_id);
        let pieces = restored
            .pieces
            .get(chunk_id)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let expected = expected_pieces(row);
        if pieces.len() != expected.len() {
            return Err(disagree(
                "pieces".to_owned(),
                format!(
                    "chunk {chunk_id} has {} piece rows, expected {}",
                    pieces.len(),
                    expected.len()
                ),
            ));
        }
        for (piece_index, role) in expected {
            let Some(piece) = pieces
                .iter()
                .find(|piece| piece.piece_index == piece_index && piece.role == role)
            else {
                return Err(disagree(
                    "pieces".to_owned(),
                    format!("chunk {chunk_id} has no {role:?} piece at index {piece_index}"),
                ));
            };
            if !restored.members.contains(&piece.member_id) {
                return Err(disagree(
                    "pieces".to_owned(),
                    format!(
                        "chunk {chunk_id} piece names unknown member {}",
                        piece.member_id
                    ),
                ));
            }
            if row.encoding == ChunkEncoding::Raw && piece.checksum != row.checksum {
                return Err(disagree(
                    "pieces".to_owned(),
                    format!("chunk {chunk_id} raw piece checksum disagrees with the chunk row"),
                ));
            }
        }
    }

    // every pinned piece object exists on its member with the expected size
    verify_piece_objects(&restored, &live_chunks, opts, cancel).await?;

    // snapshot refs point at restored generations with the same sha
    for reference in &restored.snapshot_refs {
        let Some(generation) = restored.generations.iter().find(|entry| {
            entry.file_key == reference.file_key && entry.generation == reference.generation
        }) else {
            return Err(disagree(
                "snapshot_refs".to_owned(),
                format!(
                    "snapshot {} pins {}@{} which has no generation row",
                    reference.snapshot_id, reference.file_key, reference.generation
                ),
            ));
        };
        if generation.manifest_sha256 != reference.manifest_sha256 {
            return Err(disagree(
                "snapshot_refs".to_owned(),
                format!(
                    "snapshot {} pins {}@{} with a different manifest sha",
                    reference.snapshot_id, reference.file_key, reference.generation
                ),
            ));
        }
    }

    verify_heads(plane, &restored, &file_by_ref, cancel).await
}

/// HEAD every piece object of the pinned chunks on its member: a missing
/// object, a different size or a different etag is a disagreement; an
/// unreachable member is an honest storage refusal, never "exists". A pinned
/// piece whose member has no adapter is a typed "adapters required" refusal.
async fn verify_piece_objects(
    restored: &Restored,
    live_chunks: &BTreeSet<String>,
    opts: &RestoreOptions,
    cancel: &CancellationToken,
) -> Result<(), TxnError> {
    let mut problems: Vec<String> = Vec::new();
    let mut unverified: Vec<String> = Vec::new();
    let mut first_transport: Option<StorageError> = None;
    for chunk_id in live_chunks {
        let (Some(chunk), Some(pieces)) =
            (restored.chunks.get(chunk_id), restored.pieces.get(chunk_id))
        else {
            // reported by the piece-row check before this pass
            continue;
        };
        let expected_size = expected_piece_size(chunk);
        for piece in pieces {
            if cancel.is_cancelled() {
                return Err(ControlError::Cancelled.into());
            }
            let label = format!(
                "chunk {chunk_id} piece {} ({:?}) on member {} at {}",
                piece.piece_index, piece.role, piece.member_id, piece.physical_key
            );
            let Some(store) = opts.members.get(&piece.member_id) else {
                return Err(TxnError::MemberAdaptersRequired {
                    member: piece.member_id.clone(),
                });
            };
            let object_key = ObjectKey::new(piece.physical_key.clone()).map_err(|error| {
                TxnError::SnapshotDisagrees {
                    what: "piece objects".to_owned(),
                    detail: format!("{label}: physical key is unusable: {error}"),
                }
            })?;
            match store
                .head(HeadRequest::new(object_key), cancel.clone())
                .await
            {
                Ok(meta) => {
                    if meta.size != expected_size {
                        problems.push(format!(
                            "{label}: object is {} bytes, expected {expected_size}",
                            meta.size
                        ));
                    }
                    if let (Some(want), Some(have)) =
                        (piece.member_etag.as_deref(), meta.revision.etag.as_ref())
                        && want != have.as_str()
                    {
                        problems.push(format!(
                            "{label}: object etag {have} disagrees with the catalog etag {want}"
                        ));
                    }
                }
                Err(StorageError::NotFound { .. }) => {
                    problems.push(format!("{label}: object is missing"));
                }
                Err(StorageError::Cancelled) if cancel.is_cancelled() => {
                    return Err(ControlError::Cancelled.into());
                }
                Err(error) => {
                    unverified.push(format!("{label}: {error}"));
                    if first_transport.is_none() {
                        first_transport = Some(error);
                    }
                }
            }
        }
    }
    if !problems.is_empty() {
        if !unverified.is_empty() {
            problems.push(format!("could not be verified: {}", unverified.join("; ")));
        }
        return Err(TxnError::SnapshotDisagrees {
            what: "piece objects".to_owned(),
            detail: problems.join("; "),
        });
    }
    if let Some(error) = first_transport {
        return Err(error.into());
    }
    Ok(())
}

/// The size a piece object of `chunk` has on its member: the chunk's own size
/// for a raw chunk, the EC shard size for an `ec-4-2` chunk.
fn expected_piece_size(chunk: &ChunkRow) -> u64 {
    match chunk.encoding {
        ChunkEncoding::Raw => chunk.size,
        ChunkEncoding::Ec42 => u64::from(s3drive_capacity::shard_size_for(chunk.size)),
    }
}

async fn verify_heads(
    plane: &ChunkControlPlane,
    restored: &Restored,
    file_by_ref: &BTreeMap<String, FileRow>,
    cancel: &CancellationToken,
) -> Result<(), TxnError> {
    let prefix = format!("{}/heads/", plane.base_prefix());
    let keys = plane.list_prefix(&prefix, cancel.clone()).await?;
    let mut seen_refs: BTreeSet<String> = BTreeSet::new();
    for key in keys {
        let Some(name) = key
            .strip_prefix(&prefix)
            .and_then(|rest| rest.strip_suffix(".json"))
        else {
            continue;
        };
        let file_ref = ManifestFileRef::parse(name)?;
        let Some((head, _etag)) = plane.read_head(&file_ref, cancel.clone()).await? else {
            continue;
        };
        seen_refs.insert(file_ref.as_str().to_owned());
        let Some(file) = file_by_ref.get(file_ref.as_str()) else {
            return Err(TxnError::SnapshotDisagrees {
                what: "heads".to_owned(),
                detail: format!(
                    "the control plane holds a head for {} which the snapshot does not name",
                    file_ref
                ),
            });
        };
        if head.generation != file.generation {
            return Err(TxnError::SnapshotDisagrees {
                what: "heads".to_owned(),
                detail: format!(
                    "file {} head is at generation {}, the snapshot says {}",
                    file.file_key, head.generation, file.generation
                ),
            });
        }
        match file.state {
            FileState::Live => {
                if head.deleted {
                    return Err(TxnError::SnapshotDisagrees {
                        what: "heads".to_owned(),
                        detail: format!(
                            "file {} is live in the snapshot, deleted in the head",
                            file.file_key
                        ),
                    });
                }
                if file.manifest_sha256.as_deref() != Some(head.manifest_sha256.as_str()) {
                    return Err(TxnError::SnapshotDisagrees {
                        what: "heads".to_owned(),
                        detail: format!(
                            "file {} head names manifest {}, the snapshot says {:?}",
                            file.file_key, head.manifest_sha256, file.manifest_sha256
                        ),
                    });
                }
            }
            FileState::Deleted => {
                if !head.deleted {
                    return Err(TxnError::SnapshotDisagrees {
                        what: "heads".to_owned(),
                        detail: format!(
                            "file {} is deleted in the snapshot, live in the head",
                            file.file_key
                        ),
                    });
                }
            }
        }
    }
    for file in &restored.files {
        if file.state == FileState::Live
            && file.generation > 0
            && !seen_refs.contains(file.file_ref.as_str())
        {
            return Err(TxnError::SnapshotDisagrees {
                what: "heads".to_owned(),
                detail: format!(
                    "live file {} generation {} has no head on the control plane",
                    file.file_key, file.generation
                ),
            });
        }
    }
    Ok(())
}

fn collect(catalog: &PoolCatalog) -> Result<Restored, TxnError> {
    catalog.read_with(|conn| -> Result<Restored, TxnError> {
        let mut files = Vec::new();
        {
            let mut st = conn.prepare("SELECT * FROM chunk_files ORDER BY file_key ASC")?;
            let mut rows = st.query([])?;
            while let Some(row) = rows.next()? {
                files.push(FileRow::from_row(row)?);
            }
        }
        let mut generations = Vec::new();
        {
            let mut st = conn.prepare(
                "SELECT * FROM chunk_generations ORDER BY file_key ASC, generation ASC",
            )?;
            let mut rows = st.query([])?;
            while let Some(row) = rows.next()? {
                generations.push(GenerationRow::from_row(row)?);
            }
        }
        let mut refs: BTreeMap<(String, u64), Vec<ChunkRefRow>> = BTreeMap::new();
        {
            let mut st = conn.prepare(
                "SELECT * FROM chunk_refs ORDER BY file_key ASC, generation ASC, chunk_index ASC",
            )?;
            let mut rows = st.query([])?;
            while let Some(row) = rows.next()? {
                let reference = ChunkRefRow::from_row(row)?;
                refs.entry((reference.file_key.clone(), reference.generation))
                    .or_default()
                    .push(reference);
            }
        }
        let mut chunks = BTreeMap::new();
        {
            let mut st = conn.prepare("SELECT * FROM chunks ORDER BY id ASC")?;
            let mut rows = st.query([])?;
            while let Some(row) = rows.next()? {
                let chunk = ChunkRow::from_row(row)?;
                chunks.insert(chunk.id.to_string(), chunk);
            }
        }
        let mut pieces: BTreeMap<String, Vec<PieceRow>> = BTreeMap::new();
        {
            let mut st = conn.prepare(
                "SELECT * FROM chunk_pieces ORDER BY chunk_id ASC, piece_index ASC, role ASC, member_id ASC",
            )?;
            let mut rows = st.query([])?;
            while let Some(row) = rows.next()? {
                let piece = PieceRow::from_row(row)?;
                pieces
                    .entry(piece.chunk_id.to_string())
                    .or_default()
                    .push(piece);
            }
        }
        let mut members = BTreeSet::new();
        {
            let mut st = conn.prepare("SELECT id FROM members ORDER BY id ASC")?;
            let mut rows = st.query([])?;
            while let Some(row) = rows.next()? {
                members.insert(row.get::<_, String>(0)?);
            }
        }
        let mut snapshot_refs = Vec::new();
        {
            let mut st = conn.prepare(
                "SELECT * FROM chunk_snapshot_refs ORDER BY snapshot_id ASC, file_key ASC",
            )?;
            let mut rows = st.query([])?;
            while let Some(row) = rows.next()? {
                snapshot_refs.push(SnapshotRefRow::from_row(row)?);
            }
        }
        let mut active_snapshot_refs = Vec::new();
        {
            let mut st = conn.prepare(
                "SELECT r.* FROM chunk_snapshot_refs r
                   JOIN chunk_snapshots s ON s.id = r.snapshot_id
                  WHERE s.state = 'active'
                  ORDER BY r.snapshot_id ASC, r.file_key ASC",
            )?;
            let mut rows = st.query([])?;
            while let Some(row) = rows.next()? {
                active_snapshot_refs.push(SnapshotRefRow::from_row(row)?);
            }
        }
        // a generation row whose file row is missing would slip past the loop
        for generation in &generations {
            if file_get(conn, &generation.file_key)?.is_none() {
                return Err(TxnError::SnapshotDisagrees {
                    what: format!("generation {}@{}", generation.file_key, generation.generation),
                    detail: "no file row".to_owned(),
                });
            }
            let _ = refs_of_generation(conn, &generation.file_key, generation.generation)?;
        }
        Ok(Restored {
            files,
            generations,
            refs,
            chunks,
            pieces,
            members,
            snapshot_refs,
            active_snapshot_refs,
        })
    })
}

fn generation_is_pinned(restored: &Restored, file_key: &str, generation: u64) -> bool {
    let live_current = restored.files.iter().any(|file| {
        file.file_key == file_key && file.state == FileState::Live && file.generation == generation
    });
    if live_current {
        return true;
    }
    restored
        .active_snapshot_refs
        .iter()
        .any(|reference| reference.file_key == file_key && reference.generation == generation)
}

fn same_ref(want: &NewChunkRef, have: &ChunkRefRow) -> bool {
    want.chunk_index == have.chunk_index
        && want.chunk_id.as_str() == have.chunk_id.as_str()
        && want.size == have.size
        && want.checksum.to_string() == have.checksum.to_string()
        && want.encoding.as_str() == have.encoding.as_str()
        && want.blocks_digest == have.blocks_digest
}

fn expected_pieces(chunk: &ChunkRow) -> Vec<(u8, PieceRole)> {
    match chunk.encoding {
        ChunkEncoding::Ec42 => (0..=5).map(|index| (index, PieceRole::Shard)).collect(),
        ChunkEncoding::Raw => {
            let mut out = vec![(0, PieceRole::Primary)];
            if chunk.copies >= 2 {
                out.push((0, PieceRole::Replica));
            }
            out
        }
    }
}

fn anchor_of(chunk: &ChunkRow) -> s3drive_manifest::Digest32 {
    let (blocks, _) = chunk.block_digests.as_chunks::<32>();
    blocks_digest_anchor(blocks)
}

fn format_chunk_checksum(chunk: &s3drive_manifest::ManifestChunk) -> Result<String, TxnError> {
    let core = s3drive_core::Checksum::from_digest(
        s3drive_core::ChecksumAlgorithm::Sha256,
        &chunk.checksum.bytes,
    )
    .map_err(|error| TxnError::SnapshotDisagrees {
        what: "manifest chunk".to_owned(),
        detail: format!("chunk {} checksum is unusable: {error}", chunk.index),
    })?;
    Ok(s3drive_catalog::pool::model::Checksum::from_core(&core).to_string())
}

fn catalog_encoding(encoding: s3drive_manifest::ChunkEncoding) -> ChunkEncoding {
    match encoding {
        s3drive_manifest::ChunkEncoding::Raw => ChunkEncoding::Raw,
        s3drive_manifest::ChunkEncoding::Ec42 => ChunkEncoding::Ec42,
    }
}
