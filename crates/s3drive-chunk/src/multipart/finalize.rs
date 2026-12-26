//! Finalizing the contiguous part prefix into chunks (design §5.3.4).
//!
//! Parts are written to the spool and recorded in `chunk_upload_parts`. The
//! contiguous prefix (1, 2, 3, ... without gaps) is folded into the tail file
//! one part at a time; whenever the tail holds a full `chunk_size` bytes the
//! chunk is planned (CoW reuse against the base manifest, pool dedup when on),
//! written through the piece writer (unless reused), recorded in
//! `chunk_upload_chunks` and `chunk_txn_chunks` in one catalog transaction, and
//! the tail advances past it.
//!
//! Crash ordering: the chunk record comes before the tail update, and the
//! spool's `reconcile` trims the catalog-ahead difference off the tail. Part
//! absorption only moves spool files; the part file is deleted after the new
//! spool state is committed.

use rusqlite::params;
use s3drive_catalog::pool::uploads::{NewFinalizedChunk, part_get, record_finalized_chunk};
use s3drive_catalog::pool::{
    Checksum as CatalogChecksum, ChunkUploadRow, UploadChunkRow, chunk_get,
};
use s3drive_core::ObjectKey;
use s3drive_manifest::{ChunkEncoding, ChunkId, FileRef, Manifest, Protection};
use s3drive_storage::StorageError;
use tokio_util::sync::CancellationToken;

use crate::digests::{checksum_wire, compute_chunk_digests};
use crate::errors::ChunkError;
use crate::piece_write::ChunkWrite;
use crate::plan::{DedupProbe, ExistingChunk};
use crate::spool::SpoolState;
use crate::store::convert;
use crate::store::txns;

use super::super::ChunkStore;
use super::{catalog_error, manifest_protection, txn_for_upload, upload_error};

/// Number of raw copies a protection expects in `chunk_txn_chunks`.
pub(crate) fn copies_of(protection: Protection) -> u8 {
    match protection {
        Protection::Single => 1,
        Protection::Mirror2 => 2,
        Protection::Ec42 => 1,
    }
}

/// Fold every available contiguous part into the tail and emit every full
/// chunk the tail now holds. Leaves a tail shorter than `chunk_size` (or the
/// tail that is still a full chunk short of a usable catalog record).
pub(crate) async fn finalize_prefix(
    store: &ChunkStore,
    row: &ChunkUploadRow,
    cancel: &CancellationToken,
) -> Result<SpoolState, StorageError> {
    if cancel.is_cancelled() {
        return Err(StorageError::Cancelled);
    }
    let chunk_size = row.chunk_size;
    let mut state = store
        .spool
        .reconcile(&row.upload_id, row.chunks_finalized, chunk_size)
        .map_err(convert::storage_error)?;
    let mut base: Option<Manifest> = None;
    let mut base_loaded = false;
    loop {
        if cancel.is_cancelled() {
            return Err(StorageError::Cancelled);
        }
        if state.tail_len >= chunk_size {
            if !base_loaded {
                base = load_base_manifest(store, row, cancel).await?;
                base_loaded = true;
            }
            let tail = store
                .spool
                .read_tail(&row.upload_id, &state)
                .map_err(convert::storage_error)?;
            let take = usize::try_from(chunk_size)
                .map_err(|_| StorageError::provider(None, "chunk_size does not fit memory"))?;
            if tail.len() < take {
                return Err(StorageError::provider(
                    Some("chunk".to_owned()),
                    "spool tail is shorter than a chunk after reconcile",
                ));
            }
            let content = tail[..take].to_vec();
            let rest = tail[take..].to_vec();
            emit_chunk(
                store,
                row,
                &mut state,
                &content,
                &rest,
                base.as_ref(),
                cancel,
            )
            .await?;
            continue;
        }
        let Some(next_number) = state.absorbed_parts.checked_add(1) else {
            return Err(StorageError::InvalidRequest(
                "the upload ran past the last part number".to_owned(),
            ));
        };
        let upload_id = row.upload_id.clone();
        let part = store
            .catalog_read(|conn| part_get(conn, &upload_id, next_number))
            .map_err(catalog_error)?;
        let Some(part) = part else {
            break;
        };
        state = store
            .spool
            .absorb_part(&row.upload_id, &state, next_number, part.size, chunk_size)
            .map_err(convert::storage_error)?;
    }
    Ok(state)
}

/// Emit the final short chunk (or nothing when the tail is empty and full
/// chunks already cover the file) once every part is absorbed.
pub(crate) async fn finalize_tail(
    store: &ChunkStore,
    row: &ChunkUploadRow,
    state: &SpoolState,
    cancel: &CancellationToken,
) -> Result<(SpoolState, Option<UploadChunkRow>), StorageError> {
    if state.tail_len == 0 {
        return Ok((*state, None));
    }
    if state.tail_len >= row.chunk_size {
        return Err(StorageError::provider(
            Some("chunk".to_owned()),
            "spool tail still holds a full chunk after finalize",
        ));
    }
    let base = load_base_manifest(store, row, cancel).await?;
    let tail = store
        .spool
        .read_tail(&row.upload_id, state)
        .map_err(convert::storage_error)?;
    let mut next = *state;
    let index = emit_chunk(store, row, &mut next, &tail, &[], base.as_ref(), cancel).await?;
    Ok((next, Some(index)))
}

/// Plan and record one chunk (full or the final short one); `new_tail` is the
/// tail after the chunk's bytes are consumed.
#[allow(clippy::too_many_arguments)]
async fn emit_chunk(
    store: &ChunkStore,
    row: &ChunkUploadRow,
    state: &mut SpoolState,
    content: &[u8],
    new_tail: &[u8],
    base: Option<&Manifest>,
    cancel: &CancellationToken,
) -> Result<UploadChunkRow, StorageError> {
    if content.is_empty() {
        return Err(StorageError::provider(
            Some("chunk".to_owned()),
            "the chunk stream produced an empty chunk",
        ));
    }
    if content.len() as u64 > row.chunk_size {
        return Err(StorageError::provider(
            Some("chunk".to_owned()),
            "the chunk stream produced a chunk larger than chunk_size",
        ));
    }
    let index = state.chunks_finalized;
    let protection = manifest_protection(row.protection);
    let encoding = match protection {
        Protection::Ec42 => ChunkEncoding::Ec42,
        Protection::Single | Protection::Mirror2 => ChunkEncoding::Raw,
    };
    let copies = copies_of(protection);
    let digests = compute_chunk_digests(content).map_err(convert::storage_error)?;
    let choice = choose_chunk(store, row, index, content, &digests, encoding, copies, base)?;
    let now_ms = convert::now_ms();
    if choice.is_new {
        let mut write = ChunkWrite::new(choice.id, content, protection);
        let logical_path = ObjectKey::new(row.file_key.clone())
            .ok()
            .and_then(|key| store.paths.as_ref().and_then(|paths| paths.path_of(&key)));
        if let Some(path) = logical_path.as_deref() {
            write = write.with_path(path);
        }
        store
            .writer
            .write_chunk(write, now_ms, cancel)
            .await
            .map_err(|error| convert::storage_error(ChunkError::from(error)))?;
    }
    let txn_id = txn_for_upload(store, &row.upload_id)?.ok_or_else(|| {
        StorageError::provider(
            Some("catalog".to_owned()),
            "the multipart upload has no transaction row",
        )
    })?;
    let wire = checksum_wire(&digests.checksum).map_err(convert::storage_error)?;
    let cat_checksum = CatalogChecksum::from_core(&wire);
    let checksum_text = cat_checksum.to_string();
    let cat_id = txns::catalog_chunk_id(&choice.id).map_err(convert::storage_error)?;
    let cat_encoding = txns::catalog_encoding(encoding);
    let upload_id = row.upload_id.clone();
    let txn_chunk_state = if choice.is_new { "uploaded" } else { "reused" };
    let size = u64::from(digests.size);
    let chunk_id_hex = choice.id.to_hex();
    store
        .catalog_write(|tx| -> Result<(), ChunkError> {
            record_finalized_chunk(
                tx,
                NewFinalizedChunk {
                    upload_id: upload_id.clone(),
                    chunk_index: index,
                    chunk_id: cat_id.clone(),
                    size,
                    checksum: cat_checksum.clone(),
                    encoding: cat_encoding,
                    copies,
                },
                now_ms,
            )
            .map_err(|error| ChunkError::Storage(upload_error(error)))?;
            let index_i64 = i64::try_from(index).map_err(|_| {
                ChunkError::Operation("chunk index does not fit the catalog".to_owned())
            })?;
            let size_i64 = i64::try_from(size).map_err(|_| {
                ChunkError::Operation("chunk size does not fit the catalog".to_owned())
            })?;
            tx.execute(
                "INSERT INTO chunk_txn_chunks
                (txn_id, chunk_index, chunk_id, size, checksum, encoding, copies, state)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(txn_id, chunk_index) DO UPDATE SET
                chunk_id = excluded.chunk_id,
                size = excluded.size,
                checksum = excluded.checksum,
                encoding = excluded.encoding,
                copies = excluded.copies,
                state = excluded.state",
                params![
                    txn_id,
                    index_i64,
                    chunk_id_hex,
                    size_i64,
                    checksum_text,
                    cat_encoding.as_str(),
                    i64::from(copies),
                    txn_chunk_state,
                ],
            )?;
            Ok(())
        })
        .map_err(convert::storage_error)?;
    *state = store
        .spool
        .commit_chunk(&row.upload_id, state, new_tail, row.chunk_size)
        .map_err(convert::storage_error)?;
    Ok(UploadChunkRow {
        upload_id: row.upload_id.clone(),
        chunk_index: index,
        chunk_id: cat_id,
        size,
        checksum: cat_checksum,
        encoding: cat_encoding,
        copies,
    })
}

struct ChunkChoice {
    id: ChunkId,
    is_new: bool,
}

/// Decide the chunk id and whether this call uploads it: reuse the base
/// generation's chunk at the same index (CoW), reuse a ready dedup chunk, or
/// mint a new id (random or keyed by content under pool dedup).
#[allow(clippy::too_many_arguments)]
fn choose_chunk(
    store: &ChunkStore,
    row: &ChunkUploadRow,
    index: u64,
    content: &[u8],
    digests: &crate::digests::ChunkDigests,
    encoding: ChunkEncoding,
    copies: u8,
    base: Option<&Manifest>,
) -> Result<ChunkChoice, StorageError> {
    if let Some(manifest) = base
        && manifest.chunk_size == row.chunk_size
        && let Ok(position) = usize::try_from(index)
        && let Some(reusable) = manifest.chunks.get(position)
        && reusable.index == index
        && reusable.size == digests.size
        && reusable.checksum == digests.checksum
        && reusable.encoding == encoding
    {
        if reusable.blocks_digest != digests.blocks_digest {
            return Err(convert::storage_error(ChunkError::Integrity {
                what: format!("base chunk {index} blocks_digest anchor"),
                expected: reusable.blocks_digest.to_hex(),
                actual: digests.blocks_digest.to_hex(),
            }));
        }
        ensure_not_duplicate(store, row, &reusable.id)?;
        ensure_reusable_ready(store, &reusable.id, digests, encoding, copies)?;
        return Ok(ChunkChoice {
            id: reusable.id,
            is_new: false,
        });
    }
    if store.policy.dedup {
        let candidate = ChunkId::content_keyed(&store.dedup_key, content);
        let probe = store.writer.dedup_probe();
        match probe.lookup(&candidate) {
            ExistingChunk::Absent => {
                ensure_not_duplicate(store, row, &candidate)?;
                return Ok(ChunkChoice {
                    id: candidate,
                    is_new: true,
                });
            }
            ExistingChunk::Ready { size, checksum }
                if size == digests.size && checksum == digests.checksum =>
            {
                ensure_not_duplicate(store, row, &candidate)?;
                ensure_reusable_ready(store, &candidate, digests, encoding, copies)?;
                return Ok(ChunkChoice {
                    id: candidate,
                    is_new: false,
                });
            }
            ExistingChunk::Ready { .. } | ExistingChunk::Different { .. } => {
                return Err(convert::storage_error(ChunkError::DedupCollision(
                    candidate,
                )));
            }
            ExistingChunk::Pending => {
                let id = ChunkId::random()
                    .map_err(|error| convert::storage_error(ChunkError::Manifest(error)))?;
                ensure_not_duplicate(store, row, &id)?;
                return Ok(ChunkChoice { id, is_new: true });
            }
        }
    }
    let id =
        ChunkId::random().map_err(|error| convert::storage_error(ChunkError::Manifest(error)))?;
    ensure_not_duplicate(store, row, &id)?;
    Ok(ChunkChoice { id, is_new: true })
}

/// A manifest may name each chunk id once: the same content twice in one file
/// under pool dedup is refused before the second record is written.
fn ensure_not_duplicate(
    store: &ChunkStore,
    row: &ChunkUploadRow,
    id: &ChunkId,
) -> Result<(), StorageError> {
    let upload_id = row.upload_id.clone();
    let hex = id.to_hex();
    let exists = store
        .catalog_read(
            |conn| -> Result<bool, s3drive_catalog::pool::FederationError> {
                let count: i64 = conn.query_row(
                "SELECT COUNT(*) FROM chunk_upload_chunks WHERE upload_id = ?1 AND chunk_id = ?2",
                params![upload_id, hex],
                |row| row.get(0),
            )?;
                Ok(count > 0)
            },
        )
        .map_err(catalog_error)?;
    if exists {
        return Err(convert::storage_error(ChunkError::DuplicateChunk(*id)));
    }
    Ok(())
}

/// A reused chunk must exist ready with the same content facts and encoding /
/// copies the upload's protection asks for; anything else would build a
/// manifest that disagrees with the chunk row.
fn ensure_reusable_ready(
    store: &ChunkStore,
    id: &ChunkId,
    digests: &crate::digests::ChunkDigests,
    encoding: ChunkEncoding,
    copies: u8,
) -> Result<(), StorageError> {
    let cat_id = txns::catalog_chunk_id(id).map_err(convert::storage_error)?;
    let row = store
        .catalog_read(|conn| chunk_get(conn, &cat_id))
        .map_err(catalog_error)?;
    let Some(chunk) = row else {
        return Err(convert::storage_error(ChunkError::Integrity {
            what: format!("chunk {id} row for reuse"),
            expected: "a ready chunk row".to_owned(),
            actual: "missing".to_owned(),
        }));
    };
    let same = chunk.ready
        && chunk.size == u64::from(digests.size)
        && chunk.encoding == txns::catalog_encoding(encoding)
        && chunk.copies == copies
        && chunk.checksum.to_core().ok()
            == Some(
                crate::digests::checksum_wire(&digests.checksum).map_err(convert::storage_error)?,
            );
    if !same {
        return Err(convert::storage_error(ChunkError::DedupCollision(*id)));
    }
    Ok(())
}

/// Fetch the base generation's manifest for CoW reuse when the file still sits
/// at the upload's base generation; a moved or vanished file means no reuse
/// (complete will refuse the stale base anyway).
async fn load_base_manifest(
    store: &ChunkStore,
    row: &ChunkUploadRow,
    cancel: &CancellationToken,
) -> Result<Option<Manifest>, StorageError> {
    if row.base_generation == 0 {
        return Ok(None);
    }
    let file = store
        .read_file(&row.file_key)
        .map_err(convert::storage_error)?;
    let Some(file) = file else {
        return Ok(None);
    };
    if file.is_deleted() || file.generation != row.base_generation {
        return Ok(None);
    }
    let Some(sha) = file.manifest_sha256.clone() else {
        return Ok(None);
    };
    let file_ref = FileRef::of_key(&row.file_key);
    let manifest = store
        .plane
        .get_manifest(&file_ref, row.base_generation, &sha, cancel.clone())
        .await
        .map_err(convert::control)?;
    manifest.validate().map_err(convert::manifest)?;
    Ok(Some(manifest))
}
