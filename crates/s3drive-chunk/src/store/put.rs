//! `put`: write a whole object as a new manifest generation (design §5.3.2).
//!
//! 1. check the write condition against the current file row;
//! 2. plan chunks against the base manifest (CoW reuse, dedup ids);
//! 3. PREPARE the transaction on the catalog and the control plane;
//! 4. GENERATE: record the planned chunk rows;
//! 5. UPLOAD: write every new chunk through the piece writer (reused chunks
//!    upload nothing);
//! 6. VERIFY: mark the uploaded chunk rows verified (the piece writer already
//!    head-checked every piece and marked the chunk ready);
//! 7. COMMIT: build and encode the manifest, then hand it to the T20 publish
//!    protocol (manifest CreateNew, conditional head, local generation commit,
//!    control record settle, `file-commit` journal record).
//!
//! A failure before publish aborts the transaction on both planes; publish
//! decides its own aborts, so its errors are returned without a blind abort.

use s3drive_catalog::pool::file_get;
use s3drive_core::{Etag, Revision, WriteCondition};
use s3drive_manifest::{BLOCK_SIZE, FileRef, MANIFEST_FORMAT_VERSION, Manifest, Protection};
use s3drive_storage::{PutOutcome, PutRequest, StorageError, ensure_not_cancelled};
use s3drive_transaction::{
    JournalSync, TXN_FORMAT_VERSION, TxnChunkState, TxnKind, TxnRecord, TxnStart, TxnState,
    begin_txn,
};
use tokio_util::sync::CancellationToken;

use crate::chunking::split_bytes;
use crate::errors::ChunkError;
use crate::piece_write::ChunkWrite;
use crate::plan::{ChunkDisposition, DedupProbe, NewChunk, plan_generation};

use super::ChunkStore;
use super::conditions;
use super::convert;
use super::txns;

/// Number of raw copies a protection expects in `chunk_txn_chunks`.
fn copies_of(protection: Protection) -> u8 {
    match protection {
        Protection::Single => 1,
        Protection::Mirror2 => 2,
        Protection::Ec42 => 1,
    }
}

/// Write one object as a new generation.
pub(super) async fn put(
    store: &ChunkStore,
    request: PutRequest,
    cancel: CancellationToken,
) -> Result<PutOutcome, StorageError> {
    ensure_not_cancelled(&cancel)?;
    let now_ms = convert::now_ms();
    let key = request.key;
    let file_key = key.as_str().to_owned();
    let file_ref = FileRef::of_key(&file_key);
    let condition = request.condition.clone();
    if matches!(condition, WriteCondition::Unconditional) {
        return Err(StorageError::InvalidRequest(
            "pools refuse unconditional writes; pass CreateNew, MatchEtag or MatchRevision"
                .to_owned(),
        ));
    }

    // --- current state and condition ---
    let row = store.read_file(&file_key).map_err(convert::storage_error)?;
    conditions::check_write_condition(&condition, row.as_ref())?;
    let base_generation = row.as_ref().map_or(0, |row| row.generation);
    let new_generation = base_generation
        .checked_add(1)
        .ok_or_else(|| StorageError::provider(None, "the generation counter is at its ceiling"))?;
    let row_live = row.as_ref().is_some_and(|row| !row.is_deleted());
    let row_deleted = row.as_ref().is_some_and(|row| row.is_deleted());

    // --- base manifest for CoW (a live committed generation only) ---
    let base_manifest = match row.as_ref() {
        Some(file) if !file.is_deleted() && file.generation > 0 => {
            let sha = file.manifest_sha256.clone().ok_or_else(|| {
                convert::storage_error(ChunkError::Integrity {
                    what: format!("generation {} manifest", file.generation),
                    expected: "a manifest sha256 on the live row".to_owned(),
                    actual: "absent".to_owned(),
                })
            })?;
            let manifest = store
                .plane
                .get_manifest(&file_ref, file.generation, &sha, cancel.clone())
                .await
                .map_err(convert::control)?;
            Some(manifest)
        }
        _ => None,
    };

    // --- plan the generation ---
    let logical_path = store.paths.as_ref().and_then(|paths| paths.path_of(&key));
    let protection = store.policy.protection_for(logical_path.as_deref());
    let split =
        split_bytes(&request.data, store.policy.chunk_size).map_err(convert::storage_error)?;
    let new_chunks: Vec<NewChunk<'_>> = split
        .iter()
        .map(|chunk| NewChunk::new(chunk.as_ref()))
        .collect();
    let probe = store.writer.dedup_probe();
    let dedup_key = store.dedup_key;
    let dedup_on = store.policy.dedup;
    let plan = plan_generation(
        base_manifest.as_ref(),
        &new_chunks,
        &store.policy,
        protection,
        dedup_on.then_some(&dedup_key),
        dedup_on.then_some(&probe as &dyn DedupProbe),
    )
    .map_err(convert::storage_error)?;
    let total_size = request.data.len() as u64;
    if plan.size != total_size {
        return Err(StorageError::provider(
            Some("chunk".to_owned()),
            format!(
                "the chunk plan covers {} bytes, the request carries {total_size}",
                plan.size
            ),
        ));
    }
    if base_manifest.is_some() && plan.generation != new_generation {
        return Err(StorageError::provider(
            Some("chunk".to_owned()),
            format!(
                "the chunk plan generation {} does not follow base generation {base_generation}",
                plan.generation
            ),
        ));
    }
    let manifest = Manifest {
        format: MANIFEST_FORMAT_VERSION,
        file_ref: file_ref.clone(),
        generation: new_generation,
        parent_generation: (base_generation > 0).then_some(base_generation),
        size: plan.size,
        chunk_size: plan.chunk_size,
        block_size: BLOCK_SIZE,
        chunks: plan.manifest_chunks(),
        created_at_ms: convert::now_i64(now_ms),
        enc: None,
    };
    manifest.validate().map_err(convert::manifest)?;
    let manifest_bytes = manifest
        .encode(store.policy.max_manifest_bytes)
        .map_err(convert::manifest)?;

    // --- head at PREPARE ---
    let head_at_prepare = store
        .plane
        .read_head(&file_ref, cancel.clone())
        .await
        .map_err(convert::control)?;
    let prev_etag: Option<Etag> = match &head_at_prepare {
        None => {
            if base_generation == 0 {
                None
            } else {
                return Err(StorageError::PreconditionFailed);
            }
        }
        Some((head, etag)) => {
            let row_sha = row.as_ref().and_then(|row| row.manifest_sha256.as_deref());
            let matches_live = row_live
                && base_generation > 0
                && head.generation == base_generation
                && !head.deleted
                && Some(head.manifest_sha256.as_str()) == row_sha;
            let matches_tombstone = row_deleted
                && head.generation == base_generation
                && head.deleted
                && row_sha.is_none_or(|sha| sha == head.manifest_sha256);
            if matches_live || matches_tombstone {
                Some(etag.clone())
            } else {
                return Err(StorageError::PreconditionFailed);
            }
        }
    };

    // --- PREPARE on the catalog and the control plane ---
    let start = TxnStart::new(
        TxnKind::Put,
        file_key.clone(),
        base_generation,
        plan.chunk_size,
        total_size,
        now_ms,
    );
    let txn_id = start.id.clone();
    let key_for_tx = file_key.clone();
    let prepared = store.catalog_write(move |tx| -> Result<(), ChunkError> {
        let current = file_get(tx, &key_for_tx)?;
        let current_generation = current.as_ref().map_or(0, |row| row.generation);
        if current_generation != base_generation {
            return Err(ChunkError::Conflict {
                file: key_for_tx.clone(),
                base: base_generation,
                current: current_generation,
            });
        }
        begin_txn(tx, &start)?;
        Ok(())
    });
    if let Err(error) = prepared {
        return Err(convert::storage_error(error));
    }
    let mut control = TxnRecord {
        format: TXN_FORMAT_VERSION,
        id: txn_id.clone(),
        kind: TxnKind::Put,
        file_ref: file_ref.clone(),
        file_key: file_key.clone(),
        base_generation,
        new_generation,
        state: TxnState::Prepare,
        manifest_sha256: None,
        size: total_size,
        updated_at_ms: convert::now_i64(now_ms),
    };
    let mut control_etag = match store.plane.write_txn(&control, None, cancel.clone()).await {
        Ok(etag) => etag,
        Err(error) => {
            let _ = txns::abort_local(store, &txn_id, now_ms);
            return Err(convert::control(error));
        }
    };

    // --- GENERATE ---
    if let Err(error) = step(
        store,
        &txn_id,
        &mut control,
        &mut control_etag,
        TxnState::Generate,
        now_ms,
        &cancel,
    )
    .await
    {
        txns::abort_transaction(
            store,
            &txn_id,
            &mut control,
            Some(&control_etag),
            now_ms,
            &cancel,
        )
        .await;
        return Err(convert::storage_error(error));
    }
    let reused = plan.chunks.iter().filter(|chunk| chunk.is_reused()).count() as u64;
    crate::observe::reused(reused);
    let planned_rows: Vec<txns::PlannedRow<'_>> = plan
        .chunks
        .iter()
        .map(|chunk| txns::PlannedRow {
            index: chunk.index,
            chunk_id: &chunk.id,
            size: u64::from(chunk.size),
            checksum: &chunk.checksum,
            encoding: chunk.encoding,
            copies: copies_of(protection),
            reused: chunk.is_reused(),
        })
        .collect();
    if let Err(error) = txns::insert_txn_chunks(store, &txn_id, &planned_rows) {
        txns::abort_transaction(
            store,
            &txn_id,
            &mut control,
            Some(&control_etag),
            now_ms,
            &cancel,
        )
        .await;
        return Err(convert::storage_error(error));
    }

    // --- UPLOAD ---
    if let Err(error) = step(
        store,
        &txn_id,
        &mut control,
        &mut control_etag,
        TxnState::Upload,
        now_ms,
        &cancel,
    )
    .await
    {
        txns::abort_transaction(
            store,
            &txn_id,
            &mut control,
            Some(&control_etag),
            now_ms,
            &cancel,
        )
        .await;
        return Err(convert::storage_error(error));
    }
    for (position, planned) in plan.chunks.iter().enumerate() {
        if cancel.is_cancelled() {
            txns::abort_transaction(
                store,
                &txn_id,
                &mut control,
                Some(&control_etag),
                now_ms,
                &cancel,
            )
            .await;
            return Err(StorageError::Cancelled);
        }
        if !matches!(planned.disposition, ChunkDisposition::New) {
            continue;
        }
        let content = new_chunks[position].content;
        let mut write = ChunkWrite::new(planned.id, content, protection);
        if let Some(path) = logical_path.as_deref() {
            write = write.with_path(path);
        }
        match store.writer.write_chunk(write, now_ms, &cancel).await {
            Ok(_written) => {
                if let Err(error) = txns::set_txn_chunk_state(
                    store,
                    &txn_id,
                    planned.index,
                    TxnChunkState::Uploaded,
                ) {
                    txns::abort_transaction(
                        store,
                        &txn_id,
                        &mut control,
                        Some(&control_etag),
                        now_ms,
                        &cancel,
                    )
                    .await;
                    return Err(convert::storage_error(error));
                }
            }
            Err(error) => {
                let error = ChunkError::from(error);
                txns::abort_transaction(
                    store,
                    &txn_id,
                    &mut control,
                    Some(&control_etag),
                    now_ms,
                    &cancel,
                )
                .await;
                return Err(convert::storage_error(error));
            }
        }
    }

    // --- VERIFY ---
    if let Err(error) = step(
        store,
        &txn_id,
        &mut control,
        &mut control_etag,
        TxnState::Verify,
        now_ms,
        &cancel,
    )
    .await
    {
        txns::abort_transaction(
            store,
            &txn_id,
            &mut control,
            Some(&control_etag),
            now_ms,
            &cancel,
        )
        .await;
        return Err(convert::storage_error(error));
    }
    if let Err(error) = txns::verify_uploaded_txn_chunks(store, &txn_id) {
        txns::abort_transaction(
            store,
            &txn_id,
            &mut control,
            Some(&control_etag),
            now_ms,
            &cancel,
        )
        .await;
        return Err(convert::storage_error(error));
    }

    // --- COMMIT (T20 publish: manifest, head, local commit, settle, journal) ---
    let owned = txns::OwnedPublish {
        txn_id,
        file_key,
        file_ref,
        base_generation,
        prev_head_etag: prev_etag,
        manifest_bytes,
        now_ms,
    };
    let outcome = txns::publish_owned(store, owned, cancel.clone())
        .await
        .map_err(convert::storage_error)?;
    if outcome.journal == JournalSync::Behind {
        store.note_behind();
    }
    let revision = Revision::from_etag(
        conditions::quoted_etag(&outcome.revision).map_err(convert::storage_error)?,
    );
    store.note_mutation(now_ms, &cancel).await;
    Ok(PutOutcome {
        key,
        revision,
        size: manifest.size,
        checksum: None,
    })
}

/// Advance one transaction row on both planes to `next` (the happy-path step).
async fn step(
    store: &ChunkStore,
    txn_id: &str,
    control: &mut TxnRecord,
    control_etag: &mut Etag,
    next: TxnState,
    now_ms: u64,
    cancel: &CancellationToken,
) -> Result<(), ChunkError> {
    txns::advance_local(store, txn_id, next, now_ms)?;
    txns::advance_control(&store.plane, control, control_etag, next, now_ms, cancel).await
}
