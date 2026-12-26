//! `complete_multipart`: finalize the upload under the write condition, build
//! the manifest and publish the new generation (design §5.3.4, §5.14).
//!
//! Order:
//!
//! 1. the upload must be open (a completed upload answers idempotently with
//!    the committed revision: lost answer / repeated complete);
//! 2. the completed part list must be the upload's parts 1..=N in order with
//!    matching etags; an optional composite SHA-256 (SHA-256 over the raw part
//!    digests) is verified here — the same value fs computes;
//! 3. the write condition is checked against the current file row, the base
//!    generation must still match the upload's base and the control head must
//!    agree with the base row (same PREPARE rule as `put`);
//! 4. the remaining prefix and the final short chunk are finalized (pieces
//!    written, chunks recorded);
//! 5. the manifest is built from the finalized chunks and the local
//!    transaction advances to VERIFY on both planes;
//! 6. the T20 publish protocol puts the manifest, publishes the conditional
//!    head, commits the generation locally and appends the journal record.
//!
//! Any refusal after the open upload is found tears the upload down: rows
//! deleted (cascade), spool removed, local transaction aborted, control record
//! aborted best effort. Chunks already written stay unreferenced for GC. A
//! transport failure inside publish is different: the transaction row is left
//! for recovery (publish owns that decision), only the upload rows/spool are
//! forgotten.

use s3drive_catalog::pool::uploads::{
    parts_of_upload, set_upload_state, upload_chunks, upload_get,
};
use s3drive_catalog::pool::{ChunkUploadRow, UploadState};
use s3drive_core::Revision;
use s3drive_manifest::{FileRef, MAX_CHUNKS_PER_FILE};
use s3drive_storage::{
    CompleteMultipartOutcome, CompleteMultipartRequest, StorageError, ensure_not_cancelled,
};
use s3drive_transaction::{
    TXN_FORMAT_VERSION, TxnError, TxnKind, TxnRecord, TxnState, advance_txn, txn_state,
};
use tokio_util::sync::CancellationToken;

use crate::errors::ChunkError;
use crate::store::convert;
use crate::store::txns;

use super::super::ChunkStore;
use super::abort::cleanup_upload;
use super::finalize::{finalize_prefix, finalize_tail};

mod manifest;

use super::{
    catalog_error, check_file_key, lock_multipart, require_upload, txn_for_upload, upload_error,
    validate_upload_id,
};
use manifest::{build_manifest, prev_head_etag, validate_parts, verify_composite};

/// Complete an upload: condition checked here, manifest published under it.
pub(crate) async fn complete_multipart(
    store: &ChunkStore,
    request: CompleteMultipartRequest,
    cancel: CancellationToken,
) -> Result<CompleteMultipartOutcome, StorageError> {
    ensure_not_cancelled(&cancel)?;
    let upload_id = request.upload_id.as_str().to_owned();
    validate_upload_id(&upload_id)?;
    request.validate()?;
    let key = request.key.clone();
    let file_key = key.as_str().to_owned();
    check_file_key(&file_key)?;

    let _guard = lock_multipart(store, &cancel).await?;
    let row = require_upload(store, &upload_id, &key)?;
    if row.state == UploadState::Completed {
        return completed_outcome(store, &row);
    }
    if row.state != UploadState::Open {
        return Err(StorageError::NoSuchUpload(upload_id));
    }
    // lost answer window: publish committed (the transaction is complete) but
    // the process died before the upload row moved to `completed`. Recognise
    // it and finish marking the upload instead of refusing a committed file.
    if let Some(txn_id) = txn_for_upload(store, &upload_id)? {
        let state = store
            .catalog_read(|conn| txn_state(conn, &txn_id))
            .map_err(|error| convert::storage_error(ChunkError::Txn(error)))?;
        if state == Some(TxnState::Complete) {
            let outcome = completed_outcome(store, &row)?;
            let upload_for_tx = upload_id.clone();
            let _ = store.catalog_write(
                |tx: &mut rusqlite::Transaction<'_>| -> Result<(), ChunkError> {
                    if let Some(current) = upload_get(tx, &upload_for_tx)?
                        && current.state == UploadState::Open
                    {
                        let _ = set_upload_state(
                            tx,
                            &upload_for_tx,
                            UploadState::Completed,
                            convert::now_ms(),
                        )
                        .map_err(|error| ChunkError::Storage(upload_error(error)))?;
                    }
                    Ok(())
                },
            );
            let _ = store.spool.remove_upload_dir(&upload_id);
            return Ok(outcome);
        }
    }
    let now_ms = convert::now_ms();
    match complete_open(store, &row, &request, &file_key, now_ms, &cancel).await {
        Ok(outcome) => Ok(outcome),
        Err(failure) => {
            let (error, abort_txn, abort_control) = failure;
            let _ = cleanup_upload(store, &row, now_ms, abort_txn, abort_control, &cancel).await;
            Err(error)
        }
    }
}

/// What a refused complete tells the cleanup how to treat its transaction:
/// a publish transport failure leaves the transaction for recovery, every
/// other refusal aborts it on both planes.
type CompleteFailure = (StorageError, bool, bool);

fn refuse(error: StorageError) -> CompleteFailure {
    (error, true, true)
}

fn refuse_after_publish(error: StorageError) -> CompleteFailure {
    (error, false, false)
}

async fn complete_open(
    store: &ChunkStore,
    row: &ChunkUploadRow,
    request: &CompleteMultipartRequest,
    file_key: &str,
    now_ms: u64,
    cancel: &CancellationToken,
) -> Result<CompleteMultipartOutcome, CompleteFailure> {
    let upload_id = row.upload_id.clone();
    // --- parts: contiguous 1..=N, matching rows, composite checksum ---
    let all_parts = store
        .catalog_read(|conn| parts_of_upload(conn, &upload_id))
        .map_err(|error| refuse(catalog_error(error)))?;
    let total_size = validate_parts(&request.parts, &all_parts).map_err(refuse)?;
    let planned_chunks = total_size.div_ceil(row.chunk_size);
    if planned_chunks > u64::from(MAX_CHUNKS_PER_FILE) {
        return Err(refuse(StorageError::InvalidRequest(format!(
            "the upload needs {planned_chunks} chunks, more than the {MAX_CHUNKS_PER_FILE} a manifest holds"
        ))));
    }
    if let Some(expected) = &request.checksum {
        verify_composite(expected, &all_parts).map_err(refuse)?;
    }

    // --- condition against the current file row and the upload's base ---
    let current = store
        .read_file(file_key)
        .map_err(|error| refuse(convert::storage_error(error)))?;
    let current_generation = current.as_ref().map_or(0, |file| file.generation);
    if current_generation != row.base_generation {
        return Err(refuse(StorageError::PreconditionFailed));
    }
    if let Err(error) =
        super::super::store::conditions::check_write_condition(&request.condition, current.as_ref())
    {
        return Err(refuse(error));
    }
    let file_ref = FileRef::of_key(file_key);
    let head = store
        .plane
        .read_head(&file_ref, cancel.clone())
        .await
        .map_err(|error| refuse(convert::control(error)))?;
    let prev_etag = prev_head_etag(&head, current.as_ref(), row.base_generation).map_err(refuse)?;

    // --- finalize the remaining prefix and the final short chunk ---
    let state = finalize_prefix(store, row, cancel).await.map_err(refuse)?;
    let part_count = all_parts.len() as u32;
    if state.absorbed_parts != part_count {
        return Err(refuse(StorageError::provider(
            Some("chunk".to_owned()),
            format!(
                "the upload absorbed {} parts, complete named {part_count}",
                state.absorbed_parts
            ),
        )));
    }
    let mut row_after = row.clone();
    row_after.chunks_finalized = state.chunks_finalized;
    let (state, _short) = finalize_tail(store, &row_after, &state, cancel)
        .await
        .map_err(refuse)?;
    if state.chunks_finalized == 0 {
        return Err(refuse(StorageError::InvalidRequest(
            "a multipart upload cannot complete an empty file".to_owned(),
        )));
    }
    let chunks = store
        .catalog_read(|conn| upload_chunks(conn, &upload_id))
        .map_err(|error| refuse(catalog_error(error)))?;
    if chunks.len() as u64 != state.chunks_finalized {
        return Err(refuse(StorageError::provider(
            Some("chunk".to_owned()),
            format!(
                "the upload has {} finalized chunk rows, the counter says {}",
                chunks.len(),
                state.chunks_finalized
            ),
        )));
    }
    let manifest = build_manifest(store, row, &chunks, total_size, now_ms).map_err(refuse)?;
    let manifest_bytes = manifest
        .encode(store.policy.max_manifest_bytes)
        .map_err(|error| refuse(convert::manifest(error)))?;

    // --- advance the transaction to VERIFY on both planes ---
    let txn_id = txn_for_upload(store, &upload_id)
        .map_err(refuse)?
        .ok_or_else(|| {
            refuse(StorageError::provider(
                Some("catalog".to_owned()),
                "the multipart upload has no transaction row",
            ))
        })?;
    advance_local_to_verify(store, &txn_id, now_ms).map_err(refuse)?;
    txns::verify_uploaded_txn_chunks(store, &txn_id)
        .map_err(|error| refuse(convert::storage_error(error)))?;
    sync_control_to_verify(store, row, &txn_id, now_ms, cancel)
        .await
        .map_err(refuse)?;

    // --- publish ---
    let owned = txns::OwnedPublish {
        txn_id: txn_id.clone(),
        file_key: file_key.to_owned(),
        file_ref,
        base_generation: row.base_generation,
        prev_head_etag: prev_etag,
        manifest_bytes,
        now_ms,
    };
    let outcome = match txns::publish_owned(store, owned, cancel.clone()).await {
        Ok(outcome) => outcome,
        Err(error) => {
            let storage = convert::storage_error(error);
            // publish already aborted explicit refusals on both planes; a
            // transport failure leaves the transaction at commit for recovery,
            // so cleanup must not touch it
            return Err(refuse_after_publish(storage));
        }
    };
    if outcome.journal == s3drive_transaction::JournalSync::Behind {
        store.note_behind();
    }
    let upload_for_tx = upload_id.clone();
    let _ = store.catalog_write(
        |tx: &mut rusqlite::Transaction<'_>| -> Result<(), ChunkError> {
            if let Some(current) = upload_get(tx, &upload_for_tx)?
                && current.state == UploadState::Open
            {
                let _ = set_upload_state(tx, &upload_for_tx, UploadState::Completed, now_ms)
                    .map_err(|error| ChunkError::Storage(upload_error(error)))?;
            }
            Ok(())
        },
    );
    let _ = store.spool.remove_upload_dir(&upload_id);
    store.note_mutation(now_ms, cancel).await;
    let quoted = match super::super::store::conditions::quoted_etag(&outcome.revision) {
        Ok(etag) => etag,
        Err(error) => {
            return Err(refuse_after_publish(StorageError::provider(
                Some("chunk".to_owned()),
                error.to_string(),
            )));
        }
    };
    let revision = Revision::from_etag(quoted);
    Ok(CompleteMultipartOutcome {
        revision,
        size: Some(total_size),
        checksum: None,
    })
}

/// A repeated complete on a completed upload: the file still sits at the
/// upload's generation, so hand back the committed revision (lost answer).
fn completed_outcome(
    store: &ChunkStore,
    row: &ChunkUploadRow,
) -> Result<CompleteMultipartOutcome, StorageError> {
    let file = store
        .read_file(&row.file_key)
        .map_err(convert::storage_error)?;
    let Some(file) =
        file.filter(|file| !file.is_deleted() && file.generation == row.new_generation)
    else {
        return Err(StorageError::PreconditionFailed);
    };
    let revision = super::super::store::conditions::revision_of(&file)
        .map_err(convert::storage_error)?
        .ok_or(StorageError::PreconditionFailed)?;
    Ok(CompleteMultipartOutcome {
        revision,
        size: Some(file.size),
        checksum: None,
    })
}

/// Advance the local transaction row to VERIFY (idempotent over steps already
/// taken).
fn advance_local_to_verify(
    store: &ChunkStore,
    txn_id: &str,
    now_ms: u64,
) -> Result<(), StorageError> {
    let id = txn_id.to_owned();
    store
        .catalog_write(
            move |tx: &mut rusqlite::Transaction<'_>| -> Result<(), ChunkError> {
                let mut state = txn_state(tx, &id)?.ok_or_else(|| {
                    ChunkError::Operation(format!("transaction {id} disappeared"))
                })?;
                loop {
                    match state {
                        TxnState::Prepare | TxnState::Generate | TxnState::Upload => {
                            let next = state.successor().ok_or_else(|| {
                                ChunkError::Operation(format!(
                                    "transaction {id} has no successor from {state:?}"
                                ))
                            })?;
                            advance_txn(tx, &id, next, now_ms)?;
                            state = next;
                        }
                        TxnState::Verify | TxnState::Commit | TxnState::Complete => break,
                        TxnState::Aborted => {
                            return Err(ChunkError::Txn(TxnError::Aborted { id: id.clone() }));
                        }
                    }
                }
                Ok(())
            },
        )
        .map_err(convert::storage_error)
}

/// Read (or create) the control transaction record and advance it to VERIFY.
async fn sync_control_to_verify(
    store: &ChunkStore,
    row: &ChunkUploadRow,
    txn_id: &str,
    now_ms: u64,
    cancel: &CancellationToken,
) -> Result<(), StorageError> {
    let file_ref = FileRef::of_key(&row.file_key);
    let (mut record, mut etag) = match store
        .plane
        .read_txn(txn_id, cancel.clone())
        .await
        .map_err(convert::control)?
    {
        Some(pair) => pair,
        None => {
            let fresh = TxnRecord {
                format: TXN_FORMAT_VERSION,
                id: txn_id.to_owned(),
                kind: TxnKind::Multipart,
                file_ref: file_ref.clone(),
                file_key: row.file_key.clone(),
                base_generation: row.base_generation,
                new_generation: row.new_generation,
                state: TxnState::Prepare,
                manifest_sha256: None,
                size: 0,
                updated_at_ms: convert::now_i64(now_ms),
            };
            let etag = store
                .plane
                .write_txn(&fresh, None, cancel.clone())
                .await
                .map_err(convert::control)?;
            (fresh, etag)
        }
    };
    if record.file_key != row.file_key
        || record.file_ref != file_ref
        || record.base_generation != row.base_generation
        || record.new_generation != row.new_generation
        || record.kind != TxnKind::Multipart
    {
        return Err(StorageError::InvalidRequest(format!(
            "control transaction record {txn_id} names another file or generation"
        )));
    }
    if record.state == TxnState::Aborted {
        return Err(StorageError::PreconditionFailed);
    }
    while matches!(
        record.state,
        TxnState::Prepare | TxnState::Generate | TxnState::Upload
    ) {
        let next = record.state.successor().ok_or_else(|| {
            StorageError::provider(
                Some("control".to_owned()),
                "transaction record has no successor",
            )
        })?;
        if next == TxnState::Commit {
            break;
        }
        record
            .advance_state(next, convert::now_i64(now_ms))
            .map_err(|error| convert::storage_error(ChunkError::Txn(error)))?;
        etag = store
            .plane
            .write_txn(&record, Some(&etag), cancel.clone())
            .await
            .map_err(convert::control)?;
    }
    Ok(())
}
