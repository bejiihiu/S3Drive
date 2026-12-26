//! `delete`: tombstone a file and publish the deleted head (design §5.3.2).
//!
//! Order: the transaction is prepared and moved to `commit`, the deleted head
//! is published under `If-Match` (the control-plane visibility point), then the
//! local tombstone and the transaction's `complete` land in one catalog
//! transaction, and the `file-delete` journal record is appended at the bumped
//! `pool_state.seq`. A crash after the head rolls forward through T21 recovery;
//! a lost head race aborts the transaction with nothing changed locally. No
//! chunk bytes are deleted here - the old chunks become unreachable and GC
//! collects them after the grace period.

use s3drive_catalog::pool::{FileTombstone, TombstoneOutcome, file_get, tombstone_file};
use s3drive_manifest::{FileRef, HEAD_FORMAT_VERSION, HeadRecord};
use s3drive_storage::{DeleteRequest, StorageError, ensure_not_cancelled};
use s3drive_transaction::{
    ControlError, FILE_DELETE_PAYLOAD_FORMAT, FileDeletePayload, JournalKind, TXN_FORMAT_VERSION,
    TxnKind, TxnRecord, TxnStart, TxnState, advance_txn, begin_txn, mark_txn_commit,
    mark_txn_complete,
};
use tokio_util::sync::CancellationToken;

use crate::errors::ChunkError;

use super::ChunkStore;
use super::conditions;
use super::convert;
use super::txns;

/// Delete one object: local tombstone + conditional head + journal record.
pub(super) async fn delete(
    store: &ChunkStore,
    request: DeleteRequest,
    cancel: CancellationToken,
) -> Result<(), StorageError> {
    ensure_not_cancelled(&cancel)?;
    let now_ms = convert::now_ms();
    let key = request.key;
    let file_key = key.as_str().to_owned();
    let file_ref = FileRef::of_key(&file_key);

    let row = store
        .read_file(&file_key)
        .map_err(convert::storage_error)?
        .filter(|row| !row.is_deleted())
        .ok_or_else(|| StorageError::NotFound { key: key.clone() })?;
    let revision = conditions::revision_of(&row)
        .map_err(convert::storage_error)?
        .ok_or_else(|| StorageError::NotFound { key: key.clone() })?;
    conditions::check_delete_condition(&request.condition, Some(&revision))?;
    let sha = row
        .manifest_sha256
        .clone()
        .ok_or_else(|| StorageError::NotFound { key: key.clone() })?;
    let base_generation = row.generation;
    let new_generation = base_generation
        .checked_add(1)
        .ok_or_else(|| StorageError::provider(None, "the generation counter is at its ceiling"))?;
    let size = row.size;
    let chunk_size = row.chunk_size;
    let manifest_key = store.plane.manifest_key(&file_ref, base_generation);

    // --- PREPARE .. COMMIT locally (a delete uploads nothing) ---
    let start = TxnStart::new(
        TxnKind::Delete,
        file_key.clone(),
        base_generation,
        chunk_size,
        size,
        now_ms,
    );
    let txn_id = start.id.clone();
    let key_for_tx = file_key.clone();
    let manifest_key_for_tx = manifest_key.clone();
    let sha_for_tx = sha.clone();
    let prepared = store.catalog_write(move |tx| -> Result<(), ChunkError> {
        let current = file_get(tx, &key_for_tx)?
            .filter(|row| !row.is_deleted())
            .ok_or_else(|| ChunkError::Conflict {
                file: key_for_tx.clone(),
                base: base_generation,
                current: 0,
            })?;
        if current.generation != base_generation {
            return Err(ChunkError::Conflict {
                file: key_for_tx.clone(),
                base: base_generation,
                current: current.generation,
            });
        }
        begin_txn(tx, &start)?;
        advance_txn(tx, &start.id, TxnState::Generate, now_ms)?;
        advance_txn(tx, &start.id, TxnState::Upload, now_ms)?;
        advance_txn(tx, &start.id, TxnState::Verify, now_ms)?;
        mark_txn_commit(
            tx,
            &start.id,
            &manifest_key_for_tx,
            &sha_for_tx,
            size,
            now_ms,
        )?;
        Ok(())
    });
    if let Err(error) = prepared {
        return Err(convert::storage_error(error));
    }

    let mut control = TxnRecord {
        format: TXN_FORMAT_VERSION,
        id: txn_id.clone(),
        kind: TxnKind::Delete,
        file_ref: file_ref.clone(),
        file_key: file_key.clone(),
        base_generation,
        new_generation,
        state: TxnState::Prepare,
        manifest_sha256: None,
        size,
        updated_at_ms: convert::now_i64(now_ms),
    };
    let mut control_etag = match store.plane.write_txn(&control, None, cancel.clone()).await {
        Ok(etag) => etag,
        Err(error) => {
            let _ = txns::abort_local(store, &txn_id, now_ms);
            return Err(convert::control(error));
        }
    };
    for next in [
        TxnState::Generate,
        TxnState::Upload,
        TxnState::Verify,
        TxnState::Commit,
    ] {
        if next == TxnState::Commit {
            control.manifest_sha256 = Some(sha.clone());
            control.size = size;
        }
        if let Err(error) = txns::advance_control(
            &store.plane,
            &mut control,
            &mut control_etag,
            next,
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
    }

    // --- deleted head under If-Match ---
    let head_now = match store.plane.read_head(&file_ref, cancel.clone()).await {
        Ok(head) => head,
        Err(error) => {
            txns::abort_transaction(
                store,
                &txn_id,
                &mut control,
                Some(&control_etag),
                now_ms,
                &cancel,
            )
            .await;
            return Err(convert::control(error));
        }
    };
    let our_delete = |head: &HeadRecord| {
        head.generation == new_generation && head.deleted && head.manifest_sha256 == sha
    };
    let head_etag = match &head_now {
        Some((head, etag)) if our_delete(head) => etag.clone(),
        Some((head, etag))
            if head.generation == base_generation
                && !head.deleted
                && head.manifest_sha256 == sha =>
        {
            let record = HeadRecord {
                format: HEAD_FORMAT_VERSION,
                epoch: store.plane.epoch().to_owned(),
                file_ref: file_ref.clone(),
                generation: new_generation,
                manifest_key: manifest_key.clone(),
                manifest_sha256: sha.clone(),
                size,
                chunk_size,
                deleted: true,
                committed_at_ms: convert::now_i64(now_ms),
            };
            match store
                .plane
                .publish_head(&record, Some(etag), cancel.clone())
                .await
            {
                Ok(etag) => etag,
                Err(ControlError::PreconditionFailed { .. }) => {
                    txns::abort_transaction(
                        store,
                        &txn_id,
                        &mut control,
                        Some(&control_etag),
                        now_ms,
                        &cancel,
                    )
                    .await;
                    return Err(StorageError::PreconditionFailed);
                }
                Err(ControlError::Cancelled) => {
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
                // a transport failure leaves the transaction at `commit` for
                // recovery: the head is the visibility point and may or may not
                // have landed
                Err(error) => return Err(convert::control(error)),
            }
        }
        _ => {
            txns::abort_transaction(
                store,
                &txn_id,
                &mut control,
                Some(&control_etag),
                now_ms,
                &cancel,
            )
            .await;
            return Err(StorageError::PreconditionFailed);
        }
    };

    // --- local tombstone + transaction complete (one transaction) ---
    let tombstone = FileTombstone {
        file_key: file_key.clone(),
        base_generation,
        head_etag: Some(head_etag.as_str().to_owned()),
        now_ms,
    };
    let txn_id_for_tx = txn_id.clone();
    let manifest_key_for_tx = manifest_key.clone();
    let sha_for_tx = sha.clone();
    let etag_text = head_etag.as_str().to_owned();
    let committed = store.catalog_write(move |tx| -> Result<TombstoneOutcome, ChunkError> {
        let outcome = tombstone_file(tx, tombstone)?;
        mark_txn_complete(
            tx,
            &txn_id_for_tx,
            &manifest_key_for_tx,
            &sha_for_tx,
            Some(&etag_text),
            now_ms,
        )?;
        Ok(outcome)
    });
    let outcome = match committed {
        Ok(outcome) => outcome,
        // the head is already out: recovery rolls the local side forward
        Err(error) => return Err(convert::storage_error(error)),
    };

    // --- control record complete (best effort) + file-delete journal record ---
    if txns::advance_control(
        &store.plane,
        &mut control,
        &mut control_etag,
        TxnState::Complete,
        now_ms,
        &cancel,
    )
    .await
    .is_err()
    {
        store.note_behind();
    }
    let payload = FileDeletePayload {
        format: FILE_DELETE_PAYLOAD_FORMAT,
        file_key,
        file_ref: file_ref.as_str().to_owned(),
        generation: new_generation,
        base_generation,
        manifest_sha256: Some(sha),
        size,
        chunk_size,
        deleted_at_ms: now_ms,
    };
    let payload_bytes = payload
        .to_json()
        .map_err(|error| convert::storage_error(ChunkError::Txn(error)))?;
    match store
        .plane
        .append_journal_at(
            outcome.seq,
            JournalKind::FileDelete,
            &payload_bytes,
            cancel.clone(),
        )
        .await
    {
        Ok(_) => {}
        Err(error) if journal_behind(&error) => store.note_behind(),
        Err(error) => return Err(convert::control(error)),
    }
    store.note_mutation(now_ms, &cancel).await;
    Ok(())
}

/// A journal append that could not reach the control member or found the chain
/// not yet ready is "behind", not a failed commit (same rule as publish).
fn journal_behind(error: &ControlError) -> bool {
    matches!(
        error,
        ControlError::Storage(_)
            | ControlError::Cancelled
            | ControlError::PreconditionFailed { .. }
            | ControlError::NotFound { .. }
    )
}
