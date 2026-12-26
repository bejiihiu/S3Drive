//! `copy`: clone the source generation's manifest references into a new
//! destination generation without moving bytes (design §5.2 step 8).
//!
//! The source's current manifest is fetched from the control plane (metadata
//! only, sha-verified), re-addressed to the destination `file_ref` and next
//! generation, and published through T20. Every chunk id stays the same, so
//! the copy shares the source's chunks and costs no member read or write. The
//! source `ReadCondition` is checked against the source revision and the
//! destination `WriteCondition` before anything is written; `capabilities.copy`
//! is `false` but the method is implemented as this ref clone.

use s3drive_catalog::pool::{chunk_get, file_get};
use s3drive_core::{Etag, Revision};
use s3drive_manifest::{FileRef, MANIFEST_FORMAT_VERSION, Manifest};
use s3drive_storage::{CopyOutcome, CopyRequest, StorageError, ensure_not_cancelled};
use s3drive_transaction::{
    JournalSync, TXN_FORMAT_VERSION, TxnKind, TxnRecord, TxnStart, TxnState, advance_txn, begin_txn,
};
use tokio_util::sync::CancellationToken;

use crate::errors::ChunkError;

use super::ChunkStore;
use super::conditions;
use super::convert;
use super::txns;

/// Clone one file's current generation into another key under both conditions.
pub(super) async fn copy(
    store: &ChunkStore,
    request: CopyRequest,
    cancel: CancellationToken,
) -> Result<CopyOutcome, StorageError> {
    ensure_not_cancelled(&cancel)?;
    let now_ms = convert::now_ms();
    let source_key = request.source.as_str().to_owned();
    let dest_key = request.destination.as_str().to_owned();

    // --- source: row, revision, condition, manifest ---
    let source_row = store
        .read_file(&source_key)
        .map_err(convert::storage_error)?
        .filter(|row| !row.is_deleted())
        .ok_or_else(|| StorageError::NotFound {
            key: request.source.clone(),
        })?;
    let source_revision = conditions::revision_of(&source_row)
        .map_err(convert::storage_error)?
        .ok_or_else(|| StorageError::NotFound {
            key: request.source.clone(),
        })?;
    conditions::check_read_condition(&request.source_condition, Some(&source_revision))?;
    let source_sha = source_row
        .manifest_sha256
        .clone()
        .ok_or_else(|| StorageError::NotFound {
            key: request.source.clone(),
        })?;
    let source_ref = FileRef::of_key(&source_key);
    let source_manifest = store
        .plane
        .get_manifest(
            &source_ref,
            source_row.generation,
            &source_sha,
            cancel.clone(),
        )
        .await
        .map_err(convert::control)?;
    source_manifest.validate().map_err(convert::manifest)?;

    // --- destination: row, condition ---
    let dest_row = store.read_file(&dest_key).map_err(convert::storage_error)?;
    conditions::check_write_condition(&request.condition, dest_row.as_ref())?;
    let base_generation = dest_row.as_ref().map_or(0, |row| row.generation);
    let new_generation = base_generation
        .checked_add(1)
        .ok_or_else(|| StorageError::provider(None, "the generation counter is at its ceiling"))?;
    let dest_ref = FileRef::of_key(&dest_key);
    let dest_live = dest_row.as_ref().is_some_and(|row| !row.is_deleted());
    let dest_deleted = dest_row.as_ref().is_some_and(|row| row.is_deleted());

    let manifest = Manifest {
        format: MANIFEST_FORMAT_VERSION,
        file_ref: dest_ref.clone(),
        generation: new_generation,
        parent_generation: (base_generation > 0).then_some(base_generation),
        size: source_manifest.size,
        chunk_size: source_manifest.chunk_size,
        block_size: source_manifest.block_size,
        chunks: source_manifest.chunks.clone(),
        created_at_ms: convert::now_i64(now_ms),
        enc: source_manifest.enc,
    };
    manifest.validate().map_err(convert::manifest)?;
    let manifest_bytes = manifest
        .encode(store.policy.max_manifest_bytes)
        .map_err(convert::manifest)?;

    // --- head at PREPARE (same rule as put) ---
    let head_at_prepare = store
        .plane
        .read_head(&dest_ref, cancel.clone())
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
            let row_sha = dest_row
                .as_ref()
                .and_then(|row| row.manifest_sha256.as_deref());
            let matches_live = dest_live
                && base_generation > 0
                && head.generation == base_generation
                && !head.deleted
                && Some(head.manifest_sha256.as_str()) == row_sha;
            let matches_tombstone = dest_deleted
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

    // --- every chunk the clone names must exist and be ready ---
    struct RefFacts {
        index: u64,
        id: s3drive_manifest::ChunkId,
        size: u64,
        checksum: s3drive_manifest::Digest32,
        encoding: s3drive_manifest::ChunkEncoding,
        copies: u8,
    }
    let mut facts: Vec<RefFacts> = Vec::with_capacity(manifest.chunks.len());
    for chunk in &manifest.chunks {
        let cat_id = txns::catalog_chunk_id(&chunk.id).map_err(convert::storage_error)?;
        let (copies, ready) = store
            .catalog_read(|conn| -> Result<(u8, bool), ChunkError> {
                let row = chunk_get(conn, &cat_id)?.ok_or_else(|| ChunkError::Integrity {
                    what: format!("chunk {} row", chunk.id),
                    expected: "a chunks row".to_owned(),
                    actual: "missing".to_owned(),
                })?;
                Ok((row.copies, row.ready))
            })
            .map_err(convert::storage_error)?;
        if !ready {
            return Err(convert::storage_error(ChunkError::Integrity {
                what: format!("chunk {} ready flag", chunk.id),
                expected: "a ready chunk".to_owned(),
                actual: "not ready".to_owned(),
            }));
        }
        facts.push(RefFacts {
            index: chunk.index,
            id: chunk.id,
            size: u64::from(chunk.size),
            checksum: chunk.checksum,
            encoding: chunk.encoding,
            copies,
        });
    }

    // --- PREPARE .. VERIFY locally and on the control plane ---
    let start = TxnStart::new(
        TxnKind::Copy,
        dest_key.clone(),
        base_generation,
        manifest.chunk_size,
        manifest.size,
        now_ms,
    );
    let txn_id = start.id.clone();
    let key_for_tx = dest_key.clone();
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
        advance_txn(tx, &start.id, TxnState::Generate, now_ms)?;
        advance_txn(tx, &start.id, TxnState::Upload, now_ms)?;
        advance_txn(tx, &start.id, TxnState::Verify, now_ms)?;
        Ok(())
    });
    if let Err(error) = prepared {
        return Err(convert::storage_error(error));
    }
    let mut control = TxnRecord {
        format: TXN_FORMAT_VERSION,
        id: txn_id.clone(),
        kind: TxnKind::Copy,
        file_ref: dest_ref.clone(),
        file_key: dest_key.clone(),
        base_generation,
        new_generation,
        state: TxnState::Prepare,
        manifest_sha256: None,
        size: manifest.size,
        updated_at_ms: convert::now_i64(now_ms),
    };
    let mut control_etag = match store.plane.write_txn(&control, None, cancel.clone()).await {
        Ok(etag) => etag,
        Err(error) => {
            let _ = txns::abort_local(store, &txn_id, now_ms);
            return Err(convert::control(error));
        }
    };
    for next in [TxnState::Generate, TxnState::Upload, TxnState::Verify] {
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
    let planned: Vec<txns::PlannedRow<'_>> = facts
        .iter()
        .map(|fact| txns::PlannedRow {
            index: fact.index,
            chunk_id: &fact.id,
            size: fact.size,
            checksum: &fact.checksum,
            encoding: fact.encoding,
            copies: fact.copies,
            reused: true,
        })
        .collect();
    if let Err(error) = txns::insert_txn_chunks(store, &txn_id, &planned) {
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

    // --- publish the cloned manifest ---
    let owned = txns::OwnedPublish {
        txn_id,
        file_key: dest_key,
        file_ref: dest_ref,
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
    Ok(CopyOutcome {
        key: request.destination,
        revision,
    })
}
