//! Shared transaction-row helpers for the store's put, copy and delete paths:
//! `chunk_txn_chunks` inserts/state moves, transaction-row advances, and the
//! abort that rolls a failed attempt back on both planes.
//!
//! The catalog's `chunk_transactions`/`chunk_txn_chunks` statements live in
//! `s3drive-transaction` (T20); the two `chunk_txn_chunks` writes the store
//! needs have no statement module there, so they are plain SQL over the same
//! `IMMEDIATE` door - the schema is the one in `federation/schema.rs` (v3).

use std::sync::{Arc, Mutex, PoisonError};

use rusqlite::params;
use s3drive_catalog::pool::gc::delete_swept_chunk;
use s3drive_catalog::pool::ledger::release_for_chunk;
use s3drive_catalog::pool::{
    Checksum as CatalogChecksum, ChunkEncoding as CatalogEncoding, ChunkId as CatalogChunkId,
    PoolCatalog, chunk_get, pieces_of_chunk,
};
use s3drive_core::Etag;
use s3drive_manifest::{ChunkEncoding, ChunkId, Digest32, FileRef};
use s3drive_transaction::commit::txn_chunks;
use s3drive_transaction::{
    ChunkControlPlane, PublishOutcome, PublishRequest, TxnChunkState, TxnRecord, TxnState,
    abort_txn_tx, advance_txn, publish,
};
use tokio_util::sync::CancellationToken;

use crate::errors::ChunkError;

use super::ChunkStore;
use super::convert::now_i64;

/// One planned chunk row the store writes into `chunk_txn_chunks`.
pub(super) struct PlannedRow<'a> {
    /// Position in the new generation.
    pub(super) index: u64,
    /// Manifest chunk id.
    pub(super) chunk_id: &'a ChunkId,
    /// Logical chunk size.
    pub(super) size: u64,
    /// SHA-256 of the chunk content (manifest form).
    pub(super) checksum: &'a Digest32,
    /// Raw or EC 4+2.
    pub(super) encoding: ChunkEncoding,
    /// Raw copies expected (1 or 2; EC always 1).
    pub(super) copies: u8,
    /// Reused from the base generation / a ready dedup chunk (no upload).
    pub(super) reused: bool,
}

/// The catalog spelling of a content digest (`sha256:<base64>`).
pub(super) fn catalog_checksum(digest: &Digest32) -> Result<String, ChunkError> {
    let wire = crate::digests::checksum_wire(digest)?;
    Ok(CatalogChecksum::from_core(&wire).to_string())
}

/// The catalog spelling of a chunk encoding (`raw` / `ec-4-2`).
pub(super) fn catalog_encoding(encoding: ChunkEncoding) -> CatalogEncoding {
    match encoding {
        ChunkEncoding::Raw => CatalogEncoding::Raw,
        ChunkEncoding::Ec42 => CatalogEncoding::Ec42,
    }
}

/// The catalog's closed chunk id for a manifest chunk id.
pub(super) fn catalog_chunk_id(id: &ChunkId) -> Result<CatalogChunkId, ChunkError> {
    Ok(CatalogChunkId::parse(&id.to_hex())?)
}

/// Insert every planned chunk row of a transaction in one catalog transaction.
pub(super) fn insert_txn_chunks(
    store: &ChunkStore,
    txn_id: &str,
    rows: &[PlannedRow<'_>],
) -> Result<(), ChunkError> {
    let encoded: Vec<(i64, String, i64, String, &'static str, i64, &'static str)> = rows
        .iter()
        .map(|row| {
            let index = i64::try_from(row.index).map_err(|_| {
                ChunkError::Operation(format!(
                    "chunk index {} does not fit the catalog",
                    row.index
                ))
            })?;
            let size = i64::try_from(row.size).map_err(|_| {
                ChunkError::Operation(format!("chunk size {} does not fit the catalog", row.size))
            })?;
            Ok((
                index,
                row.chunk_id.to_hex(),
                size,
                catalog_checksum(row.checksum)?,
                catalog_encoding(row.encoding).as_str(),
                i64::from(row.copies),
                if row.reused { "reused" } else { "planned" },
            ))
        })
        .collect::<Result<_, ChunkError>>()?;
    store.catalog_write(|tx| -> Result<(), ChunkError> {
        for (index, chunk_id, size, checksum, encoding, copies, state) in &encoded {
            tx.execute(
                "INSERT INTO chunk_txn_chunks
                    (txn_id, chunk_index, chunk_id, size, checksum, encoding, copies, state)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    txn_id, index, chunk_id, size, checksum, encoding, copies, state
                ],
            )?;
        }
        Ok(())
    })
}

/// Move one planned chunk row along the transaction's chunk state machine.
pub(super) fn set_txn_chunk_state(
    store: &ChunkStore,
    txn_id: &str,
    chunk_index: u64,
    state: TxnChunkState,
) -> Result<(), ChunkError> {
    let index = i64::try_from(chunk_index).map_err(|_| {
        ChunkError::Operation(format!(
            "chunk index {chunk_index} does not fit the catalog"
        ))
    })?;
    store.catalog_write(|tx| -> Result<(), ChunkError> {
        tx.execute(
            "UPDATE chunk_txn_chunks SET state = ?3 WHERE txn_id = ?1 AND chunk_index = ?2",
            params![txn_id, index, state.as_str()],
        )?;
        Ok(())
    })
}

/// Mark every uploaded chunk row of the transaction as verified (VERIFY step;
/// the piece writer already head-checked and promoted every piece before its
/// `write_chunk` returned).
pub(super) fn verify_uploaded_txn_chunks(
    store: &ChunkStore,
    txn_id: &str,
) -> Result<(), ChunkError> {
    store.catalog_write(|tx| -> Result<(), ChunkError> {
        tx.execute(
            "UPDATE chunk_txn_chunks SET state = 'verified'
              WHERE txn_id = ?1 AND state = 'uploaded'",
            params![txn_id],
        )?;
        Ok(())
    })
}

/// Advance the local `chunk_transactions` row one legal step.
pub(super) fn advance_local(
    store: &ChunkStore,
    txn_id: &str,
    next: TxnState,
    now_ms: u64,
) -> Result<(), ChunkError> {
    store.catalog_write(|tx| -> Result<(), ChunkError> {
        advance_txn(tx, txn_id, next, now_ms)?;
        Ok(())
    })
}

/// Advance the control transaction record one legal step under `If-Match`.
pub(super) async fn advance_control(
    plane: &ChunkControlPlane,
    record: &mut TxnRecord,
    etag: &mut Etag,
    next: TxnState,
    now_ms: u64,
    cancel: &CancellationToken,
) -> Result<(), ChunkError> {
    if record.state == next {
        return Ok(());
    }
    record.advance_state(next, now_i64(now_ms))?;
    let new_etag = plane.write_txn(record, Some(etag), cancel.clone()).await?;
    *etag = new_etag;
    Ok(())
}

/// Abort a failed attempt on the control plane (best effort, like the publish
/// protocol's explicit-abort helper).
pub(super) async fn abort_control(
    plane: &ChunkControlPlane,
    record: &mut TxnRecord,
    etag: Option<&Etag>,
    now_ms: u64,
    cancel: &CancellationToken,
) {
    let Some(etag) = etag else {
        return;
    };
    if record.state.is_terminal() {
        return;
    }
    let Ok(next) = record.state.advance(TxnState::Aborted) else {
        return;
    };
    record.state = next;
    record.updated_at_ms = now_i64(now_ms);
    let _ = plane.write_txn(record, Some(etag), cancel.clone()).await;
}

/// Abort a failed local transaction: `aborted`, reservations released, empty
/// unready chunk rows removed (the T21 rollback rule, applied locally when the
/// writer already knows nothing was published).
pub(super) fn abort_local(store: &ChunkStore, txn_id: &str, now_ms: u64) -> Result<(), ChunkError> {
    store.catalog_write(|tx| -> Result<(), ChunkError> {
        abort_txn_tx(tx, txn_id, now_ms)?;
        let chunks = txn_chunks(tx, txn_id)?;
        for chunk in &chunks {
            release_for_chunk(tx, &chunk.chunk_id)?;
            if let Some(row) = chunk_get(tx, &chunk.chunk_id)?
                && !row.ready
                && pieces_of_chunk(tx, &chunk.chunk_id)?.is_empty()
            {
                let _ = delete_swept_chunk(tx, &chunk.chunk_id)?;
            }
        }
        Ok(())
    })
}

/// Abort an attempt on both planes. Errors are ignored: the caller is already
/// returning the refusal that made it walk away.
pub(super) async fn abort_transaction(
    store: &ChunkStore,
    txn_id: &str,
    record: &mut TxnRecord,
    etag: Option<&Etag>,
    now_ms: u64,
    cancel: &CancellationToken,
) {
    let _ = abort_local(store, txn_id, now_ms);
    abort_control(&store.plane, record, etag, now_ms, cancel).await;
}

/// Everything the publish protocol needs, owned so it can cross into the
/// catalog worker thread.
pub(super) struct OwnedPublish {
    pub(super) txn_id: String,
    pub(super) file_key: String,
    pub(super) file_ref: FileRef,
    pub(super) base_generation: u64,
    pub(super) prev_head_etag: Option<Etag>,
    pub(super) manifest_bytes: Vec<u8>,
    pub(super) now_ms: u64,
}

/// Run the T20 publish protocol with the catalog held exclusively on the
/// worker (see `offload`).
///
/// Publish decides its own abort semantics: an explicit refusal aborts the
/// transaction on both planes; a storage failure after a control write leaves
/// it for recovery. The caller must not abort blindly afterwards.
pub(super) async fn publish_owned(
    store: &ChunkStore,
    owned: OwnedPublish,
    cancel: CancellationToken,
) -> Result<PublishOutcome, ChunkError> {
    let catalog = Arc::clone(&store.catalog);
    let plane = Arc::clone(&store.plane);
    super::offload::with_exclusive_catalog(catalog, move |catalog| {
        Box::pin(async move {
            let request = PublishRequest {
                txn_id: &owned.txn_id,
                file_key: &owned.file_key,
                file_ref: &owned.file_ref,
                base_generation: owned.base_generation,
                prev_head_etag: owned.prev_head_etag.as_ref(),
                manifest_bytes: &owned.manifest_bytes,
                now_ms: owned.now_ms,
            };
            Ok(publish(catalog, &plane, &request, cancel).await?)
        })
    })
    .await
}

/// The pieces of one chunk index in the catalog, read for the piece deleter.
pub(super) fn read_pieces_for_index(
    catalog: &Arc<Mutex<PoolCatalog>>,
    chunk_id: &ChunkId,
    piece_index: u8,
) -> Result<Vec<s3drive_catalog::pool::PieceRow>, ChunkError> {
    let cat_id = catalog_chunk_id(chunk_id)?;
    let guard = catalog.lock().unwrap_or_else(PoisonError::into_inner);
    let rows = guard
        .read_with(|conn| pieces_of_chunk(conn, &cat_id))
        .map_err(ChunkError::Catalog)?;
    Ok(rows
        .into_iter()
        .filter(|row| row.piece_index == piece_index)
        .collect())
}
