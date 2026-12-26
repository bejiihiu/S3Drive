//! Migrating one live v2 object into a chunked generation in the v3 catalog.
//!
//! The shape is the normal write path, in one file (design §4.7 step 3):
//! read the whole old object from the best v2 copy, split it by the chunk
//! policy, plan the generation, open a `put` transaction on both planes,
//! write every chunk through [`PieceWriter`] (placement, admission, reserve,
//! intent, `CreateNew`, commit, verify, ready), build the canonical manifest
//! and publish it through [`s3drive_transaction::publish`] (manifest
//! `CreateNew`, head `CreateNew`, one local catalog transaction committing
//! generation 1 with `file_key` = the old key, `file_ref = blake3(file_key)`,
//! then the control record and the `file-commit` journal record).
//!
//! Any object-level refusal (hostile key, unreadable source, bad checksum,
//! chunking/plan refusal, member or control failure) aborts the open
//! transaction and comes back as `Err(reason)` so the caller lists it per key
//! and moves on; only cancellation (and a broken local catalog handle) is
//! fatal to the run.

use std::sync::{Arc, Mutex, PoisonError};

use s3drive_capacity::PoolLimits;
use s3drive_catalog::legacy_v2::{LegacyLocation, LegacyObject};
use s3drive_catalog::pool::{PoolCatalog, validate_file_key};
use s3drive_core::Etag;
use s3drive_fleet::Fleet;
use s3drive_pool::PiecePlacement;
use s3drive_transaction::{
    ChunkControlPlane, PublishRequest, TXN_FORMAT_VERSION, TxnKind, TxnRecord, TxnStart, TxnState,
    abort_txn, advance_txn, begin_txn, publish,
};
use tokio_util::sync::CancellationToken;

use crate::chunking::split_slice;
use crate::piece_write::{ChunkWrite, PieceWriter};
use crate::plan::{DedupProbe, NewChunk, plan_generation};
use crate::policy::ChunkPolicy;

use super::MigrateError;
use super::plan::{self, protection_name};
use super::read::{read_source, reserved_key};

/// Everything one file migration needs from the run (borrowed for its life).
pub(super) struct FileContext<'a> {
    pub fleet: &'a Arc<Fleet>,
    pub placement: &'a Arc<dyn PiecePlacement>,
    pub policy: &'a ChunkPolicy,
    pub limits: &'a PoolLimits,
    pub plane: &'a ChunkControlPlane,
    pub dedup_key: Option<&'a [u8; 32]>,
    pub paths: Option<&'a dyn super::MigratePaths>,
    pub now_ms: u64,
    pub cancel: &'a CancellationToken,
}

/// What a successful file migration wrote, for the report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct MigratedFile {
    pub chunks: u64,
    pub pieces: u64,
    pub bytes_read: u64,
    pub bytes_written: u64,
}

/// What the async half hands to the publish step once the catalog is unwrapped.
struct PreparedPublish {
    start: TxnStart,
    manifest_bytes: Vec<u8>,
    chunks: u64,
    pieces: u64,
    bytes_written: u64,
}

fn with_catalog<T>(shared: &Arc<Mutex<PoolCatalog>>, f: impl FnOnce(&mut PoolCatalog) -> T) -> T {
    let mut guard = shared.lock().unwrap_or_else(PoisonError::into_inner);
    f(&mut guard)
}

/// Abort the open transaction on both planes (best effort for the control
/// record; the local row is authoritative and recovery settles the rest).
async fn abort_file_txn(
    shared: &Arc<Mutex<PoolCatalog>>,
    ctx: &FileContext<'_>,
    txn_id: &str,
    control: Option<&(TxnRecord, Etag)>,
) {
    let _ = with_catalog(shared, |catalog| abort_txn(catalog, txn_id, ctx.now_ms));
    if let Some((record, etag)) = control
        && !record.state.is_terminal()
    {
        let mut record = record.clone();
        record.state = TxnState::Aborted;
        record.updated_at_ms = record.updated_at_ms.saturating_add(1);
        let _ = ctx
            .plane
            .write_txn(&record, Some(etag), ctx.cancel.clone())
            .await;
    }
}

/// Migrate one object. `catalog` is taken out and put back on every return
/// path, so the run keeps one connection across files (and the writer can
/// share it as an `Arc<Mutex<..>>` while it writes chunks).
///
/// The outer `Result` is fatal (cancellation or a lost catalog handle); the
/// inner `Result` is the per-file outcome.
pub(super) async fn migrate_one(
    catalog: &mut Option<PoolCatalog>,
    ctx: &FileContext<'_>,
    object: &LegacyObject,
    locations: &[LegacyLocation],
) -> Result<Result<MigratedFile, String>, MigrateError> {
    let Some(owned) = catalog.take() else {
        return Err(MigrateError::Precondition(
            "the migration catalog handle was missing".to_owned(),
        ));
    };
    let pool = ctx.fleet.pool();
    if let Err(error) = validate_file_key(&object.key) {
        *catalog = Some(owned);
        return Ok(Err(format!("refused file key: {error}")));
    }
    if reserved_key(&pool, &object.key) {
        *catalog = Some(owned);
        return Ok(Err(
            "refused file key: it is under a reserved prefix".to_owned()
        ));
    }
    let Ok(now_i64) = i64::try_from(ctx.now_ms) else {
        *catalog = Some(owned);
        return Err(MigrateError::Precondition(
            "now_ms does not fit the catalog's timestamp".to_owned(),
        ));
    };
    let data = match read_source(ctx.fleet, &pool, object, locations, ctx.cancel).await {
        Ok(data) => data,
        Err(reason) => {
            if ctx.cancel.is_cancelled() {
                *catalog = Some(owned);
                return Err(MigrateError::Cancelled);
            }
            *catalog = Some(owned);
            return Ok(Err(reason));
        }
    };
    let protection = plan::protection_for(ctx.policy, ctx.paths, &object.key);
    let logical_path = ctx.paths.and_then(|paths| paths.logical_path(&object.key));
    let slices = match split_slice(&data, ctx.policy.chunk_size) {
        Ok(slices) => slices,
        Err(error) => {
            *catalog = Some(owned);
            return Ok(Err(error.to_string()));
        }
    };
    let new_chunks: Vec<NewChunk<'_>> = slices.iter().map(|slice| NewChunk::new(slice)).collect();

    let shared = Arc::new(Mutex::new(owned));
    let writer = match PieceWriter::new(
        Arc::clone(ctx.fleet),
        Arc::clone(&shared),
        Arc::clone(ctx.placement),
        ctx.policy.clone(),
        ctx.limits.clone(),
    ) {
        Ok(writer) => writer,
        Err(error) => {
            let owned = take_back(shared)?;
            *catalog = Some(owned);
            return Ok(Err(error.to_string()));
        }
    };

    let prepared: Result<PreparedPublish, String> = async {
        let probe = if ctx.policy.dedup {
            Some(writer.dedup_probe())
        } else {
            None
        };
        let probe_ref: Option<&dyn DedupProbe> = match &probe {
            Some(probe) => Some(probe as &dyn DedupProbe),
            None => None,
        };
        let planned = plan_generation(
            None,
            &new_chunks,
            ctx.policy,
            protection,
            ctx.dedup_key,
            probe_ref,
        )
        .map_err(|error| error.to_string())?;
        let size = planned.size;
        let start = TxnStart::new(
            TxnKind::Put,
            object.key.clone(),
            0,
            ctx.policy.chunk_size,
            size,
            ctx.now_ms,
        );
        let mut record = TxnRecord {
            format: TXN_FORMAT_VERSION,
            id: start.id.clone(),
            kind: TxnKind::Put,
            file_ref: start.file_ref.clone(),
            file_key: object.key.clone(),
            base_generation: 0,
            new_generation: 1,
            state: TxnState::Prepare,
            manifest_sha256: None,
            size,
            updated_at_ms: now_i64,
        };
        let etag = match ctx.plane.write_txn(&record, None, ctx.cancel.clone()).await {
            Ok(etag) => etag,
            Err(error) => return Err(error.to_string()),
        };
        let local = with_catalog(&shared, |catalog| -> Result<(), String> {
            catalog
                .write_immediate(|tx| begin_txn(tx, &start))
                .map_err(|error| error.to_string())?;
            for next in [TxnState::Generate, TxnState::Upload, TxnState::Verify] {
                catalog
                    .write_immediate(|tx| advance_txn(tx, &start.id, next, ctx.now_ms))
                    .map_err(|error| error.to_string())?;
            }
            Ok(())
        });
        if let Err(reason) = local {
            abort_file_txn(&shared, ctx, &start.id, Some(&(record, etag))).await;
            return Err(reason);
        }
        // the local row is the authoritative FSM; the control record is kept
        // level with it when the member lets us (a record left at prepare is
        // fine too, publish leaves it for recovery)
        let mut verify_record = record.clone();
        verify_record.state = TxnState::Verify;
        verify_record.updated_at_ms = record.updated_at_ms.saturating_add(1);
        let etag = match ctx
            .plane
            .write_txn(&verify_record, Some(&etag), ctx.cancel.clone())
            .await
        {
            Ok(etag) => {
                record = verify_record;
                etag
            }
            Err(_) => etag,
        };

        let mut pieces = 0_u64;
        let mut bytes_written = 0_u64;
        for (planned_chunk, slice) in planned.chunks.iter().zip(slices.iter().copied()) {
            if ctx.cancel.is_cancelled() {
                abort_file_txn(&shared, ctx, &start.id, Some(&(record, etag))).await;
                return Err("cancelled".to_owned());
            }
            let mut write = ChunkWrite::new(planned_chunk.id, slice, protection);
            if let Some(path) = logical_path.as_deref() {
                write = write.with_path(path);
            }
            match writer.write_chunk(write, ctx.now_ms, ctx.cancel).await {
                Ok(written) => {
                    if written.chunk_id != planned_chunk.id
                        || written.blocks_digest != planned_chunk.blocks_digest
                    {
                        abort_file_txn(&shared, ctx, &start.id, Some(&(record, etag))).await;
                        return Err(
                            "the piece writer returned a chunk that differs from the plan"
                                .to_owned(),
                        );
                    }
                    pieces = pieces.saturating_add(written.pieces.len() as u64);
                    bytes_written = bytes_written.saturating_add(written.bytes);
                }
                Err(error) => {
                    abort_file_txn(&shared, ctx, &start.id, Some(&(record, etag))).await;
                    return Err(format!(
                        "chunk {} ({}): {error}",
                        planned_chunk.index,
                        protection_name(protection)
                    ));
                }
            }
        }
        let manifest = planned.manifest(start.file_ref.clone(), now_i64);
        let manifest_bytes = manifest
            .encode(plan::manifest_cap(ctx.policy))
            .map_err(|error| format!("cannot encode the manifest: {error}"))?;
        Ok(PreparedPublish {
            start,
            manifest_bytes,
            chunks: planned.chunks.len() as u64,
            pieces,
            bytes_written,
        })
    }
    .await;

    drop(writer);
    let mut owned = take_back(shared)?;
    if ctx.cancel.is_cancelled() {
        *catalog = Some(owned);
        return Err(MigrateError::Cancelled);
    }
    let prepared = match prepared {
        Ok(prepared) => prepared,
        Err(reason) => {
            *catalog = Some(owned);
            return Ok(Err(reason));
        }
    };
    let request = PublishRequest {
        txn_id: &prepared.start.id,
        file_key: &object.key,
        file_ref: &prepared.start.file_ref,
        base_generation: 0,
        prev_head_etag: None,
        manifest_bytes: &prepared.manifest_bytes,
        now_ms: ctx.now_ms,
    };
    let published = publish(&mut owned, ctx.plane, &request, ctx.cancel.clone()).await;
    *catalog = Some(owned);
    match published {
        Ok(_) => Ok(Ok(MigratedFile {
            chunks: prepared.chunks,
            pieces: prepared.pieces,
            bytes_read: object.size,
            bytes_written: prepared.bytes_written,
        })),
        Err(error) => {
            if ctx.cancel.is_cancelled() {
                Err(MigrateError::Cancelled)
            } else {
                Ok(Err(format!("publish failed: {error}")))
            }
        }
    }
}

/// Take the catalog back out of the mutex after the writer was dropped.
fn take_back(shared: Arc<Mutex<PoolCatalog>>) -> Result<PoolCatalog, MigrateError> {
    match Arc::try_unwrap(shared) {
        Ok(mutex) => Ok(mutex.into_inner().unwrap_or_else(PoisonError::into_inner)),
        Err(_) => Err(MigrateError::Precondition(
            "internal: the migration catalog handle is still shared".to_owned(),
        )),
    }
}
