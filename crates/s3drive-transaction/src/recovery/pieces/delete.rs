//! `delete_piece` recovery: confirm the source is gone or delete it under the
//! etag recorded at intent time; a moved etag is flagged, never deleted.

use rusqlite::Transaction;
use s3drive_catalog::pool::model::PieceIntentRow;
use s3drive_catalog::pool::{PoolCatalog, piece_delete_confirmed};
use s3drive_storage::StorageError;
use tokio_util::sync::CancellationToken;

use super::probe::{HeadProbe, delete_request, head_piece};
use super::settle::{flag_no_release, flag_without_release, settle_committed};
use super::{Applied, pending};
use crate::errors::{ControlError, TxnError};
use crate::recovery::{IntentRecoveryOutcome, RecoveryOptions, ensure_cancel};

pub(super) async fn recover_delete(
    catalog: &mut PoolCatalog,
    opts: &RecoveryOptions,
    row: &PieceIntentRow,
    cancel: &CancellationToken,
) -> Result<Applied, TxnError> {
    let (Some(src_member), Some(src_physical), Some(src_etag)) = (
        row.src_member.as_deref(),
        row.src_physical.as_deref(),
        row.src_etag.as_deref(),
    ) else {
        return flag_without_release(catalog, opts, row, "delete intent names no source or etag");
    };
    let Some(store) = opts.member(src_member) else {
        return Ok(pending(format!("member {src_member} is not available")));
    };
    ensure_cancel(cancel)?;
    match head_piece(store, src_physical, row.op, cancel).await? {
        HeadProbe::Unreachable(reason) => Ok(pending(reason)),
        HeadProbe::Absent => {
            ensure_cancel(cancel)?;
            let now = opts.now_i64()?;
            catalog.write_immediate(|tx| {
                confirm_delete(tx, row, src_member, now, "source already absent")
            })
        }
        HeadProbe::Present { etag } => {
            if etag.as_deref() != Some(src_etag) {
                let now = opts.now_i64()?;
                return catalog.write_immediate(|tx| {
                    flag_no_release(tx, row, now, "source etag moved; not deleted")
                });
            }
            ensure_cancel(cancel)?;
            let request = delete_request(src_physical, src_etag, row.op)?;
            match store.delete(request, cancel.clone()).await {
                Ok(()) => {
                    let now = opts.now_i64()?;
                    catalog.write_immediate(|tx| {
                        confirm_delete(tx, row, src_member, now, "source deleted")
                    })
                }
                Err(StorageError::NotFound { .. }) => {
                    let now = opts.now_i64()?;
                    catalog.write_immediate(|tx| {
                        confirm_delete(tx, row, src_member, now, "source already absent")
                    })
                }
                Err(StorageError::PreconditionFailed | StorageError::ConditionalConflict) => {
                    let now = opts.now_i64()?;
                    catalog.write_immediate(|tx| {
                        flag_no_release(tx, row, now, "conditional source delete refused")
                    })
                }
                Err(StorageError::Cancelled) if cancel.is_cancelled() => {
                    Err(ControlError::Cancelled.into())
                }
                Err(error) => Ok(pending(format!("source delete failed: {error}"))),
            }
        }
    }
}

fn confirm_delete(
    tx: &mut Transaction<'_>,
    row: &PieceIntentRow,
    member: &str,
    now: i64,
    note: &str,
) -> Result<Applied, TxnError> {
    piece_delete_confirmed(tx, &row.chunk_id, row.piece_index, member)?;
    let _changed = settle_committed(tx, row, now)?;
    Ok(Applied {
        outcome: IntentRecoveryOutcome::Settled,
        note: note.to_owned(),
        changes: 1,
    })
}
