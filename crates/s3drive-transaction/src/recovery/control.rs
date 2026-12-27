//! Control-plane reconcile (the recovery matrix rows "after local commit, before
//! COMPLETE/record" and "journal behind"): drive control transaction records
//! that sit behind their local row to `complete`/`aborted`, and append the
//! `file-commit`/`file-delete` journal records local commits still owe.
//!
//! The local catalog is the authoritative FSM: a control record still in
//! `prepare..verify` for a local `complete` row is stepped through the FSM one
//! `If-Match` write at a time. A record with no local row is aborted: the local
//! catalog never committed it, so the control plane must not advertise it.
//!
//! Journal records are retry-safe: `append_journal_at` adopts a record already
//! at the seq with the same kind/payload, and the pass first reads the chain
//! above the snapshot watermark so a record that is already there is not
//! appended twice.

use std::collections::HashSet;

use s3drive_catalog::pool::model::ChunkTxnRow;
use s3drive_catalog::pool::{PoolCatalog, file_get};
use s3drive_core::Etag;
use tokio_util::sync::CancellationToken;

use super::{
    RecoveryOptions, RecoveryReport, TxnRecovery, TxnRecoveryOutcome, ensure_cancel, is_transport,
    kind_of,
};
use crate::commit::{recent_complete_txns, txn_get};
use crate::control::ChunkControlPlane;
use crate::errors::{ControlError, TxnError};
use crate::publish::{
    FILE_COMMIT_PAYLOAD_FORMAT, FILE_DELETE_PAYLOAD_FORMAT, FileCommitPayload, FileDeletePayload,
};
use crate::records::{JournalKind, TxnKind, TxnRecord, TxnState};

/// The identity of one journal record, used to see if the chain already holds
/// the record a local commit owes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum JournalIdentity {
    Commit {
        file_key: String,
        generation: u64,
        manifest_sha256: String,
    },
    Delete {
        file_key: String,
        generation: u64,
    },
}

/// One local commit whose record the chain owes.
struct OwedRecord {
    touched_at_ms: u64,
    identity: JournalIdentity,
    kind: JournalKind,
    payload: Vec<u8>,
}

/// Reconcile control transaction records and the journal chain.
pub(super) async fn reconcile_control(
    catalog: &mut PoolCatalog,
    plane: &ChunkControlPlane,
    opts: &RecoveryOptions,
    report: &mut RecoveryReport,
    cancel: &CancellationToken,
) -> Result<(), TxnError> {
    ensure_cancel(cancel)?;
    let now = opts.now_i64()?;

    // 1. what the chain already holds above the snapshot watermark
    let (watermark, records) = match read_chain(plane, cancel).await? {
        Some(chain) => chain,
        None => {
            // control member unreachable: local row recovery still stands, the
            // rest is owed
            report.journal_behind = report.journal_behind.saturating_add(1);
            return Ok(());
        }
    };
    let mut recorded: HashSet<JournalIdentity> = HashSet::new();
    let mut tip = watermark;
    for record in &records {
        tip = tip.max(record.seq);
        match record.kind {
            JournalKind::FileCommit => {
                let payload = FileCommitPayload::from_json(&record.payload)?;
                recorded.insert(JournalIdentity::Commit {
                    file_key: payload.file_key,
                    generation: payload.generation,
                    manifest_sha256: payload.manifest_sha256,
                });
            }
            JournalKind::FileDelete => {
                let payload = FileDeletePayload::from_json(&record.payload)?;
                recorded.insert(JournalIdentity::Delete {
                    file_key: payload.file_key,
                    generation: payload.generation,
                });
            }
            JournalKind::SnapshotCreated | JournalKind::SnapshotDeleted => {}
        }
    }

    let mut owed: Vec<OwedRecord> = Vec::new();
    let mut appended_now = 0u32;

    // 2. control transaction records still non-terminal
    let prefix = format!("{}/transactions/", plane.base_prefix());
    let keys = match plane.list_prefix(&prefix, cancel.clone()).await {
        Ok(keys) => keys,
        Err(error) if is_transport(&error) => {
            if cancel.is_cancelled() {
                return Err(ControlError::Cancelled.into());
            }
            report.journal_behind = report.journal_behind.saturating_add(1);
            return Ok(());
        }
        Err(error) => return Err(error.into()),
    };
    for key in keys {
        ensure_cancel(cancel)?;
        let Some(id) = key
            .strip_prefix(&prefix)
            .and_then(|rest| rest.strip_suffix(".json"))
        else {
            continue;
        };
        let (control_record, control_etag) = match plane.read_txn(id, cancel.clone()).await {
            Ok(Some(found)) => found,
            Ok(None) => continue,
            Err(error) if is_transport(&error) => {
                if cancel.is_cancelled() {
                    return Err(ControlError::Cancelled.into());
                }
                report.journal_behind = report.journal_behind.saturating_add(1);
                break;
            }
            Err(error) => return Err(error.into()),
        };
        if control_record.state.is_terminal() {
            continue;
        }
        let local = match catalog.read_with(|conn| txn_get(conn, &control_record.id)) {
            Ok(local) => local,
            Err(error) => {
                report.note_txn(TxnRecovery {
                    txn_id: control_record.id.clone(),
                    kind: None,
                    state: control_record.state,
                    outcome: TxnRecoveryOutcome::Flagged,
                    note: format!("unreadable local transaction row: {error}"),
                });
                continue;
            }
        };
        match local {
            Some(row) if row.state == s3drive_catalog::pool::TxnState::Complete => {
                let target = TxnState::Complete;
                let sha = row.manifest_sha256.clone();
                let outcome = drive_record(
                    plane,
                    &control_record,
                    &control_etag,
                    target,
                    sha.as_deref(),
                    Some(row.size),
                    now,
                    cancel,
                )
                .await?;
                match outcome {
                    Drive::Updated(count) => {
                        report.changes = report.changes.saturating_add(count);
                        appended_now = appended_now.saturating_add(count);
                        note_if_new(
                            report,
                            &row,
                            TxnState::Complete,
                            "control record settled to complete",
                        );
                    }
                    Drive::Unchanged => {
                        note_if_new(
                            report,
                            &row,
                            TxnState::Complete,
                            "control record already complete",
                        );
                    }
                    Drive::Behind => {
                        report.journal_behind = report.journal_behind.saturating_add(1);
                    }
                }
                if let Some(record) = owed_from_row(catalog, &row, TxnState::Complete)?
                    && !recorded.contains(&record.identity)
                {
                    owed.push(record);
                }
            }
            Some(row) if row.state == s3drive_catalog::pool::TxnState::Aborted => {
                let outcome = drive_record(
                    plane,
                    &control_record,
                    &control_etag,
                    TxnState::Aborted,
                    None,
                    None,
                    now,
                    cancel,
                )
                .await?;
                apply_drive(report, outcome);
            }
            Some(_) => {
                // still open locally: the local pass either left it pending or
                // rolled it back; nothing to settle on the control plane
            }
            None => {
                let outcome = drive_record(
                    plane,
                    &control_record,
                    &control_etag,
                    TxnState::Aborted,
                    None,
                    None,
                    now,
                    cancel,
                )
                .await?;
                apply_drive(report, outcome);
            }
        }
    }

    // 3. append owed records in chronological order at the next chain seq
    owed.sort_by(|left, right| {
        left.touched_at_ms
            .cmp(&right.touched_at_ms)
            .then_with(|| left.payload.cmp(&right.payload))
    });
    let mut next_seq = tip.saturating_add(1);
    for record in owed {
        if recorded.contains(&record.identity) {
            continue;
        }
        ensure_cancel(cancel)?;
        match plane
            .append_journal_at(next_seq, record.kind, &record.payload, cancel.clone())
            .await
        {
            Ok(_) => {
                recorded.insert(record.identity);
                next_seq = next_seq.saturating_add(1);
                report.changes = report.changes.saturating_add(1);
                appended_now = appended_now.saturating_add(1);
            }
            Err(error) if journal_behind(&error) => {
                if cancel.is_cancelled() {
                    return Err(ControlError::Cancelled.into());
                }
                report.journal_behind = report.journal_behind.saturating_add(1);
                break;
            }
            Err(error) => return Err(error.into()),
        }
    }
    let _ = appended_now;

    // 4. journal debt when the control record was already terminal: use the
    //    newest complete rows to rebuild the missing tail up to local seq
    let local_seq = catalog.seq()?;
    let covered = next_seq.saturating_sub(1);
    let debt = local_seq.saturating_sub(covered);
    if debt > 0 {
        let limit = usize::try_from(debt)
            .unwrap_or(usize::MAX)
            .saturating_add(16);
        let recent = catalog.read_with(|conn| recent_complete_txns(conn, limit))?;
        let mut candidates: Vec<OwedRecord> = Vec::new();
        for row in recent {
            if let Some(record) = owed_from_row(catalog, &row, TxnState::Complete)?
                && !recorded.contains(&record.identity)
            {
                candidates.push(record);
            }
            if candidates.len() as u64 >= debt {
                break;
            }
        }
        candidates.sort_by(|left, right| {
            left.touched_at_ms
                .cmp(&right.touched_at_ms)
                .then_with(|| left.payload.cmp(&right.payload))
        });
        let mut remaining = debt;
        for record in candidates {
            if remaining == 0 {
                break;
            }
            ensure_cancel(cancel)?;
            match plane
                .append_journal_at(next_seq, record.kind, &record.payload, cancel.clone())
                .await
            {
                Ok(_) => {
                    recorded.insert(record.identity);
                    next_seq = next_seq.saturating_add(1);
                    remaining = remaining.saturating_sub(1);
                    report.changes = report.changes.saturating_add(1);
                }
                Err(error) if journal_behind(&error) => {
                    if cancel.is_cancelled() {
                        return Err(ControlError::Cancelled.into());
                    }
                    report.journal_behind = report.journal_behind.saturating_add(1);
                    break;
                }
                Err(error) => return Err(error.into()),
            }
        }
        if remaining > 0 {
            report.journal_behind = report
                .journal_behind
                .saturating_add(u32::try_from(remaining).unwrap_or(u32::MAX));
        }
    }
    Ok(())
}

/// Read the chain above the snapshot watermark; `None` when the control member
/// is unreachable (a typed broken chain is still an error).
async fn read_chain(
    plane: &ChunkControlPlane,
    cancel: &CancellationToken,
) -> Result<Option<(u64, Vec<crate::records::JournalRecord>)>, TxnError> {
    let watermark = match plane.read_catalog_snapshot(cancel.clone()).await {
        Ok(Some(snapshot)) => snapshot.seq,
        Ok(None) => 0,
        Err(error) if is_transport(&error) => {
            if cancel.is_cancelled() {
                return Err(ControlError::Cancelled.into());
            }
            return Ok(None);
        }
        Err(error) => return Err(error.into()),
    };
    match plane.journal_since(watermark, cancel.clone()).await {
        Ok(records) => Ok(Some((watermark, records))),
        Err(error) if is_transport(&error) => {
            if cancel.is_cancelled() {
                return Err(ControlError::Cancelled.into());
            }
            Ok(None)
        }
        Err(error) => Err(error.into()),
    }
}

/// The journal record a complete local row owes, if it names enough to build
/// one.
fn owed_from_row(
    catalog: &PoolCatalog,
    row: &ChunkTxnRow,
    _state: TxnState,
) -> Result<Option<OwedRecord>, TxnError> {
    match kind_of(row.kind) {
        TxnKind::Put | TxnKind::Multipart | TxnKind::Copy => {
            let (Some(manifest_key), Some(manifest_sha256)) =
                (row.manifest_key.clone(), row.manifest_sha256.clone())
            else {
                return Ok(None);
            };
            let payload = FileCommitPayload {
                format: FILE_COMMIT_PAYLOAD_FORMAT,
                file_key: row.file_key.clone(),
                file_ref: row.file_ref.as_str().to_owned(),
                generation: row.new_generation,
                parent_generation: (row.base_generation > 0).then_some(row.base_generation),
                manifest_key,
                manifest_sha256: manifest_sha256.clone(),
                size: row.size,
                chunk_size: row.chunk_size,
                committed_at_ms: row.touched_at_ms,
            };
            Ok(Some(OwedRecord {
                touched_at_ms: row.touched_at_ms,
                identity: JournalIdentity::Commit {
                    file_key: row.file_key.clone(),
                    generation: row.new_generation,
                    manifest_sha256,
                },
                kind: JournalKind::FileCommit,
                payload: payload.to_json()?,
            }))
        }
        TxnKind::Delete => {
            let file = catalog.read_with(|conn| file_get(conn, &row.file_key))?;
            let manifest_sha256 = row
                .manifest_sha256
                .clone()
                .or_else(|| file.as_ref().and_then(|file| file.manifest_sha256.clone()));
            let size = file.as_ref().map_or(row.size, |file| file.size);
            let chunk_size = if row.chunk_size > 0 {
                row.chunk_size
            } else {
                file.as_ref().map_or(0, |file| file.chunk_size)
            };
            let payload = FileDeletePayload {
                format: FILE_DELETE_PAYLOAD_FORMAT,
                file_key: row.file_key.clone(),
                file_ref: row.file_ref.as_str().to_owned(),
                generation: row.new_generation,
                base_generation: row.base_generation,
                manifest_sha256,
                size,
                chunk_size,
                deleted_at_ms: row.touched_at_ms,
            };
            Ok(Some(OwedRecord {
                touched_at_ms: row.touched_at_ms,
                identity: JournalIdentity::Delete {
                    file_key: row.file_key.clone(),
                    generation: row.new_generation,
                },
                kind: JournalKind::FileDelete,
                payload: payload.to_json()?,
            }))
        }
    }
}

/// What driving one control record did.
enum Drive {
    Updated(u32),
    Unchanged,
    Behind,
}

#[allow(clippy::too_many_arguments)]
async fn drive_record(
    plane: &ChunkControlPlane,
    rec: &TxnRecord,
    etag: &Etag,
    target: TxnState,
    sha: Option<&str>,
    size: Option<u64>,
    now_ms: i64,
    cancel: &CancellationToken,
) -> Result<Drive, TxnError> {
    if rec.state == target {
        return Ok(Drive::Unchanged);
    }
    let mut record = rec.clone();
    let mut etag = etag.clone();
    let mut writes = 0u32;
    if target == TxnState::Aborted {
        if record.state.is_terminal() {
            return Ok(Drive::Unchanged);
        }
        record.state = TxnState::Aborted;
        record.updated_at_ms = now_ms;
        return match plane.write_txn(&record, Some(&etag), cancel.clone()).await {
            Ok(_) => Ok(Drive::Updated(1)),
            Err(error) if is_transport(&error) || behind_error(&error) => Ok(Drive::Behind),
            Err(error) => Err(error.into()),
        };
    }
    while record.state != target {
        if record.state.is_terminal() {
            return Ok(Drive::Unchanged);
        }
        let Some(next) = record.state.successor() else {
            return Ok(Drive::Unchanged);
        };
        record.state = next;
        if let Some(sha) = sha {
            record.manifest_sha256 = Some(sha.to_owned());
        }
        if let Some(size) = size {
            record.size = size;
        }
        record.updated_at_ms = now_ms;
        match plane.write_txn(&record, Some(&etag), cancel.clone()).await {
            Ok(new_etag) => {
                etag = new_etag;
                writes += 1;
            }
            Err(error) if is_transport(&error) || behind_error(&error) => {
                return Ok(if writes > 0 {
                    Drive::Updated(writes)
                } else {
                    Drive::Behind
                });
            }
            Err(error) => return Err(error.into()),
        }
    }
    Ok(Drive::Updated(writes))
}

fn apply_drive(report: &mut RecoveryReport, drive: Drive) {
    match drive {
        Drive::Updated(count) => report.changes = report.changes.saturating_add(count),
        Drive::Unchanged => {}
        Drive::Behind => report.journal_behind = report.journal_behind.saturating_add(1),
    }
}

fn note_if_new(report: &mut RecoveryReport, row: &ChunkTxnRow, state: TxnState, note: &str) {
    if report.txns.iter().any(|entry| entry.txn_id == row.id) {
        return;
    }
    report.note_txn(TxnRecovery {
        txn_id: row.id.clone(),
        kind: Some(kind_of(row.kind)),
        state,
        outcome: TxnRecoveryOutcome::RolledForward,
        note: note.to_owned(),
    });
}

fn journal_behind(error: &ControlError) -> bool {
    matches!(
        error,
        ControlError::Storage(_)
            | ControlError::Cancelled
            | ControlError::PreconditionFailed { .. }
            | ControlError::NotFound { .. }
    )
}

fn behind_error(error: &ControlError) -> bool {
    matches!(
        error,
        ControlError::PreconditionFailed { .. } | ControlError::NotFound { .. }
    )
}
