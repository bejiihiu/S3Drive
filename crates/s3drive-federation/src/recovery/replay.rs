//! Replaying the control records a snapshot stops before.
//!
//! A restore rebuilds the catalog as the snapshot's watermark left it. Everything
//! that committed after that watermark lives only in the control records the control
//! member holds, each record carrying the journal rows of one committed operation.
//! This pass walks those records oldest first and settles every row with the same
//! decision table the recovery pass uses: the member's bytes are probed, the digest
//! decides, and the catalog commit or refusal is the one recovery would have made.
//!
//! ## What replay adds to the catalog, and what it will not touch
//!
//! The rows a record carries are not in the restored file — the snapshot stopped
//! before them. Each one is staged at its own seq as a `pending` intent and then
//! settled: a row whose bytes are provably on the destination commits (or adopts a
//! copy that was already recorded), a row whose digest disagrees is abandoned with
//! the words recovery uses, and a row already at or below the snapshot watermark is
//! skipped because the snapshot already carries its state. A row the snapshot's
//! journal tail already holds is settled in place instead of inserted twice.
//!
//! Replay never deletes a member's bytes, never writes a control record and never
//! changes what a member holds: the only calls it makes are the `head` probes the
//! settle table already makes. The records are expected to be verified ones
//! (read through `ControlArea::records_since` or `ControlArea::read_for_restore`):
//! the MAC chain needs the key only the control area has.

use s3drive_catalog::federation::control::ControlRecord;
use s3drive_catalog::federation::journal;
use s3drive_catalog::federation::{JournalRow, JournalState};
use tokio_util::sync::CancellationToken;

use super::{Decision, RecoveryItem, Settle, item_of, settle::settle};
use crate::{FederatedStore, StoreError};

/// What one replay did, in the shape of the recovery report's counts.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReplayReport {
    /// Control records above the watermark the pass walked.
    pub records: usize,
    /// Journal rows those records carry, skipped ones included.
    pub rows: usize,
    /// Rows left alone: at or below the snapshot watermark, or already terminal in
    /// the restored catalog.
    pub skipped: usize,
    /// Rows rolled forward to a new (or created) revision.
    pub committed: usize,
    /// Rows that attached bytes to an object without moving its revision.
    pub adopted: usize,
    /// Rows refused: nothing landed, the digest disagreed, or another write won.
    pub abandoned: usize,
    /// Rows whose member could not be asked (no store or not provably reachable).
    pub left_pending: usize,
    /// Rows the member answered with something other than `404`, or bytes nothing
    /// here can identify.
    pub failed: usize,
    /// The token fired before the replay finished.
    pub cancelled: bool,
    /// One entry per row that was settled, in replay order.
    pub items: Vec<RecoveryItem>,
}

impl ReplayReport {
    /// Did every row the replay looked at land (or stay already landed)?
    #[must_use]
    pub fn is_clean(&self) -> bool {
        self.abandoned == 0 && self.left_pending == 0 && self.failed == 0 && !self.cancelled
    }

    fn record(&mut self, decision: Decision) {
        match decision {
            Decision::Committed => self.committed += 1,
            Decision::Adopted => self.adopted += 1,
            Decision::Abandoned => self.abandoned += 1,
            Decision::LeftPending => self.left_pending += 1,
            Decision::Failed => self.failed += 1,
        }
    }
}

/// Settle every row of `records` above `above` onto `store`'s catalog, in order.
///
/// `above` is the snapshot's watermark: a row at or below it is already folded into
/// the catalog the snapshot rebuilt, so it is skipped. A record at or below it is
/// skipped whole — the caller got `records` from `records_since(above)`, and this is
/// the same filter said out loud.
///
/// Each row is settled in its own catalog transaction by the recovery pass's settle
/// decision, so a refusal leaves the row's own terminal (or open) state and the
/// walk moves to the next row. The only error this call returns is one that stops
/// the walk before it can decide a row: a catalog that will not stage or read a
/// journal row. A member that cannot answer is a decision (`LeftPending`/`Failed`),
/// not an error.
///
/// # Errors
///
/// [`StoreError`] when the catalog refuses to stage a row or to read the row at its
/// seq.
pub async fn replay(
    store: &FederatedStore,
    records: &[ControlRecord],
    above: u64,
    now_ms: u64,
    cancel: CancellationToken,
) -> Result<ReplayReport, StoreError> {
    let mut report = ReplayReport::default();
    for record in records {
        if record.seq <= above {
            continue;
        }
        report.records += 1;
        // the writer keeps rows in seq order; sorting here means a record whose
        // rows arrived in another order still replays in commit order
        let mut rows: Vec<&JournalRow> = record.rows.iter().collect();
        rows.sort_by_key(|row| row.seq);
        for row in rows {
            report.rows += 1;
            if cancel.is_cancelled() {
                report.cancelled = true;
                return Ok(report);
            }
            if row.seq <= above {
                report.skipped += 1;
                continue;
            }
            let existing = row_in_catalog(store, row.seq).await?;
            let settled = match existing {
                Some(found) if found.state.is_terminal() => {
                    report.skipped += 1;
                    continue;
                }
                Some(found) => found,
                None => {
                    stage_replay_row(store, row, now_ms).await?;
                    let mut pending = row.clone();
                    pending.state = JournalState::Pending;
                    pending.attempts = 0;
                    pending.touched_at_ms = now_ms;
                    pending
                }
            };
            match settle(store, &settled, now_ms, &cancel).await {
                Ok((decision, detail)) => {
                    report.record(decision);
                    report.items.push(item_of(&settled, decision, detail));
                }
                Err(Settle::Cancelled) => {
                    report.cancelled = true;
                    return Ok(report);
                }
                Err(Settle::Failed(error)) => {
                    report.record(Decision::Failed);
                    report
                        .items
                        .push(item_of(&settled, Decision::Failed, error.to_string()));
                }
            }
        }
    }
    Ok(report)
}

async fn row_in_catalog(
    store: &FederatedStore,
    seq: u64,
) -> Result<Option<JournalRow>, StoreError> {
    store
        .catalog()
        .read(move |catalog| {
            catalog.read(|conn| journal::row_at(conn, seq).map_err(super::journal_to_federation))
        })
        .await
}

async fn stage_replay_row(
    store: &FederatedStore,
    row: &JournalRow,
    now_ms: u64,
) -> Result<(), StoreError> {
    let row = row.clone();
    store
        .catalog()
        .write(move |tx| {
            journal::stage_replay_row(tx, &row, now_ms)
                .map(|_| ())
                .map_err(|error| StoreError::Catalog(describe_stage(&row, error)))
        })
        .await
}

fn describe_stage(
    row: &JournalRow,
    error: journal::JournalError,
) -> s3drive_catalog::federation::FederationError {
    use s3drive_catalog::federation::FederationError;

    match error {
        journal::JournalError::Catalog(inner) => inner,
        other => FederationError::CorruptRow {
            table: "journal",
            id: row.seq.to_string(),
            reason: other.to_string(),
        },
    }
}
