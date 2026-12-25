//! Finishing a journal intent, and moving the snapshot watermark with it.
//!
//! Every committing path in this crate ends the same way: the intent is marked `applied`
//! if it is still `pending` (the journal table has no `pending -> committed` edge on
//! purpose), then `committed`, and `pool_state.seq` moves to at least that `seq`. The
//! write path commits a put that way, and so does the recovery pass when it rolls one
//! forward.
//!
//! Those two used to spell the sequence out separately, and they drifted: one clamped
//! `updated_at_ms` and the other overwrote it, and each named its own failure. So the
//! sequence lives here once, and both call it. It sits at the crate root rather than in
//! either verb because neither owns it: it is the catalog's own bookkeeping.
//!
//! The strangled statements are written here rather than in the catalog because no door
//! for them exists there (T14 froze that API): this is the one place the store writes a
//! catalog table outside the catalog's own functions, and it says so out loud.

use rusqlite::Transaction;

use s3drive_catalog::federation::journal::{self, IntentOutcome, JournalError};
use s3drive_catalog::federation::{FederationError, JournalState};

use crate::StoreError;

/// Mark one intent `applied` then `committed`, and move the watermark past it.
///
/// `from` is the state the caller read the row in. A `pending` row and a `failed` one both
/// take the `applied` step first: `pending` because the journal has no `pending ->
/// committed` edge on purpose, and `failed` because a row the pool marked "the member said
/// no" and later proved otherwise (the bytes are there and they are ours) has to be able to
/// say so. A row that crashed between the member's answer and the catalog commit is already
/// `applied`, and the table has no `applied -> applied` edge.
///
/// # Errors
///
/// [`StoreError`] when the journal refuses an edge (an invariant we broke, not a runtime
/// condition) or when the watermark cannot take the numbers.
pub(crate) fn settle_committed(
    tx: &Transaction<'_>,
    seq: u64,
    from: JournalState,
    now_ms: u64,
) -> Result<(), StoreError> {
    mark_committed(tx, seq, from, now_ms)?;
    bump_watermark(tx, seq, now_ms)
}

/// The two marks on their own, for a caller that bumps the watermark once at the end of a
/// batch instead of once per intent (a delete settles one intent per member, then bumps
/// to the highest).
pub(crate) fn mark_committed(
    tx: &Transaction<'_>,
    seq: u64,
    from: JournalState,
    now_ms: u64,
) -> Result<(), StoreError> {
    if matches!(from, JournalState::Pending | JournalState::Failed) {
        finish(tx, seq, IntentOutcome::Applied, now_ms)?;
    }
    finish(tx, seq, IntentOutcome::Committed, now_ms)
}

fn finish(
    tx: &Transaction<'_>,
    seq: u64,
    outcome: IntentOutcome,
    now_ms: u64,
) -> Result<(), StoreError> {
    journal::finish_intent(tx, seq, outcome, now_ms).map_err(|error| journal_error(seq, error))
}

/// A journal refusal inside our own commit is an invariant we broke, not a runtime
/// condition: it is reported against the row, with the transition's own words.
pub(crate) fn journal_error(seq: u64, error: JournalError) -> StoreError {
    match error {
        JournalError::Catalog(error) => StoreError::Catalog(error),
        other => StoreError::Catalog(FederationError::CorruptRow {
            table: "journal",
            id: seq.to_string(),
            reason: other.to_string(),
        }),
    }
}

/// Move `pool_state.seq`, the snapshot watermark, to at least `seq`.
///
/// A watermark stuck at `0` makes restore's "control records past the snapshot contradict
/// it" check compare against nothing, so a commit always moves it. Neither column moves
/// back: `seq` is monotone because a record past it must be one somebody committed, and
/// `updated_at_ms` is clamped so a clock that steps backwards cannot make the row look
/// older than the last thing it recorded.
///
/// # Errors
///
/// [`StoreError`] when a value does not fit sqlite's integer, or when sqlite refuses the
/// statement.
pub(crate) fn bump_watermark(
    tx: &Transaction<'_>,
    seq: u64,
    now_ms: u64,
) -> Result<(), StoreError> {
    let seq = sql_int(seq, "journal seq")?;
    let now = sql_int(now_ms, "the clock")?;
    tx.execute(
        "UPDATE pool_state SET seq = MAX(seq, ?1), updated_at_ms = MAX(updated_at_ms, ?2) \
         WHERE id = 1",
        rusqlite::params![seq, now],
    )?;
    Ok(())
}

fn sql_int(value: u64, field: &str) -> Result<i64, StoreError> {
    i64::try_from(value).map_err(|_| {
        StoreError::Catalog(FederationError::CorruptRow {
            table: "pool_state",
            id: "1".to_owned(),
            reason: format!("{field} {value} does not fit sqlite's integer"),
        })
    })
}
