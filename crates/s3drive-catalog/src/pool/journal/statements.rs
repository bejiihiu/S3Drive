//! The statements of the piece journal: writing intents and reading the open
//! ones back.

use rusqlite::{Connection, OptionalExtension, Transaction, params};

use super::super::model::{ChunkId, PieceIntentRow, PieceIntentState};
use super::types::{
    IntentOutcome, JournalError, NewPieceIntent, PieceIntentDetail, Result, allowed,
};
use crate::federation::FederationError;

// ---------------------------------------------------------------------------
// writing an intent
// ---------------------------------------------------------------------------

/// Write one `pending` intent and return its `seq`.
///
/// Call it inside the transaction that takes the reservation (and any other
/// pre-work) — a short transaction that never spans a member call. The seq is
/// sqlite's row id: monotone for the life of the file.
///
/// # Errors
///
/// [`JournalError::MissingField`] when the intent is one recovery cannot act on,
/// [`JournalError::InvalidPieceIndex`]/[`JournalError::ZeroBytes`], the catalog's
/// value refusals, and sqlite failures.
pub fn begin_piece_intent(
    tx: &Transaction<'_>,
    intent: NewPieceIntent,
    now_ms: u64,
) -> Result<u64> {
    intent.validate()?;
    let now = fits_i64("touched_at_ms", now_ms)?;
    let bytes = fits_i64("bytes", intent.bytes)?;
    let piece_index = i64::from(intent.piece_index);
    let detail = intent.detail.map(|detail| detail.to_json()).transpose()?;
    tx.execute(
        "INSERT INTO piece_journal (op, chunk_id, piece_index, src_member, src_physical,
             src_etag, dst_member, dst_physical, bytes, checksum, state, attempts,
             created_at_ms, touched_at_ms, detail)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, 0, ?12, ?12, ?13)",
        params![
            intent.op.as_str(),
            intent.chunk_id.as_str(),
            piece_index,
            intent.src_member,
            intent.src_physical,
            intent.src_etag,
            intent.dst_member,
            intent.dst_physical,
            bytes,
            intent.checksum.to_string(),
            PieceIntentState::Pending.as_str(),
            now,
            detail,
        ],
    )?;
    let seq = tx.last_insert_rowid();
    u64::try_from(seq).map_err(|_| JournalError::UnusableSeq { got: seq })
}

/// Move one intent to `outcome`, refusing every edge the table does not have.
///
/// `committed` and `abandoned` are terminal. A committed piece intent does
/// **not** move `pool_state.seq`: that watermark is the control-journal
/// sequence (one record per file commit or delete, never per piece), so a
/// piece commit bumping it would leave holes the chained journal refuses to
/// close.
///
/// # Errors
///
/// [`JournalError::InvalidTransition`] for an edge the table refuses,
/// [`JournalError::UnknownIntent`] for a seq that is not there, and sqlite
/// failures.
pub fn finish_piece_intent(
    tx: &Transaction<'_>,
    seq: u64,
    outcome: IntentOutcome,
    now_ms: u64,
) -> Result<()> {
    let row_seq = fits_i64("seq", seq)?;
    let now = fits_i64("touched_at_ms", now_ms)?;
    let from = read_state(tx, seq)?.ok_or(JournalError::UnknownIntent { seq })?;
    let to = outcome.state();
    if !allowed(from, to) {
        return Err(JournalError::InvalidTransition { seq, from, to });
    }
    tx.execute(
        "UPDATE piece_journal SET state = ?2, touched_at_ms = ?3 WHERE seq = ?1",
        params![row_seq, to.as_str(), now],
    )?;
    Ok(())
}

/// Rewrite one open row's `detail` and touch it.
///
/// Only an open row takes detail; a terminal row's story is already told.
///
/// # Errors
///
/// [`JournalError::Settled`] for a terminal row, [`JournalError::UnknownIntent`]
/// for a seq that is not there, [`JournalError::Json`], and sqlite failures.
pub fn set_piece_intent_detail(
    tx: &Transaction<'_>,
    seq: u64,
    detail: &PieceIntentDetail,
    now_ms: u64,
) -> Result<()> {
    let row_seq = fits_i64("seq", seq)?;
    let now = fits_i64("touched_at_ms", now_ms)?;
    let state = read_state(tx, seq)?.ok_or(JournalError::UnknownIntent { seq })?;
    if state.is_terminal() {
        return Err(JournalError::Settled { seq, state });
    }
    tx.execute(
        "UPDATE piece_journal SET detail = ?2, touched_at_ms = ?3 WHERE seq = ?1",
        params![row_seq, detail.to_json()?, now],
    )?;
    Ok(())
}

/// Count one recovery attempt against an open intent.
///
/// # Errors
///
/// [`JournalError::Settled`] when the row is already terminal,
/// [`JournalError::UnknownIntent`] for a seq that is not there, and sqlite
/// failures.
pub fn bump_piece_intent_attempts(tx: &Transaction<'_>, seq: u64, now_ms: u64) -> Result<()> {
    let row_seq = fits_i64("seq", seq)?;
    let now = fits_i64("touched_at_ms", now_ms)?;
    let state = read_state(tx, seq)?.ok_or(JournalError::UnknownIntent { seq })?;
    if state.is_terminal() {
        return Err(JournalError::Settled { seq, state });
    }
    tx.execute(
        "UPDATE piece_journal SET attempts = min(attempts + 1, ?2), touched_at_ms = ?3
         WHERE seq = ?1",
        params![row_seq, i64::from(u32::MAX), now],
    )?;
    Ok(())
}

// ---------------------------------------------------------------------------
// the watermark
// ---------------------------------------------------------------------------

/// Bump `pool_state.seq` by one and return the new value.
///
/// A caller writing a control-journal record without a file commit calls
/// this directly, in the transaction that writes the record, so the watermark
/// never lags what a restore reads. Piece intents do not call it: the
/// watermark is the journal seq (see the module docs).
///
/// # Errors
///
/// sqlite failures, [`FederationError::TimestampOutOfRange`], or
/// [`FederationError::CorruptRow`] for a missing/negative watermark row.
pub fn bump_seq(conn: &Connection, now_ms: u64) -> std::result::Result<u64, FederationError> {
    let now = i64::try_from(now_ms)
        .map_err(|_| FederationError::TimestampOutOfRange { value: now_ms })?;
    let changed = conn.execute(
        "UPDATE pool_state SET seq = seq + 1, updated_at_ms = ?1 WHERE id = 1",
        params![now],
    )?;
    if changed == 0 {
        return Err(FederationError::CorruptRow {
            table: "pool_state",
            id: "1".to_owned(),
            reason: "the row is missing".to_owned(),
        });
    }
    let stored: i64 = conn.query_row("SELECT seq FROM pool_state WHERE id = 1", [], |row| {
        row.get(0)
    })?;
    u64::try_from(stored).map_err(|_| FederationError::CorruptRow {
        table: "pool_state",
        id: "1".to_owned(),
        reason: format!("negative seq: {stored}"),
    })
}

// ---------------------------------------------------------------------------
// reading what is still open
// ---------------------------------------------------------------------------

/// The intents a recovery pass must settle, oldest first.
///
/// A row is returned when it is not terminal **and** its `touched_at_ms` is
/// outside the live window: before `stale_before_ms`, or after `now_ms` (stamped
/// in the future). The two arguments are not interchangeable — swapping them
/// makes every live row look stale.
///
/// # Errors
///
/// sqlite failures and [`FederationError::CorruptRow`] for a row whose op, state
/// or counter is not readable.
pub fn open_piece_intents(
    conn: &Connection,
    stale_before_ms: u64,
    now_ms: u64,
) -> std::result::Result<Vec<PieceIntentRow>, FederationError> {
    let stale_before =
        i64::try_from(stale_before_ms).map_err(|_| FederationError::TimestampOutOfRange {
            value: stale_before_ms,
        })?;
    let now = i64::try_from(now_ms)
        .map_err(|_| FederationError::TimestampOutOfRange { value: now_ms })?;
    read_rows(
        conn,
        "SELECT * FROM piece_journal
         WHERE state NOT IN ('committed', 'abandoned')
           AND (touched_at_ms < ?1 OR touched_at_ms > ?2)
         ORDER BY seq ASC",
        params![stale_before, now],
    )
}

/// The intents still open for one chunk, oldest first.
///
/// # Errors
///
/// sqlite failures and [`FederationError::CorruptRow`].
pub fn open_piece_intents_for_chunk(
    conn: &Connection,
    chunk_id: &ChunkId,
) -> std::result::Result<Vec<PieceIntentRow>, FederationError> {
    read_rows(
        conn,
        "SELECT * FROM piece_journal
         WHERE chunk_id = ?1 AND state NOT IN ('committed', 'abandoned')
         ORDER BY seq ASC",
        params![chunk_id.as_str()],
    )
}

/// One journal row at `seq`, when the catalog holds it.
///
/// # Errors
///
/// sqlite failures and [`FederationError::CorruptRow`].
pub fn piece_intent_at(
    conn: &Connection,
    seq: u64,
) -> std::result::Result<Option<PieceIntentRow>, FederationError> {
    let seq = i64::try_from(seq).map_err(|_| FederationError::CounterOutOfRange {
        column: "piece_journal.seq",
        value: seq,
    })?;
    let mut statement = conn.prepare("SELECT * FROM piece_journal WHERE seq = ?1")?;
    let mut rows = statement.query(params![seq])?;
    match rows.next()? {
        Some(row) => Ok(Some(PieceIntentRow::from_row(row)?)),
        None => Ok(None),
    }
}

// ---------------------------------------------------------------------------
// plumbing
// ---------------------------------------------------------------------------

fn read_rows(
    conn: &Connection,
    sql: &str,
    params: &[&dyn rusqlite::ToSql],
) -> std::result::Result<Vec<PieceIntentRow>, FederationError> {
    let mut statement = conn.prepare(sql)?;
    let mut rows = statement.query(params)?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        out.push(PieceIntentRow::from_row(row)?);
    }
    Ok(out)
}

/// The state one row holds, or `None` when there is no such row.
fn read_state(conn: &Connection, seq: u64) -> Result<Option<PieceIntentState>> {
    let row_seq = fits_i64("seq", seq)?;
    let stored: Option<String> = conn
        .query_row(
            "SELECT state FROM piece_journal WHERE seq = ?1",
            params![row_seq],
            |row| row.get(0),
        )
        .optional()?;
    let Some(stored) = stored else {
        return Ok(None);
    };
    let state = PieceIntentState::from_db(&stored).ok_or_else(|| FederationError::CorruptRow {
        table: "piece_journal",
        id: seq.to_string(),
        reason: format!("unknown state {stored:?}"),
    })?;
    Ok(Some(state))
}

fn fits_i64(field: &'static str, value: u64) -> Result<i64> {
    i64::try_from(value).map_err(|_| JournalError::OutOfRange { field, value })
}
