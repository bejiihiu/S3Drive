//! GC candidates: the chunks the mark phase found unreachable and the sweep will
//! delete after the grace period.
//!
//! Mark and sweep are `s3drive-gc` (T28/T29); this file owns only the
//! `chunk_gc_candidates` table:
//!
//! - [`mark_candidate`] inserts a candidate, or refreshes its `bytes_estimate`
//!   when it is already one — the original `marked_at_ms` stays, so a chunk that
//!   keeps being seen unreachable still crosses the grace deadline instead of
//!   having it pushed forward on every pass;
//! - [`refresh_candidate`] is the sweep's per-check bookkeeping: `last_check_ms`
//!   and a clamped `attempts` bump;
//! - [`unmark_candidate`] removes a candidate that became reachable again (the
//!   `protected_again` count);
//! - [`due_candidates`] lists the bounded batch that is past the grace, oldest
//!   mark first.
//!
//! A candidate row is a child of `chunks` (`ON DELETE CASCADE`), so a chunk row
//! that does not exist cannot be marked: the refusal is typed instead of a bare
//! foreign-key message.

use rusqlite::{Connection, OptionalExtension, Transaction, params};

use super::model::{ChunkId, GcCandidateRow};
use crate::federation::FederationError;
use crate::federation::Result as CatalogResult;

/// The largest batch one due-list call returns (bounded sweep batches).
pub const MAX_GC_BATCH: u32 = 1000;

/// Everything the GC candidate statements refuse, on top of the catalog's
/// refusals.
#[derive(Debug, thiserror::Error)]
pub enum GcError {
    /// The catalog itself refused: sqlite, a broken row.
    #[error(transparent)]
    Catalog(#[from] FederationError),
    /// The chunk a candidate would point at is not in the catalog.
    #[error("chunk {chunk_id} is not in this catalog")]
    UnknownChunk {
        /// The chunk id that was asked for.
        chunk_id: String,
    },
    /// A batch size of zero or past [`MAX_GC_BATCH`].
    #[error("batch size {requested} is outside 1..={max}")]
    InvalidBatch {
        /// What the caller asked for.
        requested: u32,
        /// The highest batch this catalog serves.
        max: u32,
    },
    /// A `u64` that does not fit sqlite's signed 64-bit integer.
    #[error("{field} {value} does not fit the catalog's integer")]
    OutOfRange {
        /// Which argument it was.
        field: &'static str,
        /// The offending value.
        value: u64,
    },
}

impl From<rusqlite::Error> for GcError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Catalog(FederationError::Sqlite(error))
    }
}

impl GcError {
    /// Does this failure mean "come back later" (a lock, not a verdict)?
    #[must_use]
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Catalog(error) => error.is_transient(),
            _ => false,
        }
    }
}

/// What the candidate table holds right now: the sweep plan's headline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GcCandidateSummary {
    /// How many chunks are marked.
    pub candidates: u64,
    /// Σ `bytes_estimate` over them.
    pub bytes_estimate: u64,
}

/// Mark a chunk as a GC candidate, or refresh the estimate of one already
/// marked.
///
/// The first mark sets `marked_at_ms`; a later mark keeps it so the grace
/// deadline does not slide. `bytes_estimate` is always updated to the latest
/// figure.
///
/// # Errors
///
/// [`GcError::UnknownChunk`] for a chunk the catalog does not hold,
/// [`GcError::OutOfRange`], sqlite failures.
pub fn mark_candidate(
    conn: &Connection,
    chunk_id: &ChunkId,
    bytes_estimate: u64,
    now_ms: u64,
) -> Result<GcCandidateRow, GcError> {
    require_chunk(conn, chunk_id)?;
    let now = ms_to_i64("marked_at_ms", now_ms)?;
    let bytes = stored("bytes_estimate", bytes_estimate)?;
    conn.execute(
        "INSERT INTO chunk_gc_candidates(chunk_id, marked_at_ms, last_check_ms, attempts,
             bytes_estimate)
         VALUES (?1, ?2, NULL, 0, ?3)
         ON CONFLICT(chunk_id) DO UPDATE SET bytes_estimate = excluded.bytes_estimate",
        params![chunk_id.as_str(), now, bytes],
    )?;
    candidate_get(conn, chunk_id)?.ok_or_else(|| GcError::UnknownChunk {
        chunk_id: chunk_id.to_string(),
    })
}

/// Record one sweep check on a candidate: `last_check_ms = now_ms` and one more
/// attempt (clamped at `u32::MAX`). `None` when the chunk is not a candidate.
///
/// Does not move `marked_at_ms`: the grace period still runs from the first
/// mark.
///
/// # Errors
///
/// [`GcError::OutOfRange`] for a timestamp that does not fit, sqlite failures.
pub fn refresh_candidate(
    conn: &Connection,
    chunk_id: &ChunkId,
    now_ms: u64,
) -> Result<Option<GcCandidateRow>, GcError> {
    let now = ms_to_i64("last_check_ms", now_ms)?;
    let updated = conn.execute(
        "UPDATE chunk_gc_candidates
         SET last_check_ms = ?2, attempts = min(attempts + 1, ?3)
         WHERE chunk_id = ?1",
        params![chunk_id.as_str(), now, i64::from(u32::MAX)],
    )?;
    if updated == 0 {
        return Ok(None);
    }
    candidate_get(conn, chunk_id).map_err(Into::into)
}

/// Remove a candidate (the chunk became reachable again, or the sweep finished
/// it). Idempotent — `false` when it was not a candidate.
///
/// # Errors
///
/// sqlite failures.
pub fn unmark_candidate(conn: &Connection, chunk_id: &ChunkId) -> CatalogResult<bool> {
    let removed = conn.execute(
        "DELETE FROM chunk_gc_candidates WHERE chunk_id = ?1",
        params![chunk_id.as_str()],
    )?;
    Ok(removed > 0)
}

/// One candidate row, when the chunk is marked.
///
/// # Errors
///
/// sqlite failures, or [`FederationError::CorruptRow`].
pub fn candidate_get(
    conn: &Connection,
    chunk_id: &ChunkId,
) -> CatalogResult<Option<GcCandidateRow>> {
    let mut statement = conn.prepare("SELECT * FROM chunk_gc_candidates WHERE chunk_id = ?1")?;
    let mut rows = statement.query(params![chunk_id.as_str()])?;
    match rows.next()? {
        Some(row) => Ok(Some(GcCandidateRow::from_row(row)?)),
        None => Ok(None),
    }
}

/// Every candidate, oldest mark first.
///
/// # Errors
///
/// sqlite failures, or [`FederationError::CorruptRow`].
pub fn gc_candidates(conn: &Connection) -> CatalogResult<Vec<GcCandidateRow>> {
    let mut statement =
        conn.prepare("SELECT * FROM chunk_gc_candidates ORDER BY marked_at_ms ASC, chunk_id ASC")?;
    let mut rows = statement.query([])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        out.push(GcCandidateRow::from_row(row)?);
    }
    Ok(out)
}

/// The candidates whose grace has elapsed: `marked_at_ms <= now_ms - grace_ms`,
/// oldest first, at most `limit` rows.
///
/// A stamp in the future is never due: with `grace_ms == 0` the cutoff is
/// `now_ms`, so a candidate marked exactly now is due (the design's `<=`) and
/// one marked ahead of the clock is not.
///
/// # Errors
///
/// [`GcError::InvalidBatch`] for `limit` outside `1..=MAX_GC_BATCH`,
/// [`GcError::OutOfRange`], sqlite failures, or [`FederationError::CorruptRow`].
pub fn due_candidates(
    conn: &Connection,
    now_ms: u64,
    grace_ms: u64,
    limit: u32,
) -> Result<Vec<GcCandidateRow>, GcError> {
    if limit == 0 || limit > MAX_GC_BATCH {
        return Err(GcError::InvalidBatch {
            requested: limit,
            max: MAX_GC_BATCH,
        });
    }
    let cutoff = now_ms.saturating_sub(grace_ms).min(now_ms);
    let cutoff = ms_to_i64("due cutoff", cutoff)?;
    let mut statement = conn.prepare(
        "SELECT * FROM chunk_gc_candidates
         WHERE marked_at_ms <= ?1
         ORDER BY marked_at_ms ASC, chunk_id ASC
         LIMIT ?2",
    )?;
    let mut rows = statement.query(params![cutoff, i64::from(limit)])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        out.push(GcCandidateRow::from_row(row)?);
    }
    Ok(out)
}

/// How many candidates exist and what their estimates add up to.
///
/// # Errors
///
/// sqlite failures, or [`FederationError::CorruptRow`] for a negative sum.
pub fn gc_summary(conn: &Connection) -> CatalogResult<GcCandidateSummary> {
    let (candidates, bytes): (i64, i64) = conn.query_row(
        "SELECT COUNT(*), COALESCE(SUM(bytes_estimate), 0) FROM chunk_gc_candidates",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let corrupt = |what: &str, value: i64| FederationError::CorruptRow {
        table: "chunk_gc_candidates",
        id: "summary".to_owned(),
        reason: format!("negative {what}: {value}"),
    };
    Ok(GcCandidateSummary {
        candidates: u64::try_from(candidates).map_err(|_| corrupt("candidates", candidates))?,
        bytes_estimate: u64::try_from(bytes).map_err(|_| corrupt("bytes_estimate", bytes))?,
    })
}

// ---------------------------------------------------------------------------
// plumbing
// ---------------------------------------------------------------------------

fn require_chunk(conn: &Connection, chunk_id: &ChunkId) -> Result<(), GcError> {
    let known: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM chunks WHERE id = ?1",
            params![chunk_id.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    match known {
        Some(_) => Ok(()),
        None => Err(GcError::UnknownChunk {
            chunk_id: chunk_id.to_string(),
        }),
    }
}

fn ms_to_i64(field: &'static str, ms: u64) -> Result<i64, GcError> {
    i64::try_from(ms).map_err(|_| GcError::OutOfRange { field, value: ms })
}

fn stored(field: &'static str, value: u64) -> Result<i64, GcError> {
    i64::try_from(value).map_err(|_| GcError::OutOfRange { field, value })
}

/// Convenience: the same mark inside a caller's transaction.
///
/// `mark_candidate` takes a `&Connection`, and a `&Transaction` derefs to one;
/// this is the explicit signature for a caller that holds `&mut Transaction`.
///
/// # Errors
///
/// as [`mark_candidate`].
pub fn mark_candidate_tx(
    tx: &Transaction<'_>,
    chunk_id: &ChunkId,
    bytes_estimate: u64,
    now_ms: u64,
) -> Result<GcCandidateRow, GcError> {
    mark_candidate(tx, chunk_id, bytes_estimate, now_ms)
}

// ---------------------------------------------------------------------------
// what the sweep and the orphan pass ask the chunk tables
// ---------------------------------------------------------------------------

/// Every chunk row's `(id, size)`, ordered by id: what the mark pass walks to
/// find chunks that are neither reachable nor candidates yet.
///
/// # Errors
///
/// sqlite failures, or [`FederationError::CorruptRow`] for a chunk id that is
/// not 64 lowercase hex or a size that is negative or does not fit `u64`.
pub fn chunk_sizes(conn: &Connection) -> CatalogResult<Vec<(ChunkId, u64)>> {
    let mut statement = conn.prepare("SELECT id, size FROM chunks ORDER BY id ASC")?;
    let mut rows = statement.query([])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        let raw: String = row.get(0)?;
        let id = ChunkId::parse(&raw).map_err(|error| FederationError::CorruptRow {
            table: "chunks",
            id: raw.clone(),
            reason: error.to_string(),
        })?;
        let raw_size: i64 = row.get(1)?;
        let size = u64::try_from(raw_size).map_err(|_| FederationError::CorruptRow {
            table: "chunks",
            id: raw.clone(),
            reason: format!("negative size {raw_size}"),
        })?;
        out.push((id, size));
    }
    Ok(out)
}

/// What removing one swept chunk row did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SweptChunk {
    /// The `chunks` row is gone; its candidate row and the dead `chunk_refs`
    /// rows naming it went with it.
    Deleted,
    /// There was no such chunk row (already swept, or never there).
    Missing,
    /// The chunk is reachable again: the row (and its candidate) is left alone.
    Referenced,
    /// Piece rows are still in the catalog. Deleting the chunk now would cascade
    /// them without the ledger delta, so the sweep has to defer instead.
    PiecesRemain {
        /// How many `chunk_pieces` rows still point at the chunk.
        remaining: u64,
    },
}

/// Remove one swept `chunks` row, in the caller's `IMMEDIATE` transaction.
///
/// The sweep calls this only after every piece row is confirmed deleted. Even
/// then it refuses to pull the row out from under a piece that is still there
/// ([`SweptChunk::PiecesRemain`], because `chunk_pieces` cascades and a cascade
/// would skip the ledger delta) or under a chunk that became reachable again
/// ([`SweptChunk::Referenced`], defence in depth: the sweep runs under the pool
/// lock, but a stale reader must never make us drop a live chunk's row).
///
/// Once the chunk is unreachable, the `chunk_refs` rows that still name it are
/// dead index entries: no live file's current generation and no active snapshot
/// references it (the reachability check just proved that), so they can only
/// belong to older generations of a file, a tombstone's history or a deleting
/// snapshot. They are pruned in the same transaction before the `chunks` row,
/// because `chunk_refs.chunk_id` references `chunks(id)` without a cascade; the
/// `chunk_generations` rows and control-plane manifests stay (snapshots, history
/// and orphan-metadata ownership refer to them).
///
/// # Errors
///
/// sqlite failures, or [`FederationError::CorruptRow`] from the reachability
/// scan.
pub fn delete_swept_chunk(tx: &Transaction<'_>, chunk_id: &ChunkId) -> Result<SweptChunk, GcError> {
    let known: Option<i64> = tx
        .query_row(
            "SELECT 1 FROM chunks WHERE id = ?1",
            params![chunk_id.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    if known.is_none() {
        return Ok(SweptChunk::Missing);
    }
    let remaining: i64 = tx.query_row(
        "SELECT COUNT(*) FROM chunk_pieces WHERE chunk_id = ?1",
        params![chunk_id.as_str()],
        |row| row.get(0),
    )?;
    if remaining > 0 {
        return Ok(SweptChunk::PiecesRemain {
            remaining: u64::try_from(remaining).unwrap_or(u64::MAX),
        });
    }
    if super::reach::gc_reachable(tx)?.contains(chunk_id) {
        return Ok(SweptChunk::Referenced);
    }
    tx.execute(
        "DELETE FROM chunk_refs WHERE chunk_id = ?1",
        params![chunk_id.as_str()],
    )?;
    tx.execute(
        "DELETE FROM chunks WHERE id = ?1",
        params![chunk_id.as_str()],
    )?;
    Ok(SweptChunk::Deleted)
}

/// Is this manifest key still referenced by a committed generation or by an
/// open (non-terminal) chunk transaction?
///
/// The orphan-metadata pass deletes a manifest only when this answers `false`.
/// A snapshot pin cannot keep a manifest alive on its own: snapshot refs point
/// at committed generations, and the generation row is what names the manifest
/// key.
///
/// # Errors
///
/// sqlite failures.
pub fn manifest_is_referenced(conn: &Connection, manifest_key: &str) -> CatalogResult<bool> {
    let referenced: i64 = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM chunk_generations WHERE manifest_key = ?1)
             OR EXISTS(SELECT 1 FROM chunk_transactions
                        WHERE state NOT IN ('complete', 'aborted')
                          AND manifest_key = ?1)",
        params![manifest_key],
        |row| row.get(0),
    )?;
    Ok(referenced != 0)
}

/// Does this file ref still have a `chunk_files` row (live or tombstone) or an
/// open transaction?
///
/// The orphan-metadata pass deletes a head only when this answers `false`; an
/// open transaction may still roll its head forward on recovery, and a snapshot
/// ref always drags a `chunk_files` row along through its generation's foreign
/// key.
///
/// # Errors
///
/// sqlite failures.
pub fn head_is_referenced(conn: &Connection, file_ref: &str) -> CatalogResult<bool> {
    let referenced: i64 = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM chunk_files WHERE file_ref = ?1)
             OR EXISTS(SELECT 1 FROM chunk_transactions
                        WHERE state NOT IN ('complete', 'aborted')
                          AND file_ref = ?1)",
        params![file_ref],
        |row| row.get(0),
    )?;
    Ok(referenced != 0)
}
