//! Chunk-model analytics: the numbers the chunk catalog can honestly answer.
//!
//! One responsibility, the same as the rest of this crate: **read-only accounting
//! over what the pool catalog already recorded**. During the build waves the old
//! whole-object report (the root [`view`](crate::view)) stays untouched; the chunk
//! queries live here beside it, and the cutover decides which one the CLI prints.
//!
//! Where every figure comes from (design §5.10):
//!
//! - `logical` is Σ `chunk_files.size` over live files: what a user sees. A
//!   zero-byte file is one file and zero bytes.
//! - `unique` is Σ `chunks.size` over **distinct** chunks referenced by live
//!   generations or active snapshots. Two files sharing a chunk count the chunk
//!   once, and mirror copies or EC shards are not added up here.
//! - `data_stored`, `parity_stored` and `physical` follow the capacity crate's one
//!   formula ([`s3drive_capacity::usage_of`]): raw chunks count their copies, EC
//!   chunks count four data shards and two parity shards at the rounded shard size.
//! - `chunks` and `pieces` count the same reachable set: a tombstoned file's chunks
//!   and pieces stop counting until an active snapshot pins them again.
//! - `files` is the live `chunk_files` count.
//!
//! Day traffic and cost live in [`day`]; the pending-work helpers at the bottom
//! are for `pool status`.

mod day;

pub use day::{ChunkDailyRow, ChunkDaySummary, ChunkMemberDay, chunk_history, chunk_rollup};

use rusqlite::Connection;
use s3drive_capacity::{ChunkEncoding as CapacityEncoding, ChunkUsageRow, usage_of};
use s3drive_catalog::pool::FederationError;
use s3drive_catalog::pool::gc::gc_summary;
use s3drive_catalog::pool::model::{ChunkRow, PieceIntentState, PieceOp, TxnState, UploadState};
use serde::Serialize;

use crate::error::{AnalyticsError, Result};

/// The reachable-chunk set shared by every query in this module.
///
/// Design §5.10: a chunk is reachable when a live file's current generation
/// references it, or an active snapshot pins a generation that does. `UNION`
/// deduplicates, so a chunk referenced twice or by both sources appears once.
/// Open transactions and uploads also pin chunks from GC, but they are work in
/// flight, not files the pool holds; the numbers here follow §5.10.
const REACHABLE_CTE: &str = "WITH reachable(id) AS (
    SELECT r.chunk_id
      FROM chunk_refs r
      JOIN chunk_files f
        ON f.file_key = r.file_key AND f.generation = r.generation
     WHERE f.state = 'live'
    UNION
    SELECT r.chunk_id
      FROM chunk_snapshot_refs sr
      JOIN chunk_snapshots s ON s.id = sr.snapshot_id
      JOIN chunk_refs r
        ON r.file_key = sr.file_key AND r.generation = sr.generation
     WHERE s.state = 'active'
)";

/// What the chunk catalog holds right now.
///
/// These are the fields design §3.2 lists for the reworked `PoolAnalytics`, in
/// that order. Every byte sum saturates at [`u64::MAX`] rather than wrapping;
/// nothing is padded with an invented zero.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ChunkAnalytics {
    /// Σ `chunk_files.size` over live files.
    pub logical: u64,
    /// Σ `chunks.size` over distinct reachable chunks.
    pub unique: u64,
    /// `data_stored + parity_stored`; should equal the reachable piece bytes.
    pub physical: u64,
    /// Stored data bytes: raw `copies * size`, EC `4 * shard_size(size)`.
    pub data_stored: u64,
    /// Stored parity bytes: EC `2 * shard_size(size)`, zero for raw chunks.
    pub parity_stored: u64,
    /// Live `chunk_files` rows (a zero-byte file counts).
    pub files: u64,
    /// Distinct reachable chunks.
    pub chunks: u64,
    /// `chunk_pieces` rows of the reachable chunks.
    pub pieces: u64,
    /// `chunk_uploads` still open.
    pub pending_uploads: u64,
    /// Open `move_piece` intents: piece moves a rebalance has not finished.
    pub pending_migrations: u64,
    /// Members whose health is not `healthy` (one warning count).
    pub degraded_members: u16,
    /// What the local cache holds, when the caller passed it in: per mount, never
    /// added to a pool number.
    pub cached_locally: Option<u64>,
}

/// The pool's chunk numbers, as they stand in the catalog.
///
/// Reads only: no member is called, no row is written, no clock is read.
///
/// # Errors
///
/// Catalog and database failures, and [`AnalyticsError::UnreadableColumn`] for a
/// negative count or size column.
pub fn chunk_view(conn: &Connection, cached_locally: Option<u64>) -> Result<ChunkAnalytics> {
    let mut rows: Vec<ChunkUsageRow> = Vec::new();

    let mut files = 0u64;
    {
        let mut statement = conn.prepare("SELECT size FROM chunk_files WHERE state = 'live'")?;
        let mut result = statement.query([])?;
        while let Some(row) = result.next()? {
            files = files.saturating_add(1);
            rows.push(ChunkUsageRow::file(u64_column(row, "size")?));
        }
    }

    let mut chunks = 0u64;
    {
        let sql = format!(
            "{REACHABLE_CTE}
             SELECT c.*
               FROM chunks c
               JOIN reachable rc ON rc.id = c.id
              ORDER BY c.id"
        );
        let mut statement = conn.prepare(&sql)?;
        let mut result = statement.query([])?;
        while let Some(row) = result.next()? {
            let chunk = ChunkRow::from_row(row)?;
            let encoding = parse_capacity_encoding(chunk.encoding.as_str(), chunk.id.as_str())?;
            rows.push(ChunkUsageRow::chunk(chunk.size, encoding, chunk.copies));
            chunks = chunks.saturating_add(1);
        }
    }

    let usage = usage_of(rows.into_iter());
    let pieces = count(
        conn,
        &format!(
            "{REACHABLE_CTE}
             SELECT COUNT(*)
               FROM chunk_pieces p
               JOIN reachable rc ON rc.id = p.chunk_id"
        ),
        [],
        "chunk_pieces",
        "rows",
    )?;
    let pending_uploads = count(
        conn,
        "SELECT COUNT(*) FROM chunk_uploads WHERE state = ?1",
        rusqlite::params![UploadState::Open.as_str()],
        "chunk_uploads",
        "rows",
    )?;
    // open = the journal's own definition: every state except the two terminal
    // ones. `failed` is deliberately still open until recovery settles it.
    let pending_migrations = count(
        conn,
        "SELECT COUNT(*) FROM piece_journal WHERE op = ?1 AND state NOT IN (?2, ?3)",
        rusqlite::params![
            PieceOp::MovePiece.as_str(),
            PieceIntentState::Committed.as_str(),
            PieceIntentState::Abandoned.as_str(),
        ],
        "piece_journal",
        "rows",
    )?;
    let degraded = count(
        conn,
        "SELECT COUNT(*) FROM members WHERE health <> 'healthy'",
        [],
        "members",
        "rows",
    )?;

    Ok(ChunkAnalytics {
        logical: usage.logical,
        unique: usage.unique,
        physical: usage.physical,
        data_stored: usage.data_stored,
        parity_stored: usage.parity_stored,
        files,
        chunks,
        pieces,
        pending_uploads,
        pending_migrations,
        degraded_members: u16::try_from(degraded).unwrap_or(u16::MAX),
        cached_locally,
    })
}

/// How many GC candidates are marked and what their estimates add up to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct ChunkGcSummary {
    /// Marked candidate chunks.
    pub candidates: u64,
    /// Σ `bytes_estimate` over them (logical chunk bytes, as the mark phase saw).
    pub bytes_estimate: u64,
}

/// The GC candidate table's headline, through the catalog's own summary query.
///
/// # Errors
///
/// Catalog and database failures.
pub fn chunk_gc_candidates(conn: &Connection) -> Result<ChunkGcSummary> {
    let summary = gc_summary(conn)?;
    Ok(ChunkGcSummary {
        candidates: summary.candidates,
        bytes_estimate: summary.bytes_estimate,
    })
}

/// How many committed generations the catalog holds (all files, all generations).
///
/// # Errors
///
/// Catalog and database failures.
pub fn chunk_generations(conn: &Connection) -> Result<u64> {
    count(
        conn,
        "SELECT COUNT(*) FROM chunk_generations",
        [],
        "chunk_generations",
        "rows",
    )
}

/// How many chunk transactions are still non-terminal (anything but `complete`
/// or `aborted`). The `pool status` "open transactions" figure.
///
/// # Errors
///
/// Catalog and database failures.
pub fn chunk_open_transactions(conn: &Connection) -> Result<u64> {
    count(
        conn,
        "SELECT COUNT(*) FROM chunk_transactions WHERE state NOT IN (?1, ?2)",
        rusqlite::params![TxnState::Complete.as_str(), TxnState::Aborted.as_str()],
        "chunk_transactions",
        "rows",
    )
}

/// Map a catalog encoding spelling to the capacity crate's enum.
///
/// The capacity crate and the catalog each own a `ChunkEncoding` until the
/// manifest cutover; the wire names are the same, and a row that spells neither
/// is a corrupt row, not a guess.
pub(super) fn parse_capacity_encoding(raw: &str, chunk_id: &str) -> Result<CapacityEncoding> {
    match raw {
        "raw" => Ok(CapacityEncoding::Raw),
        "ec-4-2" => Ok(CapacityEncoding::Ec42),
        other => Err(AnalyticsError::Catalog(FederationError::CorruptRow {
            table: "chunks",
            id: chunk_id.to_owned(),
            reason: format!("unknown encoding {other:?}"),
        })),
    }
}

/// Run one `COUNT(*)` and turn sqlite's signed integer into a `u64`, naming the
/// table when a row (somehow) goes negative.
pub(super) fn count(
    conn: &Connection,
    sql: &str,
    params: impl rusqlite::Params,
    table: &'static str,
    column: &'static str,
) -> Result<u64> {
    let raw: i64 = conn.query_row(sql, params, |row| row.get(0))?;
    u64::try_from(raw).map_err(|_| AnalyticsError::UnreadableColumn { table, column })
}

/// One `INTEGER` column as a `u64`, naming the column when it is negative.
pub(super) fn u64_column(row: &rusqlite::Row<'_>, column: &'static str) -> Result<u64> {
    let raw: i64 = row.get(column)?;
    u64::try_from(raw).map_err(|_| AnalyticsError::UnreadableColumn {
        table: "catalog",
        column,
    })
}
