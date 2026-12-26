//! The piece byte arithmetic and the one hook that moves `indexed_used`.
//!
//! A piece row accounts for `chunks.size` bytes when the chunk is raw and for
//! `shard_size_for(chunks.size)` bytes when it is `ec-4-2` (the capacity crate
//! owns that formula, so the ledger and the status line cannot drift apart).
//! [`member_piece_map`] sums those sizes per member for a chunk's rows;
//! [`reconcile_after`] re-reads the rows after a mutation and hands the
//! difference to `adjust_indexed_in`.

use std::collections::BTreeMap;

use rusqlite::{Connection, Transaction, params};

use super::ChunksError;
use super::read_pieces;
use crate::federation::ledger::adjust_indexed_in;
use crate::federation::model::shown;
use crate::federation::{FederationError, Result as CatalogResult};
use crate::pool::model::{
    ChunkEncoding, ChunkId, ChunkRow, MAX_CHUNK_BYTES, PieceRow, validate_member_id,
};

/// The bytes one piece row of `chunk` accounts for.
#[must_use]
pub fn piece_bytes(chunk: &ChunkRow) -> u64 {
    match chunk.encoding {
        ChunkEncoding::Raw => chunk.size,
        ChunkEncoding::Ec42 => u64::from(s3drive_capacity::shard_size_for(chunk.size)),
    }
}

/// What a chunk's pieces add up to per member, keyed by member id.
///
/// Every row contributes the chunk's piece size, so a member holding two rows of
/// one chunk (two shards, say) is the sum of both — the map is the rows, not a
/// guess about placements.
pub(super) fn member_piece_map(
    chunk: &ChunkRow,
    rows: &[PieceRow],
) -> std::result::Result<BTreeMap<String, i64>, ChunksError> {
    let each = i64::try_from(piece_bytes(chunk)).map_err(|_| ChunksError::OutOfRange {
        field: "piece bytes",
        value: piece_bytes(chunk),
    })?;
    let mut map: BTreeMap<String, i64> = BTreeMap::new();
    for row in rows {
        let entry = map.entry(row.member_id.clone()).or_insert(0);
        *entry = entry.checked_add(each).ok_or(ChunksError::OutOfRange {
            field: "member piece bytes",
            value: u64::try_from(*entry).unwrap_or(0),
        })?;
    }
    Ok(map)
}

/// Re-read the chunk's piece rows and move `capacity.indexed_used` by the
/// difference from `before`.
pub(super) fn reconcile_after(
    tx: &Transaction<'_>,
    chunk: &ChunkRow,
    before: &BTreeMap<String, i64>,
) -> std::result::Result<(), ChunksError> {
    let rows = read_pieces(tx, &chunk.id)?;
    let after = member_piece_map(chunk, &rows)?;
    adjust_deltas(tx, before, &after)
}

/// Hand every member's `after - before` difference to the ledger hook.
fn adjust_deltas(
    tx: &Transaction<'_>,
    before: &BTreeMap<String, i64>,
    after: &BTreeMap<String, i64>,
) -> std::result::Result<(), ChunksError> {
    let members: std::collections::BTreeSet<&String> = before.keys().chain(after.keys()).collect();
    for member in members {
        let was = before.get(member).copied().unwrap_or(0);
        let now = after.get(member).copied().unwrap_or(0);
        let delta = now.checked_sub(was).ok_or(ChunksError::OutOfRange {
            field: "indexed delta",
            value: u64::try_from(was).unwrap_or(0),
        })?;
        if delta == 0 {
            continue;
        }
        adjust_indexed_in(tx, member, delta)?;
    }
    Ok(())
}

/// Σ accounted bytes of the `chunk_pieces` rows on one member — the derived
/// `capacity.indexed_used` for the chunk side, for `verify`/drift checks.
///
/// Raw rows count `chunks.size`, EC shard rows count `shard_size_for(size)`.
/// A member with no pieces answers `0`; a row whose chunk id, size or encoding
/// cannot be read is a loud [`FederationError::CorruptRow`].
///
/// # Errors
///
/// [`FederationError::InvalidMemberId`] for an id the pool cannot spell,
/// sqlite failures, or [`FederationError::CorruptRow`] for a row this build
/// cannot interpret.
pub fn member_piece_bytes(conn: &Connection, member: &str) -> CatalogResult<u64> {
    validate_member_id(member)?;
    let mut statement = conn.prepare(
        "SELECT p.chunk_id, c.size, c.encoding
           FROM chunk_pieces p
           JOIN chunks c ON c.id = p.chunk_id
          WHERE p.member_id = ?1",
    )?;
    let mut rows = statement.query(params![member])?;
    let mut total: u64 = 0;
    while let Some(row) = rows.next()? {
        let raw_id: String = row.get(0)?;
        ChunkId::parse(&raw_id).map_err(|error| FederationError::CorruptRow {
            table: "chunk_pieces",
            id: shown(&raw_id),
            reason: error.to_string(),
        })?;
        let raw_size: i64 = row.get(1)?;
        let size = u64::try_from(raw_size).map_err(|_| FederationError::CorruptRow {
            table: "chunks",
            id: shown(&raw_id),
            reason: format!("negative size {raw_size}"),
        })?;
        if size == 0 || size > MAX_CHUNK_BYTES {
            return Err(FederationError::CorruptRow {
                table: "chunks",
                id: shown(&raw_id),
                reason: format!("size {size} is outside 1..={MAX_CHUNK_BYTES}"),
            });
        }
        let encoding_text: String = row.get(2)?;
        let encoding =
            ChunkEncoding::from_db(&encoding_text).ok_or_else(|| FederationError::CorruptRow {
                table: "chunks",
                id: shown(&raw_id),
                reason: format!("unknown encoding {encoding_text:?}"),
            })?;
        let bytes = match encoding {
            ChunkEncoding::Raw => size,
            ChunkEncoding::Ec42 => u64::from(s3drive_capacity::shard_size_for(size)),
        };
        total = total
            .checked_add(bytes)
            .ok_or_else(|| FederationError::CorruptRow {
                table: "chunk_pieces",
                id: shown(member),
                reason: "piece bytes do not fit u64".to_owned(),
            })?;
    }
    Ok(total)
}
