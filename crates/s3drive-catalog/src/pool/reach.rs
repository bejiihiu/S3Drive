//! The GC mark set: the design §5.8 reachability sources plus the chunks an
//! open piece intent still needs.
//!
//! [`reachable_chunks`](super::files::reachable_chunks) answers the four
//! sources of the mark phase: current generations of live files, active
//! snapshot refs, non-terminal chunk transactions and open uploads. GC adds one
//! more thing on top, because a sweep runs under the pool lock and recovery is
//! not the sweep's job: a chunk that an open `write_piece`, `move_piece` or
//! `repair_piece` intent still names must survive until recovery settles that
//! intent (design §5.4 recovery A).
//!
//! `delete_piece` intents are deliberately **not** a pin: the sweep writes those
//! itself right before asking the member to delete a piece. Pinning them would
//! make a candidate deferred on an unreachable member reachable again on the
//! next pass and it would never be collected. Recovery settles an open
//! `delete_piece` intent by HEADing the object, not by reading the chunk row.

use std::collections::HashSet;

use rusqlite::Connection;

use super::files::reachable_chunks;
use super::model::ChunkId;
use crate::federation::model::shown;
use crate::federation::{FederationError, Result as CatalogResult};

/// Every chunk id GC must keep: the four §5.8 sources plus chunks with an open
/// `write_piece`/`move_piece`/`repair_piece` intent.
///
/// # Errors
///
/// sqlite failures, or [`FederationError::CorruptRow`] for a chunk id that is
/// not 64 lowercase hex.
pub fn gc_reachable(conn: &Connection) -> CatalogResult<HashSet<ChunkId>> {
    let mut reachable = reachable_chunks(conn)?;
    let mut statement = conn.prepare(
        "SELECT DISTINCT chunk_id
           FROM piece_journal
          WHERE state NOT IN ('committed', 'abandoned')
            AND op IN ('write_piece', 'move_piece', 'repair_piece')",
    )?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        let raw: String = row.get(0)?;
        let id = ChunkId::parse(&raw).map_err(|error| FederationError::CorruptRow {
            table: "piece_journal",
            id: shown(&raw),
            reason: error.to_string(),
        })?;
        reachable.insert(id);
    }
    Ok(reachable)
}
