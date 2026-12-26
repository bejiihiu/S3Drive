//! The pin gate: a generation may enter a snapshot only when every row a
//! pinned restore/verify insists on is intact.
//!
//! GC prunes the `chunk_refs` of unreachable chunks from older/tombstoned
//! generations and deletes the chunk rows themselves; the generation row and
//! its manifest stay. Pinning such a generation after the fact would promise
//! bytes that are gone, and restore/verify is deliberately strict for pinned
//! generations. So the pin door checks the same shape the restore cross-checks
//! read: dense refs equal to `chunk_count`, each ref agreeing with its ready
//! chunk row, the full expected piece set per chunk, and the chunk sizes adding
//! up to the generation size. A zero-byte generation (no chunks, no refs)
//! passes: there is nothing that could be missing.

use std::collections::BTreeSet;

use rusqlite::{Connection, params};

use super::chunks::{chunk_get, pieces_of_chunk};
use super::files::refs_of_generation;
use super::model::{ChunkEncoding, ChunkRow, PieceRole, PieceRow};
use crate::federation::FederationError;

/// Why a generation failed the pin gate.
pub(super) enum PinCheckError {
    /// The generation exists but its refs/chunks/pieces cannot carry a pin.
    Incomplete(String),
    /// The catalog itself refused: sqlite trouble or a corrupt row.
    Catalog(FederationError),
}

impl From<FederationError> for PinCheckError {
    fn from(error: FederationError) -> Self {
        Self::Catalog(error)
    }
}

impl From<rusqlite::Error> for PinCheckError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Catalog(FederationError::Sqlite(error))
    }
}

/// Check that generation `generation` of `file_key` can be pinned as-is: every
/// ref its manifest is recorded with is still in `chunk_refs`, in order, and
/// every referenced chunk is ready with its expected pieces.
///
/// `Err(PinCheckError::Incomplete(detail))` names the first missing piece of the
/// promise; `Err(PinCheckError::Catalog(_))` is a corrupt row or sqlite failure.
pub(super) fn check_generation_complete(
    conn: &Connection,
    file_key: &str,
    generation: u64,
    chunk_count: u64,
    size: u64,
) -> Result<(), PinCheckError> {
    let refs = refs_of_generation(conn, file_key, generation)?;
    if refs.len() as u64 != chunk_count {
        return Err(PinCheckError::Incomplete(format!(
            "the manifest names {chunk_count} chunk(s), the catalog holds {} ref(s)",
            refs.len()
        )));
    }
    let mut total: u64 = 0;
    for (position, reference) in refs.iter().enumerate() {
        let index = position as u64;
        if reference.chunk_index != index {
            return Err(PinCheckError::Incomplete(format!(
                "ref {index} carries chunk_index {} (indices are not dense)",
                reference.chunk_index
            )));
        }
        total = total
            .checked_add(reference.size)
            .ok_or_else(|| PinCheckError::Incomplete("the chunk sizes overflow".to_owned()))?;
        let chunk = chunk_get(conn, &reference.chunk_id)?.ok_or_else(|| {
            PinCheckError::Incomplete(format!(
                "chunk {} is not in the catalog",
                reference.chunk_id
            ))
        })?;
        if chunk.size != reference.size
            || chunk.checksum != reference.checksum
            || chunk.encoding != reference.encoding
        {
            return Err(PinCheckError::Incomplete(format!(
                "ref {index} disagrees with chunk {}",
                reference.chunk_id
            )));
        }
        if !chunk.ready {
            return Err(PinCheckError::Incomplete(format!(
                "chunk {} is not ready",
                reference.chunk_id
            )));
        }
        let pieces = pieces_of_chunk(conn, &chunk.id)?;
        check_pieces(conn, &chunk, &pieces)?;
    }
    if total != size {
        return Err(PinCheckError::Incomplete(format!(
            "the chunk sizes add up to {total} bytes, the generation says {size}"
        )));
    }
    Ok(())
}

/// The piece set a pinned restore expects for one chunk: one primary for a
/// single copy, primary plus replica for a mirror-2 chunk, six shards `0..=5`
/// for an `ec-4-2` chunk.
fn check_pieces(
    conn: &Connection,
    chunk: &ChunkRow,
    pieces: &[PieceRow],
) -> Result<(), PinCheckError> {
    let bad = |reason: String| PinCheckError::Incomplete(format!("chunk {} {reason}", chunk.id));
    let expected: Vec<(u8, PieceRole)> = match chunk.encoding {
        ChunkEncoding::Ec42 => (0..=5).map(|index| (index, PieceRole::Shard)).collect(),
        ChunkEncoding::Raw => {
            let mut out = vec![(0, PieceRole::Primary)];
            if chunk.copies >= 2 {
                out.push((0, PieceRole::Replica));
            }
            out
        }
    };
    if pieces.len() != expected.len() {
        return Err(bad(format!(
            "has {} piece row(s), {} expected",
            pieces.len(),
            expected.len()
        )));
    }
    let mut checked_members: BTreeSet<&str> = BTreeSet::new();
    for (index, role) in &expected {
        let Some(piece) = pieces
            .iter()
            .find(|piece| piece.piece_index == *index && piece.role == *role)
        else {
            return Err(bad(format!("has no {role:?} piece at index {index}")));
        };
        if checked_members.insert(piece.member_id.as_str()) {
            let known: i64 = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM members WHERE id = ?1)",
                params![piece.member_id],
                |row| row.get(0),
            )?;
            if known == 0 {
                return Err(bad(format!(
                    "piece {index} names unknown member {}",
                    piece.member_id
                )));
            }
        }
        if chunk.encoding == ChunkEncoding::Raw && piece.checksum != chunk.checksum {
            return Err(bad(format!(
                "raw piece {index} checksum disagrees with the chunk row"
            )));
        }
    }
    Ok(())
}
