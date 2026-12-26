//! The chunk row itself: insert, lookup and the ready gate after VERIFY.

use rusqlite::{Connection, Transaction, params};

use super::{ChunksError, MAX_CHUNK_SIZE, NewChunk, fits, read_chunk, read_pieces};
use crate::federation::Result as CatalogResult;
use crate::pool::model::{
    CHUNK_BLOCK_SIZE, ChunkEncoding, ChunkId, ChunkRow, MAX_PIECE_INDEX, PieceRole, PieceRow,
    PieceState,
};

/// One `chunks` row, `None` when the id is not in the catalog.
///
/// # Errors
///
/// sqlite failures, or [`crate::federation::FederationError::CorruptRow`] for a
/// row this build cannot interpret.
pub fn chunk_get(conn: &Connection, id: &ChunkId) -> CatalogResult<Option<ChunkRow>> {
    read_chunk(conn, id)
}

/// Store one chunk row.
///
/// Chunks are immutable: an id that is already there is
/// [`ChunksError::ChunkExists`], never an overwrite. Use
/// [`crate::pool::chunks::chunk_get`] first when the write path wants to reuse a
/// deduplicated chunk.
///
/// # Errors
///
/// [`ChunksError::InvalidChunk`] for a size, copy count, encoding/copies
/// combination or block-digest length the schema refuses,
/// [`ChunksError::ChunkExists`] for a duplicate id, and
/// [`ChunksError::Catalog`] for sqlite failures.
pub fn chunk_insert(
    tx: &mut Transaction<'_>,
    chunk: NewChunk,
) -> std::result::Result<(), ChunksError> {
    validate_chunk(&chunk)?;
    if read_chunk(tx, &chunk.id)?.is_some() {
        return Err(ChunksError::ChunkExists(chunk.id));
    }
    let created_at = fits(chunk.created_at_ms, "created_at_ms")?;
    tx.execute(
        "INSERT INTO chunks(id, size, checksum, encoding, copies, block_size, block_digests,
                ready, created_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![
            chunk.id.as_str(),
            fits(chunk.size, "size")?,
            chunk.checksum.to_string(),
            chunk.encoding.as_str(),
            i64::from(chunk.copies),
            i64::from(CHUNK_BLOCK_SIZE),
            chunk.block_digests,
            i64::from(chunk.ready),
            created_at,
        ],
    )?;
    Ok(())
}

/// Flip `chunks.ready` to 1 once the chunk's pieces passed VERIFY.
///
/// The gate is the chunk's full expected piece set, all `present`: one primary
/// for a single copy, primary plus replica for a mirror-2 chunk, six shards
/// `0..=5` for an `ec-4-2` chunk. Anything short of that is
/// [`ChunksError::NotReady`] naming what is missing, and nothing is written.
/// Calling it on an already ready chunk is a no-op.
///
/// `_now_ms` is kept in the signature for the commit clock the caller passes
/// around, but `chunks` carries no updated stamp, so the statement writes none.
///
/// # Errors
///
/// [`ChunksError::ChunkNotFound`] for an unknown id, [`ChunksError::NotReady`]
/// for a chunk whose pieces are missing, unverified or of the wrong shape, and
/// [`ChunksError::Catalog`] for sqlite failures.
pub fn chunk_mark_ready(
    tx: &mut Transaction<'_>,
    id: &ChunkId,
    _now_ms: u64,
) -> std::result::Result<(), ChunksError> {
    let Some(chunk) = read_chunk(tx, id)? else {
        return Err(ChunksError::ChunkNotFound(id.clone()));
    };
    if chunk.ready {
        return Ok(());
    }
    let pieces = read_pieces(tx, id)?;
    check_ready_shape(&chunk, &pieces)?;
    let changed = tx.execute(
        "UPDATE chunks SET ready = 1 WHERE id = ?1",
        params![id.as_str()],
    )?;
    if changed == 0 {
        return Err(ChunksError::ChunkNotFound(id.clone()));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// internals
// ---------------------------------------------------------------------------

/// Check a [`NewChunk`] against the schema's window before sqlite has to.
fn validate_chunk(chunk: &NewChunk) -> std::result::Result<(), ChunksError> {
    let bad = |reason: String| ChunksError::InvalidChunk {
        chunk_id: chunk.id.clone(),
        reason,
    };
    if chunk.size == 0 {
        return Err(bad("size is zero".to_owned()));
    }
    if chunk.size > MAX_CHUNK_SIZE {
        return Err(bad(format!(
            "size {} is above {MAX_CHUNK_SIZE}",
            chunk.size
        )));
    }
    if !(1..=2).contains(&chunk.copies) {
        return Err(bad(format!("copies {} is not 1 or 2", chunk.copies)));
    }
    if chunk.encoding == ChunkEncoding::Ec42 && chunk.copies != 1 {
        return Err(bad(format!(
            "an ec-4-2 chunk is stored once, not {} times",
            chunk.copies
        )));
    }
    let expected = chunk.size.div_ceil(u64::from(CHUNK_BLOCK_SIZE)) * 32;
    if chunk.block_digests.len() as u64 != expected {
        return Err(bad(format!(
            "block_digests holds {} bytes, expected {expected}",
            chunk.block_digests.len()
        )));
    }
    fits(chunk.created_at_ms, "created_at_ms")?;
    Ok(())
}

/// The ready gate: the chunk's expected pieces, all present.
fn check_ready_shape(
    chunk: &ChunkRow,
    pieces: &[PieceRow],
) -> std::result::Result<(), ChunksError> {
    let not_ready = |reason: String| ChunksError::NotReady {
        chunk_id: chunk.id.clone(),
        reason,
    };
    if pieces.is_empty() {
        return Err(not_ready("it has no pieces yet".to_owned()));
    }
    let check_present = |pieces: &[PieceRow]| -> std::result::Result<(), ChunksError> {
        match pieces
            .iter()
            .find(|piece| piece.state != PieceState::Present)
        {
            Some(piece) => Err(not_ready(format!(
                "piece {} on member {} is {}, not present",
                piece.piece_index,
                piece.member_id,
                piece.state.as_str()
            ))),
            None => Ok(()),
        }
    };
    match chunk.encoding {
        ChunkEncoding::Raw => {
            let expected = usize::from(chunk.copies);
            if pieces.len() != expected {
                return Err(not_ready(format!(
                    "it holds {} piece(s), {expected} expected",
                    pieces.len()
                )));
            }
            let primaries = pieces
                .iter()
                .filter(|piece| piece.role == PieceRole::Primary)
                .count();
            let replicas = pieces
                .iter()
                .filter(|piece| piece.role == PieceRole::Replica)
                .count();
            if primaries != 1 || replicas != expected - 1 {
                return Err(not_ready(format!(
                    "it holds {primaries} primary and {replicas} replica piece(s), \
                     expected 1 primary and {} replica(s)",
                    expected - 1
                )));
            }
            if pieces.iter().any(|piece| piece.piece_index != 0) {
                return Err(not_ready(
                    "a raw piece carries a non-zero piece_index".to_owned(),
                ));
            }
            check_present(pieces)
        }
        ChunkEncoding::Ec42 => {
            const SHARDS: usize = 6;
            if pieces.len() != SHARDS {
                return Err(not_ready(format!(
                    "it holds {} piece(s), {SHARDS} shards expected",
                    pieces.len()
                )));
            }
            for index in 0..=MAX_PIECE_INDEX {
                let found = pieces
                    .iter()
                    .any(|piece| piece.piece_index == index && piece.role == PieceRole::Shard);
                if !found {
                    return Err(not_ready(format!("shard {index} is missing")));
                }
            }
            check_present(pieces)
        }
    }
}
