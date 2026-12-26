//! Piece mutations: upsert, state mark, confirmed delete and member swap. Every
//! one of them reconciles `capacity.indexed_used` from the chunk's piece rows in
//! the same transaction.

use rusqlite::{Connection, Transaction, params};

use super::ledger::{member_piece_map, reconcile_after};
use super::{
    ChunksError, NewPiece, PieceStateMark, PieceSwap, fits, read_chunk, read_pieces, require_member,
};
use crate::federation::Result as CatalogResult;
use crate::pool::model::{
    ChunkEncoding, ChunkId, ChunkRow, ENDPOINT_FINGERPRINT_PREFIX, KEY_DIGEST_PREFIX,
    MAX_PIECE_INDEX, PieceRole, PieceRow, PieceState, validate_canonical_piece_key,
    validate_digest_spelling, validate_key, validate_member_id,
};

/// Every piece row of one chunk, in a deterministic order: by piece index, then
/// role (`primary`, `replica`, `shard`), then member id.
///
/// An unknown chunk answers an empty list; the caller that needs "does the chunk
/// exist" asks [`chunk_get`](super::chunk_get).
///
/// # Errors
///
/// sqlite failures, or [`crate::federation::FederationError::CorruptRow`] for a
/// row this build cannot interpret.
pub fn pieces_of_chunk(conn: &Connection, id: &ChunkId) -> CatalogResult<Vec<PieceRow>> {
    read_pieces(conn, id)
}

/// Insert or replace one piece row and move `indexed_used` by the rows' delta.
///
/// The chunk has to exist ([`ChunksError::ChunkNotFound`]); the member has to be
/// registered ([`ChunksError::UnknownMember`]). The same primary key
/// `(chunk_id, piece_index, member_id)` is an update (a retry or recovery
/// re-apply); a different member already holding the slot is
/// [`ChunksError::PieceExists`], and a role the chunk's encoding/copies cannot
/// carry is [`ChunksError::InvalidPiece`].
///
/// The ledger is reconciled from the chunk's piece rows before and after the
/// SQL in this transaction: the inserted row's bytes (`chunks.size` for raw,
/// the shard size for `ec-4-2`) arrive on the member, and a replaced row is
/// priced once, never twice.
///
/// # Errors
///
/// as above, plus [`ChunksError::Ledger`] when the ledger refuses the delta and
/// [`ChunksError::Catalog`] for sqlite failures or a key the catalog cannot
/// hold.
pub fn piece_upsert(
    tx: &mut Transaction<'_>,
    piece: NewPiece,
) -> std::result::Result<(), ChunksError> {
    let Some(chunk) = read_chunk(tx, &piece.chunk_id)? else {
        return Err(ChunksError::ChunkNotFound(piece.chunk_id));
    };
    validate_piece_shape(&chunk, &piece)?;
    validate_member_id(&piece.member_id)?;
    validate_provenance(
        tx,
        &chunk,
        piece.piece_index,
        &piece.member_id,
        &piece.physical_key,
        &piece.key_digest,
        &piece.endpoint_fingerprint,
    )?;
    if let Some(etag) = &piece.member_etag {
        validate_key("member etag", etag)?;
    }
    if piece.state == PieceState::Present && piece.verified_at_ms.is_none() {
        return Err(ChunksError::InvalidPiece {
            chunk_id: piece.chunk_id.clone(),
            reason: "a present piece needs its verified_at_ms".to_owned(),
        });
    }
    let member_size = piece
        .member_size
        .map(|size| fits(size, "member_size"))
        .transpose()?;
    let verified_at = piece
        .verified_at_ms
        .map(|ms| fits(ms, "verified_at_ms"))
        .transpose()?;
    let written_at = fits(piece.written_at_ms, "written_at_ms")?;

    let rows = read_pieces(tx, &chunk.id)?;
    let others: Vec<&PieceRow> = rows
        .iter()
        .filter(|row| !(row.piece_index == piece.piece_index && row.member_id == piece.member_id))
        .collect();
    match chunk.encoding {
        crate::pool::model::ChunkEncoding::Ec42 => {
            if let Some(other) = others
                .iter()
                .find(|row| row.piece_index == piece.piece_index)
            {
                return Err(ChunksError::PieceExists {
                    chunk_id: chunk.id.clone(),
                    piece_index: piece.piece_index,
                    holder: other.member_id.clone(),
                });
            }
        }
        crate::pool::model::ChunkEncoding::Raw => {
            if let Some(other) = others.iter().find(|row| row.role == piece.role) {
                return Err(ChunksError::PieceExists {
                    chunk_id: chunk.id.clone(),
                    piece_index: piece.piece_index,
                    holder: other.member_id.clone(),
                });
            }
            if others.len() >= usize::from(chunk.copies) {
                return Err(ChunksError::PieceExists {
                    chunk_id: chunk.id.clone(),
                    piece_index: piece.piece_index,
                    holder: others
                        .first()
                        .map(|row| row.member_id.clone())
                        .unwrap_or_default(),
                });
            }
        }
    }

    let before = member_piece_map(&chunk, &rows)?;
    tx.execute(
        "INSERT INTO chunk_pieces(chunk_id, piece_index, role, member_id, physical_key,
                key_digest, endpoint_fingerprint, checksum, member_etag, member_size, state,
                verified_at_ms, written_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
         ON CONFLICT(chunk_id, piece_index, member_id) DO UPDATE SET
             role = excluded.role,
             physical_key = excluded.physical_key,
             key_digest = excluded.key_digest,
             endpoint_fingerprint = excluded.endpoint_fingerprint,
             checksum = excluded.checksum,
             member_etag = excluded.member_etag,
             member_size = excluded.member_size,
             state = excluded.state,
             verified_at_ms = excluded.verified_at_ms,
             written_at_ms = excluded.written_at_ms",
        params![
            piece.chunk_id.as_str(),
            i64::from(piece.piece_index),
            piece.role.as_str(),
            piece.member_id,
            piece.physical_key,
            piece.key_digest,
            piece.endpoint_fingerprint,
            piece.checksum.to_string(),
            piece.member_etag,
            member_size,
            piece.state.as_str(),
            verified_at,
            written_at,
        ],
    )?;
    reconcile_after(tx, &chunk, &before)
}

/// Record a check result against one piece: `present`, `missing` or `stale`.
///
/// `verified_at_ms` becomes `now_ms`; `member_etag` and `member_size` move when
/// the mark carries them and stay as stored when it does not. The piece bytes do
/// not change, so the ledger stays where it is. `unverified` is not a check
/// result: a fresh piece is written through [`piece_upsert`].
///
/// # Errors
///
/// [`ChunksError::InvalidPiece`] for a bad index, a bad member id or an
/// `unverified` mark, [`ChunksError::ChunkNotFound`] for an unknown chunk,
/// [`ChunksError::PieceNotFound`] for a piece that is not there, and
/// [`ChunksError::Catalog`] for sqlite failures or an unusable etag.
pub fn piece_mark_state(
    tx: &mut Transaction<'_>,
    mark: PieceStateMark,
) -> std::result::Result<(), ChunksError> {
    validate_piece_index(&mark.chunk_id, mark.piece_index)?;
    validate_member_id(&mark.member_id)?;
    if let Some(etag) = &mark.member_etag {
        validate_key("member etag", etag)?;
    }
    if mark.state == PieceState::Unverified {
        return Err(ChunksError::InvalidPiece {
            chunk_id: mark.chunk_id,
            reason: "mark_state records a check result (present, missing or stale); \
                     a fresh piece goes through piece_upsert"
                .to_owned(),
        });
    }
    let now = fits(mark.now_ms, "now_ms")?;
    let member_size = mark
        .member_size
        .map(|size| fits(size, "member_size"))
        .transpose()?;
    if read_chunk(tx, &mark.chunk_id)?.is_none() {
        return Err(ChunksError::ChunkNotFound(mark.chunk_id));
    }
    // the stored row's provenance is re-derived before a check result is stamped
    let _ = read_pieces(tx, &mark.chunk_id)?;
    let changed = tx.execute(
        "UPDATE chunk_pieces
            SET state = ?4,
                member_etag = COALESCE(?5, member_etag),
                member_size = COALESCE(?6, member_size),
                verified_at_ms = ?7
          WHERE chunk_id = ?1 AND piece_index = ?2 AND member_id = ?3",
        params![
            mark.chunk_id.as_str(),
            i64::from(mark.piece_index),
            mark.member_id,
            mark.state.as_str(),
            mark.member_etag,
            member_size,
            now,
        ],
    )?;
    if changed == 0 {
        return Err(ChunksError::PieceNotFound {
            chunk_id: mark.chunk_id,
            piece_index: mark.piece_index,
            member_id: mark.member_id,
        });
    }
    Ok(())
}

/// Drop one piece row the member confirmed it deleted, and give its bytes back
/// to `indexed_used` in the same transaction.
///
/// Idempotent: a piece this catalog does not hold (a second confirmation, a row
/// a sweep already dropped, a chunk that is gone) is already the desired end
/// state and writes nothing.
///
/// # Errors
///
/// [`ChunksError::InvalidPiece`] for an index above 5 or a bad member id,
/// [`ChunksError::Ledger`] when the ledger refuses the delta, and
/// [`ChunksError::Catalog`] for sqlite failures.
pub fn piece_delete_confirmed(
    tx: &mut Transaction<'_>,
    chunk_id: &ChunkId,
    piece_index: u8,
    member_id: &str,
) -> std::result::Result<(), ChunksError> {
    validate_piece_index(chunk_id, piece_index)?;
    validate_member_id(member_id)?;
    let Some(chunk) = read_chunk(tx, chunk_id)? else {
        // no chunks row means no piece row (the FK cascades); nothing to confirm
        return Ok(());
    };
    let rows = read_pieces(tx, chunk_id)?;
    let before = member_piece_map(&chunk, &rows)?;
    let removed = tx.execute(
        "DELETE FROM chunk_pieces WHERE chunk_id = ?1 AND piece_index = ?2 AND member_id = ?3",
        params![chunk_id.as_str(), i64::from(piece_index), member_id],
    )?;
    if removed == 0 {
        return Ok(());
    }
    reconcile_after(tx, &chunk, &before)
}

/// Move one piece row from one member to another, keeping its index and role.
///
/// A swap is the catalog half of a rebalance: the mover copied and verified the
/// bytes, and this call deletes the source row, records the destination as
/// `present` with `verified_at_ms = written_at_ms = now_ms` and reconciles the
/// ledger from both row sets: the bytes leave `from_member` and arrive on
/// `to_member` in the same transaction. The chunk row is not touched, so the
/// revision and every read stay valid.
///
/// # Errors
///
/// [`ChunksError::ChunkNotFound`] for an unknown chunk,
/// [`ChunksError::PieceNotFound`] when the source piece is not there,
/// [`ChunksError::PieceExists`] when the destination slot is already held,
/// [`ChunksError::UnknownMember`] for an unregistered member,
/// [`ChunksError::InvalidPiece`] for the same member on both sides and a bad
/// index, and [`ChunksError::Catalog`] for sqlite failures or an unusable key.
pub fn piece_swap_member(
    tx: &mut Transaction<'_>,
    swap: PieceSwap,
) -> std::result::Result<(), ChunksError> {
    let Some(chunk) = read_chunk(tx, &swap.chunk_id)? else {
        return Err(ChunksError::ChunkNotFound(swap.chunk_id));
    };
    validate_piece_index(&chunk.id, swap.piece_index)?;
    validate_member_id(&swap.from_member)?;
    validate_member_id(&swap.to_member)?;
    if swap.from_member == swap.to_member {
        return Err(ChunksError::InvalidPiece {
            chunk_id: swap.chunk_id,
            reason: "the source and destination members are the same".to_owned(),
        });
    }
    if let Some(etag) = &swap.member_etag {
        validate_key("member etag", etag)?;
    }
    let now = fits(swap.now_ms, "now_ms")?;
    let member_size = swap
        .member_size
        .map(|size| fits(size, "member_size"))
        .transpose()?;
    require_member(tx, &swap.from_member)?;
    require_member(tx, &swap.to_member)?;

    let rows = read_pieces(tx, &chunk.id)?;
    let Some(source) = rows
        .iter()
        .find(|row| row.piece_index == swap.piece_index && row.member_id == swap.from_member)
        .cloned()
    else {
        return Err(ChunksError::PieceNotFound {
            chunk_id: swap.chunk_id,
            piece_index: swap.piece_index,
            member_id: swap.from_member,
        });
    };
    validate_role_shape(&chunk, swap.piece_index, source.role)?;
    validate_provenance(
        tx,
        &chunk,
        swap.piece_index,
        &swap.to_member,
        &swap.physical_key,
        &swap.key_digest,
        &swap.endpoint_fingerprint,
    )?;
    if rows
        .iter()
        .any(|row| row.piece_index == swap.piece_index && row.member_id == swap.to_member)
    {
        return Err(ChunksError::PieceExists {
            chunk_id: swap.chunk_id,
            piece_index: swap.piece_index,
            holder: swap.to_member,
        });
    }

    let before = member_piece_map(&chunk, &rows)?;
    tx.execute(
        "DELETE FROM chunk_pieces WHERE chunk_id = ?1 AND piece_index = ?2 AND member_id = ?3",
        params![
            swap.chunk_id.as_str(),
            i64::from(swap.piece_index),
            swap.from_member,
        ],
    )?;
    tx.execute(
        "INSERT INTO chunk_pieces(chunk_id, piece_index, role, member_id, physical_key,
                key_digest, endpoint_fingerprint, checksum, member_etag, member_size, state,
                verified_at_ms, written_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 'present', ?11, ?11)",
        params![
            swap.chunk_id.as_str(),
            i64::from(swap.piece_index),
            source.role.as_str(),
            swap.to_member,
            swap.physical_key,
            swap.key_digest,
            swap.endpoint_fingerprint,
            swap.checksum.to_string(),
            swap.member_etag,
            member_size,
            now,
        ],
    )?;
    reconcile_after(tx, &chunk, &before)
}

// ---------------------------------------------------------------------------
// internals
// ---------------------------------------------------------------------------

/// A piece index inside `0..=5`.
fn validate_piece_index(
    chunk_id: &ChunkId,
    piece_index: u8,
) -> std::result::Result<(), ChunksError> {
    if piece_index > MAX_PIECE_INDEX {
        return Err(ChunksError::InvalidPiece {
            chunk_id: chunk_id.clone(),
            reason: format!("piece_index {piece_index} is above {MAX_PIECE_INDEX}"),
        });
    }
    Ok(())
}

/// Re-derive every stored piece row of a chunk; a row whose provenance does not
/// match the chunk, member and pool is a corrupt row (read/GC/swap all fail
/// closed instead of using its key).
pub(super) fn validate_rows(
    conn: &rusqlite::Connection,
    chunk: &ChunkRow,
    rows: &[PieceRow],
) -> CatalogResult<()> {
    for row in rows {
        validate_provenance(
            conn,
            chunk,
            row.piece_index,
            &row.member_id,
            &row.physical_key,
            &row.key_digest,
            &row.endpoint_fingerprint,
        )
        .map_err(|error| crate::federation::FederationError::CorruptRow {
            table: "chunk_pieces",
            id: format!("{}/{}", row.chunk_id, row.piece_index),
            reason: error.to_string(),
        })?;
    }
    Ok(())
}

/// The member columns a piece's provenance derives from.
struct MemberProvenance {
    prefix: String,
    endpoint: String,
    bucket: String,
}

/// Read the member's provenance columns; an unregistered member is
/// [`ChunksError::UnknownMember`].
fn member_provenance(
    conn: &rusqlite::Connection,
    member_id: &str,
) -> std::result::Result<MemberProvenance, ChunksError> {
    use rusqlite::OptionalExtension as _;
    let row: Option<(String, String, String)> = conn
        .query_row(
            "SELECT prefix, endpoint, bucket FROM members WHERE id = ?1",
            params![member_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    match row {
        Some((prefix, endpoint, bucket)) => Ok(MemberProvenance {
            prefix,
            endpoint,
            bucket,
        }),
        None => Err(ChunksError::UnknownMember(member_id.to_owned())),
    }
}

/// The pool name a key digest derives from (`Pool.id` / `pool_state.name`).
fn pool_name(conn: &rusqlite::Connection) -> std::result::Result<String, ChunksError> {
    use rusqlite::OptionalExtension as _;
    let name: Option<String> = conn
        .query_row("SELECT name FROM pool_state WHERE id = 1", [], |row| {
            row.get(0)
        })
        .optional()?;
    name.ok_or_else(|| {
        ChunksError::Catalog(crate::federation::FederationError::CorruptRow {
            table: "pool_state",
            id: "1".to_owned(),
            reason: "the row is missing".to_owned(),
        })
    })
}

/// Re-derive a piece's physical key, key digest and endpoint fingerprint from
/// the chunk row, the member row and the pool name; anything else is refused
/// before a single byte is written (design §4.1, security M3/C3/C12).
fn validate_provenance(
    conn: &rusqlite::Connection,
    chunk: &ChunkRow,
    piece_index: u8,
    member_id: &str,
    physical_key: &str,
    key_digest: &str,
    endpoint_fingerprint: &str,
) -> std::result::Result<(), ChunksError> {
    let invalid = |field: &'static str, reason: String| ChunksError::InvalidProvenance {
        chunk_id: chunk.id.clone(),
        field,
        reason,
    };
    let shard = match chunk.encoding {
        ChunkEncoding::Raw => None,
        ChunkEncoding::Ec42 => Some(piece_index),
    };
    validate_canonical_piece_key(&chunk.id, shard, physical_key).map_err(|error| {
        invalid(
            "physical key",
            format!(
                "it is not the canonical key for chunk {} shard {shard:?}: {error}",
                chunk.id
            ),
        )
    })?;
    validate_digest_spelling("key digest", key_digest, KEY_DIGEST_PREFIX)
        .map_err(|error| invalid("key digest", error.to_string()))?;
    validate_digest_spelling(
        "endpoint fingerprint",
        endpoint_fingerprint,
        ENDPOINT_FINGERPRINT_PREFIX,
    )
    .map_err(|error| invalid("endpoint fingerprint", error.to_string()))?;
    let member = member_provenance(conn, member_id)?;
    let pool = pool_name(conn)?;
    let expected_digest =
        s3drive_pool::piece_key_digest(&member.prefix, &pool, chunk.id.as_str(), shard);
    if key_digest != expected_digest {
        return Err(invalid(
            "key digest",
            format!(
                "it is not the derivation for this member prefix, pool, chunk and shard; expected {expected_digest}"
            ),
        ));
    }
    let expected_fingerprint = s3drive_pool::member_endpoint_fingerprint(
        member_id,
        &member.endpoint,
        &member.bucket,
        &member.prefix,
    );
    if endpoint_fingerprint != expected_fingerprint {
        return Err(invalid(
            "endpoint fingerprint",
            format!(
                "it is not the derivation for this member's id, endpoint, bucket and prefix; expected {expected_fingerprint}"
            ),
        ));
    }
    Ok(())
}

/// The role/index/encoding shape a piece has to fit, without the copies count.
fn validate_role_shape(
    chunk: &ChunkRow,
    piece_index: u8,
    role: PieceRole,
) -> std::result::Result<(), ChunksError> {
    let bad = |reason: String| ChunksError::InvalidPiece {
        chunk_id: chunk.id.clone(),
        reason,
    };
    validate_piece_index(&chunk.id, piece_index)?;
    match chunk.encoding {
        ChunkEncoding::Raw => {
            if role == PieceRole::Shard {
                return Err(bad("a raw chunk stores no shards".to_owned()));
            }
            if piece_index != 0 {
                return Err(bad(format!(
                    "a raw piece lives at piece_index 0, not {piece_index}"
                )));
            }
        }
        ChunkEncoding::Ec42 => {
            if role != PieceRole::Shard {
                return Err(bad(format!(
                    "an ec-4-2 chunk stores shards only, not a {} piece",
                    role.as_str()
                )));
            }
        }
    }
    Ok(())
}

/// The role/index/encoding shape a new piece has to fit: raw chunks at index 0
/// with primary (and a replica only when copies = 2), EC chunks shards only.
fn validate_piece_shape(
    chunk: &ChunkRow,
    piece: &NewPiece,
) -> std::result::Result<(), ChunksError> {
    validate_role_shape(chunk, piece.piece_index, piece.role)?;
    if chunk.encoding == ChunkEncoding::Raw && piece.role == PieceRole::Replica && chunk.copies < 2
    {
        return Err(ChunksError::InvalidPiece {
            chunk_id: chunk.id.clone(),
            reason: "a single-copy chunk has no replica".to_owned(),
        });
    }
    Ok(())
}
