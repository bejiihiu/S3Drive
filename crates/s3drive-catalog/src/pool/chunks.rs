//! Chunk rows (`chunks`) and their stored pieces (`chunk_pieces`), plus the
//! ledger hook that keeps `capacity.indexed_used` equal to the piece rows.
//!
//! ## The ledger is derived from the rows
//!
//! Every statement that inserts, deletes or moves a `chunk_pieces` row reads the
//! chunk's rows before and after the SQL in the *same* transaction and hands the
//! per-member difference to the ledger's one hook (`adjust_indexed_in`). Nothing
//! here writes `capacity.indexed_used` directly, and nothing adds an incremental
//! delta to a guess: the map sides are real rows, so a member holding several
//! pieces of one chunk is summed once per row and a replaced row is priced as a
//! replacement, never as a second copy.
//!
//! A piece row accounts for the bytes it stores: `chunks.size` for a raw piece,
//! `shard_size_for(chunks.size)` for an `ec-4-2` shard. That number comes from
//! the chunk row (immutable for the life of the chunk) and not from the member's
//! reported size, so a missing `member_size` cannot make the ledger guess.
//!
//! ## The piece shape the catalog refuses
//!
//! Raw chunks live at `piece_index = 0` with at most `copies` rows: one
//! `primary` and, when `copies = 2`, one `replica`. An `ec-4-2` chunk stores
//! `shard` rows only and at most one row per shard index. A slot already held by
//! another member is [`ChunksError::PieceExists`]; a role the chunk cannot carry
//! is [`ChunksError::InvalidPiece`].
//!
//! ## Ready only after VERIFY
//!
//! [`chunk_mark_ready`] flips `chunks.ready` only when the full expected piece
//! set is there and every piece is `present`. Repeating it is a no-op. The chunk
//! statements never bump `pool_state.seq`: that watermark belongs to the control
//! journal records, one per file commit, not one per piece.
//!
//! By role: `chunk` owns the chunk row and its ready gate, `pieces` owns the
//! piece mutations, `ledger` owns the byte arithmetic and the `indexed_used`
//! reconciliation.

mod chunk;
mod ledger;
mod pieces;

pub use chunk::{chunk_get, chunk_insert, chunk_mark_ready};
pub use ledger::member_piece_bytes;
pub use pieces::{
    piece_delete_confirmed, piece_mark_state, piece_swap_member, piece_upsert, pieces_of_chunk,
};

use rusqlite::{Connection, OptionalExtension, params};

use super::model::{
    Checksum, ChunkEncoding, ChunkId, ChunkRow, MAX_CHUNK_BYTES, PieceRole, PieceRow, PieceState,
};
use crate::federation::ledger::LedgerError;
use crate::federation::{FederationError, Result as CatalogResult};

/// Everything a chunk or piece statement can refuse on top of the catalog's own
/// errors.
#[derive(Debug, thiserror::Error)]
pub enum ChunksError {
    /// The catalog itself refused: sqlite trouble, a bad key, a broken row.
    #[error(transparent)]
    Catalog(#[from] FederationError),
    /// The ledger refused to move `capacity.indexed_used`: a delta that would
    /// take it below zero or a member the catalog does not hold.
    #[error(transparent)]
    Ledger(#[from] LedgerError),
    /// The chunk the statement is about has no `chunks` row.
    #[error("chunk {0} is not in the catalog")]
    ChunkNotFound(ChunkId),
    /// A chunk with this id is already stored; chunks are immutable and are not
    /// overwritten.
    #[error("chunk {0} is already in the catalog")]
    ChunkExists(ChunkId),
    /// A chunk row the schema cannot hold (size window, copies, digest count,
    /// encoding/copies mismatch).
    #[error("invalid chunk {chunk_id}: {reason}")]
    InvalidChunk {
        /// The chunk the row was for.
        chunk_id: ChunkId,
        /// What was wrong, in one clause.
        reason: String,
    },
    /// A piece row the chunk cannot carry (role vs encoding, piece index, role
    /// already used, a present state without a verification stamp).
    #[error("invalid piece of chunk {chunk_id}: {reason}")]
    InvalidPiece {
        /// The chunk the piece belongs to.
        chunk_id: ChunkId,
        /// What was wrong, in one clause.
        reason: String,
    },
    /// A piece row whose provenance does not derive from the chunk row, the
    /// member row and the pool name: a physical key of another chunk/shard or
    /// outside the chunk prefix, a digest of the wrong spelling, or a
    /// `key_digest`/`endpoint_fingerprint` that is not the canonical derivation.
    #[error("piece of chunk {chunk_id} has invalid provenance ({field}): {reason}")]
    InvalidProvenance {
        /// The chunk the piece belongs to.
        chunk_id: ChunkId,
        /// Which column was refused.
        field: &'static str,
        /// What was wrong, in one clause.
        reason: String,
    },
    /// The slot the piece wants is already held by another member: for an EC
    /// shard the `piece_index` slot, for a raw chunk the `primary`/`replica`
    /// role.
    #[error("piece slot ({chunk_id}, {piece_index}) is already held by member {holder}")]
    PieceExists {
        /// The chunk whose slot is taken.
        chunk_id: ChunkId,
        /// The piece index (0 for raw, the shard number for EC).
        piece_index: u8,
        /// The member already holding the slot.
        holder: String,
    },
    /// The piece the statement updates or moves is not in the catalog.
    #[error("chunk {chunk_id} has no piece {piece_index} on member {member_id}")]
    PieceNotFound {
        /// The chunk whose piece was looked for.
        chunk_id: ChunkId,
        /// The piece index.
        piece_index: u8,
        /// The member the caller expected the piece on.
        member_id: String,
    },
    /// A member id this catalog does not hold.
    #[error("member {0} is not in this pool catalog")]
    UnknownMember(String),
    /// `chunk_mark_ready` found the chunk short of its expected pieces, or one
    /// of them not verified yet.
    #[error("chunk {chunk_id} cannot be marked ready: {reason}")]
    NotReady {
        /// The chunk that stayed unready.
        chunk_id: ChunkId,
        /// Which piece or shape is missing.
        reason: String,
    },
    /// A `u64` argument that does not fit sqlite's signed 64-bit integer.
    #[error("{field} {value} does not fit the catalog's integer")]
    OutOfRange {
        /// Which argument it was.
        field: &'static str,
        /// The value that did not fit.
        value: u64,
    },
}

// sqlite answers a statement directly in these paths, and wrapping it by hand is
// cheaper than a second `#[from]` variant that would say the same thing
impl From<rusqlite::Error> for ChunksError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Catalog(FederationError::from(error))
    }
}

impl ChunksError {
    /// Does this failure mean "come back later" (a lock, not a verdict)?
    #[must_use]
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Catalog(error) => error.is_transient(),
            Self::Ledger(error) => error.is_transient(),
            _ => false,
        }
    }
}

/// A chunk about to be stored: its content identity and digest bookkeeping.
///
/// `block_size` is always the one schema value ([`super::model::CHUNK_BLOCK_SIZE`]),
/// so it is not a field: a caller that computed block digests at another width
/// would fail the schema check anyway.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewChunk {
    /// The chunk id (64 lowercase hex).
    pub id: ChunkId,
    /// Logical size of the content, `1..=64 MiB`.
    pub size: u64,
    /// Content checksum in the catalog's `algorithm:value` spelling.
    pub checksum: Checksum,
    /// Raw bytes or EC 4+2.
    pub encoding: ChunkEncoding,
    /// How many raw pieces are expected (1 or 2); always 1 for `ec-4-2`.
    pub copies: u8,
    /// Concatenated 32-byte SHA-256 block digests, one per 1 MiB block.
    pub block_digests: Vec<u8>,
    /// `true` only when the caller already verified every piece; normally `false`
    /// and flipped by [`chunk_mark_ready`].
    pub ready: bool,
    /// When the row was written, ms since the unix epoch.
    pub created_at_ms: u64,
}

impl NewChunk {
    /// A chunk row that is not ready yet: the normal starting point before
    /// VERIFY.
    #[must_use]
    pub fn new(
        id: ChunkId,
        size: u64,
        checksum: Checksum,
        encoding: ChunkEncoding,
        copies: u8,
        block_digests: Vec<u8>,
        created_at_ms: u64,
    ) -> Self {
        Self {
            id,
            size,
            checksum,
            encoding,
            copies,
            block_digests,
            ready: false,
            created_at_ms,
        }
    }

    /// Store the row already marked ready (used when a caller restored a verified
    /// chunk row and does not re-run VERIFY).
    #[must_use]
    pub fn with_ready(mut self, ready: bool) -> Self {
        self.ready = ready;
        self
    }
}

/// A piece row about to be written: where the bytes landed and what the member
/// said about them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewPiece {
    /// The chunk this piece holds.
    pub chunk_id: ChunkId,
    /// Piece index: 0 for raw pieces, the shard number 0..=5 for EC.
    pub piece_index: u8,
    /// Primary, replica or shard.
    pub role: PieceRole,
    /// The member holding the bytes.
    pub member_id: String,
    /// The key the member really stores.
    pub physical_key: String,
    /// Digest of the key derivation (member prefix, pool, chunk id, shard).
    pub key_digest: String,
    /// Fingerprint of the member endpoint when this piece was written.
    pub endpoint_fingerprint: String,
    /// Checksum of the stored piece bytes.
    pub checksum: Checksum,
    /// The member's own etag at last verification; the condition for deletes.
    pub member_etag: Option<String>,
    /// Size the member reported, when it did.
    pub member_size: Option<u64>,
    /// What the catalog believes about the piece right now.
    pub state: PieceState,
    /// When the piece was verified; required when `state` is `present`.
    pub verified_at_ms: Option<u64>,
    /// When the piece row was written, ms since the unix epoch.
    pub written_at_ms: u64,
}

/// One check result recorded against an existing piece: `present`, `missing` or
/// `stale`, with what the check learned (etag, size) and when.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PieceStateMark {
    /// The chunk whose piece was checked.
    pub chunk_id: ChunkId,
    /// The piece index.
    pub piece_index: u8,
    /// The member the piece lives on.
    pub member_id: String,
    /// The check result: `present`, `missing` or `stale`.
    pub state: PieceState,
    /// The member's etag now, when the check got one; `None` keeps the stored one.
    pub member_etag: Option<String>,
    /// The member's reported size now, when the check got one; `None` keeps the
    /// stored one.
    pub member_size: Option<u64>,
    /// When the check happened, ms since the unix epoch.
    pub now_ms: u64,
}

/// One piece move: the bytes left `from_member` and a verified copy landed on
/// `to_member`, same role and index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PieceSwap {
    /// The chunk whose piece moved.
    pub chunk_id: ChunkId,
    /// The piece index (0 for raw, the shard number for EC).
    pub piece_index: u8,
    /// Member the row leaves.
    pub from_member: String,
    /// Member the row lands on; the destination slot has to be free.
    pub to_member: String,
    /// Key the destination member stores.
    pub physical_key: String,
    /// Digest of the destination key derivation.
    pub key_digest: String,
    /// Fingerprint of the destination endpoint.
    pub endpoint_fingerprint: String,
    /// Checksum of the stored piece bytes the mover verified.
    pub checksum: Checksum,
    /// The destination member's own etag, when it answered one.
    pub member_etag: Option<String>,
    /// Size the destination member reported, when it did.
    pub member_size: Option<u64>,
    /// When the swap happened, ms since the unix epoch.
    pub now_ms: u64,
}

// ---------------------------------------------------------------------------
// shared reads and checks: usable from a &Connection and a &Transaction
// ---------------------------------------------------------------------------

/// Read one `chunks` row, `None` when the id is not there.
pub(super) fn read_chunk(conn: &Connection, id: &ChunkId) -> CatalogResult<Option<ChunkRow>> {
    let mut statement = conn.prepare(
        "SELECT id, size, checksum, encoding, copies, block_size, block_digests, ready,
                created_at_ms
           FROM chunks
          WHERE id = ?1",
    )?;
    let mut rows = statement.query(params![id.as_str()])?;
    match rows.next()? {
        Some(row) => ChunkRow::from_row(row).map(Some),
        None => Ok(None),
    }
}

/// Every piece row of one chunk in a deterministic order: by piece index, then
/// role (`primary`, `replica`, `shard`), then member id.
///
/// Every stored row is re-derived against the chunk, its member row and the
/// pool name before it is handed out: a tampered key or digest is a
/// [`crate::federation::FederationError::CorruptRow`], never a key to fetch or
/// delete from.
pub(super) fn read_pieces(conn: &Connection, id: &ChunkId) -> CatalogResult<Vec<PieceRow>> {
    let mut statement = conn.prepare(
        "SELECT chunk_id, piece_index, role, member_id, physical_key, key_digest,
                endpoint_fingerprint, checksum, member_etag, member_size, state, verified_at_ms,
                written_at_ms
           FROM chunk_pieces
          WHERE chunk_id = ?1
          ORDER BY piece_index ASC, role ASC, member_id ASC",
    )?;
    let mut rows = statement.query(params![id.as_str()])?;
    let mut pieces = Vec::new();
    while let Some(row) = rows.next()? {
        pieces.push(PieceRow::from_row(row)?);
    }
    drop(rows);
    drop(statement);
    if let Some(chunk) = read_chunk(conn, id)? {
        pieces::validate_rows(conn, &chunk, &pieces)?;
    }
    Ok(pieces)
}

/// Refuse a member id the catalog does not hold, before a foreign key has to
/// print a raw constraint message.
pub(super) fn require_member(
    conn: &Connection,
    member: &str,
) -> std::result::Result<(), ChunksError> {
    let known: Option<i64> = conn
        .query_row(
            "SELECT 1 FROM members WHERE id = ?1",
            params![member],
            |row| row.get(0),
        )
        .optional()?;
    match known {
        Some(_) => Ok(()),
        None => Err(ChunksError::UnknownMember(member.to_owned())),
    }
}

/// A `u64` argument as sqlite's signed integer.
pub(super) fn fits(value: u64, field: &'static str) -> std::result::Result<i64, ChunksError> {
    i64::try_from(value).map_err(|_| ChunksError::OutOfRange { field, value })
}

/// The size window every chunk row has to stay in.
pub(super) const MAX_CHUNK_SIZE: u64 = MAX_CHUNK_BYTES;
