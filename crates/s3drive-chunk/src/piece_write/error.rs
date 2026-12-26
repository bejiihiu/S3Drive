//! Refusals of the piece writer.
//!
//! The writer sits at the crossing of the catalog, the fleet, placement and the
//! capacity ledger, and each of those owns a typed error. Rather than flatten
//! every one into a sentence, this enum keeps the source typed so a caller can
//! still tell "no member can take it" from "the member refused the condition"
//! from "the catalog is busy". The pure vocabulary ([`ChunkError`]) stays the
//! crate's shared refusal type for chunk geometry, integrity and member storage.
//!
//! Kept in its own module so the reader side can grow its vocabulary without
//! editing one shared enum from two tasks.

use s3drive_capacity::CapacityError;
use s3drive_catalog::pool::ChunksError;
use s3drive_catalog::pool::FederationError;
use s3drive_catalog::pool::gc::GcError;
use s3drive_catalog::pool::journal::JournalError;
use s3drive_catalog::pool::ledger::LedgerError;
use s3drive_manifest::ChunkId;
use s3drive_pool::{MemberId, PlacementError};
use s3drive_storage::StorageError;
use s3drive_transaction::TxnError;

use crate::errors::ChunkError;

/// Everything a piece write can refuse.
#[derive(Debug, thiserror::Error)]
pub enum PieceWriteError {
    /// The pure chunk vocabulary: geometry, policy, integrity, dedup collision,
    /// piece collision, cancellation, erasure or provider storage refusal.
    #[error(transparent)]
    Chunk(#[from] ChunkError),

    /// A member adapter refused the call.
    #[error(transparent)]
    Storage(#[from] StorageError),

    /// The pool catalog itself refused (sqlite, a corrupt row, a bad key).
    #[error(transparent)]
    Catalog(#[from] FederationError),

    /// A chunk or piece statement refused (shape, slot, ready gate, ledger hook).
    #[error(transparent)]
    Chunks(#[from] ChunksError),

    /// The piece journal refused (missing field, bad transition, zero bytes).
    #[error(transparent)]
    Journal(#[from] JournalError),

    /// The capacity ledger refused a claim or a release.
    #[error(transparent)]
    Ledger(#[from] LedgerError),

    /// The piece-intent protocol validation refused the intent.
    #[error(transparent)]
    Txn(#[from] TxnError),

    /// Placement found no candidate or refused the request.
    #[error(transparent)]
    Placement(#[from] PlacementError),

    /// Capacity admission refused the piece on the chosen member.
    #[error(transparent)]
    Capacity(#[from] CapacityError),

    /// A catalog maintenance statement (the rollback chunk-row cleanup).
    #[error(transparent)]
    Gc(#[from] GcError),

    /// The fleet has no store for a member the pool names.
    #[error("member {member} is not in this fleet")]
    MissingMember {
        /// The member that was asked for.
        member: MemberId,
    },

    /// A chunk row already exists with this id but is not ready: another
    /// writer is in flight or a crashed write's row is waiting for recovery.
    /// An unready chunk is never reused (design §5.7).
    #[error("chunk {chunk_id} already has a write in flight or was left unverified")]
    ChunkPending {
        /// The chunk id that is taken but not ready.
        chunk_id: ChunkId,
    },

    /// A piece intent for this chunk is still open: recovery must settle it
    /// before the chunk id is written again.
    #[error("chunk {chunk_id} still has an open piece intent (seq {seq})")]
    IntentOpen {
        /// The chunk that is pinned by the intent.
        chunk_id: ChunkId,
        /// The open journal row.
        seq: u64,
    },

    /// Placement returned a member whose failure domain was excluded for this
    /// piece (a broken chooser must not turn six shards into five domains).
    #[error(
        "piece {piece_index} of chunk {chunk_id} was placed in the excluded failure domain {domain}"
    )]
    DomainExcluded {
        /// The chunk being written.
        chunk_id: ChunkId,
        /// Which piece was placed.
        piece_index: u8,
        /// The domain that was supposed to be excluded.
        domain: String,
    },

    /// Two pieces of one chunk landed in the same failure domain: mirror-2 and
    /// ec-4-2 promise distinct domains.
    #[error(
        "piece {piece_index} of chunk {chunk_id} shares failure domain {domain} with another piece"
    )]
    DuplicateDomain {
        /// The chunk being written.
        chunk_id: ChunkId,
        /// The second piece that landed in the domain.
        piece_index: u8,
        /// The duplicated domain label.
        domain: String,
    },

    /// Placement returned a member that was not in the candidate list.
    #[error(
        "piece {piece_index} of chunk {chunk_id} was placed on member {member}, which was not a candidate"
    )]
    UnexpectedMember {
        /// The chunk being written.
        chunk_id: ChunkId,
        /// Which piece was placed.
        piece_index: u8,
        /// The member the chooser named.
        member: String,
    },

    /// A ready chunk row has no pieces: the catalog is inconsistent and the
    /// writer will not guess what it stored.
    #[error("chunk {chunk_id} is marked ready but the catalog cannot describe it: {reason}")]
    ChunkCorrupt {
        /// The chunk row that looked ready.
        chunk_id: ChunkId,
        /// What was wrong.
        reason: String,
    },

    /// The shared catalog mutex was poisoned by a panic elsewhere; the writer
    /// will not run on a connection in an unknown state.
    #[error("the pool catalog lock is poisoned; a previous operation panicked while holding it")]
    CatalogLock,

    /// The rollback itself failed after a write was refused. Both causes are
    /// kept: the original failure and the bookkeeping that could not be put
    /// back, so an operator sees the state that may need recovery.
    #[error("piece write failed ({cause}) and rolling it back also failed: {rollback}")]
    Rollback {
        /// Why the write was refused.
        cause: Box<PieceWriteError>,
        /// Why the rollback could not finish.
        rollback: Box<PieceWriteError>,
    },
}

impl From<rusqlite::Error> for PieceWriteError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Catalog(FederationError::from(error))
    }
}

impl PieceWriteError {
    /// Whether the failure means "stop", not "the input was bad".
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        match self {
            Self::Chunk(error) => error.is_cancelled(),
            Self::Storage(StorageError::Cancelled) => true,
            Self::Rollback { cause, .. } => cause.is_cancelled(),
            _ => false,
        }
    }

    /// The piece collision (`member`, `key`) when the member already held an
    /// object under our key with different bytes.
    #[must_use]
    pub fn piece_collision(&self) -> Option<(&str, &str)> {
        match self {
            Self::Chunk(ChunkError::PieceCollision { member, key }) => Some((member, key)),
            _ => None,
        }
    }

    /// The dedup/chunk-id collision when the id already names other content.
    #[must_use]
    pub fn dedup_collision(&self) -> Option<&ChunkId> {
        match self {
            Self::Chunk(ChunkError::DedupCollision(id)) => Some(id),
            _ => None,
        }
    }
}
