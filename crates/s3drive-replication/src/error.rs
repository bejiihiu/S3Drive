//! What this crate refuses, and why.
//!
//! Every refusal names the thing that refused: the member id the catalog holds
//! that the pool cannot read back, the chunk nobody can rebuild, the failure
//! domain count the member set cannot reach. A caller printing one of these never
//! has to guess which half was wrong.

use thiserror::Error;

/// Why a piece accounting or repair decision could not be made.
/// `#[error]` carries the message; the enum is exempt from per-variant docs.
#[allow(missing_docs)]
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ReplicationError {
    #[error("a piece row names member {value:?}, which the pool cannot read back: {reason}")]
    UnreadableMember { value: String, reason: String },
    #[error(
        "chunk {chunk_id} cannot be rebuilt: {available} piece(s)/shard(s) still hold bytes and at \
         least {needed} are needed to read or reconstruct it"
    )]
    Unrecoverable {
        chunk_id: String,
        available: u8,
        needed: u8,
    },
    #[error(
        "chunk {chunk_id} needs piece {piece_index} rebuilt, but no verified piece of it is \
         readable right now; wait for a member to answer instead of rebuilding from unverified bytes"
    )]
    NoPieceSource { chunk_id: String, piece_index: u8 },
    #[error(
        "chunk {chunk_id} needs piece {piece_index} rebuilt in a failure domain no surviving piece \
         occupies: the survivors hold {domains_used} domain(s), {domains_free} further domain(s) \
         exist among the {candidates} candidate(s) that may take new pieces"
    )]
    PieceUnsatisfiable {
        chunk_id: String,
        piece_index: u8,
        domains_used: u32,
        domains_free: u32,
        candidates: u32,
    },
}
