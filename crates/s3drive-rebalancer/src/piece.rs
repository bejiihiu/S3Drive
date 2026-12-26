//! The piece mover: rebalance, move and drain chunk pieces.
//!
//! The whole-object mover in this crate (`plan_balance`, `execute_move`,
//! `drain_step`) stays alive until the object path is deleted; this module is the
//! piece-native API the chunk store and the CLI use instead. It keeps the same
//! promises — a plan that never makes the pool less even, a source deleted only
//! after the destination is verified, a throttle with no background timer — and
//! adds the two rules a chunk has and an object did not:
//!
//! - **domain guard**: a mirror replica or EC shard never lands in a failure
//!   domain another live piece of the same chunk occupies;
//! - **read quorum in flight**: an EC shard only moves while at least four other
//!   shards stay readable, so the chunk is never left below four available shards
//!   during the copy.
//!
//! This module ships [`PieceMemberFacts`], the extra per-member facts the mover
//! reads besides the `ObjectStore` map [`crate::MoveCtx`] already holds: the
//! failure domain, health and endpoint fingerprint. Everything else is the same
//! context and the same [`crate::Throttle`] the object mover uses.

use std::collections::BTreeSet;
use std::fmt;

use s3drive_catalog::pool::{Checksum, ChunkId, ChunkRow, PieceRow};
use s3drive_core::Etag;
use s3drive_pool::{FailureDomain, MemberHealth, MemberId};

pub use crate::piece_drain::{
    DrainPlan, PieceDrainFailure, PieceDrainOptions, PieceDrainProgress, drain_step, plan_drain,
};
pub use crate::piece_move::{PieceMoveOutcome, execute_move};
pub use crate::piece_plan::plan_balance;
pub use crate::plan::{BalancePolicy, MemberFill, RunLimit};

/// The EC read quorum: four of the six shards reconstruct a chunk, so a shard
/// move only starts when at least four *other* shards stay readable.
pub const MIN_EC_READABLE: u8 = 4;

/// What a piece move needs to know about one member beyond its store.
///
/// The plan reads domains and health from the capacity view; the executor reads
/// them from here (falling back on the pool description for the domain, when the
/// context has one). The endpoint fingerprint is what the destination's catalog
/// row records for provenance — the mover will not invent one.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PieceMemberFacts {
    /// The declared failure domain of the member, when known.
    pub failure_domain: Option<FailureDomain>,
    /// The member's observed health, when known; `None` is treated as reachable
    /// for the EC availability check (the read itself will say otherwise).
    pub health: Option<MemberHealth>,
    /// The endpoint fingerprint to record on a piece written here.
    pub endpoint_fingerprint: Option<String>,
}

impl PieceMemberFacts {
    /// Facts with nothing known yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// Record the failure domain.
    #[must_use]
    pub fn with_domain(mut self, domain: FailureDomain) -> Self {
        self.failure_domain = Some(domain);
        self
    }

    /// Record the observed health.
    #[must_use]
    pub fn with_health(mut self, health: MemberHealth) -> Self {
        self.health = Some(health);
        self
    }

    /// Record the endpoint fingerprint a piece written here carries.
    #[must_use]
    pub fn with_fingerprint(mut self, fingerprint: impl Into<String>) -> Self {
        self.endpoint_fingerprint = Some(fingerprint.into());
        self
    }
}

/// The chunks and pieces one planning pass looks at.
///
/// A slice of the catalog, not a live reader: the planner is a pure function of
/// this snapshot and the view, so the same input gives the same plan byte for
/// byte. `open_chunks` names chunks with an unfinished piece intent; the plan
/// leaves them alone so it never collides with a placement already in flight.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PieceScan {
    /// The chunk rows: size, encoding and expected copies of every piece.
    pub chunks: Vec<ChunkRow>,
    /// The placed piece rows, in any order.
    pub pieces: Vec<PieceRow>,
    /// Chunks with an open piece intent.
    pub open_chunks: BTreeSet<ChunkId>,
}

impl PieceScan {
    /// A scan over the given chunk and piece rows.
    pub fn new(chunks: Vec<ChunkRow>, pieces: Vec<PieceRow>) -> Self {
        Self {
            chunks,
            pieces,
            open_chunks: BTreeSet::new(),
        }
    }

    /// Record that a chunk has an open intent.
    #[must_use]
    pub fn with_open_chunk(mut self, chunk: ChunkId) -> Self {
        self.open_chunks.insert(chunk);
        self
    }

    /// Are there no pieces to balance?
    pub fn is_empty(&self) -> bool {
        self.pieces.is_empty()
    }
}

/// One piece move the plan proposes: copy the piece from `from_member` to
/// `to_member`, verify it, swap the catalog row, then drop the source under its
/// recorded etag. The bytes are moved later, by [`crate::piece::execute_move`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MoveRequest {
    /// The chunk the piece belongs to.
    pub chunk_id: ChunkId,
    /// Piece index: 0 for a raw piece, the shard number 0..=5 for EC.
    pub piece_index: u8,
    /// Where the piece lives now.
    pub from_member: MemberId,
    /// Where the new copy should land.
    pub to_member: MemberId,
    /// The piece's size in bytes (whole chunk for raw, shard size for EC).
    pub bytes: u64,
    /// The checksum the piece bytes must hash to.
    pub checksum: Checksum,
    /// The physical key the member stores (the same key on both members).
    pub physical_key: String,
    /// The source member's etag, which guards the source delete.
    pub expected_etag: Option<Etag>,
}

/// Why a piece was not planned. Every refusal is named so a `--dry-run` can
/// explain itself without prose.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SkipReason {
    /// The chunk holds fewer live pieces than its write promised; repair owns it,
    /// balance does not.
    BelowCopyExpectation {
        /// the chunk.
        chunk: String,
        /// live pieces found.
        present: u8,
        /// pieces the chunk's encoding/copies asked for.
        expected: u8,
    },
    /// A piece intent already names the chunk, so a move would collide with it.
    IntentOpen {
        /// the chunk.
        chunk: String,
    },
    /// The source member cannot be read, so its bytes cannot be moved.
    SourceOffline {
        /// the unreadable member.
        member: MemberId,
        /// a chunk whose piece sits there.
        chunk: String,
    },
    /// The piece row has no usable etag, so the source delete could not be
    /// guarded; the plan will not schedule an unconditional delete.
    SourceEtagMissing {
        /// the chunk.
        chunk: String,
        /// the piece index.
        piece_index: u8,
        /// the member holding the piece.
        member: MemberId,
    },
    /// A mirror replica or EC shard may not move into a failure domain another
    /// live piece of the same chunk already occupies (or its domain is unknown).
    ChunkDomainConflict {
        /// the chunk.
        chunk: String,
    },
    /// Moving this EC shard would leave fewer than four other readable shards,
    /// so the chunk would not survive the move in flight.
    ChunkUnavailableInFlight {
        /// the chunk.
        chunk: String,
        /// other shards that stay readable.
        available: u8,
        /// shards needed (the EC read quorum).
        needed: u8,
    },
    /// The only members that could take the piece are not eligible to receive it.
    DestinationNotWritable {
        /// the chunk.
        chunk: String,
        /// the largest-gap member that was refused.
        member: MemberId,
    },
    /// The piece is larger than the destination's free space or its per-object
    /// ceiling.
    TooBigForDestination {
        /// the chunk.
        chunk: String,
        /// the destination that could not take it.
        member: MemberId,
        /// the piece's size.
        bytes: u64,
        /// what that member could still take (the smaller of free and ceiling).
        available: u64,
    },
    /// Moving the piece would cross a failure domain and the policy does not
    /// allow it, or the piece is smaller than the crossing threshold.
    CrossDomainBlocked {
        /// the chunk.
        chunk: String,
        /// where it is now.
        from: MemberId,
        /// the domain-crossing destination that was refused.
        to: MemberId,
    },
    /// Moving the piece would not reduce the spread (the source or the
    /// destination gap is already smaller than the piece).
    WouldNotImprove {
        /// the chunk.
        chunk: String,
    },
    /// The source member has already given its per-run egress budget.
    MemberBudgetExhausted {
        /// the source member.
        member: MemberId,
    },
    /// The run reached a budget; the rest of the candidates were not considered.
    BudgetExhausted {
        /// which budget.
        limit: RunLimit,
    },
    /// The piece row says its bytes are gone; there is nothing to move.
    SourceMissing {
        /// the chunk.
        chunk: String,
        /// the piece index.
        piece_index: u8,
        /// the member whose row says missing.
        member: MemberId,
    },
    /// No member other than the source can take the piece.
    NoDestination {
        /// the chunk.
        chunk: String,
    },
}

impl fmt::Display for SkipReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SkipReason::BelowCopyExpectation {
                chunk,
                present,
                expected,
            } => write!(
                f,
                "skip chunk {chunk}: {present} pieces present, the write promised {expected}"
            ),
            SkipReason::IntentOpen { chunk } => {
                write!(f, "skip chunk {chunk}: a piece intent is already in flight")
            }
            SkipReason::SourceOffline { member, chunk } => {
                write!(
                    f,
                    "skip chunk {chunk}: source member {member} is not readable"
                )
            }
            SkipReason::SourceEtagMissing {
                chunk,
                piece_index,
                member,
            } => write!(
                f,
                "skip chunk {chunk} piece {piece_index}: member {member} recorded no etag to \
                 guard the delete"
            ),
            SkipReason::ChunkDomainConflict { chunk } => write!(
                f,
                "skip chunk {chunk}: every destination is in a failure domain another live \
                 piece already uses"
            ),
            SkipReason::ChunkUnavailableInFlight {
                chunk,
                available,
                needed,
            } => write!(
                f,
                "skip chunk {chunk}: only {available} other shards stay readable, need {needed}"
            ),
            SkipReason::DestinationNotWritable { chunk, member } => {
                write!(
                    f,
                    "skip chunk {chunk}: member {member} cannot take a new piece"
                )
            }
            SkipReason::TooBigForDestination {
                chunk,
                member,
                bytes,
                available,
            } => write!(
                f,
                "skip chunk {chunk}: {bytes} bytes do not fit on member {member} \
                 ({available} available)"
            ),
            SkipReason::CrossDomainBlocked { chunk, from, to } => write!(
                f,
                "skip chunk {chunk}: moving from {from} to {to} crosses a failure domain"
            ),
            SkipReason::WouldNotImprove { chunk } => {
                write!(
                    f,
                    "skip chunk {chunk}: moving it would not even out the pool"
                )
            }
            SkipReason::MemberBudgetExhausted { member } => {
                write!(f, "member {member} reached its egress budget for this run")
            }
            SkipReason::BudgetExhausted { limit } => {
                write!(
                    f,
                    "the run reached its {limit}; remaining candidates were left"
                )
            }
            SkipReason::SourceMissing {
                chunk,
                piece_index,
                member,
            } => write!(
                f,
                "skip chunk {chunk} piece {piece_index}: member {member} reports the bytes missing"
            ),
            SkipReason::NoDestination { chunk } => {
                write!(f, "skip chunk {chunk}: no other member can take the piece")
            }
        }
    }
}

/// The result of planning piece moves: the moves, the skip reasons, and the fill
/// the plan would leave behind.
#[derive(Debug, Clone, PartialEq)]
pub struct BalancePlan {
    /// The moves, in the order they should run (smallest piece first).
    pub moves: Vec<MoveRequest>,
    /// Every candidate that was not planned, with its reason.
    pub skipped: Vec<SkipReason>,
    /// Each member's projected fill, in id order.
    pub projected: Vec<MemberFill>,
    /// Bytes the moves would transfer.
    pub moved_bytes: u64,
    /// The spread (sum of absolute deviations) before planning.
    pub spread_before: u128,
    /// The spread the plan would leave behind.
    pub spread_after: u128,
    /// Whether a budget stopped the run before the pool was even.
    pub truncated: bool,
    /// Whether this was a dry run (the plan is the same either way).
    pub dry_run: bool,
}

impl BalancePlan {
    /// Is there nothing to move?
    pub fn is_empty(&self) -> bool {
        self.moves.is_empty()
    }

    /// How many operations the plan holds.
    pub fn operations(&self) -> usize {
        self.moves.len()
    }
}
