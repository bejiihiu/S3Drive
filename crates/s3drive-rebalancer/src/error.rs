//! What the rebalancer refuses to plan.
//!
//! A plan is a proposal, so most things that cannot be moved are *skipped* with a
//! [`crate::piece::SkipReason`] rather than failing the whole run. These errors
//! are the few cases where the inputs themselves disagree and a plan would be a
//! lie.

use s3drive_pool::MemberId;
use thiserror::Error;

/// A planning input that cannot be turned into an honest plan.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum RebalanceError {
    /// The capacity view lists the same member twice, so its target and its
    /// used bytes are ambiguous.
    #[error("member {id} appears twice in the capacity view")]
    DuplicateMember {
        /// the member that was repeated.
        id: MemberId,
    },
    /// A piece row names a member the capacity view does not know. The scan and
    /// the view have to describe the same pool; guessing here would move bytes
    /// onto a member nobody sized.
    #[error("chunk {key:?} has a piece on member {member}, which the capacity view does not list")]
    UnknownMember {
        /// the chunk whose piece named the stranger.
        key: String,
        /// the member not present in the view.
        member: MemberId,
    },
    /// A piece row names a member id that does not parse; the scan is not a
    /// snapshot of this pool's catalog.
    #[error("chunk {chunk} names member {member:?}, which is not a member id")]
    InvalidMember {
        /// the chunk whose row carries the bad member.
        chunk: String,
        /// the raw member id from the row.
        member: String,
    },
    /// A piece row names a chunk the scan's chunk rows do not describe, so the
    /// planner cannot know how big the piece is or how many pieces are expected.
    #[error("a piece names chunk {chunk}, which the scan does not describe")]
    UnknownChunk {
        /// the chunk id that has no chunk row.
        chunk: String,
    },
}
