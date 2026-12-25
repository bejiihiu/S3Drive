//! What the rebalancer refuses to plan.
//!
//! A plan is a proposal, so most things that cannot be moved are *skipped* with a
//! [`crate::SkipReason`] rather than failing the whole run. These errors are the
//! few cases where the inputs themselves disagree and a plan would be a lie.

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
    /// A location points at a member the capacity view does not know. The scan
    /// and the view have to describe the same pool; guessing here would move
    /// bytes onto a member nobody sized.
    #[error("object {key:?} lives on member {member}, which the capacity view does not list")]
    UnknownMember {
        /// the object whose copy named the stranger.
        key: String,
        /// the member not present in the view.
        member: MemberId,
    },
}
