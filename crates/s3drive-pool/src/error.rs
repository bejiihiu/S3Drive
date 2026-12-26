//! What a pool refuses, and why.
//!
//! `PoolError` is the load-time answer: one enum that names the offending
//! member, rule or path. The sub-errors live next to their own rules and are
//! transparent here, so a message like
//! `placement rule path is not a normalized pool-relative prefix: "archive"` is
//! produced by the module that owns the rule, not re-worded here.

use thiserror::Error;

use crate::capacity::CapacityError;
use crate::member_set::MemberSetError;
use crate::metadata::MetadataError;
use crate::placement::PlacementError;
use crate::replication::ReplicationError;

/// Why a pool description was refused.
/// `#[error]` carries the message; the enum is exempt from per-variant docs.
#[allow(missing_docs)]
#[derive(Debug, Error, PartialEq, Eq)]
pub enum PoolError {
    /// the member list is wrong: duplicate, malformed, or empty.
    #[error(transparent)]
    Members(#[from] MemberSetError),
    /// the capacity policy contradicts itself or its members.
    #[error(transparent)]
    Capacity(#[from] CapacityError),
    /// a placement rule is ambiguous, malformed or names a stranger.
    #[error(transparent)]
    Placement(#[from] PlacementError),
    /// a replication rule promises more copies than the pool can keep apart.
    #[error(transparent)]
    Replication(#[from] ReplicationError),
    /// the control member is missing or cannot coordinate.
    #[error(transparent)]
    Metadata(#[from] MetadataError),
    /// the reserved prefix is not a prefix the pool can use.
    #[error(
        "the reserved prefix {prefix:?} must be a normalized, dot-prefixed, non-empty prefix such \
         as \".s3drive/\"; anything else can collide with a user directory"
    )]
    ReservedPrefix { prefix: String },
    /// a replication rule claims keys the pool owns.
    #[error(
        "the replication rule for {path:?} is inside the reserved control prefix {prefix:?}; \
         control keys never follow policy"
    )]
    ReplicationRuleReserved { path: String, prefix: String },
    /// a chunk object key could not be derived from its id and shard.
    #[error(transparent)]
    ChunkKey(#[from] crate::path::ChunkKeyError),
    /// the chunk protection policy is malformed or the pool cannot keep it.
    #[error(transparent)]
    Protection(#[from] crate::protection::ProtectionError),
}

/// Why a pool epoch could not be bumped.
#[derive(Debug, Error, PartialEq, Eq)]
#[error(
    "the pool epoch is at {epoch}, its largest value; bumping it would wrap and a decision taken \
     before the wrap would look current afterwards"
)]
pub struct EpochError {
    /// the epoch the pool was at.
    pub epoch: u64,
}
