//! Why a placement could not be made. Every variant names what is wrong, and
//! the ones about the document are caught at load, not at the first write.

use thiserror::Error;

use crate::ids::MemberId;
use crate::placement::FilterMask;

/// A placement that cannot happen.
/// `#[error]` carries the message; the enum is exempt from per-variant docs.
#[allow(missing_docs)]
#[derive(Debug, Error, PartialEq, Eq)]
pub enum PlacementError {
    /// No candidate survived the hard filters.
    #[error("no member can take this object: {reason}; {considered} candidate(s) considered")]
    NoCandidate {
        /// which filters removed the candidates.
        reason: FilterMask,
        /// how many candidates the chooser was given.
        considered: u16,
    },
    /// An affinity rule names a member that is not in the pool.
    #[error("the affinity rule names {0}, which is not a write-eligible member of this pool")]
    AffinityTargetUnknown(MemberId),
    /// An affinity rule names nobody, or affinity is the default strategy.
    #[error("affinity needs a member to be affine to; name one with `backend`")]
    AffinityWithoutBackend,
    /// Two rules name the same path.
    #[error("two placement rules name the path {0:?}; longest-prefix precedence needs one answer")]
    AmbiguousRule(String),
    /// A rule path is not a normalized pool-relative prefix.
    #[error("placement rule path is not a normalized pool-relative prefix: {0}")]
    InvalidPathPrefix(String),
    /// A member named by a rule exists but is not write-eligible.
    #[error("cost-aware placement cannot price {0}: the member states no cost figures")]
    CostDataMissing(MemberId),
    /// The pool asks for a strategy whose input does not exist in this build.
    #[error(
        "latency-aware placement needs a measured latency and nothing in this build measures one; \
         pick `balanced`, `weighted`, `least-used`, `round-robin` or `cost-aware`"
    )]
    LatencyNeverMeasured,
    /// The pool asks for `cost-aware` while no member states a price.
    #[error(
        "cost-aware placement needs the operator's prices and no member of this pool states one; \
         add `[pool.members.cost]` to a member or pick another strategy"
    )]
    CostWithoutPrices,
    /// A rule names a member but is not an affinity rule.
    #[error(
        "the rule for {0:?} names a member but its strategy is not affinity; only affinity picks a member"
    )]
    BackendWithoutAffinity(String),
    /// Placement would land a key inside the reserved control prefix.
    #[error("path {0:?} is inside the reserved control prefix; those keys never follow placement")]
    ReservedPath(String),
    /// A piece request names a chunk id or piece index that cannot form a key.
    #[error("the piece request has no valid chunk key: {0}")]
    InvalidChunkKey(#[from] crate::path::ChunkKeyError),
}
