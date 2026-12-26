//! The placement question and its answer — the model, not the algorithm.
//!
//! Choosing a member is `s3drive-placement`'s job; what lives here is
//! everything the chooser and its callers have to agree on first: the seven
//! strategies, the policy table and its precedence, the piece request, the
//! candidate shape the chooser is handed, and the vocabulary of refusals.
//! [`PiecePlacement`] is the trait the other crate implements, so the chunk
//! store can hold `Arc<dyn PiecePlacement>` without knowing which algorithm is
//! behind it.
//!
//! Two rules are enforced here because they are about the document, not about
//! choosing:
//!
//! - a rule path is a normalized pool-relative prefix, and two rules may not
//!   name the same path — "which rule applies" must be decidable;
//! - an `affinity` rule must name a member, and a member it names must exist.
//!   A rule that would silently fall through is a typo, not a preference.

mod error;
mod filter;
mod policy;
mod request;

pub use error::PlacementError;
pub use filter::{Filter, FilterMask};
pub use policy::{PathRule, PlacementPolicy, RuleRef, SpreadAxis, Strategy};
pub use request::{PieceCandidate, PieceDecision, PiecePlacementRequest, PieceRole};

/// What a piece placement implementation does. Implemented by `s3drive-placement`.
pub trait PiecePlacement: Send + Sync {
    /// Choose one member for one piece of a chunk.
    ///
    /// The candidate list is built by the caller from the fleet, the capacity
    /// view and member health; nothing is read from a clock or a bucket, and no
    /// viable candidate is [`PlacementError::NoCandidate`] with the refusal
    /// mask, never a silent fallback. The spread key is
    /// `chunk_object_key(chunk, shard)` and an excluded failure domain is
    /// refused as [`Filter::DomainExcluded`].
    fn choose_piece(
        &self,
        request: &PiecePlacementRequest<'_>,
        candidates: &[PieceCandidate],
    ) -> Result<PieceDecision, PlacementError>;
}
