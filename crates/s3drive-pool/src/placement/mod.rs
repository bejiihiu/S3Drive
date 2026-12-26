//! The placement question and its answer — the model, not the algorithm.
//!
//! Choosing a member is `s3drive-placement`'s job; what lives here is
//! everything the chooser and its callers have to agree on first: the seven
//! strategies, the policy table and its precedence, the reason a request
//! exists, the candidate shape the chooser is handed, and the vocabulary of
//! refusals. `Placement` is the trait the other crate implements, so the
//! federation store can hold `Arc<dyn Placement>` without knowing which
//! algorithm is behind it.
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
pub use request::{
    PieceCandidate, PieceDecision, PiecePlacementRequest, PieceRole, PlacementCandidate,
    PlacementDecision, PlacementReason, PlacementRequest,
};

/// What a placement implementation does. Implemented by `s3drive-placement`.
pub trait Placement: Send + Sync {
    /// Choose one member for one object.
    ///
    /// The candidate list is built by the caller from the catalog, the capacity
    /// view and member health; a chooser that finds no viable candidate returns
    /// [`PlacementError::NoCandidate`] with the filters that removed them, never
    /// a silent fallback.
    fn choose(
        &self,
        request: &PlacementRequest<'_>,
        candidates: &[PlacementCandidate],
    ) -> Result<PlacementDecision, PlacementError>;
}

/// Choosing a member for one piece of a chunk.
///
/// The piece chooser has the same arithmetic, strategies and tie-breaks as
/// [`Placement`]; the differences are that the spread key is
/// `chunk_object_key(chunk, shard)` and that an excluded failure domain is
/// refused as [`Filter::DomainExcluded`] instead of an excluded member id.
pub trait PiecePlacement: Send + Sync {
    /// Choose one member for one piece.
    ///
    /// Same contract as [`Placement::choose`]: the candidate list is built by
    /// the caller, nothing is read from a clock or a bucket, and no viable
    /// candidate is [`PlacementError::NoCandidate`] with the refusal mask.
    fn choose_piece(
        &self,
        request: &PiecePlacementRequest<'_>,
        candidates: &[PieceCandidate],
    ) -> Result<PieceDecision, PlacementError>;
}
