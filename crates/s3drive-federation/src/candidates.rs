//! The members as the placement chooser sees them, built once for every decision.
//!
//! Two write paths ask the same question — "where do these bytes land" — and one of them
//! (the whole-object put) used to answer it with less information than the other (a
//! multipart create). A price the operator stated reached one path and not the other, and
//! the two folded the object ceiling differently, so `cost-aware` could not fire for an
//! ordinary file and the two could disagree about how big an object a member takes. This
//! is the one builder both call: a fact the pool knows reaches every decision or none.
//!
//! Latency is the one fact nothing supplies. No call in this build times a member's
//! response, so [`PlacementCandidate::latency_ema_micros`] stays `None` — and a pool that
//! asks for `latency-aware` is refused when its document loads (`s3drive-pool`), which is
//! the honest answer to a strategy whose input does not exist.

use s3drive_capacity::{PoolLimits, free_of, member_total};
use s3drive_pool::{PlacementCandidate, Pool, WriteShape, member_max_object_bytes};

use crate::CapacityView;

/// Every member the pool holds, as the chooser wants them.
///
/// The numbers come from the capacity view — the ledger's free figure, the same one
/// `pool status` prints — so placement and the per-part room check cannot disagree about
/// how full a member is. The pool description is the snapshot the decision is taken
/// under: after a reload it is the new one, with the new weights and ceilings.
pub(crate) fn of(pool: &Pool, view: &CapacityView, limits: &PoolLimits) -> Vec<PlacementCandidate> {
    view.members
        .iter()
        .filter_map(|member| {
            let spec = pool.member(&member.capacity.id)?;
            Some(PlacementCandidate {
                id: member.capacity.id.clone(),
                health: member.health,
                lifecycle: member.lifecycle,
                free: free_of(&member.capacity, limits),
                total: member_total(&member.capacity, limits),
                weight: spec.weight,
                // nothing in this build times a member; a pool that asks for
                // `latency-aware` is refused at load rather than scored against a
                // measurement that never happened
                latency_ema_micros: None,
                cost_micros_per_gib_month: spec
                    .cost
                    .has_figures()
                    .then_some(spec.cost.storage_per_gib_month_micros),
                // one structural ceiling for both paths: the declared object size folded
                // with what the mount's own parts can carry
                max_object_bytes: member_max_object_bytes(spec, WriteShape::default()),
                multipart: spec.supports_multipart,
                conditional_writes: spec.conditional_writes,
                current_copies: 0,
            })
        })
        .collect()
}
