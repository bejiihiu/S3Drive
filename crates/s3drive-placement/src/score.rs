//! The integer score: every norm is a millionth, and the winner is the highest.
//!
//! One score is a weighted sum of norms whose coefficients add up to 1000, so the
//! whole range is `0..=1000 * SCORE_SCALE` plus at most 128 from the spread
//! jitter. Nothing here divides by anything that can be zero, nothing rounds in a
//! way that depends on the order of the candidate list, and nothing is a float.
//!
//! # One sign convention, not the document's two
//!
//! The weights are `150 * latency_norm` in `balanced` and `800 * (1 - latency_norm)`
//! in `latency-aware`, which cannot both hold for one `latency_norm`. The names
//! are fixed here instead:
//!
//! | norm | 0 means | [`SCORE_SCALE`] means |
//! |---|---|---|
//! | `free_norm` | no headroom next to the fattest member | the fattest member |
//! | `latency_norm` | as fast as the fastest measured member — and every member when nobody was measured | slower: the value is `1 - fastest / latency` |
//! | `cost_norm` | free of charge | the most expensive stated price |
//! | `weight_norm` | weight 0: never by weight | holds every point of weight |
//! | `headroom_share` | none of the pool's remaining room | all of it |
//!
//! So `1 - x` in a formula is always a *goodness* and `x` is always a *badness*,
//! and the seven formulas read:
//!
//! ```text
//! balanced      600 * free_norm + 250 * (1 - free_norm) + 150 * (1 - latency_norm) + jitter
//! weighted      700 * free_norm * weight_norm + 300 * (1 - latency_norm)
//! least_used    900 * free_norm + 100 * headroom_share
//! round_robin   no score: a hash picks a slot in the cumulative weights
//! cost_aware    800 * (1 - cost_norm) + 200 * free_norm
//! latency_aware 800 * (1 - latency_norm) + 200 * free_norm
//! affinity      no score: the rule named one member and the filters kept it
//! ```
//!
//! `balanced`'s 250-point "load" term is the complement of `free_norm`, because
//! `PlacementCandidate` carries no used-bytes field: headroom is the only load
//! signal the pool type allows, so the two terms weigh the same fact twice, at
//! 85 % against 15 % for speed. That is what "spread by free space, avoid slow
//! members" can honestly mean over these inputs.
//!
//! # Missing data never becomes a number
//!
//! - A member with no latency sample gets the **median of the sampled members**,
//!   never zero and never "fast". With nobody sampled at all, every member is
//!   equally fast and the strategy falls back to the top of the tie-break —
//!   more free space first — which is the documented order rather than an
//!   invented latency. `Some(0)` is treated as no sample: no S3 call takes zero
//!   microseconds, and dividing by it would be worse than ignoring it.
//! - A member with no cost is not scored at all by `cost-aware`; the engine
//!   drops it before scoring (see [`Strategy::CostAware`]).
//! - `total` is not used: `free` is already the admission budget and mixing a
//!   member that states a total with one that does not would put two
//!   denominators in one comparison.

use std::cmp::Ordering;

use s3drive_pool::{
    ConditionalWriteSupport, MemberHealth, MemberId, MemberLifecycle, PieceCandidate,
    PlacementCandidate, Strategy,
};

/// One millionth: the scale every norm is expressed in.
pub const SCORE_SCALE: u64 = 1_000_000;

/// The facts the filters, the score and the tie-break read, shared by the
/// object and the piece candidate shapes so the arithmetic has one home.
pub(crate) trait CandidateFacts {
    fn member_id(&self) -> &MemberId;
    fn health(&self) -> MemberHealth;
    fn lifecycle(&self) -> MemberLifecycle;
    fn free(&self) -> u64;
    fn max_object_bytes(&self) -> u64;
    fn conditional_writes(&self) -> ConditionalWriteSupport;
    fn weight(&self) -> u32;
    fn latency_ema_micros(&self) -> Option<u32>;
    fn cost_micros_per_gib_month(&self) -> Option<u64>;
}

impl CandidateFacts for PlacementCandidate {
    fn member_id(&self) -> &MemberId {
        &self.id
    }
    fn health(&self) -> MemberHealth {
        self.health
    }
    fn lifecycle(&self) -> MemberLifecycle {
        self.lifecycle
    }
    fn free(&self) -> u64 {
        self.free
    }
    fn max_object_bytes(&self) -> u64 {
        self.max_object_bytes
    }
    fn conditional_writes(&self) -> ConditionalWriteSupport {
        self.conditional_writes
    }
    fn weight(&self) -> u32 {
        self.weight
    }
    fn latency_ema_micros(&self) -> Option<u32> {
        self.latency_ema_micros
    }
    fn cost_micros_per_gib_month(&self) -> Option<u64> {
        self.cost_micros_per_gib_month
    }
}

impl CandidateFacts for PieceCandidate {
    fn member_id(&self) -> &MemberId {
        &self.id
    }
    fn health(&self) -> MemberHealth {
        self.health
    }
    fn lifecycle(&self) -> MemberLifecycle {
        self.lifecycle
    }
    fn free(&self) -> u64 {
        self.free
    }
    fn max_object_bytes(&self) -> u64 {
        self.max_object_bytes
    }
    fn conditional_writes(&self) -> ConditionalWriteSupport {
        self.conditional_writes
    }
    fn weight(&self) -> u32 {
        self.weight
    }
    fn latency_ema_micros(&self) -> Option<u32> {
        self.latency_ema_micros
    }
    fn cost_micros_per_gib_month(&self) -> Option<u64> {
        self.cost_micros_per_gib_month
    }
}

/// The norms of one surviving candidate set, computed once and shared.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Norms {
    max_free: u64,
    total_free: u128,
    total_weight: u64,
    fastest_micros: Option<u32>,
    median_micros: Option<u32>,
    max_cost: Option<u64>,
}

impl Norms {
    /// Measure the surviving set.
    pub(crate) fn of<C: CandidateFacts>(candidates: &[&C]) -> Self {
        let mut max_free = 0u64;
        let mut total_free = 0u128;
        let mut total_weight = 0u64;
        let mut samples: Vec<u32> = Vec::new();
        let mut max_cost: Option<u64> = None;

        for candidate in candidates {
            max_free = max_free.max(candidate.free());
            total_free = total_free.saturating_add(u128::from(candidate.free()));
            total_weight = total_weight.saturating_add(u64::from(candidate.weight()));
            if let Some(latency) = measured(*candidate) {
                samples.push(latency);
            }
            if let Some(cost) = candidate.cost_micros_per_gib_month() {
                max_cost = Some(max_cost.map_or(cost, |known: u64| known.max(cost)));
            }
        }
        samples.sort_unstable();
        // the lower median, so an even count has one answer and not two
        let median = samples.get(samples.len().saturating_sub(1) / 2).copied();

        Self {
            max_free,
            total_free,
            total_weight,
            fastest_micros: samples.first().copied(),
            median_micros: median,
            max_cost,
        }
    }

    /// How much headroom this member has next to the fattest one, `0..=SCORE_SCALE`.
    fn free_norm<C: CandidateFacts>(&self, candidate: &C) -> u64 {
        scale(u128::from(candidate.free()), u128::from(self.max_free))
    }

    /// This member's slice of the pool's remaining room, `0..=SCORE_SCALE`.
    fn headroom_share<C: CandidateFacts>(&self, candidate: &C) -> u64 {
        scale(u128::from(candidate.free()), self.total_free)
    }

    /// The latency this member is scored with: its own, else the median.
    fn latency_micros<C: CandidateFacts>(&self, candidate: &C) -> Option<u32> {
        measured(candidate).or(self.median_micros)
    }

    /// How fast this member is next to the fastest measured one, `0..=SCORE_SCALE`.
    fn speed_norm<C: CandidateFacts>(&self, candidate: &C) -> u64 {
        match (self.latency_micros(candidate), self.fastest_micros) {
            (Some(latency), Some(fastest)) => scale(u128::from(fastest), u128::from(latency)),
            // nobody was ever measured: every member is equally fast, which is the
            // honest answer and leaves the tie-break to decide
            _ => SCORE_SCALE,
        }
    }

    /// How expensive this member is next to the priciest stated price.
    fn cost_norm<C: CandidateFacts>(&self, candidate: &C) -> u64 {
        match (candidate.cost_micros_per_gib_month(), self.max_cost) {
            (Some(cost), Some(max)) => scale(u128::from(cost), u128::from(max)),
            // unscored cost (the engine dropped it) or every price is zero
            _ => 0,
        }
    }

    /// This member's share of the declared weight.
    fn weight_norm<C: CandidateFacts>(&self, candidate: &C) -> u64 {
        scale(
            u128::from(candidate.weight()),
            u128::from(self.total_weight),
        )
    }
}

/// A member's measured latency, when it has one.
fn measured<C: CandidateFacts>(candidate: &C) -> Option<u32> {
    candidate.latency_ema_micros().filter(|micros| *micros > 0)
}

/// `value` as a fraction of `of`, in millionths, clamped to `0..=SCORE_SCALE`.
///
/// Saturating on both ends: `u64::MAX` headroom next to `u64::MAX` headroom is
/// one whole, not an overflow, and a `scale` of nothing is zero rather than a
/// division that never returns.
fn scale(value: u128, of: u128) -> u64 {
    if of == 0 {
        return 0;
    }
    let scaled = value.saturating_mul(u128::from(SCORE_SCALE)) / of;
    u64::try_from(scaled)
        .unwrap_or(SCORE_SCALE)
        .min(SCORE_SCALE)
}

/// The weighted sum of norms. Coefficients add up to 1000, so this cannot
/// overflow: every term is at most `1000 * SCORE_SCALE`.
fn weighted(terms: &[(u64, u64)]) -> u64 {
    let mut total = 0u64;
    for (coefficient, norm) in terms {
        total = total.saturating_add(coefficient.saturating_mul(*norm));
    }
    total
}

/// The product of two norms, back on the norm scale.
///
/// Deliberately not [`scale`]: `scale` clamps to one whole because it computes a
/// *fraction* (`free / max_free`), and a product of two norms is a fraction of a
/// fraction — clamping it would turn every weighted decision into "the product
/// saturates, compare free space instead", which is the bug this line exists for.
fn times(left: u64, right: u64) -> u64 {
    let product = u128::from(left).saturating_mul(u128::from(right));
    u64::try_from(product / u128::from(SCORE_SCALE)).unwrap_or(SCORE_SCALE)
}

/// One score for one surviving candidate. `jitter` is zero for every strategy
/// that does not spread (see [`crate::spread`]).
pub(crate) fn score<C: CandidateFacts>(
    strategy: Strategy,
    norms: &Norms,
    candidate: &C,
    jitter: u64,
) -> u64 {
    let free = norms.free_norm(candidate);
    let speed = norms.speed_norm(candidate);
    let loaded = SCORE_SCALE - free;
    match strategy {
        Strategy::Balanced => weighted(&[(600, free), (250, loaded), (150, speed)]) + jitter,
        Strategy::Weighted => weighted(&[
            (700, times(free, norms.weight_norm(candidate))),
            (300, speed),
        ]),
        Strategy::LeastUsed => weighted(&[(900, free), (100, norms.headroom_share(candidate))]),
        Strategy::CostAware => {
            weighted(&[(800, SCORE_SCALE - norms.cost_norm(candidate)), (200, free)])
        }
        Strategy::LatencyAware => weighted(&[(800, speed), (200, free)]),
        // the rule named the member, or the hash picks a slot: no score to add
        Strategy::RoundRobin | Strategy::Affinity => 0,
    }
}

/// One candidate's place in the ranking: the keys the tie-break reads, in order.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Ranked<'a> {
    pub(crate) score: u64,
    pub(crate) free: u64,
    pub(crate) latency: Option<u32>,
    pub(crate) id: &'a MemberId,
}

impl<'a> Ranked<'a> {
    /// Rank a candidate by its score and the facts the tie-break reads.
    pub(crate) fn of<C: CandidateFacts>(candidate: &'a C, score: u64) -> Self {
        Self {
            score,
            free: candidate.free(),
            latency: measured(candidate),
            id: candidate.member_id(),
        }
    }
}

/// The total order the winner is the minimum of: score desc, free desc, latency
/// asc, member id asc.
///
/// Every key is a total order on its own and the last one is unique inside a
/// well-formed candidate list, so the choice does not depend on the order the
/// list arrived in.
pub(crate) fn ranked_order(left: &Ranked<'_>, right: &Ranked<'_>) -> Ordering {
    right
        .score
        .cmp(&left.score)
        .then_with(|| right.free.cmp(&left.free))
        .then_with(|| latency_key(left.latency).cmp(&latency_key(right.latency)))
        .then_with(|| left.id.cmp(right.id))
}

/// Latency ascending, with "never measured" last: a member nobody timed is not
/// a reason to prefer it.
fn latency_key(latency: Option<u32>) -> (bool, u32) {
    match latency {
        Some(micros) => (false, micros),
        None => (true, 0),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use s3drive_pool::MemberId;

    use super::*;
    use crate::tests_support::candidate;

    #[test]
    fn a_member_with_no_sample_is_the_median_of_the_measured_ones() {
        let mut slow = candidate("aaa", 1_000);
        slow.latency_ema_micros = Some(4_000);
        let mut fast = candidate("bbb", 1_000);
        fast.latency_ema_micros = Some(1_000);
        let mut middle = candidate("ccc", 1_000);
        middle.latency_ema_micros = Some(2_000);
        let silent = candidate("ddd", 1_000);
        let members = [&slow, &fast, &middle, &silent];
        let norms = Norms::of(&members);
        assert_eq!(
            norms.latency_micros(&silent),
            Some(2_000),
            "the median, never zero and never the fastest"
        );
        assert_eq!(norms.speed_norm(&fast), SCORE_SCALE);
        assert_eq!(norms.speed_norm(&silent), 500_000, "2000 is twice 1000");
        assert_eq!(norms.speed_norm(&slow), 250_000);
    }

    #[test]
    fn an_even_count_takes_the_lower_median_so_the_answer_is_one_number() {
        let mut a = candidate("aaa", 1_000);
        a.latency_ema_micros = Some(1_000);
        let mut b = candidate("bbb", 1_000);
        b.latency_ema_micros = Some(9_000);
        let silent = candidate("ccc", 1_000);
        let norms = Norms::of(&[&a, &b, &silent]);
        assert_eq!(norms.latency_micros(&silent), Some(1_000));
    }

    #[test]
    fn with_nobody_measured_every_member_is_equally_fast() {
        let a = candidate("aaa", 1_000);
        let b = candidate("bbb", 2_000);
        let norms = Norms::of(&[&a, &b]);
        assert_eq!(norms.speed_norm(&a), SCORE_SCALE);
        assert_eq!(norms.speed_norm(&b), SCORE_SCALE);
    }

    #[test]
    fn a_zero_sample_is_not_a_measurement() {
        let mut instant = candidate("aaa", 1_000);
        instant.latency_ema_micros = Some(0);
        let mut slow = candidate("bbb", 1_000);
        slow.latency_ema_micros = Some(8_000);
        let norms = Norms::of(&[&instant, &slow]);
        assert_eq!(norms.latency_micros(&instant), Some(8_000));
        assert_eq!(norms.speed_norm(&slow), SCORE_SCALE, "the only real sample");
    }

    #[test]
    fn the_tie_break_reads_score_then_free_then_latency_then_id() {
        let a = MemberId::new("aaa").unwrap();
        let b = MemberId::new("bbb").unwrap();

        fn rank(score: u64, free: u64, latency: Option<u32>, id: &MemberId) -> Ranked<'_> {
            Ranked {
                score,
                free,
                latency,
                id,
            }
        }

        assert_eq!(
            ranked_order(&rank(10, 1, None, &a), &rank(9, 100, Some(1), &a)),
            Ordering::Less,
            "the score comes first"
        );
        assert_eq!(
            ranked_order(&rank(10, 5, None, &b), &rank(10, 6, Some(9_000), &a)),
            Ordering::Greater,
            "then more free space"
        );
        assert_eq!(
            ranked_order(&rank(10, 5, Some(1_000), &b), &rank(10, 5, Some(2_000), &a)),
            Ordering::Less,
            "then the lower measured latency"
        );
        assert_eq!(
            ranked_order(&rank(10, 5, None, &a), &rank(10, 5, None, &b)),
            Ordering::Less,
            "then the lower member id"
        );
        assert_eq!(
            ranked_order(&rank(10, 5, Some(9_000), &a), &rank(10, 5, None, &b)),
            Ordering::Less,
            "a member nobody measured sorts last"
        );
    }

    #[test]
    fn u64_max_headroom_is_one_whole_and_not_an_overflow() {
        let full = candidate("aaa", u64::MAX);
        let other = candidate("bbb", u64::MAX / 2);
        let norms = Norms::of(&[&full, &other]);
        assert_eq!(norms.free_norm(&full), SCORE_SCALE);
        assert_eq!(
            norms.free_norm(&other),
            SCORE_SCALE / 2 - 1,
            "floored, not rounded"
        );
        let total = score(Strategy::Balanced, &norms, &full, 0);
        assert!(total <= 1000 * SCORE_SCALE, "{total}");
    }

    #[test]
    fn a_member_with_weight_zero_scores_no_weight() {
        let mut heavy = candidate("aaa", 1_000);
        heavy.weight = 2;
        let mut never = candidate("bbb", 1_000);
        never.weight = 0;
        let norms = Norms::of(&[&heavy, &never]);
        assert_eq!(
            norms.weight_norm(&never),
            0,
            "weight 0 is 'never by weight'"
        );
        assert_eq!(norms.weight_norm(&heavy), SCORE_SCALE);
        assert_eq!(
            score(Strategy::Weighted, &norms, &never, 0),
            300 * SCORE_SCALE,
            "only the speed term is left"
        );
    }
}
