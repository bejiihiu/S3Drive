//! The hard filters: a member that fails one is not a worse choice, it is not a
//! choice.
//!
//! A member is dropped for one of the reasons the pool's filter names describe,
//! and eight of those nine names fire here (the ninth, `mode`, is the pool
//! type's business). They run before any score is computed, and every one that
//! fires is reported — including the count of members it removed — because
//! "no member can take this object" is only actionable when it says "three were
//! full and two would have ignored the condition".
//!
//! Object requests and piece requests share the common pass (health, lifecycle,
//! capacity, ceiling, condition, affinity). The two differ in the last filter:
//! an object request excludes member ids that already hold a copy
//! ([`Filter::Domain`]), a piece request excludes failure domains held by
//! sibling pieces ([`Filter::DomainExcluded`]).
//!
//! `mode` cannot fire here, which is a property of the pool type rather than a
//! gap: the candidate carries no member mode, so an `attach` member that must
//! not grow is left out by the caller when it builds the candidate list.
//!
//! The multipart and part-ceiling refusals are not separate names either, because
//! `max_object_bytes` already folds them (`multipart ? part_size * max_parts
//! : the single-PUT bound`), so they arrive as the one ceiling filter.
//! `s3drive_pool::AdmissionRefusal` keeps the detailed wording for the caller that
//! wants to explain which of the three it was.

use std::fmt;

use s3drive_pool::{
    Filter, FilterMask, MemberId, PieceCandidate, PiecePlacementRequest, PlacementCandidate,
    PlacementRequest,
};

use crate::score::CandidateFacts;

/// What the filters removed, and what they left.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FilterReport {
    mask: FilterMask,
    counts: [u16; Filter::ALL.len()],
    considered: u16,
}

impl FilterReport {
    /// Every filter that fired on at least one member, as a set.
    pub fn mask(&self) -> FilterMask {
        self.mask
    }

    /// How many members this filter removed.
    ///
    /// A member can fail more than one filter, so the counts do not add up to
    /// the number of members removed: one offline full member is both.
    pub fn count(&self, filter: Filter) -> u16 {
        position(filter)
            .and_then(|index| self.counts.get(index).copied())
            .unwrap_or(0)
    }

    /// How many candidates the chooser was given.
    pub fn considered(&self) -> u16 {
        self.considered
    }

    /// How many candidates each filter removed, in the pool's stable order,
    /// leaving out the ones that removed nobody.
    pub fn refusals(&self) -> impl Iterator<Item = (Filter, u16)> {
        Filter::ALL
            .into_iter()
            .filter(|filter| self.count(*filter) > 0)
            .map(|filter| (filter, self.count(filter)))
    }

    /// Whether nothing was refused.
    pub fn is_empty(&self) -> bool {
        self.mask.is_empty()
    }
}

impl fmt::Display for FilterReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} member(s) considered", self.considered)?;
        let mut first = true;
        for (filter, count) in self.refusals() {
            f.write_str(if first { ": " } else { ", " })?;
            write!(f, "{filter} {count}")?;
            first = false;
        }
        Ok(())
    }
}

/// Where a filter sits in the pool's stable order.
fn position(filter: Filter) -> Option<usize> {
    Filter::ALL.iter().position(|known| *known == filter)
}

/// The filters every request shares, whichever candidate shape it carries.
///
/// `affinity` is the member the resolved rule names, when it names one: every
/// other member fails on `affinity`, which is how "this directory lives on that
/// member" stays total instead of silently falling through to another member.
fn common_refusal<C: CandidateFacts>(
    size: u64,
    require_condition: bool,
    affinity: Option<&MemberId>,
    candidate: &C,
) -> FilterMask {
    let mut mask = FilterMask::EMPTY;
    if !candidate.health().accepts_placement() {
        mask = mask.with(Filter::Health);
    }
    if !candidate.lifecycle().accepts_placements() {
        mask = mask.with(Filter::Lifecycle);
    }
    if candidate.free() < size {
        mask = mask.with(Filter::Capacity);
    }
    if size > candidate.max_object_bytes() {
        mask = mask.with(Filter::ObjectSize);
    }
    if require_condition && !candidate.conditional_writes().is_confirmed() {
        mask = mask.with(Filter::Condition);
    }
    if affinity.is_some_and(|target| target != candidate.member_id()) {
        mask = mask.with(Filter::Affinity);
    }
    mask
}

/// The shared filter pass: common refusals plus whatever the caller's request
/// kind adds (`Domain` for objects, `DomainExcluded` for pieces).
fn run_filters<'a, C: CandidateFacts>(
    size: u64,
    require_condition: bool,
    affinity: Option<&MemberId>,
    candidates: &'a [C],
    extra: impl Fn(&C) -> FilterMask,
) -> (FilterReport, Vec<&'a C>) {
    let mut counts = [0u16; Filter::ALL.len()];
    let mut mask = FilterMask::EMPTY;
    let mut survivors = Vec::with_capacity(candidates.len());
    let considered = u16::try_from(candidates.len()).unwrap_or(u16::MAX);

    for candidate in candidates {
        let refused =
            common_refusal(size, require_condition, affinity, candidate).union(extra(candidate));
        if refused.is_empty() {
            survivors.push(candidate);
            continue;
        }
        mask = mask.union(refused);
        for (index, filter) in Filter::ALL.into_iter().enumerate() {
            if refused.contains(filter) {
                counts[index] = counts[index].saturating_add(1);
            }
        }
    }

    (
        FilterReport {
            mask,
            counts,
            considered,
        },
        survivors,
    )
}

/// Split an object candidate list into the members that survive the hard
/// filters and the tally of who was refused and why.
///
/// This is the same pass [`PlacementEngine`](crate::PlacementEngine) runs, so a
/// caller that needs the per-filter counts (a `pool status --verbose`, an error
/// with more than a bitset in it) gets the real numbers instead of a second
/// implementation of the filters.
pub fn apply_filters<'a>(
    request: &PlacementRequest<'_>,
    affinity: Option<&MemberId>,
    candidates: &'a [PlacementCandidate],
) -> (FilterReport, Vec<&'a PlacementCandidate>) {
    run_filters(
        request.size,
        request.require_condition,
        affinity,
        candidates,
        |candidate| {
            if request.exclude.contains(&candidate.id) {
                FilterMask::of(Filter::Domain)
            } else {
                FilterMask::EMPTY
            }
        },
    )
}

/// The piece version of [`apply_filters`]: same common pass, with
/// [`Filter::DomainExcluded`] firing when the candidate's failure domain is in
/// `request.exclude_domains`.
pub fn apply_piece_filters<'a>(
    request: &PiecePlacementRequest<'_>,
    affinity: Option<&MemberId>,
    candidates: &'a [PieceCandidate],
) -> (FilterReport, Vec<&'a PieceCandidate>) {
    run_filters(
        request.size,
        request.require_condition,
        affinity,
        candidates,
        |candidate| {
            if request
                .exclude_domains
                .iter()
                .any(|excluded| excluded.same_domain(&candidate.failure_domain))
            {
                FilterMask::of(Filter::DomainExcluded)
            } else {
                FilterMask::EMPTY
            }
        },
    )
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use s3drive_pool::{
        ConditionalWriteSupport, MemberHealth, MemberId, MemberLifecycle, PlacementReason, Strategy,
    };

    use super::*;
    use crate::tests_support::{candidate, key, request};

    #[test]
    fn a_healthy_member_survives_everything() {
        let key = key("objects/a");
        let request = request(&key, 10);
        let members = [candidate("aaa", 100)];
        let (report, survivors) = apply_filters(&request, None, &members);
        assert_eq!(survivors.len(), 1);
        assert!(report.is_empty());
        assert_eq!(report.considered(), 1);
        assert_eq!(report.to_string(), "1 member(s) considered");
    }

    #[test]
    fn every_filter_has_a_name_and_a_count() {
        let key = key("objects/a");
        let excluded = MemberId::new("fff").unwrap();
        let target = MemberId::new("zzz").unwrap();
        let request = PlacementRequest {
            exclude: vec![excluded],
            ..request(&key, 500)
        };

        let mut offline = candidate("aaa", 100_000);
        offline.health = MemberHealth::Offline;
        let mut draining = candidate("bbb", 100_000);
        draining.lifecycle = MemberLifecycle::Draining;
        let tight = candidate("ccc", 100);
        let mut ceiling = candidate("ddd", 100_000);
        ceiling.max_object_bytes = 400;
        let mut unconfirmed = candidate("eee", 100_000);
        unconfirmed.conditional_writes = ConditionalWriteSupport::Unknown;
        let members = [
            offline,
            draining,
            tight,
            ceiling,
            unconfirmed,
            candidate("fff", 100_000),
            candidate("ggg", 100_000),
        ];

        let (report, survivors) = apply_filters(&request, Some(&target), &members);
        assert!(survivors.is_empty());
        assert_eq!(report.considered(), 7);
        assert_eq!(report.count(Filter::Health), 1);
        assert_eq!(report.count(Filter::Lifecycle), 1);
        assert_eq!(report.count(Filter::Capacity), 1);
        assert_eq!(report.count(Filter::ObjectSize), 1);
        assert_eq!(report.count(Filter::Condition), 1);
        assert_eq!(report.count(Filter::Domain), 1);
        assert_eq!(
            report.count(Filter::Affinity),
            7,
            "an affinity target nobody is fails on every member"
        );
        assert_eq!(
            report.count(Filter::Mode),
            0,
            "the pool type carries no mode"
        );
        let named: Vec<String> = report
            .refusals()
            .map(|(filter, count)| format!("{filter} {count}"))
            .collect();
        assert_eq!(
            named,
            [
                "health 1",
                "lifecycle 1",
                "capacity 1",
                "object size 1",
                "condition 1",
                "failure domain 1",
                "affinity 7",
            ]
        );
    }

    #[test]
    fn one_member_can_fail_several_filters_and_is_counted_in_each() {
        let key = key("objects/a");
        let request = request(&key, 500);
        let mut offline_full = candidate("aaa", 10);
        offline_full.health = MemberHealth::Full;
        let members = [offline_full];
        let (report, survivors) = apply_filters(&request, None, &members);
        assert!(survivors.is_empty());
        assert_eq!(report.count(Filter::Health), 1);
        assert_eq!(report.count(Filter::Capacity), 1);
        assert_eq!(
            report.to_string(),
            "1 member(s) considered: health 1, capacity 1"
        );
    }

    #[test]
    fn the_strategy_does_not_change_which_filters_run() {
        let key = key("objects/a");
        let members = [candidate("aaa", 1)];
        for strategy in [
            Strategy::Balanced,
            Strategy::Weighted,
            Strategy::LeastUsed,
            Strategy::RoundRobin,
            Strategy::CostAware,
            Strategy::LatencyAware,
            Strategy::Affinity,
        ] {
            let request = PlacementRequest {
                strategy,
                reason: PlacementReason::NewObject,
                ..request(&key, 10)
            };
            let (report, survivors) = apply_filters(&request, None, &members);
            assert!(
                survivors.is_empty(),
                "{strategy} kept a member with no room"
            );
            assert_eq!(
                report.mask(),
                FilterMask::of(Filter::Capacity),
                "{strategy}"
            );
        }
    }
}
