//! What a *set* of members may claim together.
//!
//! The arithmetic of one member is in [`crate::arithmetic`]; this module adds
//! the two asymmetries that make a pool's numbers honest:
//!
//! - a member that is draining, migrating, verifying or detached contributes 0
//!   to `Free` — nobody may write to it — but its bytes still count in `Used`,
//!   because they are there;
//! - a member that is offline still counts in `Used` and still counts in `Total`
//!   — a pool's size is what it can hold, not what is reachable this minute —
//!   but it contributes nothing to `Free`. [`PoolTotals::reachable_bytes`] is
//!   the second number that makes that difference visible.
//!
//! `Used_reported` is shown only when *every* member reported a figure: a partial
//! sum would look like a total, and the one thing this module must not do is
//! produce a number that reads as complete when it is not.

use s3drive_pool::{CapacityMode, MemberHealth, MemberId, MemberLifecycle};
use serde::{Deserialize, Serialize};

use crate::arithmetic::{free_of, member_total};
use crate::error::{CapacityError, MemberList};
use crate::info::{Confidence, MemberCapacity, capacity_info};
use crate::limits::PoolLimits;
use s3drive_pool::CapacityError as PolicyError;

/// One member as the capacity layer sees it: the numbers, plus the two axes that
/// decide whether anybody may write there and whether anybody may read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolMember {
    /// the member's own numbers.
    pub capacity: MemberCapacity,
    /// can we talk to it, and is it taking writes.
    pub health: MemberHealth,
    /// where it sits in the remove-it-safely story.
    pub lifecycle: MemberLifecycle,
}

impl PoolMember {
    /// A member at the given health and lifecycle.
    pub fn new(capacity: MemberCapacity, health: MemberHealth, lifecycle: MemberLifecycle) -> Self {
        Self {
            capacity,
            health,
            lifecycle,
        }
    }

    /// May a new object land here? Both axes have to agree: a healthy member
    /// that is draining is on its way out.
    pub fn write_eligible(&self) -> bool {
        self.health.accepts_placement() && self.lifecycle.accepts_placements()
    }

    /// May a read still be served from here? Everything before detached, except
    /// a member that is not answering at all.
    pub fn readable(&self) -> bool {
        self.health.serves_reads() && self.lifecycle.accepts_reads()
    }

    /// The four numbers for this member.
    pub fn info(&self, limits: &PoolLimits, now_ms: u64) -> crate::info::CapacityInfo {
        capacity_info(&self.capacity, limits, now_ms)
    }
}

/// The pool's numbers, and the labellers that keep them honest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolTotals {
    /// the sum of what the mode lets members claim, `None` when nothing states a
    /// total. It does not shrink when a member goes offline: the pool's size is
    /// what it can hold.
    pub total: Option<u64>,
    /// the sum of every member's used side, including draining and offline ones.
    pub used: u64,
    /// reservations plus unfinished multipart parts across the pool.
    pub reserved: u64,
    /// the unfinished-multipart part of `reserved`.
    pub pending_uploads: u64,
    /// what the pool is willing to let a write take right now.
    pub free: u64,
    /// how many of `total`'s bytes sit on members that can still serve a read.
    pub reachable_bytes: u64,
    /// the provider's figure for the whole pool, only when every member reported
    /// one.
    pub reported_usage: Option<u64>,
    /// members that state no limit at all in quota mode: they admit nothing
    /// until one is set, and the load path prints this as a warning.
    pub members_without_limit: Vec<MemberId>,
    /// the least trustworthy member's confidence.
    pub confidence: Confidence,
}

/// Add up a member set.
///
/// Refusals are the modes' own rules: a virtual pool needs its limit (the policy
/// check), and provider mode refuses the whole pool when any member states no
/// total, naming **every** such member. That refusal is the point of the mode —
/// AWS, R2 and B2 state no per-bucket ceiling, so pretending otherwise would be
/// inventing a number.
pub fn pool_totals(
    limits: &PoolLimits,
    members: &[PoolMember],
    now_ms: u64,
) -> Result<PoolTotals, CapacityError> {
    limits.validate()?;
    check_virtual_claim(limits, members)?;

    if limits.mode() == CapacityMode::Provider {
        let missing: Vec<MemberId> = members
            .iter()
            .filter(|member| member.capacity.provider_total.is_none())
            .map(|member| member.capacity.id.clone())
            .collect();
        if !missing.is_empty() {
            return Err(CapacityError::ModeNeedsProviderTotal {
                members: MemberList::from(missing),
            });
        }
    }

    let total = pool_total(limits, members);
    let used = members.iter().fold(0u64, |sum, member| {
        sum.saturating_add(member.capacity.claimed_used())
    });
    let reserved = members.iter().fold(0u64, |sum, member| {
        sum.saturating_add(member.capacity.reserved_total())
    });
    let pending_uploads = members.iter().fold(0u64, |sum, member| {
        sum.saturating_add(member.capacity.pending_uploads)
    });

    let mut free = members
        .iter()
        .filter(|member| member.write_eligible())
        .fold(0u64, |sum, member| {
            sum.saturating_add(free_of(&member.capacity, limits))
        });
    if let Some(claim) = limits
        .virtual_limit()
        .filter(|_| limits.mode() == CapacityMode::Virtual)
    {
        // The claim is enforced by the ledger, so the pool may not advertise
        // more than is left of it, whatever the members' own ceilings add up to.
        free = free.min(claim.saturating_sub(used.saturating_add(reserved)));
    }

    let mut reachable_bytes = members
        .iter()
        .filter(|member| member.readable())
        .fold(0u64, |sum, member| {
            sum.saturating_add(member_total(&member.capacity, limits).unwrap_or(0))
        });
    if let Some(total) = total {
        reachable_bytes = reachable_bytes.min(total);
    }

    let reported_usage = pool_reported_usage(members);

    let members_without_limit = if limits.mode() == CapacityMode::Quota {
        members
            .iter()
            .filter(|member| member.capacity.limit.is_none())
            .map(|member| member.capacity.id.clone())
            .collect()
    } else {
        Vec::new()
    };

    let confidence = if total.is_none() {
        Confidence::Unknown
    } else {
        members.iter().fold(Confidence::Indexed, |worst, member| {
            worst.worst(capacity_info(&member.capacity, limits, now_ms).confidence)
        })
    };

    Ok(PoolTotals {
        total,
        used,
        reserved,
        pending_uploads,
        free,
        reachable_bytes,
        reported_usage,
        members_without_limit,
        confidence,
    })
}

/// A virtual claim above what the members declare is an overcommit, and an
/// overcommit has to be said out loud.
///
/// This is the same rule as `CapacityPolicy::validate(&MemberSet)` in the pool
/// crate, applied to the numbers this crate has: the caller may be holding
/// capacities loaded from the ledger rather than member specs, and the answer
/// must not depend on which of the two it happens to have. It is not duplicated
/// arithmetic — it is the one check that needs the sum of declared limits, which
/// only exists here.
fn check_virtual_claim(limits: &PoolLimits, members: &[PoolMember]) -> Result<(), CapacityError> {
    if limits.mode() != CapacityMode::Virtual {
        return Ok(());
    }
    let Some(claim) = limits.virtual_limit() else {
        return Ok(());
    };
    if limits.policy.allow_overcommit {
        return Ok(());
    }
    let configured = members
        .iter()
        .filter_map(|member| member.capacity.limit)
        .fold(0u64, u64::saturating_add);
    if claim > configured {
        return Err(PolicyError::LimitAboveConfigured {
            limit: claim,
            configured,
        }
        .into());
    }
    Ok(())
}

fn pool_total(limits: &PoolLimits, members: &[PoolMember]) -> Option<u64> {
    if limits.mode() == CapacityMode::Virtual {
        return limits.virtual_limit();
    }
    if members.is_empty() {
        return None;
    }
    let declared = members.iter().filter_map(|member| match limits.mode() {
        CapacityMode::Quota => member.capacity.limit,
        _ => member.capacity.provider_total,
    });
    let mut seen = false;
    let sum = declared.fold(0u64, |sum, value| {
        seen = true;
        sum.saturating_add(value)
    });
    seen.then_some(sum)
}

fn pool_reported_usage(members: &[PoolMember]) -> Option<u64> {
    if members.is_empty() {
        return None;
    }
    let mut sum = 0u64;
    for member in members {
        sum = sum.saturating_add(member.capacity.reported_value()?);
    }
    Some(sum)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::info::{ReportedUsage, UsageSource};
    use s3drive_pool::CapacityPolicy;

    const NOW: u64 = 1_000_000;

    fn id(raw: &str) -> MemberId {
        MemberId::new(raw).unwrap()
    }

    fn member(
        raw: &str,
        health: MemberHealth,
        lifecycle: MemberLifecycle,
        limit: Option<u64>,
        indexed: u64,
    ) -> PoolMember {
        let mut capacity = MemberCapacity::new(id(raw));
        capacity.limit = limit;
        capacity.indexed_used = indexed;
        PoolMember::new(capacity, health, lifecycle)
    }

    fn quota() -> PoolLimits {
        PoolLimits::new(CapacityPolicy::quota())
    }

    #[test]
    fn a_draining_member_sells_no_space_but_still_counts_as_used() {
        let members = [member(
            "drain",
            MemberHealth::Healthy,
            MemberLifecycle::Draining,
            Some(1000),
            400,
        )];
        let totals = pool_totals(&quota(), &members, NOW).unwrap();
        assert_eq!(totals.total, Some(1000));
        assert_eq!(totals.used, 400, "the bytes are there");
        assert_eq!(totals.free, 0, "nobody may write there");
        assert_eq!(totals.reachable_bytes, 1000, "but they can still be read");
    }

    #[test]
    fn an_offline_member_keeps_its_bytes_in_used_and_its_total_in_the_claim() {
        let members = [member(
            "gone",
            MemberHealth::Offline,
            MemberLifecycle::Attached,
            Some(1000),
            400,
        )];
        let totals = pool_totals(&quota(), &members, NOW).unwrap();
        assert_eq!(totals.total, Some(1000));
        assert_eq!(totals.used, 400);
        assert_eq!(totals.free, 0);
        assert_eq!(
            totals.reachable_bytes, 0,
            "the total is a claim, reachable is a fact"
        );
    }

    #[test]
    fn a_full_pool_reports_zero_free_with_a_non_zero_total() {
        let members = [member(
            "a",
            MemberHealth::Healthy,
            MemberLifecycle::Draining,
            Some(500),
            0,
        )];
        let totals = pool_totals(&quota(), &members, NOW).unwrap();
        assert_eq!(totals.free, 0);
        assert_eq!(totals.total, Some(500));
    }

    #[test]
    fn quota_names_every_member_that_states_no_limit() {
        let members = [
            member(
                "a",
                MemberHealth::Healthy,
                MemberLifecycle::Attached,
                Some(10),
                0,
            ),
            member(
                "b",
                MemberHealth::Healthy,
                MemberLifecycle::Attached,
                None,
                0,
            ),
            member(
                "c",
                MemberHealth::Healthy,
                MemberLifecycle::Attached,
                None,
                0,
            ),
        ];
        let totals = pool_totals(&quota(), &members, NOW).unwrap();
        assert_eq!(
            totals
                .members_without_limit
                .iter()
                .map(MemberId::as_str)
                .collect::<Vec<_>>(),
            vec!["b", "c"]
        );
        assert_eq!(totals.total, Some(10));
        assert_eq!(totals.free, 10);
    }

    #[test]
    fn provider_mode_refuses_and_names_every_member_without_a_total() {
        let mut a = member(
            "a",
            MemberHealth::Healthy,
            MemberLifecycle::Attached,
            None,
            0,
        );
        a.capacity.provider_total = Some(100);
        let b = member(
            "b",
            MemberHealth::Healthy,
            MemberLifecycle::Attached,
            None,
            0,
        );
        let mut c = member(
            "c",
            MemberHealth::Healthy,
            MemberLifecycle::Attached,
            None,
            0,
        );
        c.capacity.provider_total = Some(300);
        let limits = PoolLimits::new(CapacityPolicy::provider());

        let err = pool_totals(&limits, &[a, b, c], NOW).unwrap_err();
        let CapacityError::ModeNeedsProviderTotal { members } = err else {
            panic!("expected a provider-total refusal, got {err:?}");
        };
        assert_eq!(
            members
                .as_slice()
                .iter()
                .map(MemberId::as_str)
                .collect::<Vec<_>>(),
            vec!["b"],
            "only the member that states nothing is named"
        );
    }

    #[test]
    fn the_pool_reported_figure_exists_only_when_every_member_reported() {
        let mut a = member(
            "a",
            MemberHealth::Healthy,
            MemberLifecycle::Attached,
            Some(100),
            10,
        );
        a.capacity.reported_usage = Some(ReportedUsage {
            value: 20,
            source: UsageSource::ProviderMetrics,
            at_ms: NOW,
        });
        let b = member(
            "b",
            MemberHealth::Healthy,
            MemberLifecycle::Attached,
            Some(100),
            10,
        );
        let limits = quota();
        assert_eq!(
            pool_totals(&limits, &[a.clone(), b], NOW)
                .unwrap()
                .reported_usage,
            None
        );

        let mut b_reported = member(
            "b",
            MemberHealth::Healthy,
            MemberLifecycle::Attached,
            Some(100),
            40,
        );
        b_reported.capacity.reported_usage = Some(ReportedUsage {
            value: 30,
            source: UsageSource::ProviderMetrics,
            at_ms: NOW,
        });
        let totals = pool_totals(&limits, &[a, b_reported], NOW).unwrap();
        assert_eq!(
            totals.reported_usage,
            Some(50),
            "20 + 30, every member reported"
        );
        assert_eq!(
            totals.used, 60,
            "max(indexed, reported) per member (20 and 40), then summed"
        );
    }

    #[test]
    fn a_stale_report_makes_the_pool_confidence_stale() {
        let mut a = member(
            "a",
            MemberHealth::Healthy,
            MemberLifecycle::Attached,
            Some(100),
            10,
        );
        a.capacity.reported_usage = Some(ReportedUsage {
            value: 10,
            source: UsageSource::ProviderMetrics,
            at_ms: 0,
        });
        let totals = pool_totals(&quota(), &[a], crate::info::REPORT_STALE_AFTER_MS + 1).unwrap();
        assert_eq!(totals.confidence, Confidence::Stale);
    }

    #[test]
    fn an_empty_pool_states_no_total() {
        let totals = pool_totals(&PoolLimits::default(), &[], NOW).unwrap();
        assert_eq!(totals.total, None);
        assert_eq!(totals.free, 0);
        assert_eq!(totals.reachable_bytes, 0);
        assert_eq!(totals.reported_usage, None);
        assert_eq!(totals.confidence, Confidence::Unknown);
    }

    #[test]
    fn a_virtual_pool_may_not_advertise_more_than_its_claim() {
        let limits = PoolLimits::new(CapacityPolicy::virtual_with_limit(1000));
        let members = [
            member(
                "a",
                MemberHealth::Healthy,
                MemberLifecycle::Attached,
                Some(5000),
                0,
            ),
            member(
                "b",
                MemberHealth::Healthy,
                MemberLifecycle::Attached,
                Some(5000),
                0,
            ),
        ];
        let totals = pool_totals(&limits, &members, NOW).unwrap();
        assert_eq!(totals.total, Some(1000));
        assert_eq!(totals.free, 1000);
        assert_eq!(totals.reachable_bytes, 1000);
    }
}
