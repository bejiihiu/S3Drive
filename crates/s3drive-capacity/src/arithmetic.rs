//! Where a member's total comes from, and how much of it is still free.
//!
//! The whole section of the design that matters is here, in three functions:
//!
//! ```text
//! Total    = limit                          (quota)
//!          | provider_total                 (provider; only MinIO states one)
//!          | limit or provider_total or the pool claim   (virtual)
//! Used     = max(indexed_used, reported_used)
//! Reserved = reservations + unfinished multipart parts
//! Free     = Total - Used - Reserved - reserve, saturating at zero
//! ```
//!
//! Every subtraction saturates. A member whose numbers are nonsense — a used
//! figure larger than its limit, a reservation placed by a bug, `u64::MAX` from
//! a bad provider report — shows zero free space instead of panicking or
//! wrapping. Zero free refuses the next write with its numbers attached, which
//! is the failure a human can act on.

use crate::info::MemberCapacity;
use crate::limits::PoolLimits;
use s3drive_pool::CapacityMode;

/// The total a member has, in the pool's mode.
///
/// `None` is a real answer: nothing states a total for this member, so there is
/// no free figure to compute and no write to admit. It is not zero — zero is a
/// member that declared a limit of zero bytes — and the difference is what the
/// status line prints.
pub fn member_total(member: &MemberCapacity, limits: &PoolLimits) -> Option<u64> {
    match limits.mode() {
        CapacityMode::Quota => member.limit,
        CapacityMode::Provider => member.provider_total,
        // A virtual pool enforces its own number. A member that states a ceiling
        // of its own keeps it — the physical byte still has to fit somewhere —
        // and a member that states none is bounded by the pool claim, which is
        // the only number in that mode.
        CapacityMode::Virtual => member
            .limit
            .or(member.provider_total)
            .or(limits.virtual_limit()),
    }
}

/// The bytes kept out of a member's free figure.
///
/// The pool reserve is a floor and a member may keep more of its own; the larger
/// one wins so neither number is silently ignored, and they are not added
/// because the pool reserve is not a per-member quantity.
pub fn reserve_floor(member: &MemberCapacity, limits: &PoolLimits) -> u64 {
    member.reserve_floor.max(limits.reserve)
}

/// Everything already claimed on a member: used, reserved, and the floor.
///
/// Saturating: a member with `u64::MAX` used and any reservation would otherwise
/// wrap to a tiny number and report the member as empty.
pub fn claimed_bytes(member: &MemberCapacity, limits: &PoolLimits) -> u64 {
    member
        .claimed_used()
        .saturating_add(member.reserved_total())
        .saturating_add(reserve_floor(member, limits))
}

/// How many bytes this member can still take, never more than its total.
///
/// Returns 0 when nothing states a total: a pool that cannot say how big a
/// member is cannot say it has room either.
pub fn free_of(member: &MemberCapacity, limits: &PoolLimits) -> u64 {
    let Some(total) = member_total(member, limits) else {
        return 0;
    };
    total.saturating_sub(claimed_bytes(member, limits))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::info::ReportedUsage;
    use crate::info::UsageSource;
    use s3drive_pool::CapacityPolicy;
    use s3drive_pool::MemberId;

    fn member(limit: Option<u64>) -> MemberCapacity {
        let mut member = MemberCapacity::new(MemberId::new("m").unwrap());
        member.limit = limit;
        member
    }

    fn quota() -> PoolLimits {
        PoolLimits::default()
    }

    #[test]
    fn quota_uses_the_configured_limit() {
        let mut m = member(Some(1000));
        m.indexed_used = 100;
        assert_eq!(member_total(&m, &quota()), Some(1000));
        assert_eq!(free_of(&m, &quota()), 900);
    }

    #[test]
    fn a_member_with_no_limit_has_no_total_and_no_free() {
        let m = member(None);
        assert_eq!(member_total(&m, &quota()), None);
        assert_eq!(free_of(&m, &quota()), 0, "no total means no promise");
    }

    #[test]
    fn a_limit_of_zero_is_a_real_zero_not_a_missing_number() {
        let m = member(Some(0));
        assert_eq!(member_total(&m, &quota()), Some(0));
        assert_eq!(free_of(&m, &quota()), 0);
    }

    #[test]
    fn provider_mode_reads_the_provider_total_and_nothing_else() {
        let mut m = member(Some(1000));
        m.provider_total = Some(400);
        m.indexed_used = 100;
        let limits = PoolLimits::new(CapacityPolicy::provider());
        assert_eq!(member_total(&m, &limits), Some(400));
        assert_eq!(free_of(&m, &limits), 300);
        m.provider_total = None;
        assert_eq!(member_total(&m, &limits), None);
        assert_eq!(free_of(&m, &limits), 0);
    }

    #[test]
    fn virtual_falls_back_to_the_pool_claim() {
        let mut m = member(None);
        m.indexed_used = 100;
        let limits = PoolLimits::new(CapacityPolicy::virtual_with_limit(5000));
        assert_eq!(member_total(&m, &limits), Some(5000));
        assert_eq!(free_of(&m, &limits), 4900);

        let mut own = member(Some(800));
        own.indexed_used = 100;
        assert_eq!(
            member_total(&own, &limits),
            Some(800),
            "a member with a ceiling of its own keeps it"
        );
        own.limit = None;
        own.provider_total = Some(700);
        assert_eq!(member_total(&own, &limits), Some(700));
    }

    #[test]
    fn the_used_side_is_the_larger_of_the_two_and_the_sum_is_never_taken() {
        let mut m = member(Some(1000));
        m.indexed_used = 100;
        m.reported_usage = Some(ReportedUsage {
            value: 400,
            source: UsageSource::ProviderMetrics,
            at_ms: 10,
        });
        assert_eq!(m.claimed_used(), 400);
        assert_eq!(free_of(&m, &quota()), 600);

        m.indexed_used = 700;
        assert_eq!(m.claimed_used(), 700);
        assert_eq!(free_of(&m, &quota()), 300, "the larger one wins, not 1100");
    }

    #[test]
    fn a_provider_report_above_the_limit_leaves_zero_free_and_does_not_underflow() {
        let mut m = member(Some(1000));
        m.indexed_used = 10;
        m.reported_usage = Some(ReportedUsage {
            value: 5000,
            source: UsageSource::ProviderMetrics,
            at_ms: 10,
        });
        assert_eq!(free_of(&m, &quota()), 0);
    }

    #[test]
    fn reservations_and_pending_parts_both_eat_free() {
        let mut m = member(Some(1000));
        m.indexed_used = 100;
        m.reserved = 200;
        m.pending_uploads = 300;
        assert_eq!(m.reserved_total(), 500);
        assert_eq!(free_of(&m, &quota()), 400);
    }

    #[test]
    fn the_pool_reserve_is_a_floor_and_a_member_may_keep_more() {
        let mut m = member(Some(1000));
        m.indexed_used = 100;
        let limits = PoolLimits::default().with_reserve(50);
        assert_eq!(free_of(&m, &limits), 850);
        m.reserve_floor = 200;
        assert_eq!(
            free_of(&m, &limits),
            700,
            "the larger floor wins, the two are not added"
        );
        m.reserve_floor = 10;
        assert_eq!(free_of(&m, &limits), 850);
    }

    #[test]
    fn saturation_is_the_whole_point() {
        let mut m = member(Some(u64::MAX));
        m.indexed_used = u64::MAX - 1;
        m.reserved = u64::MAX;
        m.pending_uploads = u64::MAX;
        m.reserve_floor = u64::MAX;
        assert_eq!(free_of(&m, &quota()), 0);
        assert_eq!(claimed_bytes(&m, &quota()), u64::MAX);

        // a total of u64::MAX with nothing used is the largest free figure there is
        let empty = member(Some(u64::MAX));
        assert_eq!(free_of(&empty, &quota()), u64::MAX);
        assert_eq!(empty.reserved_total(), 0);
    }

    #[test]
    fn free_never_exceeds_the_total() {
        for total in [0u64, 1, 1000, u64::MAX] {
            let mut m = member(Some(total));
            for used in [0u64, 1, 1000, u64::MAX] {
                m.indexed_used = used;
                assert!(free_of(&m, &quota()) <= total);
            }
        }
    }
}
