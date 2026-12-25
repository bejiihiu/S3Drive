//! The design's §4.3 table: what a mixed member set may claim.
//!
//! Six member configurations — healthy, degraded, draining, offline, full, and
//! one that declares no limit — read the same way in all three modes. The
//! interesting rows are the asymmetries:
//!
//! - draining and full members contribute nothing to `Free` and everything to
//!   `Used`;
//! - an offline member keeps its bytes in `Used` and its total in `Total`, but
//!   disappears from `reachable_bytes` and from `Free`;
//! - a member with no declared limit contributes used bytes and no free ones in
//!   quota mode, and is named as a load warning instead of silently rounding to
//!   zero.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use s3drive_capacity::{
    CapacityMode, CapacityPolicy, MemberCapacity, PoolLimits, PoolMember, PoolTotals,
    ReportedUsage, UsageSource, pool_totals,
};
use s3drive_pool::{MemberHealth, MemberId, MemberLifecycle};

const NOW: u64 = 1_700_000_000_000;

fn id(raw: &str) -> MemberId {
    MemberId::new(raw).unwrap()
}

/// The six configurations, with the numbers the table expects.
///
/// `used` is the same in every mode so a difference can only come from the mode
/// itself; the declared numbers differ because that is the point of the modes.
struct Row {
    name: &'static str,
    health: MemberHealth,
    lifecycle: MemberLifecycle,
    limit: Option<u64>,
    provider_total: Option<u64>,
    used: u64,
    reserved: u64,
    pending_uploads: u64,
}

/// The set used by all three mode tests. `b` carries reservations so the
/// `Reserved` term is exercised in every row of the table, not only in a
/// dedicated test.
fn rows() -> Vec<Row> {
    vec![
        Row {
            name: "healthy",
            health: MemberHealth::Healthy,
            lifecycle: MemberLifecycle::Attached,
            limit: Some(1_000),
            provider_total: Some(2_000),
            used: 100,
            reserved: 0,
            pending_uploads: 0,
        },
        Row {
            name: "degraded",
            health: MemberHealth::Degraded,
            lifecycle: MemberLifecycle::Attached,
            limit: Some(1_000),
            provider_total: Some(2_000),
            used: 500,
            reserved: 100,
            pending_uploads: 50,
        },
        Row {
            name: "draining",
            health: MemberHealth::Healthy,
            lifecycle: MemberLifecycle::Draining,
            limit: Some(1_000),
            provider_total: Some(2_000),
            used: 200,
            reserved: 0,
            pending_uploads: 0,
        },
        Row {
            name: "offline",
            health: MemberHealth::Offline,
            lifecycle: MemberLifecycle::Attached,
            limit: Some(1_000),
            provider_total: Some(2_000),
            used: 300,
            reserved: 0,
            pending_uploads: 0,
        },
        Row {
            name: "full",
            health: MemberHealth::Full,
            lifecycle: MemberLifecycle::Attached,
            limit: Some(1_000),
            provider_total: Some(2_000),
            used: 100,
            reserved: 0,
            pending_uploads: 0,
        },
        Row {
            name: "undeclared",
            health: MemberHealth::Healthy,
            lifecycle: MemberLifecycle::Attached,
            limit: None,
            provider_total: Some(2_000),
            used: 50,
            reserved: 0,
            pending_uploads: 0,
        },
    ]
}

fn set() -> Vec<PoolMember> {
    rows()
        .into_iter()
        .map(|row| {
            let mut capacity = MemberCapacity::new(id(row.name));
            capacity.limit = row.limit;
            capacity.provider_total = row.provider_total;
            capacity.indexed_used = row.used;
            capacity.reserved = row.reserved;
            capacity.pending_uploads = row.pending_uploads;
            PoolMember::new(capacity, row.health, row.lifecycle)
        })
        .collect()
}

fn limits(mode: CapacityMode) -> PoolLimits {
    match mode {
        CapacityMode::Quota => PoolLimits::new(CapacityPolicy::quota()),
        CapacityMode::Provider => PoolLimits::new(CapacityPolicy::provider()),
        CapacityMode::Virtual => PoolLimits::new(CapacityPolicy::virtual_with_limit(5_000)),
    }
}

fn totals(mode: CapacityMode) -> PoolTotals {
    pool_totals(&limits(mode), &set(), NOW).unwrap()
}

#[test]
fn quota_row_of_the_table() {
    let totals = totals(CapacityMode::Quota);
    assert_eq!(totals.total, Some(5_000), "five of six declare 1000");
    assert_eq!(totals.used, 1_250, "every member counts, offline included");
    assert_eq!(totals.reserved, 150, "100 reserved plus 50 pending parts");
    assert_eq!(totals.pending_uploads, 50);
    assert_eq!(
        totals.free, 1_250,
        "healthy 900 + degraded 350; draining, offline, full and undeclared offer nothing"
    );
    assert_eq!(
        totals.reachable_bytes, 4_000,
        "four members can still serve a read; the fifth states no total to count"
    );
    assert_eq!(totals.reported_usage, None, "nobody reported a figure");
    assert_eq!(totals.members_without_limit, vec![id("undeclared")]);
}

#[test]
fn provider_row_of_the_table() {
    let totals = totals(CapacityMode::Provider);
    assert_eq!(totals.total, Some(12_000), "six members state 2000 each");
    assert_eq!(totals.used, 1_250);
    assert_eq!(totals.reserved, 150);
    assert_eq!(
        totals.free, 5_200,
        "healthy 1900 + degraded 1350 + undeclared 1950"
    );
    assert_eq!(totals.reachable_bytes, 10_000, "the offline member is not");
    assert!(totals.members_without_limit.is_empty());
}

#[test]
fn virtual_row_of_the_table() {
    let totals = totals(CapacityMode::Virtual);
    assert_eq!(totals.total, Some(5_000), "the pool's own claim");
    assert_eq!(totals.used, 1_250);
    assert_eq!(totals.reserved, 150);
    assert_eq!(
        totals.free, 3_200,
        "members offer 900 + 350 + 1950; the member that states its own ceiling keeps it"
    );
    assert_eq!(
        totals.reachable_bytes, 5_000,
        "summed member totals are 9000; the claim caps what the pool can hold"
    );
}

#[test]
fn the_six_configurations_x_three_modes_have_a_row_each() {
    // one test that walks the whole table, so a future mode cannot be added
    // without somebody deciding what these six rows mean in it
    let table: [(CapacityMode, u64, u64, u64, u64); 3] = [
        // (mode, total, used, free, reachable)
        (CapacityMode::Quota, 5_000, 1_250, 1_250, 4_000),
        (CapacityMode::Provider, 12_000, 1_250, 5_200, 10_000),
        (CapacityMode::Virtual, 5_000, 1_250, 3_200, 5_000),
    ];
    for (mode, total, used, free, reachable) in table {
        let totals = totals(mode);
        assert_eq!(totals.total, Some(total), "total in {mode} mode");
        assert_eq!(totals.used, used, "used in {mode} mode");
        assert_eq!(totals.free, free, "free in {mode} mode");
        assert_eq!(
            totals.reachable_bytes, reachable,
            "reachable in {mode} mode"
        );
    }
}

#[test]
fn a_draining_member_contributes_used_but_not_free() {
    let members = [PoolMember::new(
        MemberCapacity {
            limit: Some(1_000),
            indexed_used: 200,
            ..MemberCapacity::new(id("drain"))
        },
        MemberHealth::Healthy,
        MemberLifecycle::Draining,
    )];
    let totals = pool_totals(&limits(CapacityMode::Quota), &members, NOW).unwrap();
    assert_eq!(totals.used, 200);
    assert_eq!(totals.free, 0);
    assert_eq!(
        totals.total,
        Some(1_000),
        "the total is a claim about the pool, not about writes"
    );
}

#[test]
fn an_offline_member_still_holds_bytes_and_stops_being_reachable() {
    let members = [PoolMember::new(
        MemberCapacity {
            limit: Some(1_000),
            indexed_used: 300,
            ..MemberCapacity::new(id("gone"))
        },
        MemberHealth::Offline,
        MemberLifecycle::Attached,
    )];
    let totals = pool_totals(&limits(CapacityMode::Quota), &members, NOW).unwrap();
    assert_eq!(totals.used, 300);
    assert_eq!(totals.free, 0);
    assert_eq!(totals.reachable_bytes, 0);
    assert_eq!(totals.total, Some(1_000));
}

#[test]
fn a_pool_where_every_member_is_drained_has_no_free_space_and_a_real_total() {
    let members: Vec<PoolMember> = ["a", "b"]
        .into_iter()
        .map(|name| {
            PoolMember::new(
                MemberCapacity {
                    limit: Some(1_000),
                    indexed_used: 400,
                    ..MemberCapacity::new(id(name))
                },
                MemberHealth::Healthy,
                MemberLifecycle::Draining,
            )
        })
        .collect();
    let totals = pool_totals(&limits(CapacityMode::Quota), &members, NOW).unwrap();
    assert_eq!(totals.free, 0);
    assert_eq!(totals.total, Some(2_000));
    assert_eq!(totals.used, 800);
}

#[test]
fn the_pool_reported_number_appears_only_when_every_member_reported_one() {
    let report = |value: u64| {
        Some(ReportedUsage {
            value,
            source: UsageSource::ProviderMetrics,
            at_ms: NOW,
        })
    };
    let mut a = set().remove(0);
    a.capacity.reported_usage = report(150);
    let mut b = set().remove(0);
    b.capacity.id = id("b");
    b.capacity.reported_usage = report(250);

    let both = pool_totals(&limits(CapacityMode::Quota), &[a.clone(), b], NOW).unwrap();
    assert_eq!(both.reported_usage, Some(400));

    let mut without = set().remove(0);
    without.capacity.id = id("b");
    let partial = pool_totals(&limits(CapacityMode::Quota), &[a, without], NOW).unwrap();
    assert_eq!(
        partial.reported_usage, None,
        "a partial sum would read as a total"
    );
}
