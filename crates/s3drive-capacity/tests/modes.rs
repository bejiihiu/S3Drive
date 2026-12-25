//! Every row of the design's §4.2 table: what each capacity mode may claim and
//! what it refuses.
//!
//! The three refusals are the interesting half of the table. `provider` mode is
//! MinIO-shaped — AWS, R2 and B2 state no per-bucket ceiling at all — so the mode
//! either gets a total from every member or it refuses the pool. It never falls
//! back to configured limits, because a silent fallback is exactly the "we
//! invented a number" failure the mode exists to prevent.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use s3drive_capacity::{
    AdmissionRequest, CapacityError, CapacityMode, CapacityPolicy, MemberCapacity, PoolLimits,
    PoolMember, PoolTotals, admit, pool_totals,
};
use s3drive_pool::{MemberHealth, MemberId, MemberLifecycle};

const NOW: u64 = 1_700_000_000_000;

fn id(raw: &str) -> MemberId {
    MemberId::new(raw).unwrap()
}

fn member(
    raw: &str,
    health: MemberHealth,
    lifecycle: MemberLifecycle,
    limit: Option<u64>,
    provider_total: Option<u64>,
    used: u64,
) -> PoolMember {
    let mut capacity = MemberCapacity::new(id(raw));
    capacity.limit = limit;
    capacity.provider_total = provider_total;
    capacity.indexed_used = used;
    PoolMember::new(capacity, health, lifecycle)
}

fn quota() -> PoolLimits {
    PoolLimits::new(CapacityPolicy::quota())
}

fn provider() -> PoolLimits {
    PoolLimits::new(CapacityPolicy::provider())
}

fn virtual_pool(limit: u64) -> PoolLimits {
    PoolLimits::new(CapacityPolicy::virtual_with_limit(limit))
}

fn names(ids: &[MemberId]) -> Vec<&str> {
    ids.iter().map(MemberId::as_str).collect()
}

// ---- quota -----------------------------------------------------------------

#[test]
fn quota_totals_are_the_sum_of_what_members_declare() {
    let members = [
        member(
            "a",
            MemberHealth::Healthy,
            MemberLifecycle::Attached,
            Some(2_000),
            None,
            500,
        ),
        member(
            "b",
            MemberHealth::Healthy,
            MemberLifecycle::Attached,
            Some(3_000),
            None,
            1_000,
        ),
    ];
    let totals = pool_totals(&quota(), &members, NOW).unwrap();
    assert_eq!(totals.total, Some(5_000));
    assert_eq!(totals.free, 3_500);
    assert_eq!(totals.confidence, s3drive_capacity::Confidence::Indexed);
}

#[test]
fn quota_gives_a_member_without_a_limit_a_total_of_zero_and_names_it() {
    let members = [
        member(
            "declared",
            MemberHealth::Healthy,
            MemberLifecycle::Attached,
            Some(1_000),
            None,
            0,
        ),
        member(
            "undeclared",
            MemberHealth::Healthy,
            MemberLifecycle::Attached,
            None,
            None,
            0,
        ),
    ];
    let totals = pool_totals(&quota(), &members, NOW).unwrap();
    assert_eq!(totals.total, Some(1_000), "the undeclared member adds 0");
    assert_eq!(totals.free, 1_000, "and offers no room");
    assert_eq!(totals.members_without_limit, vec![id("undeclared")]);
}

#[test]
fn quota_refuses_a_write_to_a_member_without_a_limit_and_says_which_one() {
    let members = [member(
        "undeclared",
        MemberHealth::Healthy,
        MemberLifecycle::Attached,
        None,
        None,
        0,
    )];
    let err = admit(&AdmissionRequest {
        limits: &quota(),
        members: &members,
        target: Some(&id("undeclared")),
        bytes: 1,
    })
    .unwrap_err();
    assert_eq!(
        err,
        CapacityError::NoLimitDeclared {
            member: id("undeclared")
        }
    );
    assert!(err.to_string().contains("undeclared"));
}

// ---- provider ---------------------------------------------------------------

#[test]
fn provider_totals_are_what_the_provider_states() {
    let members = [
        member(
            "minio1",
            MemberHealth::Healthy,
            MemberLifecycle::Attached,
            Some(1),
            Some(4_000),
            1_000,
        ),
        member(
            "minio2",
            MemberHealth::Healthy,
            MemberLifecycle::Attached,
            None,
            Some(6_000),
            1_000,
        ),
    ];
    let totals = pool_totals(&provider(), &members, NOW).unwrap();
    assert_eq!(totals.total, Some(10_000));
    assert_eq!(
        totals.free, 8_000,
        "the provider total, not the configured limit of 1"
    );
}

#[test]
fn provider_refuses_the_pool_and_names_every_member_that_states_no_total() {
    let members = [
        member(
            "minio",
            MemberHealth::Healthy,
            MemberLifecycle::Attached,
            None,
            Some(4_000),
            0,
        ),
        member(
            "aws",
            MemberHealth::Healthy,
            MemberLifecycle::Attached,
            Some(1_000),
            None,
            0,
        ),
        member(
            "r2",
            MemberHealth::Healthy,
            MemberLifecycle::Attached,
            Some(2_000),
            None,
            0,
        ),
    ];
    let err = pool_totals(&provider(), &members, NOW).unwrap_err();
    let CapacityError::ModeNeedsProviderTotal { members: named } = err else {
        panic!("provider mode must refuse rather than degrade, got {err:?}");
    };
    assert_eq!(
        names(named.as_slice()),
        vec!["aws", "r2"],
        "every member that states nothing is named, not just the first"
    );
    assert!(
        named.to_string().contains("aws"),
        "the refusal message names the members: {named}"
    );
    assert!(
        named.to_string().contains("r2"),
        "the refusal message names the members: {named}"
    );
} // ---- virtual ----------------------------------------------------------------

#[test]
fn virtual_totals_are_the_pool_claim_not_the_members_sum() {
    let members = [
        member(
            "a",
            MemberHealth::Healthy,
            MemberLifecycle::Attached,
            Some(1_000),
            None,
            200,
        ),
        member(
            "b",
            MemberHealth::Healthy,
            MemberLifecycle::Attached,
            Some(1_000),
            None,
            200,
        ),
    ];
    let totals = pool_totals(&virtual_pool(1_000), &members, NOW).unwrap();
    assert_eq!(totals.total, Some(1_000));
    assert_eq!(
        totals.free, 600,
        "the claim minus what is used, not the 1600 the members could hold"
    );
    assert_eq!(totals.used, 400);
}

#[test]
fn virtual_without_a_limit_is_refused() {
    let limits = PoolLimits::new(CapacityPolicy {
        mode: CapacityMode::Virtual,
        limit: None,
        allow_overcommit: false,
    });
    assert!(matches!(
        pool_totals(&limits, &[], NOW),
        Err(CapacityError::Policy(_))
    ));
}

#[test]
fn virtual_above_the_configured_sum_needs_overcommit_said_out_loud() {
    let members = [member(
        "a",
        MemberHealth::Healthy,
        MemberLifecycle::Attached,
        Some(1_000),
        None,
        0,
    )];
    let refused = pool_totals(&virtual_pool(2_000), &members, NOW);
    assert!(
        matches!(refused, Err(CapacityError::Policy(_))),
        "a claim above what the members hold is an overcommit, and it is refused by default"
    );

    let mut policy = CapacityPolicy::virtual_with_limit(2_000);
    policy.allow_overcommit = true;
    let totals = pool_totals(&PoolLimits::new(policy), &members, NOW).unwrap();
    assert_eq!(totals.total, Some(2_000));
}

#[test]
fn a_limit_in_provider_mode_is_refused_because_the_provider_states_the_total() {
    let limits = PoolLimits::new(CapacityPolicy {
        mode: CapacityMode::Provider,
        limit: Some(1_000),
        allow_overcommit: false,
    });
    assert!(matches!(
        pool_totals(&limits, &[], NOW),
        Err(CapacityError::Policy(_))
    ));
}

// ---- the same pool, three modes --------------------------------------------

#[test]
fn one_member_set_reads_three_different_ways() {
    let build = |mode: CapacityMode| {
        let policy = match mode {
            CapacityMode::Quota => CapacityPolicy::quota(),
            CapacityMode::Provider => CapacityPolicy::provider(),
            CapacityMode::Virtual => CapacityPolicy::virtual_with_limit(1_000),
        };
        (
            PoolLimits::new(policy),
            [member(
                "a",
                MemberHealth::Healthy,
                MemberLifecycle::Attached,
                Some(2_000),
                Some(3_000),
                400,
            )],
        )
    };

    let table = [
        (CapacityMode::Quota, 2_000u64, 1_600u64),
        (CapacityMode::Provider, 3_000, 2_600),
        (CapacityMode::Virtual, 1_000, 600),
    ];
    for (mode, expected_total, expected_free) in table {
        let (limits, members) = build(mode);
        let PoolTotals {
            total, free, used, ..
        } = pool_totals(&limits, &members, NOW).unwrap();
        assert_eq!(total, Some(expected_total), "total in {mode} mode");
        assert_eq!(free, expected_free, "free in {mode} mode");
        assert_eq!(used, 400);
    }
}
