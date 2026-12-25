//! Behavioural tests for the balance plan: the required cases from the design,
//! driven only through the public API.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use s3drive_catalog::federation::LocationState;
use s3drive_pool::{MemberHealth, MemberId, MemberLifecycle};
use s3drive_rebalancer::{
    BalancePlan, BalancePolicy, CapacityView, LocationScan, MemberView, RunLimit, ScannedLocation,
    ScannedObject, SkipReason, Throttle, ThrottleConfig, plan_balance,
};

fn id(raw: &str) -> MemberId {
    MemberId::new(raw).unwrap()
}

fn member(raw: &str, weight: u32, used: u64) -> MemberView {
    let mut view = MemberView::untracked(
        id(raw),
        weight,
        MemberHealth::Healthy,
        MemberLifecycle::Attached,
    );
    view.used = used;
    view
}

/// A single-copy object (one present copy on `member`, copies_expected = 1).
fn single(key: &str, size: u64, member: &MemberId) -> ScannedObject {
    ScannedObject::new(key, size, 1, 1).with_location(ScannedLocation::new(
        member.clone(),
        format!("phys/{key}"),
        LocationState::Present,
    ))
}

fn plan(view: &[MemberView], scan: &[ScannedObject], policy: &BalancePolicy) -> BalancePlan {
    plan_balance(
        &CapacityView::new(view.to_vec()),
        &LocationScan {
            objects: scan.to_vec(),
        },
        policy,
    )
    .unwrap()
}

fn skipped_contains(plan: &BalancePlan, wanted: &SkipReason) -> bool {
    plan.skipped.contains(wanted)
}

#[test]
fn an_even_pool_produces_an_empty_plan() {
    let view = [member("a", 1, 1000), member("b", 1, 1000)];
    let scan = [single("k", 100, &id("a"))];
    let balance = plan(&view, &scan, &BalancePolicy::default());

    assert!(balance.is_empty(), "an even pool needs no moves");
    assert_eq!(balance.spread_before, 0);
    assert_eq!(balance.spread_after, 0);
    assert!(balance.skipped.is_empty(), "nothing was even a candidate");
}

#[test]
fn a_lopsided_pool_moves_bytes_and_reduces_spread() {
    // a holds 6000, b holds 2000, equal weights -> targets are 4000 each.
    let view = [member("a", 1, 6000), member("b", 1, 2000)];
    let scan = [single("k1", 1000, &id("a")), single("k2", 1000, &id("a"))];
    let balance = plan(&view, &scan, &BalancePolicy::default());

    assert_eq!(balance.moves.len(), 2);
    assert_eq!(balance.moved_bytes, 2000);
    assert!(balance.drops.is_empty());
    assert!(
        balance.spread_after < balance.spread_before,
        "spread {} -> {}",
        balance.spread_before,
        balance.spread_after
    );

    // applying the plan lands both members exactly on their target
    let fill: std::collections::HashMap<_, _> = balance
        .projected
        .iter()
        .map(|entry| (entry.member.as_str(), entry.used))
        .collect();
    assert_eq!(fill["a"], 4000);
    assert_eq!(fill["b"], 4000);
    assert_eq!(balance.spread_after, 0);

    // every move points from the over-filled member to the other one
    for request in &balance.moves {
        assert_eq!(request.from, id("a"));
        assert_eq!(request.to, id("b"));
        assert_eq!(request.expected_version, 1);
        assert_eq!(request.src_physical, format!("phys/{}", request.key));
    }
}

#[test]
fn the_operation_budget_caps_the_plan() {
    let view = [member("a", 1, 6000), member("b", 1, 2000)];
    let scan = [single("k1", 1000, &id("a")), single("k2", 1000, &id("a"))];
    let policy = BalancePolicy {
        max_moves: 1,
        ..BalancePolicy::default()
    };
    let balance = plan(&view, &scan, &policy);

    assert_eq!(balance.moves.len(), 1);
    assert!(balance.truncated);
    assert!(skipped_contains(
        &balance,
        &SkipReason::BudgetExhausted {
            limit: RunLimit::Moves
        }
    ));
}

#[test]
fn the_byte_budget_caps_the_plan() {
    let view = [member("a", 1, 6000), member("b", 1, 2000)];
    let scan = [single("k1", 1000, &id("a")), single("k2", 1000, &id("a"))];
    let policy = BalancePolicy {
        max_bytes: 1500,
        ..BalancePolicy::default()
    };
    let balance = plan(&view, &scan, &policy);

    assert_eq!(balance.moves.len(), 1, "the second move would exceed 1500");
    assert_eq!(balance.moved_bytes, 1000);
    assert!(balance.truncated);
    assert!(skipped_contains(
        &balance,
        &SkipReason::BudgetExhausted {
            limit: RunLimit::Bytes
        }
    ));
}

#[test]
fn a_source_with_an_open_intent_is_skipped() {
    let view = [member("a", 1, 6000), member("b", 1, 2000)];
    let scan = [single("k", 1000, &id("a")).with_intent_open(true)];
    let balance = plan(&view, &scan, &BalancePolicy::default());

    assert!(balance.moves.is_empty());
    assert!(skipped_contains(
        &balance,
        &SkipReason::IntentOpen {
            key: "k".to_owned()
        }
    ));
}

#[test]
fn an_offline_source_is_skipped() {
    let mut offline = member("a", 1, 6000);
    offline.health = MemberHealth::Offline;
    let view = [offline, member("b", 1, 2000)];
    let scan = [single("k", 1000, &id("a"))];
    let balance = plan(&view, &scan, &BalancePolicy::default());

    assert!(balance.moves.is_empty());
    assert!(skipped_contains(
        &balance,
        &SkipReason::SourceOffline {
            member: id("a"),
            key: "k".to_owned()
        }
    ));
}

#[test]
fn a_destination_that_cannot_take_the_size_is_skipped() {
    let mut small = member("b", 1, 2000);
    small.max_object_bytes = 500; // the object is 1000 bytes
    let view = [member("a", 1, 6000), small];
    let scan = [single("k", 1000, &id("a"))];
    let balance = plan(&view, &scan, &BalancePolicy::default());

    assert!(balance.moves.is_empty());
    assert!(skipped_contains(
        &balance,
        &SkipReason::TooBigForDestination {
            key: "k".to_owned(),
            member: id("b"),
            bytes: 1000,
            available: 500,
        }
    ));
}

#[test]
fn a_destination_that_is_not_write_eligible_is_skipped() {
    let mut draining = member("b", 1, 2000);
    draining.lifecycle = MemberLifecycle::Draining; // takes no new copies
    let view = [member("a", 1, 6000), draining];
    let scan = [single("k", 1000, &id("a"))];
    let balance = plan(&view, &scan, &BalancePolicy::default());

    assert!(balance.moves.is_empty());
    assert!(skipped_contains(
        &balance,
        &SkipReason::DestinationNotWritable {
            key: "k".to_owned(),
            member: id("b"),
        }
    ));
}

#[test]
fn below_copy_expectation_is_left_to_repair() {
    // two copies expected, one present
    let view = [member("a", 1, 6000), member("b", 1, 2000)];
    let scan = [
        ScannedObject::new("k", 1000, 1, 2).with_location(ScannedLocation::new(
            id("a"),
            "phys/k",
            LocationState::Present,
        )),
    ];
    let balance = plan(&view, &scan, &BalancePolicy::default());

    assert!(balance.moves.is_empty());
    assert!(skipped_contains(
        &balance,
        &SkipReason::BelowCopyExpectation {
            key: "k".to_owned(),
            present: 1,
            expected: 2,
        }
    ));
}

#[test]
fn a_redundant_copy_is_dropped_not_moved() {
    // a and b both hold a verified copy; the policy wants one, so a's copy is
    // redundant and dropping it costs no egress.
    let view = [member("a", 1, 6000), member("b", 1, 2000)];
    let both = ScannedObject::new("k", 1000, 1, 1)
        .with_location(
            ScannedLocation::new(id("a"), "phys/k", LocationState::Present).with_verified(Some(1)),
        )
        .with_location(
            ScannedLocation::new(id("b"), "phys/k-b", LocationState::Present)
                .with_verified(Some(1)),
        );
    let scan = [both];
    let balance = plan(&view, &scan, &BalancePolicy::default());

    assert_eq!(balance.drops.len(), 1);
    let drop = &balance.drops[0];
    assert_eq!(drop.member, id("a"));
    assert_eq!(drop.bytes, 1000);
    assert!(balance.moves.is_empty(), "a drop moves no bytes");
    assert_eq!(balance.moved_bytes, 0);
    assert_eq!(balance.dropped_bytes, 1000);
    assert!(balance.spread_after < balance.spread_before);
}

#[test]
fn two_redundant_copies_are_never_both_dropped() {
    // one object, two verified copies, on two different over-full members; the
    // policy wants exactly one copy, so at most one of the two may be dropped
    let view = [
        member("a", 1, 3000),
        member("b", 1, 3000),
        member("c", 1, 0),
    ];
    let object = ScannedObject::new("k", 1000, 1, 1)
        .with_location(
            ScannedLocation::new(id("a"), "phys/ka", LocationState::Present).with_verified(Some(1)),
        )
        .with_location(
            ScannedLocation::new(id("b"), "phys/kb", LocationState::Present).with_verified(Some(1)),
        );
    let balance = plan(&view, &[object], &BalancePolicy::default());

    assert_eq!(
        balance.drops.len(),
        1,
        "dropping both copies would leave the object with no copy at all"
    );
}

#[test]
fn the_same_inputs_give_the_same_plan() {
    let view = [
        member("a", 1, 6000),
        member("b", 1, 2000),
        member("c", 1, 1000),
    ];
    let scan = [
        single("k1", 1000, &id("a")),
        single("k2", 500, &id("a")),
        single("k3", 750, &id("a")),
    ];
    let first = plan(&view, &scan, &BalancePolicy::default());
    let second = plan(&view, &scan, &BalancePolicy::default());
    assert_eq!(first, second, "planning must be deterministic");

    // and a reordered view/scan must agree too
    let reordered_view = [
        member("c", 1, 1000),
        member("a", 1, 6000),
        member("b", 1, 2000),
    ];
    let reordered_scan = [
        single("k3", 750, &id("a")),
        single("k1", 1000, &id("a")),
        single("k2", 500, &id("a")),
    ];
    let reordered = plan(&reordered_view, &reordered_scan, &BalancePolicy::default());
    assert_eq!(first.moves, reordered.moves);
    assert_eq!(first.projected, reordered.projected);
}

#[test]
fn a_dry_run_plans_but_acquires_nothing() {
    let view = [member("a", 1, 6000), member("b", 1, 2000)];
    let scan = [single("k1", 1000, &id("a"))];

    let real = plan(&view, &scan, &BalancePolicy::default());
    let dry = plan(
        &view,
        &scan,
        &BalancePolicy {
            dry_run: true,
            ..BalancePolicy::default()
        },
    );

    // the plan is identical; only the flag differs
    assert_eq!(real.moves, dry.moves);
    assert_eq!(real.projected, dry.projected);
    assert!(!real.dry_run);
    assert!(dry.dry_run);

    // a throttle the caller built for the run is untouched by planning at all
    let throttle = Throttle::new(ThrottleConfig::new(4, 1_000_000).with_max_ops(10)).unwrap();
    assert_eq!(throttle.available_permits(), 4);
    assert_eq!(throttle.remaining_ops(), Some(10));
}

#[test]
fn a_duplicate_member_is_refused() {
    let view = [member("a", 1, 1000), member("a", 1, 1000)];
    let err = plan_balance(
        &CapacityView::new(view.to_vec()),
        &LocationScan::new(),
        &BalancePolicy::default(),
    )
    .unwrap_err();
    assert!(matches!(
        err,
        s3drive_rebalancer::RebalanceError::DuplicateMember { .. }
    ));
}

#[test]
fn a_location_on_an_unknown_member_is_refused() {
    let view = [member("a", 1, 1000)];
    let scan = [single("k", 100, &id("ghost"))];
    let err = plan_balance(
        &CapacityView::new(view.to_vec()),
        &LocationScan {
            objects: scan.to_vec(),
        },
        &BalancePolicy::default(),
    )
    .unwrap_err();
    assert!(matches!(
        err,
        s3drive_rebalancer::RebalanceError::UnknownMember { .. }
    ));
}
