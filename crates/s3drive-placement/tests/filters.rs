//! The hard filters through the trait: every one is named in the refusal, the counts
//! come out of the same pass, and the sizes that break arithmetic do not break it.
//!
//! A refusal has to be actionable, so the interesting assertion is not "it
//! failed" but "it failed and said which members were offline, which were full
//! and which would have ignored the condition".

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::{candidate, engine, id, key, request};
use s3drive_pool::{
    ConditionalWriteSupport, Filter, FilterMask, MemberHealth, MemberId, MemberLifecycle,
    Placement, PlacementCandidate, PlacementError, PlacementReason, PlacementRequest, Strategy,
};

fn refusal(error: PlacementError) -> (FilterMask, u16) {
    match error {
        PlacementError::NoCandidate { reason, considered } => (reason, considered),
        other => panic!("expected NoCandidate, got {other:?}"),
    }
}

#[test]
fn a_refusal_names_the_filter_and_the_count() {
    let mut offline = candidate("aaa", 10_000);
    offline.health = MemberHealth::Offline;
    let mut read_only = candidate("bbb", 10_000);
    read_only.health = MemberHealth::ReadOnly;
    let mut full = candidate("ccc", 10_000);
    full.health = MemberHealth::Full;
    let members = [offline, read_only, full];
    let key = key("objects/018f");

    let error = engine(Strategy::Balanced)
        .choose(&request(&key, 10), &members)
        .expect_err("nothing here takes a write");
    let (reason, considered) = refusal(error);
    assert_eq!(reason, FilterMask::of(Filter::Health));
    assert_eq!(considered, 3);

    let (report, survivors) = s3drive_placement::apply_filters(&request(&key, 10), None, &members);
    assert!(survivors.is_empty());
    assert_eq!(report.count(Filter::Health), 3);
    assert_eq!(
        report.to_string(),
        "3 member(s) considered: health 3",
        "the message a human reads"
    );
}

#[test]
fn a_lifecycle_on_its_way_out_takes_no_new_objects() {
    let key = key("objects/018f");
    for (lifecycle, keeps) in [
        (MemberLifecycle::Attached, true),
        (MemberLifecycle::Draining, false),
        (MemberLifecycle::Migrating, false),
        (MemberLifecycle::Verifying, false),
        (MemberLifecycle::Detached, false),
    ] {
        let mut member = candidate("aaa", 10_000);
        member.lifecycle = lifecycle;
        let members = [member];
        let decision = engine(Strategy::Balanced).choose(&request(&key, 10), &members);
        if keeps {
            assert_eq!(decision.expect("attached takes it").member.as_str(), "aaa");
        } else {
            let refused = decision.expect_err("a member on its way out takes nothing");
            let (reason, _) = refusal(refused);
            assert_eq!(reason, FilterMask::of(Filter::Lifecycle), "{lifecycle}");
        }
    }
}

#[test]
fn no_room_and_too_big_are_two_different_refusals() {
    let key = key("objects/018f");
    // free, ceiling, size -> the filter that must name it
    let cases = [
        (100u64, u64::MAX, 500u64, Some(Filter::Capacity)),
        (10_000, 400, 500, Some(Filter::ObjectSize)),
        (100, 400, 500, Some(Filter::Capacity)), // both, reported as both
        (10_000, u64::MAX, 500, None),
    ];
    for (free, ceiling, size, expected) in cases {
        let mut member = candidate("aaa", free);
        member.max_object_bytes = ceiling;
        let members = [member];
        let decision = engine(Strategy::Balanced).choose(&request(&key, size), &members);
        match expected {
            None => assert!(
                decision.is_ok(),
                "free {free} ceiling {ceiling} size {size}"
            ),
            Some(filter) => {
                let error = decision.expect_err("this one must be refused");
                let (reason, _) = refusal(error);
                assert!(reason.contains(filter), "{reason}");
            }
        }
    }
}

#[test]
fn a_member_without_a_confirmed_condition_is_refused_only_when_one_is_needed() {
    let key = key("objects/018f");
    for support in [
        ConditionalWriteSupport::Confirmed,
        ConditionalWriteSupport::Unavailable,
        ConditionalWriteSupport::Unknown,
    ] {
        for (required, allowed) in [(true, support.is_confirmed()), (false, true)] {
            let mut member = candidate("aaa", 10_000);
            member.conditional_writes = support;
            let members = [member];
            let request = PlacementRequest {
                require_condition: required,
                ..request(&key, 10)
            };
            let decision = engine(Strategy::Balanced).choose(&request, &members);
            if allowed {
                assert!(decision.is_ok(), "{support:?} required {required}");
            } else {
                let (reason, _) = refusal(decision.expect_err("an unconfirmed condition"));
                assert_eq!(reason, FilterMask::of(Filter::Condition));
            }
        }
    }
}

#[test]
fn a_member_that_already_holds_a_copy_is_left_out_by_domain() {
    let key = key("objects/018f");
    let members = [candidate("aaa", 10_000), candidate("bbb", 10_000)];
    let request = PlacementRequest {
        reason: PlacementReason::Replica,
        copies: 2,
        domain: s3drive_pool::DomainScope::Provider,
        exclude: vec![id("aaa")],
        ..request(&key, 10)
    };
    let decision = engine(Strategy::Balanced)
        .choose(&request, &members)
        .expect("bbb is free");
    assert_eq!(decision.member.as_str(), "bbb");
    assert_eq!(decision.candidates, 1);
    let (report, _) = s3drive_placement::apply_filters(&request, None, &members);
    assert_eq!(report.count(Filter::Domain), 1);
    // The crate never compares domains itself: `exclude` is the caller's list of
    // members that already hold a copy, already resolved against the pool's
    // failure-domain label.
}

#[test]
fn an_affinity_rule_whose_member_cannot_take_the_object_does_not_fall_through() {
    // The rule names `bbb`, and `bbb` is offline. Every other member fails on
    // affinity, so the mask says both things: "bbb is offline" and "the rest are
    // not the member this directory lives on". Silently placing on `aaa` would
    // move a directory the operator pinned.
    let policy = s3drive_pool::PlacementPolicy {
        default_strategy: Strategy::Balanced,
        spread: s3drive_pool::SpreadAxis::Capacity,
        rules: vec![s3drive_pool::PathRule::affinity("archive/", id("bbb"))],
    };
    let engine = s3drive_placement::PlacementEngine::new(policy).expect("a valid rule table");
    let mut offline = candidate("bbb", 10_000);
    offline.health = MemberHealth::Offline;
    let members = [candidate("aaa", 10_000), offline, candidate("ccc", 10_000)];
    let key = key("objects/018f");
    let request = request(&key, 10).with_path("archive/2024/a.zip");

    let (reason, considered) = refusal(engine.choose(&request, &members).expect_err("bbb is down"));
    assert!(reason.contains(Filter::Health), "{reason}");
    assert!(reason.contains(Filter::Affinity), "{reason}");
    assert_eq!(considered, 3);

    let (report, _) = s3drive_placement::apply_filters(&request, Some(&id("bbb")), &members);
    assert_eq!(report.count(Filter::Health), 1);
    assert_eq!(report.count(Filter::Affinity), 2);
}

#[test]
fn an_affinity_rule_naming_nobody_in_the_list_is_a_refusal_not_a_fallback() {
    let policy = s3drive_pool::PlacementPolicy {
        default_strategy: Strategy::Balanced,
        spread: s3drive_pool::SpreadAxis::Capacity,
        rules: vec![s3drive_pool::PathRule::affinity("archive/", id("gone"))],
    };
    let engine = s3drive_placement::PlacementEngine::new(policy).expect("a valid rule table");
    let members = [candidate("aaa", 10_000)];
    let key = key("objects/018f");
    let request = request(&key, 10).with_path("archive/2024/a.zip");
    let (reason, considered) =
        refusal(engine.choose(&request, &members).expect_err("nobody named"));
    assert_eq!(reason, FilterMask::of(Filter::Affinity));
    assert_eq!(considered, 1);
}

#[test]
fn an_empty_pool_is_a_refusal_with_no_filter_named() {
    let key = key("objects/018f");
    let (reason, considered) = refusal(
        engine(Strategy::Balanced)
            .choose(&request(&key, 10), &[])
            .expect_err("no members"),
    );
    assert!(reason.is_empty(), "the mask is empty and says so");
    assert_eq!(considered, 0);
}

#[test]
fn u64_max_sizes_do_not_overflow_anything() {
    // The largest object the type can describe, on the emptiest member the type
    // can describe. Nothing here may wrap: a wrapped free figure would report a
    // full member as empty.
    let mut everything = candidate("aaa", u64::MAX);
    everything.max_object_bytes = u64::MAX;
    let mut smaller = candidate("bbb", u64::MAX);
    smaller.max_object_bytes = u64::MAX - 1;
    let members = [everything, smaller];
    let key = key("objects/018f");
    let request = PlacementRequest::new_object(&key, u64::MAX);

    let decision = engine(Strategy::Balanced)
        .choose(&request, &members)
        .expect("aaa declares the ceiling it needs");
    assert_eq!(decision.member.as_str(), "aaa");

    let (report, survivors) = s3drive_placement::apply_filters(&request, None, &members);
    assert_eq!(survivors.len(), 1);
    assert_eq!(report.count(Filter::ObjectSize), 1);
    assert_eq!(report.count(Filter::Capacity), 0);
}

#[test]
fn an_absurd_candidate_count_does_not_panic() {
    // `considered` is a u16 in the pool's error and decision; a caller with more
    // than 65 535 candidates gets a saturated count, not a panic.
    let key = key("objects/018f");
    let members: Vec<PlacementCandidate> = (0..70_000u32)
        .map(|index| candidate(&format!("m{index:05}"), 10))
        .collect();
    let decision = engine(Strategy::Balanced)
        .choose(&request(&key, 10), &members)
        .expect("someone has room");
    assert_eq!(decision.considered, u16::MAX);
    assert_eq!(decision.candidates, u16::MAX);
    assert!(MemberId::new(decision.member.as_str()).is_ok());
}
