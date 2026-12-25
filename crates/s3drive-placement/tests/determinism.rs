//! Determinism: the same inputs give the same member, a shuffled candidate list
//! gives the same member, and the spread is a hash rather than a die.
//!
//! This is the property the whole crate exists for. A placement that moved between
//! two attempts would break a retried write; one that moved between two hosts
//! would make the CLI and the mounted volume disagree about where a file lives.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::{candidate, engine, four, id, key, request};
use s3drive_pool::{Placement, PlacementCandidate, PlacementPolicy, SpreadAxis, Strategy};

#[test]
fn the_same_input_twice_is_the_same_decision() {
    let members = four();
    let key = key("objects/018f");
    for strategy in [
        Strategy::Balanced,
        Strategy::Weighted,
        Strategy::LeastUsed,
        Strategy::RoundRobin,
        Strategy::CostAware,
        Strategy::LatencyAware,
    ] {
        let engine = engine(strategy);
        let first = engine
            .choose(&request(&key, 10), &members)
            .expect("a member fits");
        let second = engine
            .choose(&request(&key, 10), &members)
            .expect("a member fits");
        assert_eq!(first, second, "{strategy} is not reproducible");
    }
}

#[test]
fn a_shuffled_candidate_list_picks_the_same_member() {
    let members = four();
    let key = key("objects/018f");
    for strategy in [
        Strategy::Balanced,
        Strategy::Weighted,
        Strategy::LeastUsed,
        Strategy::RoundRobin,
        Strategy::CostAware,
        Strategy::LatencyAware,
    ] {
        let engine = engine(strategy);
        let expected = engine
            .choose(&request(&key, 10), &members)
            .expect("a member fits");
        let mut reversed = members.clone();
        reversed.reverse();
        let mut rotated = members.clone();
        rotated.rotate_left(2);
        for order in [reversed, rotated] {
            let decision = engine
                .choose(&request(&key, 10), &order)
                .expect("a member fits");
            assert_eq!(decision.member, expected.member, "{strategy}");
            assert_eq!(decision.candidates, expected.candidates, "{strategy}");
        }
    }
}

#[test]
fn a_member_with_no_room_left_is_not_reached_by_the_spread() {
    // The hash picks a *slot*, not a member: a member the capacity filter removed
    // cannot be in the walk at all, so spreading cannot smuggle the object onto
    // the full member.
    let mut members = four();
    members[1].free = 0; // `bbb`, the one balanced would otherwise pick
    let key = key("objects/018f");
    let decision = engine(Strategy::RoundRobin)
        .choose(&request(&key, 10), &members)
        .expect("three members have room");
    assert_ne!(decision.member.as_str(), "bbb");
}

#[test]
fn different_keys_spread_over_the_members() {
    // A hundred keys against four identical members: every member has to take
    // some of them, or "balanced" is really "always the first id".
    let members: Vec<PlacementCandidate> = ["aaa", "bbb", "ccc", "ddd"]
        .into_iter()
        .map(|name| candidate(name, 1_000))
        .collect();
    let engine = engine(Strategy::Balanced);
    let mut seen = std::collections::BTreeMap::new();
    for index in 0..200 {
        let key = key(&format!("objects/{index:03}"));
        let decision = engine
            .choose(&request(&key, 10), &members)
            .expect("a member fits");
        *seen.entry(decision.member.as_str().to_owned()).or_insert(0) += 1;
    }
    assert_eq!(seen.len(), 4, "{seen:?}");
    for (member, count) in &seen {
        assert!(
            (20..80).contains(count),
            "{member} took {count} of 200 keys: the jitter is not spreading"
        );
    }
}

#[test]
fn the_jitter_never_outvotes_one_byte_of_headroom() {
    // One millionth of the fattest member is 600 score units on `balanced`, and
    // the jitter is at most 128: a member with one more free byte than the others
    // wins every key, in every order.
    let mut fat = candidate("zzz", 1_000_000_001);
    fat.latency_ema_micros = Some(1_000);
    let mut thin = candidate("aaa", 1_000_000_000);
    thin.latency_ema_micros = Some(1_000);
    let members = [thin, fat];
    let engine = engine(Strategy::Balanced);
    for index in 0..200 {
        let key = key(&format!("objects/{index:03}"));
        let decision = engine
            .choose(&request(&key, 10), &members)
            .expect("a member fits");
        assert_eq!(decision.member.as_str(), "zzz", "key {index}");
    }
}

#[test]
fn the_epoch_is_part_of_the_spread() {
    // A pool whose membership changed has a new epoch, and a decision taken under
    // it may legitimately land elsewhere — that is why the epoch is an input and
    // not a hidden counter.
    let members = four();
    let policy = PlacementPolicy {
        default_strategy: Strategy::RoundRobin,
        spread: SpreadAxis::Count,
        rules: Vec::new(),
    };
    let before = s3drive_placement::PlacementEngine::new(policy)
        .expect("a policy")
        .with_epoch(1);
    let after = s3drive_placement::PlacementEngine::new(before.policy().clone())
        .expect("a policy")
        .with_epoch(2);
    let mut moved = 0;
    for index in 0..64 {
        let key = key(&format!("objects/{index:03}"));
        let request = request(&key, 10).with_strategy(Strategy::RoundRobin);
        let first = before.choose(&request, &members).expect("a member fits");
        let second = after.choose(&request, &members).expect("a member fits");
        if first.member != second.member {
            moved += 1;
        }
    }
    assert!(moved > 0, "the epoch never reached the hash");
    assert!(
        moved < 64,
        "the epoch replaced the key instead of salting it"
    );
}

#[test]
fn the_spread_hash_is_a_pinned_function_of_its_bytes() {
    // The bytes are the promise between hosts: if the hash, the separator or the
    // little-endian epoch ever changed, two versions of the pool would disagree
    // about where a key goes while both claiming to be deterministic.
    let pinned = [
        (("objects/018f", 0u64, None), 16_413_131_542_543_891_956u64),
        (("objects/018f", 1, None), 12_493_352_275_386_086_199),
        (("objects/018f", 0, Some("aaa")), 4_754_582_909_127_538_551),
        (("", 0, None), 863_298_471_757_748_488),
    ];
    for ((key, epoch, member), expected) in pinned {
        assert_eq!(
            s3drive_placement::spread_hash(key, epoch, member),
            expected,
            "({key:?}, {epoch}, {member:?})"
        );
    }
}

#[test]
fn an_overwrite_goes_back_to_the_member_that_holds_the_object() {
    // §5.6: placement chooses for a new key and for a replica. An overwrite whose
    // member list names one holder is answered with that holder and no scoring.
    let mut primary = candidate("ccc", 10);
    primary.current_copies = 1;
    let members = [candidate("aaa", 900), primary, candidate("bbb", 500)];
    let key = key("objects/018f");
    let overwrite = s3drive_pool::PlacementRequest {
        reason: s3drive_pool::PlacementReason::Overwrite,
        ..request(&key, 10)
    };
    let decision = engine(Strategy::Balanced)
        .choose(&overwrite, &members)
        .expect("ccc holds it");
    assert_eq!(decision.member.as_str(), "ccc");
    assert_eq!(decision.strategy, Strategy::Affinity);
    assert_eq!(decision.candidates, 1);
    assert_eq!(decision.considered, 3);
}

#[test]
fn an_overwrite_between_two_holders_is_refused_rather_than_guessed() {
    // The store knows which copy is primary; this crate does not. Guessing would
    // fork the file, so it refuses with the empty mask the pool crate documents
    // as "a caller bug, not a full pool".
    let mut first = candidate("aaa", 10);
    first.current_copies = 1;
    let mut second = candidate("bbb", 10);
    second.current_copies = 1;
    let members = [first, second];
    let key = key("objects/018f");
    let overwrite = s3drive_pool::PlacementRequest {
        reason: s3drive_pool::PlacementReason::Overwrite,
        ..request(&key, 10)
    };
    let error = engine(Strategy::Balanced)
        .choose(&overwrite, &members)
        .expect_err("two holders");
    match error {
        s3drive_pool::PlacementError::NoCandidate { reason, considered } => {
            assert!(reason.is_empty(), "{reason}");
            assert_eq!(considered, 2);
        }
        other => panic!("expected NoCandidate, got {other:?}"),
    }

    // and an overwrite of an object nobody holds is the same caller bug
    let members = [candidate("aaa", 10), candidate("bbb", 10)];
    let error = engine(Strategy::Balanced)
        .choose(&overwrite, &members)
        .expect_err("no holder at all");
    assert!(matches!(
        error,
        s3drive_pool::PlacementError::NoCandidate { .. }
    ));
}

#[test]
fn an_affinity_target_that_is_offline_never_falls_through_to_another_member() {
    // Pinned in the rules test as a mask; here as a property: no strategy, no
    // seed and no order makes the engine place `archive/` anywhere else.
    let policy = PlacementPolicy {
        default_strategy: Strategy::Balanced,
        spread: SpreadAxis::Capacity,
        rules: vec![s3drive_pool::PathRule::affinity("archive/", id("ddd"))],
    };
    let engine = s3drive_placement::PlacementEngine::new(policy).expect("a valid rule");
    let mut members = four();
    for member in &mut members {
        if member.id.as_str() == "ddd" {
            member.health = s3drive_pool::MemberHealth::Offline;
        }
    }
    let key = key("objects/018f");
    for index in 0..32 {
        let path = format!("archive/{index:02}/a.zip");
        let request = request(&key, 10).with_path(&path);
        assert!(engine.choose(&request, &members).is_err(), "{path}");
    }
}
