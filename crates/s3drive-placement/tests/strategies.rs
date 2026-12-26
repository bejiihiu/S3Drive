//! One test per strategy, each asserting the promise it makes.
//!
//! Every expected member is worked out here by hand from the fixture in `common`,
//! so the numbers in the comments are the arithmetic the crate is supposed to do.
//! Norms are millionths: the fattest member (`bbb`, 900 free) is 1 000 000.
//!
//! ```text
//! free_norm   aaa 111 111   bbb 1 000 000   ccc 555 555   ddd 777 777
//! speed_norm  aaa 500 000*  bbb   500 000   ccc 1 000 000  ddd 250 000
//! weight_norm aaa 200 000   bbb   200 000   ccc   400 000  ddd 200 000   (1+1+2+1 = 5)
//! median      `aaa` was never measured, so it takes the median of 1000/2000/4000 = 2000
//! ```

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::{candidate, chunk_id, engine, four, id, request};
use s3drive_pool::{
    PieceCandidate, PiecePlacementRequest, PlacementError, PlacementPolicy, Strategy,
};

/// A piece request that carries the strategy, which is what a caller that resolved
/// the policy itself passes (`PiecePlacementRequest::strategy` is "already
/// resolved from the policy", so the request is the answer for a request with no
/// path).
fn wanting<'a>(chunk: &'a str, size: u64, strategy: Strategy) -> PiecePlacementRequest<'a> {
    request(chunk, size).with_strategy(strategy)
}

#[test]
fn balanced_spreads_by_free_space_and_avoids_the_slow_member() {
    // 600*free + 250*(1-free) + 150*speed, and jitter <= 127 which is worth less
    // than one unit of any norm:
    //   aaa  66 666 600 + 222 222 250 +  75 000 000 = 363 888 850
    //   bbb         600 000 000 +  0 +  75 000 000 = 675 000 000   <- winner
    //   ccc        333 333 000 + 111 111 250 + 150 000 000 = 594 444 250
    //   ddd        466 666 200 +  55 555 750 +  37 500 000 = 559 721 950
    let members = four();
    let chunk = chunk_id(1);
    let decision = engine(Strategy::Balanced)
        .choose_piece(&wanting(&chunk, 10, Strategy::Balanced), &members)
        .expect("a member fits");
    assert_eq!(decision.member.as_str(), "bbb");
    assert_eq!(decision.strategy, Strategy::Balanced);
    assert_eq!(decision.candidates, 4);
    assert_eq!(decision.considered, 4);
}

#[test]
fn weighted_lets_a_weight_of_two_carry_the_bytes() {
    // 700*free*weight_norm + 300*speed:
    //   aaa  15 555 400 + 150 000 000 = 165 555 400
    //   bbb 140 000 000 + 150 000 000 = 290 000 000
    //   ccc 155 555 400 + 300 000 000 = 455 555 400   <- winner
    //   ddd 108 888 500 +  75 000 000 = 183 888 500
    let members = four();
    let chunk = chunk_id(1);
    let decision = engine(Strategy::Weighted)
        .choose_piece(&wanting(&chunk, 10, Strategy::Weighted), &members)
        .expect("a member fits");
    assert_eq!(
        decision.member.as_str(),
        "ccc",
        "weight 2 beats twice the headroom"
    );
}

#[test]
fn least_used_sends_new_bytes_to_the_most_headroom_proportionally() {
    // 900*free + 100*headroom_share, and the pool holds 100+900+500+700 = 2200:
    //   aaa  99 999 900 +  4 545 400 = 104 545 300
    //   bbb 900 000 000 + 40 909 000 = 940 909 000   <- winner
    //   ccc 499 999 500 + 22 727 200 = 522 726 700
    //   ddd 699 999 300 + 31 818 100 = 731 817 400
    let members = four();
    let chunk = chunk_id(1);
    let decision = engine(Strategy::LeastUsed)
        .choose_piece(&wanting(&chunk, 10, Strategy::LeastUsed), &members)
        .expect("a member fits");
    assert_eq!(decision.member.as_str(), "bbb");
}

#[test]
fn cost_aware_buys_the_cheapest_stated_price() {
    // 800*(1-cost_norm) + 200*free; the priciest stated price is 50 000:
    //   aaa  skipped: it states no price
    //   bbb 320 000 000 + 200 000 000 = 520 000 000
    //   ccc 640 000 000 + 111 111 000 = 751 111 000   <- winner
    //   ddd         0 + 155 555 400 = 155 555 400
    let members = four();
    let chunk = chunk_id(1);
    let decision = engine(Strategy::CostAware)
        .choose_piece(&wanting(&chunk, 10, Strategy::CostAware), &members)
        .expect("three members state a price");
    assert_eq!(decision.member.as_str(), "ccc");
    assert_eq!(
        decision.candidates, 3,
        "the priced members only: `aaa` was skipped, not scored"
    );
    assert_eq!(decision.considered, 4);
}

#[test]
fn cost_aware_refuses_to_invent_a_price() {
    let members: Vec<_> = ["aaa", "bbb", "ccc"]
        .into_iter()
        .map(|name| candidate(name, 1_000))
        .collect();
    let chunk = chunk_id(1);
    let error = engine(Strategy::CostAware)
        .choose_piece(&wanting(&chunk, 10, Strategy::CostAware), &members)
        .expect_err("nobody stated a price");
    assert_eq!(
        error,
        PlacementError::CostDataMissing(id("aaa")),
        "the lowest id is named, so the answer does not depend on list order"
    );
}

#[test]
fn a_member_with_a_price_is_skipped_while_another_one_still_has_one() {
    // `aaa` states no price and `bbb` does: `cost-aware` places on `bbb` rather
    // than refusing, because one priced member is enough to compare.
    let mut priced = candidate("bbb", 10);
    priced.cost_micros_per_gib_month = Some(7);
    let members = [candidate("aaa", 1_000_000), priced];
    let chunk = chunk_id(1);
    let decision = engine(Strategy::CostAware)
        .choose_piece(&wanting(&chunk, 10, Strategy::CostAware), &members)
        .expect("bbb states a price");
    assert_eq!(decision.member.as_str(), "bbb");
    assert_eq!(decision.candidates, 1);
}

#[test]
fn latency_aware_takes_the_fastest_measured_member() {
    // 800*speed + 200*free:
    //   aaa 400 000 000 +  22 222 200 = 422 222 200
    //   bbb 400 000 000 + 200 000 000 = 600 000 000
    //   ccc 800 000 000 + 111 111 000 = 911 111 000   <- winner
    //   ddd 200 000 000 + 155 555 400 = 355 555 400
    let members = four();
    let chunk = chunk_id(1);
    let decision = engine(Strategy::LatencyAware)
        .choose_piece(&wanting(&chunk, 10, Strategy::LatencyAware), &members)
        .expect("a member fits");
    assert_eq!(decision.member.as_str(), "ccc");
}

#[test]
fn latency_aware_without_a_single_measurement_falls_back_to_the_documented_order() {
    // Nobody was measured, so no member is "fast": the speed term is equal for
    // all four and the tie-break decides — more free space first, which is `bbb`.
    let members: Vec<PieceCandidate> = [("aaa", 100), ("bbb", 900), ("ccc", 500), ("ddd", 700)]
        .into_iter()
        .map(|(name, free)| candidate(name, free))
        .collect();
    let chunk = chunk_id(1);
    let decision = engine(Strategy::LatencyAware)
        .choose_piece(&wanting(&chunk, 10, Strategy::LatencyAware), &members)
        .expect("a member fits");
    assert_eq!(decision.member.as_str(), "bbb");
}

#[test]
fn an_unmeasured_member_is_neutral_and_never_guessed_fast() {
    // Two members with the same headroom. `aaa` was never measured, `bbb` took
    // 5000 µs. The median of the only sample is 5000, so both score the same
    // speed and the tie-break puts the member nobody timed last: `bbb` wins.
    // Guessing "an unmeasured member is fast" would hand it the decision instead.
    let mut slow = candidate("bbb", 1_000);
    slow.latency_ema_micros = Some(5_000);
    let members = [candidate("aaa", 1_000), slow];
    let chunk = chunk_id(1);
    let decision = engine(Strategy::LatencyAware)
        .choose_piece(&wanting(&chunk, 10, Strategy::LatencyAware), &members)
        .expect("a member fits");
    assert_eq!(decision.member.as_str(), "bbb");
    assert_eq!(decision.candidates, 2, "and it was not dropped either");
}

#[test]
fn affinity_places_on_the_member_the_rule_names() {
    let policy = PlacementPolicy {
        default_strategy: Strategy::Balanced,
        spread: s3drive_pool::SpreadAxis::Capacity,
        rules: vec![s3drive_pool::PathRule::affinity("archive/", id("ddd"))],
    };
    let engine = s3drive_placement::PlacementEngine::new(policy).expect("a valid rule table");
    let members = four();
    let chunk = chunk_id(1);
    let request = request(&chunk, 10).with_path("archive/2024/report.zip");
    let decision = engine
        .choose_piece(&request, &members)
        .expect("ddd is healthy");
    assert_eq!(decision.member.as_str(), "ddd");
    assert_eq!(decision.strategy, Strategy::Affinity);
    assert_eq!(decision.rule, s3drive_pool::RuleRef::Rule(0));
    assert_eq!(decision.candidates, 1, "only the named member survives");
}

#[test]
fn round_robin_rotates_over_the_bands_of_the_cumulative_weights() {
    // Capacity is the default spread axis, so the bands are the free bytes in
    // member-id order: aaa 0..100, bbb 100..1000, ccc 1000..1500, ddd 1500..2200.
    // The slot is `blake3(chunk_key || epoch) % 2200`; the test recomputes the band
    // allocation itself instead of calling the crate's walk.
    let members = four();
    let engine = engine(Strategy::RoundRobin);
    let bands = [("aaa", 100u64), ("bbb", 900), ("ccc", 500), ("ddd", 700)];
    let total: u64 = bands.iter().map(|(_, weight)| weight).sum();
    let mut seen: Vec<&str> = Vec::new();

    for index in 0..500u64 {
        let chunk = chunk_id(index + 1);
        let request = wanting(&chunk, 10, Strategy::RoundRobin);
        let piece_key = request.piece_key().unwrap();
        let decision = engine
            .choose_piece(&request, &members)
            .expect("a member fits");
        let mut slot = s3drive_placement::spread_hash(piece_key.as_str(), 0, None) % total;
        let expected = bands
            .iter()
            .find_map(|(name, weight)| {
                if slot < *weight {
                    Some(*name)
                } else {
                    slot -= weight;
                    None
                }
            })
            .expect("a slot is always inside the weights");
        assert_eq!(
            decision.member.as_str(),
            expected,
            "chunk {}",
            piece_key.as_str()
        );
        assert_eq!(decision.strategy, Strategy::RoundRobin);
        if !seen.contains(&expected) {
            seen.push(expected);
        }
    }
    assert_eq!(seen.len(), 4, "no member is starved: {seen:?}");
}

#[test]
fn round_robin_with_the_count_axis_ignores_how_full_a_member_is() {
    let policy = PlacementPolicy {
        default_strategy: Strategy::RoundRobin,
        spread: s3drive_pool::SpreadAxis::Count,
        rules: Vec::new(),
    };
    let engine = s3drive_placement::PlacementEngine::new(policy).expect("a valid policy");
    let members = four();
    let mut counts = std::collections::BTreeMap::new();
    for index in 0..1_000u64 {
        let chunk = chunk_id(index + 1);
        let decision = engine
            .choose_piece(&wanting(&chunk, 10, Strategy::RoundRobin), &members)
            .expect("a member fits");
        *counts
            .entry(decision.member.as_str().to_owned())
            .or_insert(0) += 1;
    }
    assert_eq!(counts.len(), 4, "{counts:?}");
    for (member, count) in &counts {
        assert!(
            (150..350).contains(count),
            "{member} took {count} of 1000 chunks, which is not an even rotation"
        );
    }
}

#[test]
fn the_golden_balanced_decision_does_not_move_when_the_list_is_shuffled() {
    // Determinism over a permutation: the same four members in four different
    // orders, the same chunk, the same winner.
    let members = four();
    let chunk = chunk_id(1);
    let engine = engine(Strategy::Balanced);
    let expected = engine
        .choose_piece(&wanting(&chunk, 10, Strategy::Balanced), &members)
        .expect("a member fits")
        .member;

    let mut orders: Vec<Vec<_>> = Vec::new();
    for shift in 0..members.len() {
        let mut order = members.clone();
        order.rotate_left(shift);
        orders.push(order);
    }
    orders.push(members.iter().rev().cloned().collect());
    for order in orders {
        let decision = engine
            .choose_piece(&wanting(&chunk, 10, Strategy::Balanced), &order)
            .expect("a member fits");
        assert_eq!(decision.member, expected, "the tie-break is total");
    }
}

#[test]
fn a_request_with_no_size_still_lands_somewhere() {
    // `size = 0` is "not known yet", not an empty piece: it passes every filter
    // and cannot overflow the capacity arithmetic.
    let members = four();
    let chunk = chunk_id(1);
    let decision = engine(Strategy::Balanced)
        .choose_piece(&wanting(&chunk, 0, Strategy::Balanced), &members)
        .expect("a member fits");
    assert_eq!(decision.member.as_str(), "bbb");
}

#[test]
fn a_replica_request_steps_around_the_domain_that_already_holds_the_primary() {
    let members = four();
    let chunk = chunk_id(1);
    let request = wanting(&chunk, 10, Strategy::LeastUsed)
        .excluding_domain(s3drive_pool::FailureDomain::parse("named:bbb").unwrap());
    let decision = engine(Strategy::LeastUsed)
        .choose_piece(&request, &members)
        .expect("a member fits");
    assert_ne!(decision.member.as_str(), "bbb");
    assert_eq!(decision.member.as_str(), "ddd", "700 beats 500 beats 100");
    assert_eq!(decision.candidates, 3);
}
