//! The piece chooser: same arithmetic as the object chooser, plus the failure
//! domain guard that keeps mirror replicas and EC shards apart.
//!
//! These tests drive the public API only: `choose_piece` and `apply_piece_filters`
//! on `PlacementEngine`, with `PiecePlacementRequest` / `PieceCandidate`.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use s3drive_core::ObjectKey;
use s3drive_placement::{PlacementEngine, apply_piece_filters};
use s3drive_pool::{
    ChunkKeyError, ConditionalWriteSupport, FailureDomain, Filter, FilterMask, MemberHealth,
    MemberId, MemberLifecycle, PathRule, PieceCandidate, PieceDecision, PiecePlacement,
    PiecePlacementRequest, PieceRole, Placement, PlacementCandidate, PlacementError,
    PlacementPolicy, PlacementRequest, Strategy,
};

fn pid(raw: &str) -> MemberId {
    MemberId::new(raw).unwrap()
}

fn domain(raw: &str) -> FailureDomain {
    FailureDomain::parse(raw).unwrap()
}

fn chunk(byte: u8) -> String {
    format!("{byte:02x}").repeat(32)
}

fn candidate(raw: &str, free: u64, domain_raw: &str) -> PieceCandidate {
    PieceCandidate {
        id: pid(raw),
        health: MemberHealth::Healthy,
        lifecycle: MemberLifecycle::Attached,
        failure_domain: domain(domain_raw),
        free,
        total: Some(free),
        weight: 1,
        latency_ema_micros: None,
        cost_micros_per_gib_month: None,
        max_object_bytes: u64::MAX,
        multipart: true,
        conditional_writes: ConditionalWriteSupport::Confirmed,
    }
}

/// The same four-member pool the object strategy tests use, each member in its
/// own named domain so the domain guard can be turned on or off independently.
fn four() -> Vec<PieceCandidate> {
    let aaa = candidate("aaa", 100, "named:aaa");
    let mut bbb = candidate("bbb", 900, "named:bbb");
    bbb.latency_ema_micros = Some(2_000);
    bbb.cost_micros_per_gib_month = Some(30_000);
    let mut ccc = candidate("ccc", 500, "named:ccc");
    ccc.weight = 2;
    ccc.latency_ema_micros = Some(1_000);
    ccc.cost_micros_per_gib_month = Some(10_000);
    let mut ddd = candidate("ddd", 700, "named:ddd");
    ddd.latency_ema_micros = Some(4_000);
    ddd.cost_micros_per_gib_month = Some(50_000);
    vec![aaa, bbb, ccc, ddd]
}

fn as_object(candidate: &PieceCandidate) -> PlacementCandidate {
    PlacementCandidate {
        id: candidate.id.clone(),
        health: candidate.health,
        lifecycle: candidate.lifecycle,
        free: candidate.free,
        total: candidate.total,
        weight: candidate.weight,
        latency_ema_micros: candidate.latency_ema_micros,
        cost_micros_per_gib_month: candidate.cost_micros_per_gib_month,
        max_object_bytes: candidate.max_object_bytes,
        multipart: candidate.multipart,
        conditional_writes: candidate.conditional_writes,
        current_copies: 0,
    }
}

fn engine(strategy: Strategy) -> PlacementEngine {
    PlacementEngine::new(PlacementPolicy::new(strategy)).unwrap()
}

#[test]
fn every_strategy_picks_the_same_member_as_the_object_chooser() {
    let members = four();
    let objects: Vec<PlacementCandidate> = members.iter().map(as_object).collect();
    let chunk_id = chunk(0xab);
    let piece = PiecePlacementRequest::new(&chunk_id, PieceRole::Primary, 0, 10);
    let piece_key = piece.piece_key().unwrap();
    let object_key = ObjectKey::new(piece_key.as_str().to_owned()).unwrap();

    for strategy in [
        Strategy::Balanced,
        Strategy::Weighted,
        Strategy::LeastUsed,
        Strategy::RoundRobin,
        Strategy::CostAware,
        Strategy::LatencyAware,
    ] {
        let engine = engine(strategy);
        let object_request = PlacementRequest::new_object(&object_key, 10).with_strategy(strategy);
        let piece_request = piece.clone().with_strategy(strategy);
        let object_decision = engine.choose(&object_request, &objects).unwrap();
        let piece_decision = engine.choose_piece(&piece_request, &members).unwrap();
        assert_eq!(piece_decision.member, object_decision.member, "{strategy}");
        assert_eq!(
            piece_decision.strategy, object_decision.strategy,
            "{strategy}"
        );
        assert_eq!(piece_decision.rule, object_decision.rule, "{strategy}");
        assert_eq!(
            piece_decision.candidates, object_decision.candidates,
            "{strategy}"
        );
        assert_eq!(
            piece_decision.considered, object_decision.considered,
            "{strategy}"
        );
    }
}

#[test]
fn affinity_rules_apply_to_the_owning_files_path_on_pieces() {
    let members = four();
    let objects: Vec<PlacementCandidate> = members.iter().map(as_object).collect();
    let policy = PlacementPolicy {
        default_strategy: Strategy::Balanced,
        spread: s3drive_pool::SpreadAxis::Capacity,
        rules: vec![PathRule::affinity("media/", pid("ccc"))],
    };
    let engine = PlacementEngine::new(policy).unwrap();
    let chunk_id = chunk(0xab);
    let piece = PiecePlacementRequest::new(&chunk_id, PieceRole::Primary, 0, 10)
        .with_path("media/clip.mp4");
    let key = ObjectKey::new(piece.piece_key().unwrap().as_str().to_owned()).unwrap();
    let object_decision = engine
        .choose(
            &PlacementRequest::new_object(&key, 10).with_path("media/clip.mp4"),
            &objects,
        )
        .unwrap();
    let piece_decision = engine.choose_piece(&piece, &members).unwrap();
    assert_eq!(piece_decision.member.as_str(), "ccc");
    assert_eq!(piece_decision.member, object_decision.member);
    assert_eq!(piece_decision.strategy, Strategy::Affinity);
    assert_eq!(piece_decision.rule, s3drive_pool::RuleRef::Rule(0));

    let other = piece.with_path("other/a.bin");
    let decision = engine.choose_piece(&other, &members).unwrap();
    assert_ne!(decision.rule, s3drive_pool::RuleRef::Rule(0));
}

#[test]
fn the_piece_decision_is_deterministic_and_independent_of_candidate_order() {
    let members = four();
    let chunk_id = chunk(0xcd);
    for strategy in [
        Strategy::Balanced,
        Strategy::Weighted,
        Strategy::LeastUsed,
        Strategy::RoundRobin,
        Strategy::CostAware,
        Strategy::LatencyAware,
    ] {
        let engine = engine(strategy);
        let request =
            PiecePlacementRequest::new(&chunk_id, PieceRole::Shard, 3, 10).with_strategy(strategy);
        let expected = engine.choose_piece(&request, &members).unwrap();
        let again = engine.choose_piece(&request, &members).unwrap();
        assert_eq!(expected, again, "{strategy} is not reproducible");
        let mut reversed = members.clone();
        reversed.reverse();
        let mut rotated = members.clone();
        rotated.rotate_left(2);
        for order in [reversed, rotated] {
            let decision = engine.choose_piece(&request, &order).unwrap();
            assert_eq!(decision, expected, "{strategy}");
        }
    }
}

#[test]
fn an_excluded_domain_is_dropped_and_named_in_the_refusal_mask() {
    let members = vec![
        candidate("aws-a", 10_000, "provider:aws"),
        candidate("aws-b", 10_000, "provider:aws"),
        candidate("r2", 10_000, "provider:r2"),
        candidate("b2", 10_000, "provider:b2"),
    ];
    let chunk_id = chunk(0xab);
    let engine = engine(Strategy::Balanced);

    let request = PiecePlacementRequest::new(&chunk_id, PieceRole::Replica, 0, 10)
        .excluding_domain(domain("provider:aws"));
    let decision = engine.choose_piece(&request, &members).unwrap();
    assert!(
        ["r2", "b2"].contains(&decision.member.as_str()),
        "picked {}",
        decision.member
    );
    assert_eq!(decision.candidates, 2);
    assert_eq!(decision.considered, 4);

    let (report, survivors) = apply_piece_filters(&request, None, &members);
    assert_eq!(report.count(Filter::DomainExcluded), 2);
    assert_eq!(survivors.len(), 2);
    assert!(
        survivors
            .iter()
            .all(|candidate| candidate.failure_domain != domain("provider:aws"))
    );

    let none_left = request
        .excluding_domain(domain("provider:r2"))
        .excluding_domain(domain("provider:b2"));
    let error = engine
        .choose_piece(&none_left, &members)
        .expect_err("every domain is excluded");
    match error {
        PlacementError::NoCandidate { reason, considered } => {
            assert_eq!(reason, FilterMask::of(Filter::DomainExcluded));
            assert_eq!(reason.to_string(), "domain excluded");
            assert!(reason.contains(Filter::DomainExcluded));
            assert_eq!(considered, 4);
        }
        other => panic!("expected NoCandidate, got {other:?}"),
    }
}

#[test]
fn excluded_domains_compose_with_the_other_hard_filters() {
    let mut offline = candidate("aaa", 10_000, "provider:aws");
    offline.health = MemberHealth::Offline;
    let mut tight = candidate("bbb", 10, "named:bbb");
    tight.max_object_bytes = 100;
    let members = [offline, tight, candidate("ccc", 10_000, "provider:r2")];
    let chunk_id = chunk(0xab);
    let request = PiecePlacementRequest::new(&chunk_id, PieceRole::Shard, 0, 4096)
        .excluding_domain(domain("named:bbb"))
        .excluding_domain(domain("provider:r2"));
    let engine = engine(Strategy::Balanced);
    let error = engine.choose_piece(&request, &members).unwrap_err();
    match error {
        PlacementError::NoCandidate { reason, considered } => {
            assert!(reason.contains(Filter::Health), "{reason}");
            assert!(reason.contains(Filter::Capacity), "{reason}");
            assert!(reason.contains(Filter::ObjectSize), "{reason}");
            assert!(reason.contains(Filter::DomainExcluded), "{reason}");
            assert_eq!(considered, 3);
        }
        other => panic!("expected NoCandidate, got {other:?}"),
    }
    let (report, _) = apply_piece_filters(&request, None, &members);
    assert_eq!(report.count(Filter::DomainExcluded), 2);
    assert_eq!(report.count(Filter::Health), 1);
    assert_eq!(report.count(Filter::Capacity), 1);
    assert_eq!(report.count(Filter::ObjectSize), 1);
}

#[test]
fn a_piece_without_confirmed_conditions_or_room_is_refused_by_name() {
    let mut unconfirmed = candidate("aaa", 10_000, "provider:aws");
    unconfirmed.conditional_writes = ConditionalWriteSupport::Unknown;
    let mut small = candidate("bbb", 100, "provider:r2");
    small.max_object_bytes = 50;
    let members = [unconfirmed, small];
    let chunk_id = chunk(0xab);
    let engine = engine(Strategy::Balanced);

    let request = PiecePlacementRequest::new(&chunk_id, PieceRole::Primary, 0, 4096);
    match engine.choose_piece(&request, &members).unwrap_err() {
        PlacementError::NoCandidate { reason, considered } => {
            assert_eq!(
                reason,
                FilterMask::of(Filter::Condition)
                    .with(Filter::Capacity)
                    .with(Filter::ObjectSize)
            );
            assert_eq!(considered, 2);
        }
        other => panic!("expected NoCandidate, got {other:?}"),
    }

    let mut smaller = request.clone();
    smaller.size = 10;
    let decision = engine.choose_piece(&smaller, &members).unwrap();
    assert_eq!(
        decision.member.as_str(),
        "bbb",
        "with the size fixed only the confirmed member survives"
    );
    smaller.require_condition = false;
    let decision = engine.choose_piece(&smaller, &members).unwrap();
    assert_eq!(
        decision.member.as_str(),
        "aaa",
        "a caller that does not need a condition may use the unconfirmed member"
    );
}

#[test]
fn ec_shards_spread_differently_because_the_spread_key_includes_the_shard() {
    let members: Vec<PieceCandidate> = ["aaa", "bbb", "ccc", "ddd", "eee", "fff"]
        .into_iter()
        .map(|name| candidate(name, 1_000, &format!("named:{name}")))
        .collect();
    let chunk_id = chunk(0xab);
    let engine = engine(Strategy::RoundRobin);
    let mut seen = std::collections::BTreeSet::new();
    let mut keys = std::collections::BTreeSet::new();
    for shard in 0..=5u8 {
        let request = PiecePlacementRequest::new(&chunk_id, PieceRole::Shard, shard, 10);
        keys.insert(request.piece_key().unwrap().as_str().to_owned());
        let decision = engine.choose_piece(&request, &members).unwrap();
        seen.insert(decision.member.as_str().to_owned());
    }
    assert_eq!(keys.len(), 6, "every EC shard has its own key");
    assert!(
        seen.len() > 1,
        "shards of one chunk should not all land on one member: {seen:?}"
    );

    let raw = PiecePlacementRequest::new(&chunk_id, PieceRole::Primary, 0, 10);
    let shard_zero = PiecePlacementRequest::new(&chunk_id, PieceRole::Shard, 0, 10);
    assert_ne!(
        raw.piece_key().unwrap().as_str(),
        shard_zero.piece_key().unwrap().as_str()
    );
}

#[test]
fn a_malformed_piece_request_is_a_typed_refusal_not_a_panic() {
    let members = [candidate("aaa", 10_000, "provider:aws")];
    let engine = engine(Strategy::Balanced);

    for (chunk_id, role, index, expected) in [
        ("not-hex".to_owned(), PieceRole::Primary, 0, "id"),
        ("AB".repeat(32), PieceRole::Primary, 0, "uppercase"),
        (chunk(0xab), PieceRole::Shard, 6, "shard range"),
        (chunk(0xab), PieceRole::Primary, 1, "raw index"),
        (chunk(0xab), PieceRole::Replica, 2, "replica index"),
        (String::new(), PieceRole::Shard, 0, "empty id"),
    ] {
        let request = PiecePlacementRequest::new(&chunk_id, role, index, 10);
        let error = engine.choose_piece(&request, &members).unwrap_err();
        match error {
            PlacementError::InvalidChunkKey(key_error) => match (expected, key_error) {
                ("id", ChunkKeyError::IdLength { .. }) => {}
                ("uppercase", ChunkKeyError::IdChar { ch: 'A' }) => {}
                ("shard range", ChunkKeyError::ShardOutOfRange { shard: 6, .. }) => {}
                ("raw index", ChunkKeyError::RawPieceIndex { index: 1 }) => {}
                ("replica index", ChunkKeyError::RawPieceIndex { index: 2 }) => {}
                ("empty id", ChunkKeyError::IdLength { .. }) => {}
                (label, other) => panic!("{label}: got {other:?}"),
            },
            other => panic!("{expected}: expected InvalidChunkKey, got {other:?}"),
        }
    }
}

#[test]
fn the_piece_placement_trait_dispatches_to_the_same_chooser() {
    let engine = engine(Strategy::Balanced);
    let members = four();
    let chunk_id = chunk(0xab);
    let request = PiecePlacementRequest::new(&chunk_id, PieceRole::Primary, 0, 10);
    let chooser: &dyn PiecePlacement = &engine;
    let via_trait: PieceDecision = chooser.choose_piece(&request, &members).unwrap();
    let via_inherent = engine.choose_piece(&request, &members).unwrap();
    assert_eq!(via_trait, via_inherent);
}

#[test]
fn cost_aware_on_pieces_skips_the_unpriced_and_names_the_lowest_on_error() {
    let members: Vec<PieceCandidate> = ["bbb", "aaa", "ccc"]
        .into_iter()
        .map(|name| candidate(name, 1_000, &format!("named:{name}")))
        .collect();
    let chunk_id = chunk(0xab);
    let request = PiecePlacementRequest::new(&chunk_id, PieceRole::Primary, 0, 10)
        .with_strategy(Strategy::CostAware);
    let error = engine(Strategy::CostAware)
        .choose_piece(&request, &members)
        .unwrap_err();
    assert_eq!(error, PlacementError::CostDataMissing(pid("aaa")));
}
