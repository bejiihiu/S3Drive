//! Which rule applies has to be decidable without a matcher library, and
//! identical in the CLI, the rebalancer and the store.
//!
//! So: longest matching **segment-aligned** prefix wins, an identical path twice
//! is a load error rather than "the last one wins", a glob is refused rather than
//! quietly matching nothing, a rule inside the reserved prefix is refused because
//! control keys never follow policy, and `resolve` answers something for every
//! path it is given.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

use common::{candidate, chunk_id, id, request};
use s3drive_pool::{
    PathRule, PieceCandidate, PlacementError, PlacementPolicy, RuleRef, SpreadAxis, Strategy,
};

fn policy(rules: Vec<PathRule>) -> PlacementPolicy {
    PlacementPolicy {
        default_strategy: Strategy::Balanced,
        spread: SpreadAxis::Capacity,
        rules,
    }
}

fn members() -> Vec<PieceCandidate> {
    // Every strategy has a different answer on this pool, so the winner says
    // which rule was applied: `bbb` for the headroom, `ccc` for the weight,
    // `ddd` for the affinity.
    let mut bbb = candidate("bbb", 900);
    bbb.latency_ema_micros = Some(2_000);
    let mut ccc = candidate("ccc", 500);
    ccc.weight = 9;
    let ddd = candidate("ddd", 700);
    vec![candidate("aaa", 100), bbb, ccc, ddd]
}

#[test]
fn the_longest_matching_prefix_wins() {
    let engine = s3drive_placement::PlacementEngine::new(policy(vec![
        PathRule::strategy("archive/", Strategy::LeastUsed),
        PathRule::affinity("archive/2024/", id("ddd")),
        PathRule::strategy("archive/2024/q1/", Strategy::Weighted),
    ]))
    .expect("distinct paths are fine");
    let members = members();
    let chunk = chunk_id(1);

    let cases = [
        ("archive/2019/a.zip", "bbb"),    // least-used: 900 free wins
        ("archive/2024/a.zip", "ddd"),    // the affinity rule is longer
        ("archive/2024/q1/a.zip", "ccc"), // weighted: 9 of 12 weight wins
        ("loose.txt", "bbb"),             // no rule: the policy default, balanced
    ];
    for (path, expected) in cases {
        let request = request(&chunk, 10).with_path(path);
        let decision = engine
            .choose_piece(&request, &members)
            .expect("a member fits");
        assert_eq!(decision.member.as_str(), expected, "{path}");
    }

    let archive = engine
        .choose_piece(
            &request(&chunk, 10).with_path("archive/2019/a.zip"),
            &members,
        )
        .expect("a member fits");
    assert_eq!(archive.rule, RuleRef::Rule(0));
    assert_eq!(archive.strategy, Strategy::LeastUsed);

    let q1 = engine
        .choose_piece(
            &request(&chunk, 10).with_path("archive/2024/q1/a.zip"),
            &members,
        )
        .expect("a member fits");
    assert_eq!(
        q1.rule,
        RuleRef::Rule(2),
        "rule 1 is a prefix of this path too"
    );

    let loose = engine
        .choose_piece(&request(&chunk, 10).with_path("loose.txt"), &members)
        .expect("a member fits");
    assert_eq!(loose.rule, RuleRef::Default);
    assert_eq!(loose.strategy, Strategy::Balanced);
}

#[test]
fn a_prefix_respects_the_segment_boundary() {
    // `a/b` must not match `a/bc`: the trailing slash is the boundary, so there
    // is nothing to guess about.
    let engine = s3drive_placement::PlacementEngine::new(policy(vec![PathRule::affinity(
        "a/b/",
        id("ddd"),
    )]))
    .expect("a valid rule");
    let members = members();
    let chunk = chunk_id(1);

    let inside = engine
        .choose_piece(&request(&chunk, 10).with_path("a/b/c.txt"), &members)
        .expect("a member fits");
    assert_eq!(inside.member.as_str(), "ddd");

    let neighbour = engine
        .choose_piece(&request(&chunk, 10).with_path("a/bc/c.txt"), &members)
        .expect("a member fits");
    assert_eq!(neighbour.rule, RuleRef::Default);
    assert_eq!(
        neighbour.member.as_str(),
        "bbb",
        "the default strategy decided"
    );
}

#[test]
fn two_rules_with_the_same_path_are_a_load_error() {
    let error = s3drive_placement::PlacementEngine::new(policy(vec![
        PathRule::strategy("archive/", Strategy::LeastUsed),
        PathRule::strategy("archive/", Strategy::Weighted),
    ]))
    .expect_err("ambiguity is refused at load, not at the first write");
    assert_eq!(error, PlacementError::AmbiguousRule("archive/".into()));
}

#[test]
fn a_glob_or_an_absolute_path_is_a_load_error() {
    for bad in [
        "archive/*",
        "archive/**",
        "/archive/",
        "archive/../secrets/",
        "archive//2024/",
        "archive",
    ] {
        let error = s3drive_placement::PlacementEngine::new(policy(vec![PathRule::strategy(
            bad,
            Strategy::LeastUsed,
        )]))
        .expect_err(bad);
        assert!(
            matches!(error, PlacementError::InvalidPathPrefix(_)),
            "{bad}: {error:?}"
        );
    }
}

#[test]
fn a_rule_inside_the_reserved_prefix_is_refused_at_load() {
    // Control keys (catalog, journal, lock) live on the pinned control member; a
    // rule that claims them would read as a preference and be a lie.
    let engine = s3drive_placement::PlacementEngine::new(policy(Vec::new())).expect("a policy");
    let engine = engine
        .with_reserved_prefix(".s3drive/")
        .expect("no rule claims it");
    assert_eq!(engine.policy().rules.len(), 0);

    let engine = s3drive_placement::PlacementEngine::new(policy(vec![PathRule::strategy(
        ".s3drive/catalog/",
        Strategy::LeastUsed,
    )]))
    .expect("the path itself is a valid prefix");
    let error = engine
        .with_reserved_prefix(".s3drive/")
        .expect_err("a rule may not claim the control prefix");
    assert_eq!(
        error,
        PlacementError::ReservedPath(".s3drive/catalog/".into())
    );

    // a sibling prefix is not inside it
    let engine = s3drive_placement::PlacementEngine::new(policy(vec![PathRule::strategy(
        "s3drive/catalog/",
        Strategy::LeastUsed,
    )]))
    .expect("a valid rule");
    assert!(engine.with_reserved_prefix(".s3drive/").is_ok());
}

#[test]
fn a_control_key_goes_to_the_pinned_control_member() {
    let engine = s3drive_placement::PlacementEngine::new(policy(vec![PathRule::strategy(
        "",
        Strategy::Weighted,
    )]))
    .expect("a root rule")
    .with_reserved_prefix(".s3drive/")
    .expect("no rule claims it")
    .with_control_member(id("ddd"));
    let members = members();
    let chunk = chunk_id(1);

    let control = engine
        .choose_piece(
            &request(&chunk, 10).with_path(".s3drive/catalog/entries/1.json"),
            &members,
        )
        .expect("the control member is healthy");
    assert_eq!(control.member.as_str(), "ddd");
    assert_eq!(control.rule, RuleRef::Reserved);
    assert_eq!(
        control.strategy,
        Strategy::Affinity,
        "a pinned member is not a strategy outcome"
    );

    // and a normal piece still follows the policy
    let normal = engine
        .choose_piece(&request(&chunk, 10).with_path("photos/a.jpg"), &members)
        .expect("a member fits");
    assert_eq!(normal.rule, RuleRef::Rule(0));
    assert_eq!(normal.member.as_str(), "ccc", "weight 9 wins the root rule");
}

#[test]
fn a_control_key_without_a_control_member_is_refused_not_placed() {
    let engine = s3drive_placement::PlacementEngine::new(policy(Vec::new()))
        .expect("a policy")
        .with_reserved_prefix(".s3drive/")
        .expect("no rule claims it");
    let members = members();
    let chunk = chunk_id(1);
    let error = engine
        .choose_piece(
            &request(&chunk, 10).with_path(".s3drive/locks/exclusive.json"),
            &members,
        )
        .expect_err("nobody said where control keys live");
    assert_eq!(
        error,
        PlacementError::ReservedPath(".s3drive/locks/exclusive.json".into())
    );
}

#[test]
fn a_request_without_a_path_uses_the_strategy_it_carries() {
    // when the path cannot be resolved the rule set does not apply, the
    // caller's strategy is used and the decision says `Default`.
    let engine = s3drive_placement::PlacementEngine::new(policy(vec![PathRule::affinity(
        "archive/",
        id("ddd"),
    )]))
    .expect("a valid rule");
    let members = members();
    let chunk = chunk_id(1);
    let decision = engine
        .choose_piece(
            &request(&chunk, 10).with_strategy(Strategy::Weighted),
            &members,
        )
        .expect("a member fits");
    assert_eq!(decision.rule, RuleRef::Default);
    assert_eq!(decision.strategy, Strategy::Weighted);
    assert_eq!(decision.member.as_str(), "ccc", "weight 9 of 12");
}

#[test]
fn resolve_is_total_for_every_path_it_is_given() {
    // The rule table cannot throw at a path: an unknown path is `Default`, and a
    // path that merely looks like a rule is still just a path.
    let engine = s3drive_placement::PlacementEngine::new(policy(vec![PathRule::strategy(
        "archive/",
        Strategy::LeastUsed,
    )]))
    .expect("one rule");
    let members = members();
    let chunk = chunk_id(1);
    for path in [
        "",
        "/",
        "archive",
        "archive/",
        "archive//",
        "ARCHIVE/x",
        "archivex/y",
        "🦀/файл.txt",
        "a/b/c/d/e",
    ] {
        let request = request(&chunk, 10).with_path(path);
        // every path answers something; none of them panics
        let decision = engine
            .choose_piece(&request, &members)
            .expect("a member fits");
        assert!(!decision.member.as_str().is_empty(), "{path:?}");
        let expected = if path.starts_with("archive/") {
            RuleRef::Rule(0)
        } else {
            RuleRef::Default
        };
        assert_eq!(decision.rule, expected, "{path:?}");
    }
}

#[test]
fn the_default_strategy_cannot_be_affinity() {
    // It has no path and therefore nothing to be affine to; the pool crate
    // refuses it and the engine must not paper over it.
    let error = s3drive_placement::PlacementEngine::new(PlacementPolicy {
        default_strategy: Strategy::Affinity,
        spread: SpreadAxis::Capacity,
        rules: Vec::new(),
    })
    .expect_err("affinity needs a member");
    assert_eq!(error, PlacementError::AffinityWithoutBackend);
}
