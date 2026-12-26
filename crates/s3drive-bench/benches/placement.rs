//! What one placement decision costs as the pool grows.
//!
//! Placement is a pure function of `(request, candidates, policy)`: no clock, no
//! I/O, no RNG, no counter. So the number to watch is the per-decision cost at
//! 1000 members — if it is not flat against 10 members, something in the crate
//! started doing per-member work it should not (a sort in the wrong place, a
//! fresh `Norms` per candidate, a rule scan per candidate).
//!
//! Input shape, pinned:
//!
//! - `N` candidates, ids `m000..`, all `Healthy`/`Attached`, all with a stated
//!   ceiling of 5 TiB and `max_object_bytes` far above the request, so **no
//!   filter fires** and every strategy has to score the whole set. A bench where
//!   the filters removed most candidates would measure the filters only;
//! - `free` steps with the member index, `weight` cycles 1..3, `cost` steps,
//!   and every 16th member has **no latency sample**, which is the path where
//!   `latency-aware` substitutes the median instead of guessing "fast";
//! - the key and the path are fixed strings, so two runs score the same numbers
//!   and `balanced`/`round-robin` draw the same spread.
//!
//! Two groups per size: with no rules (the policy default answers) and with one
//! `projects/` rule per strategy (the longest matching rule's strategy wins). The
//! one case that cannot be a decision is `affinity` with no rule — a rule is the
//! only thing that names a member — so it is benched as the refusal it is: a
//! "fast" number there would mean the engine started inventing a primary.
//!
//! What a regression costs a user: this is the decision in front of every new
//! object's commit. At 1000 members a per-member regression here is a slower
//! save on every file, before a single byte is sent.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use s3drive_placement::PlacementEngine;
use s3drive_pool::{
    ConditionalWriteSupport, FailureDomain, MemberHealth, MemberId, MemberLifecycle, PathRule,
    PieceCandidate, PiecePlacementRequest, PieceRole, PlacementError, PlacementPolicy, RuleRef,
    Strategy,
};

/// The three pool sizes. 10 is a home pool, 100 a team one, 1000 the number the
/// "1000 members" sizing claims are about.
const SIZES: [usize; 3] = [10, 100, 1000];

/// All seven strategies, in the order they are listed above.
const STRATEGIES: [Strategy; 7] = [
    Strategy::Balanced,
    Strategy::Weighted,
    Strategy::LeastUsed,
    Strategy::RoundRobin,
    Strategy::CostAware,
    Strategy::LatencyAware,
    Strategy::Affinity,
];

fn strategy_label(strategy: Strategy) -> &'static str {
    strategy.as_str()
}

/// `N` members that all pass every hard filter, with numbers that really differ.
fn candidates(n: usize) -> Vec<PieceCandidate> {
    (0..n)
        .map(|index| PieceCandidate {
            id: MemberId::new(format!("m{index:03}")).unwrap(),
            health: MemberHealth::Healthy,
            lifecycle: MemberLifecycle::Attached,
            failure_domain: FailureDomain::Named(format!("d{index:03}")),
            // 40..(40 + n) GiB left: no two members tie on room unless n is tiny
            free: (40 + index as u64) << 30,
            total: Some(1 << 40),
            weight: 1 + (index % 3) as u32,
            // every 16th member was never sampled: the median path
            latency_ema_micros: (index % 16 != 0).then(|| 1_000 + (index % 97) as u32 * 37),
            cost_micros_per_gib_month: Some(2_000 + (index % 41) as u64 * 250),
            max_object_bytes: 1 << 40,
            multipart: true,
            conditional_writes: ConditionalWriteSupport::Confirmed,
        })
        .collect()
}

/// A path under the rule every "with rules" engine carries.
const PATH: &str = "projects/game/assets/world.bin";

fn request<'a>(chunk_id: &'a str) -> PiecePlacementRequest<'a> {
    // a 1 MiB piece: nothing here is about size, and the size filter passes
    PiecePlacementRequest::new(chunk_id, PieceRole::Primary, 0, 1 << 20).with_path(PATH)
}

/// The engine for one strategy, with the rule table a document would carry or
/// without it.
///
/// The default strategy only answers a path no rule claims, and `affinity` can
/// never be a default (a default names no member — the policy refuses to load),
/// so with rules the default stays `balanced` and the rule decides.
fn engine(strategy: Strategy, with_rules: bool) -> PlacementEngine {
    let default = if with_rules {
        Strategy::Balanced
    } else {
        strategy
    };
    let mut policy = PlacementPolicy::new(default);
    if with_rules {
        policy.rules = vec![if strategy == Strategy::Affinity {
            PathRule::affinity("projects/", MemberId::new("m000").unwrap())
        } else {
            PathRule::strategy("projects/", strategy)
        }];
    }
    PlacementEngine::new(policy)
        .unwrap()
        .with_reserved_prefix(".s3drive/")
        .unwrap()
        .with_control_member(MemberId::new("m000").unwrap())
}

fn decisions(c: &mut Criterion) {
    let chunk_id = "ab".repeat(32);
    let ask = request(&chunk_id);

    let mut group = c.benchmark_group("placement");
    for n in SIZES {
        let set = candidates(n);
        group.throughput(Throughput::Elements(n as u64));

        for strategy in STRATEGIES {
            // affinity has no meaning without the rule that names its member, so
            // that pair belongs to the "with rules" group only
            if strategy == Strategy::Affinity {
                continue;
            }
            let engine = engine(strategy, false);
            let label = strategy_label(strategy);
            group.bench_with_input(
                BenchmarkId::new(format!("{label}/no_rules"), n),
                &n,
                |b, _| {
                    b.iter(|| {
                        let decision = engine.choose_piece(&ask, &set).unwrap();
                        assert_eq!(
                            decision.considered as usize, n,
                            "every candidate has to be considered, or the filters ate the set"
                        );
                        assert_eq!(
                            decision.candidates as usize, n,
                            "{label} must score every survivor"
                        );
                        assert_eq!(decision.rule, RuleRef::Default);
                        decision
                    });
                },
            );
        }

        // the default strategy is what answers a path no rule claims. `affinity`
        // cannot be a default at all: a document that names it with no member is
        // refused when the policy loads, so the "no rules" member of that
        // pair is the load-time refusal, not a decision
        group.bench_with_input(
            BenchmarkId::new("affinity/no_rule_is_refused", n),
            &n,
            |b, _| {
                b.iter(|| {
                    let refused = PlacementEngine::new(PlacementPolicy::new(Strategy::Affinity));
                    assert_eq!(
                        refused.err(),
                        Some(PlacementError::AffinityWithoutBackend),
                        "affinity with nobody to be affine to must not load"
                    );
                });
            },
        );

        for strategy in STRATEGIES {
            let engine = engine(strategy, true);
            let label = strategy_label(strategy);
            group.bench_with_input(
                BenchmarkId::new(format!("{label}/with_rule"), n),
                &n,
                |b, _| {
                    b.iter(|| {
                        let decision = engine.choose_piece(&ask, &set).unwrap();
                        assert_eq!(decision.considered as usize, n);
                        assert_eq!(decision.rule, RuleRef::Rule(0));
                        let expected = if strategy == Strategy::Affinity { 1 } else { n };
                        assert_eq!(
                            decision.candidates as usize, expected,
                            "{label}: the survivors are not the set the rule left"
                        );
                        decision
                    });
                },
            );
        }
    }
    group.finish();
}

criterion_group!(benches, decisions);
criterion_main!(benches);
