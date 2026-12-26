//! The fixtures every integration test shares: a chunk id, a piece request, a
//! candidate and one pool whose numbers are the hand-computed ones in the
//! strategy tests.

#![allow(clippy::unwrap_used, clippy::expect_used, dead_code)]

use s3drive_placement::PlacementEngine;
use s3drive_pool::{
    ConditionalWriteSupport, FailureDomain, MemberHealth, MemberId, MemberLifecycle,
    PieceCandidate, PiecePlacementRequest, PieceRole, PlacementPolicy, Strategy,
};

/// A member id.
pub fn id(raw: &str) -> MemberId {
    MemberId::new(raw).expect("a test member id is valid")
}

/// A valid 64 lowercase hex chunk id for a numeric seed.
pub fn chunk_id(seed: u64) -> String {
    format!("{seed:016x}").repeat(4)
}

/// A failure domain from its config spelling.
pub fn domain(raw: &str) -> FailureDomain {
    FailureDomain::parse(raw).expect("a test domain is valid")
}

/// A request for a primary piece of `size` bytes.
pub fn request<'a>(chunk: &'a str, size: u64) -> PiecePlacementRequest<'a> {
    PiecePlacementRequest::new(chunk, PieceRole::Primary, 0, size)
}

/// A member that would take any piece it had room for, in its own named domain.
pub fn candidate(raw: &str, free: u64) -> PieceCandidate {
    candidate_in(raw, free, &format!("named:{raw}"))
}

/// A member in a stated failure domain.
pub fn candidate_in(raw: &str, free: u64, domain_raw: &str) -> PieceCandidate {
    PieceCandidate {
        id: id(raw),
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

/// An engine on a policy with one default strategy and no rules.
pub fn engine(strategy: Strategy) -> PlacementEngine {
    PlacementEngine::new(PlacementPolicy::new(strategy)).expect("a default policy is valid")
}

/// The four-member pool the strategy tests score by hand.
///
/// | member | free | weight | latency µs | cost µ$/GiB-month |
/// |---|---|---|---|---|
/// | `aaa` | 100 | 1 | never measured | none stated |
/// | `bbb` | 900 | 1 | 2000 | 30 000 |
/// | `ccc` | 500 | 2 | 1000 | 10 000 |
/// | `ddd` | 700 | 1 | 4000 | 50 000 |
///
/// The headroom alone says `bbb`; the weight says `ccc`; the price says `ccc`;
/// the clock says `ccc`. That is the point: each strategy has its own answer.
/// Each member sits in its own named domain (`named:<id>`).
pub fn four() -> Vec<PieceCandidate> {
    // `aaa` stays as built: no measurement and no price, which is what makes the
    // median and the "cost-aware skips it" cases visible.
    let aaa = candidate("aaa", 100);

    let mut bbb = candidate("bbb", 900);
    bbb.latency_ema_micros = Some(2_000);
    bbb.cost_micros_per_gib_month = Some(30_000);

    let mut ccc = candidate("ccc", 500);
    ccc.weight = 2;
    ccc.latency_ema_micros = Some(1_000);
    ccc.cost_micros_per_gib_month = Some(10_000);

    let mut ddd = candidate("ddd", 700);
    ddd.latency_ema_micros = Some(4_000);
    ddd.cost_micros_per_gib_month = Some(50_000);

    vec![aaa, bbb, ccc, ddd]
}
