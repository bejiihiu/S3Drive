//! The fixtures every integration test shares: a key, a request, a candidate and
//! one pool whose numbers are the hand-computed ones in the strategy tests.

#![allow(clippy::unwrap_used, clippy::expect_used, dead_code)]

use s3drive_core::ObjectKey;
use s3drive_placement::PlacementEngine;
use s3drive_pool::{
    ConditionalWriteSupport, MemberHealth, MemberId, MemberLifecycle, PlacementCandidate,
    PlacementPolicy, PlacementRequest, Strategy,
};

/// A member id.
pub fn id(raw: &str) -> MemberId {
    MemberId::new(raw).expect("a test member id is valid")
}

/// An object key.
pub fn key(raw: &str) -> ObjectKey {
    ObjectKey::new(raw).expect("a test key is valid")
}

/// A request for a new object of `size` bytes.
pub fn request<'a>(key: &'a ObjectKey, size: u64) -> PlacementRequest<'a> {
    PlacementRequest::new_object(key, size)
}

/// A member that would take any object it had room for.
pub fn candidate(raw: &str, free: u64) -> PlacementCandidate {
    PlacementCandidate {
        id: id(raw),
        health: MemberHealth::Healthy,
        lifecycle: MemberLifecycle::Attached,
        free,
        total: Some(free),
        weight: 1,
        latency_ema_micros: None,
        cost_micros_per_gib_month: None,
        max_object_bytes: u64::MAX,
        multipart: true,
        conditional_writes: ConditionalWriteSupport::Confirmed,
        current_copies: 0,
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
pub fn four() -> Vec<PlacementCandidate> {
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
