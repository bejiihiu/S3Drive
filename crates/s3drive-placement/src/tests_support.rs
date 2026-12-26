//! Fixtures for the unit tests in this crate.
//!
//! The integration tests in `tests/` build their own, because `pub(crate)` does
//! not reach them; these exist so a unit test can say "a healthy member with
//! 1000 bytes of headroom" in one line instead of a twelve-field literal.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use s3drive_pool::{
    ConditionalWriteSupport, FailureDomain, MemberHealth, MemberId, MemberLifecycle,
    PieceCandidate, PiecePlacementRequest, PieceRole,
};

/// A valid 64 lowercase hex chunk id used by requests that do not vary the key.
pub(crate) const CHUNK_ID: &str =
    "abababababababababababababababababababababababababababababababab";

/// A member that would take any piece it had room for: healthy, attached,
/// weight 1, conditional writes confirmed, no stated ceiling, no measurement and
/// no price. Each member sits in its own named failure domain (`named:<id>`).
pub(crate) fn candidate(raw: &str, free: u64) -> PieceCandidate {
    PieceCandidate {
        id: MemberId::new(raw).expect("a test member id is valid"),
        health: MemberHealth::Healthy,
        lifecycle: MemberLifecycle::Attached,
        failure_domain: FailureDomain::Named(raw.to_owned()),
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

/// A failure domain from its config spelling (`named:aaa`, `provider:aws`).
pub(crate) fn domain(raw: &str) -> FailureDomain {
    FailureDomain::parse(raw).expect("a test domain")
}

/// A primary piece request for the fixed chunk id.
pub(crate) fn request(size: u64) -> PiecePlacementRequest<'static> {
    PiecePlacementRequest::new(CHUNK_ID, PieceRole::Primary, 0, size)
}
