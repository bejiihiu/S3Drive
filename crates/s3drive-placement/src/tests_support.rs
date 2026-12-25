//! Fixtures for the unit tests in this crate.
//!
//! The integration tests in `tests/` build their own, because `pub(crate)` does
//! not reach them; these exist so a unit test can say "a healthy member with
//! 1000 bytes of headroom" in one line instead of a twelve-field literal.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use s3drive_core::ObjectKey;
use s3drive_pool::{
    ConditionalWriteSupport, MemberHealth, MemberId, MemberLifecycle, PlacementCandidate,
    PlacementRequest,
};

/// A member that would take any object it had room for: healthy, attached,
/// weight 1, conditional writes confirmed, no stated ceiling, no measurement and
/// no price.
pub(crate) fn candidate(raw: &str, free: u64) -> PlacementCandidate {
    PlacementCandidate {
        id: MemberId::new(raw).expect("a test member id is valid"),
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

/// An object key.
pub(crate) fn key(raw: &str) -> ObjectKey {
    ObjectKey::new(raw).expect("a test key is valid")
}

/// A request for a new object of `size` bytes.
pub(crate) fn request<'a>(key: &'a ObjectKey, size: u64) -> PlacementRequest<'a> {
    PlacementRequest::new_object(key, size)
}
