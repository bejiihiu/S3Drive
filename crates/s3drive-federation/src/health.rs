//! What a member call's answer says about the member's health.
//!
//! One classifier for every caller that talks to a member — the write path, the read
//! path, the recovery pass — so a 5xx counts the same wherever it came from and a
//! `404` never takes a healthy member down. [`observe_call`] feeds the store's tracker
//! and, when the classification moves, its catalog row: a success costs memory only,
//! and the row write is the transition, never the call.

use std::time::Duration;

use s3drive_pool::{ErrorKind, HealthOutcome, MemberId};
use s3drive_storage::StorageError;

use crate::FederatedStore;

/// Which failures say something about the member rather than about the request.
///
/// Only the shapes a working member would not produce: an unreachable member, a
/// timeout, a 5xx, a throttle. A precondition, a checksum mismatch, a bad request and
/// a full member are all answers from a member that is up, so they must not move
/// health — the full case is `mark_health`'s, from the refusal itself.
pub(crate) fn fault_of(error: &StorageError) -> Option<ErrorKind> {
    match error {
        StorageError::Unavailable { .. } => Some(ErrorKind::Transport),
        StorageError::Provider { code, .. } if error.is_retryable() => match code.as_deref() {
            Some(code) if is_throttle(code) => Some(ErrorKind::Throttled),
            _ => Some(ErrorKind::Server),
        },
        _ => None,
    }
}

/// Codes that mean "the member asked us to slow down", as opposed to "the member broke".
fn is_throttle(code: &str) -> bool {
    matches!(
        code,
        "SlowDown" | "RequestThrottled" | "Throttling" | "ThrottlingException" | "429"
    )
}

/// Feed one member call's answer into the store's health mechanism.
///
/// An answer (`Ok`) is a success for the member; an error goes through
/// [`FederatedStore::note_failure`], where only a member fault moves the tracker and a
/// refusal for space marks the member full. `NotFound`, `412` and a cancellation move
/// nothing: the member was up, or the caller is the one leaving.
pub(crate) async fn observe_call<T>(
    store: &FederatedStore,
    member: &MemberId,
    latency: Duration,
    answer: &Result<T, StorageError>,
    now_ms: u64,
) {
    match answer {
        Ok(_) => {
            store
                .note_call(member, HealthOutcome::Ok { latency }, now_ms)
                .await;
        }
        Err(error) => store.note_failure(member, error, now_ms).await,
    }
}
