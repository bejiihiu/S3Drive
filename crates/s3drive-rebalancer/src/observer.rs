//! Where a move reports what each member call did.
//!
//! The federated store owns the health mechanism — the error-rate tracker and the
//! catalog's `members.health` row — and its own write and read paths feed it. A move
//! talks to members through the same `ObjectStore` adapters but not through the store's
//! path, so it reports every call here: the composition root wires the observer to
//! `FederatedStore::note_call` / `note_failure`, and a move built without an observer
//! reports nothing rather than inventing a second health rule.

use std::time::Duration;

use s3drive_pool::MemberId;
use s3drive_storage::{BoxFuture, StorageError};

/// What one member call a move made came back with.
#[derive(Debug)]
pub enum CallOutcome<'a> {
    /// The member answered, and this is how long it took.
    Answered {
        /// round-trip time of the call.
        latency: Duration,
    },
    /// The member refused or did not answer. The observer classifies it: `NotFound`,
    /// `412` and a cancellation move nothing; a refusal for space marks the member full.
    Failed(&'a StorageError),
}

/// The sink a move reports every member call to.
pub trait CallObserver: Send + Sync {
    /// Feed one call's outcome. A move awaits this, so an observer that writes a row
    /// has finished (or given up, best effort) before the step reports its result.
    fn observe<'a>(&'a self, member: &'a MemberId, outcome: CallOutcome<'a>) -> BoxFuture<'a, ()>;
}
