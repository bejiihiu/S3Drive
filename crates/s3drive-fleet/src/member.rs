//! One pool member as the fleet holds it: its description, its adapter and its state.
//!
//! Health and lifecycle are the two axes [`s3drive_pool`] keeps apart on purpose, and
//! they are the two things a read path has to consult before believing a `404` — a
//! member that is not provably reachable answering "no such object" is an outage
//! wearing the costume of a deletion.
//!
//! The observed state is behind a `Mutex` rather than an atomic because it is two
//! enums plus a timestamp, and because the critical section is a copy: no lock is ever
//! held across an `.await` (this module has no async code at all) and no member's state
//! is read while another member is being called.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use s3drive_pool::{
    HealthOutcome, HealthTracker, LifecycleError, MemberHealth, MemberId, MemberLifecycle,
    MemberRuntime, MemberSpec,
};
use s3drive_storage::{Capabilities, ObjectStore};

use crate::health::FailureKind;

/// A pool member paired with the store that talks to it and what we observed.
///
/// The capabilities are taken from the adapter once, when the member is built: the
/// adapter is the thing that puts requests on the wire, so what it says it can do is
/// what this member can be asked for. Capability synthesis
/// ([`crate::synthesise`]) reads them back out of here.
///
/// A new member starts at the pool's configured default: `healthy`/`attached` with
/// `measured_at_ms == 0`, which is "nobody probed it yet", not "a probe said so".
pub struct MemberStore {
    spec: MemberSpec,
    store: Arc<dyn ObjectStore>,
    caps: Capabilities,
    runtime: Mutex<MemberRuntime>,
    /// The error-rate EWMA that turns a run of failed calls into `degraded`/`offline`.
    /// It never reads a clock and never decides `full` or `read_only`: those come from
    /// evidence this tracker cannot see.
    tracker: Mutex<HealthTracker>,
}

impl MemberStore {
    /// Pair a pool member with the store that talks to it.
    ///
    /// A member starts `healthy` and `attached` with no measurements behind it.
    #[must_use]
    pub fn new(spec: MemberSpec, store: Arc<dyn ObjectStore>) -> Self {
        let caps = store.capabilities().clone();
        let runtime = Mutex::new(MemberRuntime::attached(spec.id.clone()));
        Self {
            spec,
            store,
            caps,
            runtime,
            tracker: Mutex::new(HealthTracker::new()),
        }
    }

    /// The member's name.
    #[must_use]
    pub fn id(&self) -> &MemberId {
        &self.spec.id
    }

    /// The member as the pool describes it.
    #[must_use]
    pub fn spec(&self) -> &MemberSpec {
        &self.spec
    }

    /// The store that answers for this member.
    #[must_use]
    pub fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    /// What this member's adapter says it can do.
    #[must_use]
    pub fn capabilities(&self) -> &Capabilities {
        &self.caps
    }

    /// The member as it was last observed.
    #[must_use]
    pub fn runtime(&self) -> MemberRuntime {
        lock_runtime(&self.runtime).clone()
    }

    /// Is the member answering, as far as anybody knows?
    #[must_use]
    pub fn health(&self) -> MemberHealth {
        lock_runtime(&self.runtime).health
    }

    /// Record a health fact that came from outside the error-rate tracker: the seeded
    /// value on a reload, a `pool member probe`, or a `full` refusal for space.
    ///
    /// `full` and `read_only` are statements about what the member accepts, and no
    /// run of errors can derive them; so they have their own door.
    pub fn set_health(&self, health: MemberHealth) {
        lock_runtime(&self.runtime).health = health;
    }

    /// Feed one call's outcome into this member's health tracker and answer the state
    /// it now classifies as.
    ///
    /// The thresholds are [`s3drive_pool::HealthTracker`]'s, not a second rule invented
    /// here: a run of faults drifts to `degraded` and then `offline`, and a sustained run
    /// of successes pays for the recovery. `NotFound` is not a fault (the member
    /// answered), so it never moves the state.
    ///
    /// `full` and `read_only` are facts about what a member accepts, not an error trend:
    /// an answered call proves reachability, never room or a write guard. They are kept
    /// while the tracker has nothing worse to say, and only silence (`offline`) replaces
    /// them.
    ///
    /// A member whose state was seeded (from a catalog row or a reload) has no tracker
    /// history, so a single answer cannot be its recovery: leaving `degraded`/`offline`
    /// still takes [`s3drive_pool::HealthConfig::recovery_successes`] successes in a row,
    /// the same rule the tracker applies to a member it watched fail. A fault never
    /// improves a member's state.
    pub fn observe(&self, outcome: HealthOutcome) -> MemberHealth {
        let mut tracker = self.tracker.lock().unwrap_or_else(PoisonError::into_inner);
        tracker.record(outcome);
        let classified = tracker.state();
        let mut runtime = lock_runtime(&self.runtime);
        let previous = runtime.health;
        let recovered = tracker.consecutive_successes() >= tracker.config().recovery_successes;
        let answered = matches!(outcome, HealthOutcome::Ok { .. });
        let waiting_for_recovery = classified == MemberHealth::Healthy
            && matches!(previous, MemberHealth::Degraded | MemberHealth::Offline)
            && !recovered;
        runtime.health = match (previous, classified) {
            (MemberHealth::Full | MemberHealth::ReadOnly, MemberHealth::Offline) => {
                MemberHealth::Offline
            }
            (MemberHealth::Full | MemberHealth::ReadOnly, _) => previous,
            _ if waiting_for_recovery && answered => MemberHealth::Degraded,
            _ if waiting_for_recovery => previous,
            _ => classified,
        };
        runtime.health
    }

    /// Report a failed member call by its class and answer the state it leaves the
    /// member in.
    ///
    /// This is just [`Self::observe`] with an [`s3drive_pool::HealthOutcome::Err`] built
    /// from `kind`: a class that does not count as a fault (`NotFound`) moves nothing and
    /// returns the current health.
    pub fn note_failure(&self, kind: FailureKind) -> MemberHealth {
        let outcome = HealthOutcome::Err {
            kind: kind.into(),
            at: Instant::now(),
        };
        self.observe(outcome)
    }

    /// Where the member sits in the detach story.
    #[must_use]
    pub fn lifecycle(&self) -> MemberLifecycle {
        lock_runtime(&self.runtime).lifecycle
    }

    /// Move the member along the lifecycle, or refuse the jump.
    ///
    /// The transition table lives in [`s3drive_pool`]: this is the one door to it, so a
    /// second writer cannot invent a shortcut. Re-applying the current state is a no-op,
    /// not an error.
    ///
    /// # Errors
    ///
    /// [`LifecycleError`] naming both ends when the jump is not allowed.
    pub fn advance_lifecycle(
        &self,
        next: MemberLifecycle,
    ) -> Result<MemberLifecycle, LifecycleError> {
        let mut runtime = lock_runtime(&self.runtime);
        runtime.lifecycle = runtime.lifecycle.advance(next)?;
        Ok(runtime.lifecycle)
    }

    /// May a read be served from here? A draining, read-only or full member still
    /// holds bytes.
    #[must_use]
    pub fn serves_reads(&self) -> bool {
        self.runtime().serves_reads()
    }

    /// May a new piece land here? Both axes have to agree: the health accepts new
    /// objects and the member is fully attached.
    #[must_use]
    pub fn may_take_new_pieces(&self) -> bool {
        self.runtime().may_take_new_objects()
    }

    /// May a conditional write land here? Health and lifecycle both have to allow it.
    #[must_use]
    pub fn serves_conditional_writes(&self) -> bool {
        self.runtime().serves_conditional_writes()
    }

    /// Is this member a candidate for new pieces at all: its spec accepts new objects
    /// (conditional writes confirmed) and its observed state does too.
    #[must_use]
    pub(crate) fn is_write_eligible(&self) -> bool {
        self.spec.is_write_capable() && self.may_take_new_pieces()
    }
}

fn lock_runtime(runtime: &Mutex<MemberRuntime>) -> MutexGuard<'_, MemberRuntime> {
    runtime.lock().unwrap_or_else(PoisonError::into_inner)
}
