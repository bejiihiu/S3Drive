//! One member as it is *right now*: health and lifecycle together.
//!
//! The two axes are stored separately on purpose, and the only place they meet
//! is here. `MemberHealth` answers "is it answering and taking writes",
//! `MemberLifecycle` answers "where is it in the detach", and a member can be
//! both `Offline` and `Draining` — which is exactly the case a single enum
//! cannot represent.

use serde::{Deserialize, Serialize};

use crate::health::MemberHealth;
use crate::ids::MemberId;
use crate::lifecycle::MemberLifecycle;

/// The observed state of one member at one moment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MemberRuntime {
    /// which member this is.
    pub id: MemberId,
    /// observed health.
    pub health: MemberHealth,
    /// administrative lifecycle.
    pub lifecycle: MemberLifecycle,
    /// when the health was measured, in Unix milliseconds; `0` means "nobody
    /// measured it, this is the configured default".
    pub measured_at_ms: u64,
}

impl MemberRuntime {
    /// A runtime record with no measurement behind it.
    pub fn new(id: MemberId, health: MemberHealth, lifecycle: MemberLifecycle) -> Self {
        Self {
            id,
            health,
            lifecycle,
            measured_at_ms: 0,
        }
    }

    /// A member that just joined the pool and has not been probed yet.
    pub fn attached(id: MemberId) -> Self {
        Self::new(id, MemberHealth::Healthy, MemberLifecycle::Attached)
    }

    /// May a *new* object land here? Both axes have to agree: healthy enough to
    /// take it, and not on its way out of the pool.
    pub fn may_take_new_objects(&self) -> bool {
        self.health.accepts_placement() && self.lifecycle.accepts_placements()
    }

    /// May a read be served from here?
    ///
    /// Wider than placement on purpose: a draining, read-only or full member
    /// still holds bytes, and refusing to read them would turn "we are moving
    /// this member's data" into "your files are gone".
    pub fn serves_reads(&self) -> bool {
        self.health.serves_reads() && self.lifecycle.accepts_reads()
    }

    /// May a conditional write land here?
    pub fn serves_conditional_writes(&self) -> bool {
        self.health.serves_conditional_writes() && self.lifecycle.accepts_placements()
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn member(health: MemberHealth, lifecycle: MemberLifecycle) -> MemberRuntime {
        MemberRuntime {
            measured_at_ms: 1_700_000_000_000,
            ..MemberRuntime::new(MemberId::new("aws-primary").unwrap(), health, lifecycle)
        }
    }

    #[test]
    fn writes_need_a_healthy_attached_member() {
        assert!(member(MemberHealth::Healthy, MemberLifecycle::Attached).may_take_new_objects());
        assert!(
            member(MemberHealth::Degraded, MemberLifecycle::Attached).may_take_new_objects(),
            "degraded still takes writes, placement just scores it lower"
        );
        assert!(!member(MemberHealth::Offline, MemberLifecycle::Attached).may_take_new_objects());
        assert!(!member(MemberHealth::ReadOnly, MemberLifecycle::Attached).may_take_new_objects());
        assert!(!member(MemberHealth::Full, MemberLifecycle::Attached).may_take_new_objects());
        assert!(!member(MemberHealth::Healthy, MemberLifecycle::Draining).may_take_new_objects());
        assert!(!member(MemberHealth::Healthy, MemberLifecycle::Verifying).may_take_new_objects());
    }

    #[test]
    fn reads_survive_being_drained_read_only_and_full() {
        for health in [
            MemberHealth::Healthy,
            MemberHealth::Degraded,
            MemberHealth::ReadOnly,
            MemberHealth::Full,
        ] {
            for lifecycle in [
                MemberLifecycle::Attached,
                MemberLifecycle::Draining,
                MemberLifecycle::Migrating,
                MemberLifecycle::Verifying,
            ] {
                assert!(
                    member(health, lifecycle).serves_reads(),
                    "{health:?}/{lifecycle:?}"
                );
            }
        }
        assert!(!member(MemberHealth::Offline, MemberLifecycle::Attached).serves_reads());
        assert!(!member(MemberHealth::Healthy, MemberLifecycle::Detached).serves_reads());
    }

    #[test]
    fn a_full_member_takes_nothing_new_but_is_still_read() {
        let full = member(MemberHealth::Full, MemberLifecycle::Attached);
        assert!(!full.may_take_new_objects());
        assert!(!full.serves_conditional_writes());
        assert!(full.serves_reads());
    }

    #[test]
    fn health_and_lifecycle_are_both_kept() {
        let draining_and_offline = member(MemberHealth::Offline, MemberLifecycle::Draining);
        assert_eq!(draining_and_offline.health, MemberHealth::Offline);
        assert_eq!(draining_and_offline.lifecycle, MemberLifecycle::Draining);
        // the pair that a single enum could not hold
        let json = serde_json::to_string(&draining_and_offline).unwrap();
        assert_eq!(
            json,
            "{\"id\":\"aws-primary\",\"health\":\"offline\",\"lifecycle\":\"draining\",\
             \"measured_at_ms\":1700000000000}"
        );
        assert_eq!(
            serde_json::from_str::<MemberRuntime>(&json).unwrap(),
            draining_and_offline
        );
    }
}
