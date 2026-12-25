//! The member lifecycle: the axis that only moves by an explicit command.
//!
//! `Attached -> Draining -> Migrating -> Verifying -> Detached`. Health can
//! flip at any moment from evidence; this cannot, because every step is a
//! promise about where the member's bytes are. A jump that skips a step is
//! refused with both ends named, so a caller cannot quietly invent a shortcut.

use std::fmt;

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Where a member sits in the remove-it-safely story.
#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
#[serde(rename_all = "lowercase")]
pub enum MemberLifecycle {
    /// a member of the pool; new objects may land here.
    #[default]
    Attached,
    /// being emptied; still readable, takes nothing new.
    Draining,
    /// a move plan is running against it.
    Migrating,
    /// empty; waiting for the verification report that lets it go.
    Verifying,
    /// gone from the pool. Nothing reads or writes it any more.
    Detached,
}

/// A transition that the lifecycle does not allow.
#[derive(Debug, Error, PartialEq, Eq)]
#[error(
    "a member cannot move from {from} to {to}; the only transitions are \
     attached -> draining, draining -> migrating (or back to attached), \
     migrating -> verifying, and verifying -> detached (or back to migrating)"
)]
pub struct LifecycleError {
    /// where the member is now.
    pub from: MemberLifecycle,
    /// where the caller tried to take it.
    pub to: MemberLifecycle,
}

impl MemberLifecycle {
    /// Apply a transition, or refuse it and say which pair was refused.
    ///
    /// Re-applying the current state is a no-op, not an error: a catalog write
    /// that lands twice must not fail the second time.
    pub fn advance(self, next: MemberLifecycle) -> Result<MemberLifecycle, LifecycleError> {
        if self == next {
            return Ok(next);
        }
        let allowed = match self {
            MemberLifecycle::Attached => next == MemberLifecycle::Draining,
            MemberLifecycle::Draining => {
                matches!(next, MemberLifecycle::Migrating | MemberLifecycle::Attached)
            }
            MemberLifecycle::Migrating => next == MemberLifecycle::Verifying,
            MemberLifecycle::Verifying => {
                matches!(next, MemberLifecycle::Detached | MemberLifecycle::Migrating)
            }
            MemberLifecycle::Detached => false,
        };
        if allowed {
            Ok(next)
        } else {
            Err(LifecycleError {
                from: self,
                to: next,
            })
        }
    }

    /// `Detached` is the end: nothing follows it.
    pub fn is_terminal(self) -> bool {
        self == MemberLifecycle::Detached
    }

    /// May a new object land here? Only a member that is fully attached: a
    /// draining or verifying one is on its way out, whatever its health says.
    pub fn accepts_placements(self) -> bool {
        self == MemberLifecycle::Attached
    }

    /// May a read be served? Everything that still has its bytes, which is
    /// everything before `Detached`.
    pub fn accepts_reads(self) -> bool {
        self != MemberLifecycle::Detached
    }

    /// The label used in status output and in the catalog.
    pub fn as_str(self) -> &'static str {
        match self {
            MemberLifecycle::Attached => "attached",
            MemberLifecycle::Draining => "draining",
            MemberLifecycle::Migrating => "migrating",
            MemberLifecycle::Verifying => "verifying",
            MemberLifecycle::Detached => "detached",
        }
    }
}

impl fmt::Display for MemberLifecycle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use MemberLifecycle::{Attached, Detached, Draining, Migrating, Verifying};

    #[test]
    fn the_whole_chain_runs() {
        let state = Attached
            .advance(Draining)
            .unwrap()
            .advance(Migrating)
            .unwrap()
            .advance(Verifying)
            .unwrap()
            .advance(Detached)
            .unwrap();
        assert_eq!(state, Detached);
        assert!(state.is_terminal());
    }

    #[test]
    fn two_steps_are_allowed_backwards() {
        assert_eq!(Draining.advance(Attached).unwrap(), Attached);
        assert_eq!(Verifying.advance(Migrating).unwrap(), Migrating);
        assert_eq!(Attached.advance(Attached).unwrap(), Attached);
    }

    #[test]
    fn a_jump_is_refused_with_both_ends_named() {
        assert_eq!(
            Attached.advance(Detached),
            Err(LifecycleError {
                from: Attached,
                to: Detached
            })
        );
        assert_eq!(
            Attached.advance(Verifying),
            Err(LifecycleError {
                from: Attached,
                to: Verifying
            })
        );
        assert_eq!(
            Migrating.advance(Detached),
            Err(LifecycleError {
                from: Migrating,
                to: Detached
            })
        );
        for next in [Attached, Draining, Migrating, Verifying] {
            assert!(Detached.advance(next).is_err(), "detached is terminal");
        }
        assert_eq!(Detached.advance(Detached).unwrap(), Detached);
        let message = Attached.advance(Detached).unwrap_err().to_string();
        assert!(message.contains("attached") && message.contains("detached"));
    }

    #[test]
    fn placement_and_reads_follow_the_lifecycle() {
        assert!(Attached.accepts_placements());
        for state in [Draining, Migrating, Verifying, Detached] {
            assert!(!state.accepts_placements(), "{state} takes no new objects");
        }
        for state in [Attached, Draining, Migrating, Verifying] {
            assert!(state.accepts_reads(), "{state} still has its bytes");
        }
        assert!(!Detached.accepts_reads());
    }
}
