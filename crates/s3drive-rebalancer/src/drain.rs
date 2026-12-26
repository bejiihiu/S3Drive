//! The drain step: for a member on its way out, what the catalog says to do next.
//!
//! This is the *lifecycle* half of removing a member safely. It reads what the
//! catalog knows — how many piece rows still live on the member, whether any
//! journal intent still names it, and whether verification came back clean — and
//! returns the one legal next state. It never performs the transition: the pool's
//! [`MemberLifecycle::advance`] owns that, and it is a catalog write the caller
//! makes. It never copies bytes either; moving them is the piece mover's job.
//!
//! The rule that matters most: a member with live piece rows (or an intent still
//! in flight) can **not** reach [`MemberLifecycle::Detached`], whatever the
//! verification report says. Detaching it would strand bytes nobody reads, which
//! is exactly the failure a drain exists to prevent.

use s3drive_pool::{MemberId, MemberLifecycle};

/// What the catalog says about a member that is being removed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DrainState {
    /// the member.
    pub member: MemberId,
    /// where it sits in the remove-it-safely story now.
    pub lifecycle: MemberLifecycle,
    /// how many piece rows still live on this member.
    pub live_objects: u64,
    /// the logical bytes those pieces account for.
    pub bytes_remaining: u64,
    /// how many unfinished journal intents name this member (as source or
    /// destination).
    pub open_intents: u64,
    /// whether a verification pass over this member came back clean.
    pub verification_clean: bool,
}

impl DrainState {
    /// A member in `lifecycle` with nothing counted yet: no piece rows, no intents,
    /// verification not run.
    pub fn new(member: MemberId, lifecycle: MemberLifecycle) -> Self {
        Self {
            member,
            lifecycle,
            live_objects: 0,
            bytes_remaining: 0,
            open_intents: 0,
            verification_clean: false,
        }
    }

    /// Record what still lives there.
    #[must_use]
    pub fn with_objects(mut self, objects: u64, bytes: u64) -> Self {
        self.live_objects = objects;
        self.bytes_remaining = bytes;
        self
    }

    /// Record how many intents are still open.
    #[must_use]
    pub fn with_open_intents(mut self, intents: u64) -> Self {
        self.open_intents = intents;
        self
    }

    /// Record whether verification came back clean.
    #[must_use]
    pub fn with_verification(mut self, clean: bool) -> Self {
        self.verification_clean = clean;
        self
    }

    /// Is the member empty and quiet, so nothing more has to move or settle?
    pub fn is_empty(&self) -> bool {
        self.live_objects == 0 && self.open_intents == 0
    }
}

/// The one legal next move for a draining member.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrainNext {
    /// `draining -> migrating`: begin moving the pieces off the member.
    StartMigration,
    /// Stay in `migrating`: pieces or intents are still being worked through.
    KeepMoving {
        /// pieces still to move.
        objects: u64,
        /// bytes those pieces account for.
        bytes: u64,
    },
    /// `migrating -> verifying`: nothing lives here any more, so it can be checked.
    BeginVerification,
    /// `verifying -> migrating`: the report was not clean, or something still lives
    /// here, so go back and move it.
    ResumeMigration,
    /// `verifying -> detached`: empty, quiet and verified — the member may go.
    Detach,
    /// `attached` or `detached`: there is nothing to drain.
    Idle,
}

impl DrainNext {
    /// The lifecycle state this step advances to, or `None` when the member stays
    /// where it is (a wait, or nothing to do).
    pub fn target(self) -> Option<MemberLifecycle> {
        match self {
            DrainNext::StartMigration | DrainNext::ResumeMigration => {
                Some(MemberLifecycle::Migrating)
            }
            DrainNext::BeginVerification => Some(MemberLifecycle::Verifying),
            DrainNext::Detach => Some(MemberLifecycle::Detached),
            DrainNext::KeepMoving { .. } | DrainNext::Idle => None,
        }
    }

    /// Whether this step would detach the member.
    pub fn is_detach(self) -> bool {
        matches!(self, DrainNext::Detach)
    }
}

/// What the drain step decided, with the counts it decided from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DrainProgress {
    /// the member this is about.
    pub member: MemberId,
    /// its lifecycle now.
    pub lifecycle: MemberLifecycle,
    /// live piece rows still on it.
    pub live_objects: u64,
    /// bytes those pieces account for.
    pub bytes_remaining: u64,
    /// open intents still naming it.
    pub open_intents: u64,
    /// whether verification came back clean.
    pub verification_clean: bool,
    /// the one legal next step.
    pub next: DrainNext,
}

impl DrainProgress {
    /// May this member be detached right now? Only when it is verifying, the report
    /// is clean, and nothing lives on it or is in flight.
    pub fn can_detach(&self) -> bool {
        self.lifecycle == MemberLifecycle::Verifying
            && self.verification_clean
            && self.live_objects == 0
            && self.open_intents == 0
    }

    /// Is there anything left for a person to wait on?
    pub fn is_settled(&self) -> bool {
        matches!(
            self.next,
            DrainNext::Detach | DrainNext::Idle | DrainNext::BeginVerification
        )
    }
}

/// Decide what to do next for a member being removed.
///
/// The transitions it can return are exactly the ones
/// [`MemberLifecycle::advance`] allows from the member's current state; it never
/// performs one. A member with live piece rows or an open intent is never told to
/// detach.
pub fn drain_step(state: &DrainState) -> DrainProgress {
    let next = match state.lifecycle {
        MemberLifecycle::Detached | MemberLifecycle::Attached => DrainNext::Idle,
        MemberLifecycle::Draining => DrainNext::StartMigration,
        MemberLifecycle::Migrating => {
            if state.is_empty() {
                DrainNext::BeginVerification
            } else {
                DrainNext::KeepMoving {
                    objects: state.live_objects,
                    bytes: state.bytes_remaining,
                }
            }
        }
        MemberLifecycle::Verifying => {
            // the hard gate: bytes on the member, or an intent mid-flight, means it
            // is not empty no matter what the verification report says
            if !state.verification_clean || !state.is_empty() {
                DrainNext::ResumeMigration
            } else {
                DrainNext::Detach
            }
        }
    };

    DrainProgress {
        member: state.member.clone(),
        lifecycle: state.lifecycle,
        live_objects: state.live_objects,
        bytes_remaining: state.bytes_remaining,
        open_intents: state.open_intents,
        verification_clean: state.verification_clean,
        next,
    }
}
