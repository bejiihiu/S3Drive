//! Where the pool's own bookkeeping lives.
//!
//! One member is *pinned* as the control member: the exclusive lock, the
//! catalog records and the journal all sit under the reserved prefix there, and
//! keys under that prefix never follow placement. That is a decision, not an
//! optimisation — a lock that two mounts place on two different members is not
//! a lock, and the whole managed single-writer story depends on it.
//!
//! Because those objects are coordination objects, the control member has to
//! honour `If-None-Match`. A member that ignores the header answers 200 to a
//! create that should have answered 412, and the second mount then believes it
//! holds the lock. So `conditional_writes = confirmed` is a load requirement
//! here, not a preference.

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::ids::MemberId;
use crate::lifecycle::MemberLifecycle;
use crate::member::ConditionalWriteSupport;
use crate::member_set::MemberSet;
use crate::runtime::MemberRuntime;

/// How many namespace mutations may pass before a snapshot is written.
pub const DEFAULT_SNAPSHOT_EVERY_OPS: u32 = 5_000;

/// Which member holds the control area, and what gets written there.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetadataPolicy {
    /// the pinned member. `member` is the document key.
    #[serde(alias = "member")]
    pub control_member: MemberId,
    /// whether the append-only journal is written. Turning it off leaves the
    /// catalog with no off-machine recovery, so it is refused.
    #[serde(default = "default_true")]
    pub journal: bool,
    /// whether snapshots are written.
    #[serde(default = "default_true")]
    pub snapshots: bool,
    /// namespace mutations between snapshots. `snapshot_every_mutations` is the
    /// document key from the design.
    #[serde(default = "default_every", alias = "snapshot_every_mutations")]
    pub snapshot_every_ops: u32,
}

fn default_true() -> bool {
    true
}

fn default_every() -> u32 {
    DEFAULT_SNAPSHOT_EVERY_OPS
}

impl MetadataPolicy {
    /// The default policy: journal and snapshots on, a snapshot every
    /// [`DEFAULT_SNAPSHOT_EVERY_OPS`] mutations.
    pub fn new(control_member: MemberId) -> Self {
        Self {
            control_member,
            journal: true,
            snapshots: true,
            snapshot_every_ops: DEFAULT_SNAPSHOT_EVERY_OPS,
        }
    }

    /// Check the policy against the members it names.
    pub fn validate(&self, members: &MemberSet) -> Result<(), MetadataError> {
        let Some(control) = members.by_id(&self.control_member) else {
            return Err(MetadataError::ControlMemberMissing {
                id: self.control_member.clone(),
            });
        };
        if !control.conditional_writes.is_confirmed() {
            return Err(MetadataError::ControlMemberCannotCoordinate {
                id: self.control_member.clone(),
                conditional_writes: control.conditional_writes,
            });
        }
        if !self.journal {
            return Err(MetadataError::JournalDisabled);
        }
        if !self.snapshots {
            return Err(MetadataError::SnapshotsDisabled);
        }
        if self.snapshot_every_ops == 0 {
            return Err(MetadataError::SnapshotsWithoutInterval);
        }
        Ok(())
    }

    /// Check the control member's lifecycle, when the catalog says what it is.
    ///
    /// The configured document cannot know this — lifecycle only moves by an
    /// explicit command — so it is a separate call the runtime makes before it
    /// writes a control object.
    pub fn validate_lifecycle(&self, runtime: &MemberRuntime) -> Result<(), MetadataError> {
        if runtime.id != self.control_member {
            return Err(MetadataError::ControlMemberMissing {
                id: self.control_member.clone(),
            });
        }
        if !runtime.lifecycle.accepts_placements() {
            return Err(MetadataError::ControlMemberNotAttached {
                id: self.control_member.clone(),
                lifecycle: runtime.lifecycle,
            });
        }
        Ok(())
    }
}

/// Why a metadata policy was refused.
/// `#[error]` carries the message; the enum is exempt from per-variant docs.
#[allow(missing_docs)]
#[derive(Debug, Error, PartialEq, Eq)]
pub enum MetadataError {
    #[error("the control member {id} is not a member of this pool")]
    ControlMemberMissing { id: MemberId },
    #[error(
        "the control member {id} has conditional_writes = {conditional_writes}, and the lock, the \
         catalog records and the journal all need If-None-Match; a member that ignores it loses the \
         lock silently"
    )]
    ControlMemberCannotCoordinate {
        id: MemberId,
        conditional_writes: ConditionalWriteSupport,
    },
    #[error("the control member {id} is {lifecycle} and cannot hold the control objects")]
    ControlMemberNotAttached {
        id: MemberId,
        lifecycle: MemberLifecycle,
    },
    #[error("journal = false leaves the pool with no off-machine recovery; it is not a choice")]
    JournalDisabled,
    #[error("snapshots = false leaves the pool with no off-machine recovery; it is not a choice")]
    SnapshotsDisabled,
    #[error(
        "snapshots are on but snapshot_every_ops is 0; a snapshot every 0 operations never fires"
    )]
    SnapshotsWithoutInterval,
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::endpoint::{Endpoint, HostPolicy};
    use crate::member::MemberSpec;
    use crate::provider::ProviderKind;

    fn member(id: &str, writes: ConditionalWriteSupport) -> MemberSpec {
        let mut spec = MemberSpec::new(
            MemberId::new(id).unwrap(),
            ProviderKind::S3,
            Endpoint::parse(&format!("https://{id}.example.com"), &HostPolicy::strict()).unwrap(),
            "eu-central-1",
            "projects",
        )
        .unwrap();
        spec.conditional_writes = writes;
        spec
    }

    #[test]
    fn the_control_member_must_exist() {
        let members = MemberSet::new([member("aws", ConditionalWriteSupport::Confirmed)]).unwrap();
        assert_eq!(
            MetadataPolicy::new(MemberId::new("gone").unwrap()).validate(&members),
            Err(MetadataError::ControlMemberMissing {
                id: MemberId::new("gone").unwrap()
            })
        );
    }

    #[test]
    fn the_control_member_must_honour_conditions() {
        let members = MemberSet::new([member("aws", ConditionalWriteSupport::Unknown)]).unwrap();
        assert_eq!(
            MetadataPolicy::new(MemberId::new("aws").unwrap()).validate(&members),
            Err(MetadataError::ControlMemberCannotCoordinate {
                id: MemberId::new("aws").unwrap(),
                conditional_writes: ConditionalWriteSupport::Unknown
            })
        );
        let members = MemberSet::new([member("aws", ConditionalWriteSupport::Confirmed)]).unwrap();
        assert!(
            MetadataPolicy::new(MemberId::new("aws").unwrap())
                .validate(&members)
                .is_ok()
        );
    }

    #[test]
    fn the_two_recovery_switches_cannot_be_turned_off() {
        let members = MemberSet::new([member("aws", ConditionalWriteSupport::Confirmed)]).unwrap();
        let mut policy = MetadataPolicy::new(MemberId::new("aws").unwrap());
        policy.journal = false;
        assert_eq!(
            policy.validate(&members),
            Err(MetadataError::JournalDisabled)
        );
        policy.journal = true;
        policy.snapshots = false;
        assert_eq!(
            policy.validate(&members),
            Err(MetadataError::SnapshotsDisabled)
        );
        policy.snapshots = true;
        policy.snapshot_every_ops = 0;
        assert_eq!(
            policy.validate(&members),
            Err(MetadataError::SnapshotsWithoutInterval)
        );
    }

    #[test]
    fn the_control_member_has_to_be_attached() {
        let policy = MetadataPolicy::new(MemberId::new("aws").unwrap());
        let draining = MemberRuntime::new(
            MemberId::new("aws").unwrap(),
            crate::health::MemberHealth::Healthy,
            MemberLifecycle::Draining,
        );
        assert_eq!(
            policy.validate_lifecycle(&draining),
            Err(MetadataError::ControlMemberNotAttached {
                id: MemberId::new("aws").unwrap(),
                lifecycle: MemberLifecycle::Draining
            })
        );
        let attached = MemberRuntime::attached(MemberId::new("aws").unwrap());
        assert!(policy.validate_lifecycle(&attached).is_ok());
    }

    #[test]
    fn the_document_keys_are_accepted() {
        let json = r#"{"member":"aws","snapshot_every_mutations":100}"#;
        let policy: MetadataPolicy = serde_json::from_str(json).unwrap();
        assert_eq!(policy.control_member.as_str(), "aws");
        assert_eq!(policy.snapshot_every_ops, 100);
        assert!(policy.journal && policy.snapshots);
        assert!(
            serde_json::to_string(&policy)
                .unwrap()
                .contains("snapshot_every_ops")
        );
    }
}
