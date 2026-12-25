//! What the pool is allowed to claim about capacity, and what one member will
//! admit.
//!
//! The arithmetic of Total/Used/Reserved/Free lives in its own crate; this is
//! the policy that decides which numbers exist at all. Two rules shape it:
//!
//! - `Free` is an *admission budget* the pool enforces, never a claim about
//!   what a provider has left. R2 and B2 will not tell us, MinIO only rejects
//!   after the fact, and AWS reports a daily number that includes versions and
//!   unfinished parts;
//! - `provider` mode is the one exception that is allowed to be unknown, and it
//!   therefore never participates in a write decision here — it produces `None`
//!   where a budget would be.

use std::fmt;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::health::MemberHealth;
use crate::ids::MemberId;
use crate::lifecycle::MemberLifecycle;
use crate::member::{ConditionalWriteSupport, MemberSpec};
use crate::member_set::MemberSet;
use crate::runtime::MemberRuntime;
use s3drive_utils::parse_byte_size;
use s3drive_utils::size::ParseSizeError;

/// Where the numbers behind Total come from.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CapacityMode {
    /// the sum of the members' configured limits. The pool promises not to use
    /// more than that; whether the provider has room is the provider's business.
    #[default]
    Quota,
    /// the provider's own stated total. Only MinIO states one, so this is a
    /// MinIO-shaped mode and it never degrades silently into quota.
    Provider,
    /// one number the operator picks, enforced by our own ledger.
    Virtual,
}

impl CapacityMode {
    /// Whether this mode produces a number the pool enforces on writes.
    pub fn is_admission_budget(self) -> bool {
        matches!(self, CapacityMode::Quota | CapacityMode::Virtual)
    }

    /// The label used in config.
    pub fn as_str(self) -> &'static str {
        match self {
            CapacityMode::Quota => "quota",
            CapacityMode::Provider => "provider",
            CapacityMode::Virtual => "virtual",
        }
    }
}

impl fmt::Display for CapacityMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// How much room the pool is allowed to claim, and under which mode.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapacityPolicy {
    /// quota, provider or virtual.
    pub mode: CapacityMode,
    /// the pool-wide limit. Required by `virtual`, refused everywhere else.
    pub limit: Option<u64>,
    /// allow a virtual limit larger than the members declare. Only meaningful
    /// in `virtual` mode, and refused elsewhere so it cannot be a knob nothing
    /// reads.
    #[serde(default)]
    pub allow_overcommit: bool,
}

/// Why a capacity policy was refused.
/// `#[error]` carries the message; the enum is exempt from per-variant docs.
#[allow(missing_docs)]
#[derive(Debug, Error, PartialEq, Eq)]
pub enum CapacityError {
    #[error("virtual capacity needs a limit; nothing else states one")]
    VirtualWithoutLimit,
    #[error("virtual capacity limit is 0: the pool would admit nothing")]
    ZeroVirtualLimit,
    #[error(
        "provider capacity takes no limit ({limit} bytes); the provider states the total, that is \
         what the mode means"
    )]
    ProviderWithLimit { limit: u64 },
    #[error("allow_overcommit only means something in virtual mode, and this pool is {mode}")]
    OvercommitOutsideVirtual { mode: CapacityMode },
    #[error(
        "virtual limit {limit} exceeds the {configured} bytes the members declare; set \
         allow_overcommit if that is deliberate"
    )]
    LimitAboveConfigured { limit: u64, configured: u64 },
    #[error(transparent)]
    Size(#[from] ParseSizeError),
}

impl CapacityPolicy {
    /// Quota mode: the sum of what the members declare.
    pub fn quota() -> Self {
        Self::default()
    }

    /// Provider mode: whatever the provider states, and nothing we invent.
    pub fn provider() -> Self {
        Self {
            mode: CapacityMode::Provider,
            limit: None,
            allow_overcommit: false,
        }
    }

    /// Virtual mode with a pool-wide limit.
    pub fn virtual_with_limit(limit: u64) -> Self {
        Self {
            mode: CapacityMode::Virtual,
            limit: Some(limit),
            allow_overcommit: false,
        }
    }

    /// Build a policy from a mode and a human byte size (`"3.8TB"`).
    pub fn from_human(mode: CapacityMode, limit: Option<&str>) -> Result<Self, CapacityError> {
        let limit = limit.map(parse_byte_size).transpose()?;
        let policy = Self {
            mode,
            limit,
            allow_overcommit: false,
        };
        policy.validate_structure()?;
        Ok(policy)
    }

    /// The checks that do not need the members.
    pub fn validate_structure(&self) -> Result<(), CapacityError> {
        match (self.mode, self.limit) {
            (CapacityMode::Virtual, None) => return Err(CapacityError::VirtualWithoutLimit),
            (CapacityMode::Virtual, Some(0)) => return Err(CapacityError::ZeroVirtualLimit),
            (CapacityMode::Provider, Some(limit)) => {
                return Err(CapacityError::ProviderWithLimit { limit });
            }
            _ => {}
        }
        if self.allow_overcommit && self.mode != CapacityMode::Virtual {
            return Err(CapacityError::OvercommitOutsideVirtual { mode: self.mode });
        }
        Ok(())
    }

    /// The structural checks plus the one that needs the members: a virtual
    /// limit above what they declare is an overcommit, and overcommit has to be
    /// said out loud.
    pub fn validate(&self, members: &MemberSet) -> Result<(), CapacityError> {
        self.validate_structure()?;
        if let (CapacityMode::Virtual, Some(limit)) = (self.mode, self.limit) {
            let configured: u64 = members
                .iter()
                .filter_map(|member| member.capacity_limit)
                .fold(0, u64::saturating_add);
            if limit > configured && !self.allow_overcommit {
                return Err(CapacityError::LimitAboveConfigured { limit, configured });
            }
        }
        Ok(())
    }

    /// Whether this mode yields a budget the pool can enforce.
    pub fn is_admission_budget(&self) -> bool {
        self.mode.is_admission_budget()
    }

    /// The budget the pool applies to one member, if it has one.
    ///
    /// Quota mode says only what the member declared: `None` there means "the
    /// pool has no number for this member", and an object admits nothing. The
    /// other two modes fall back to the member's own cap, or to no cap at all —
    /// their totals come from elsewhere and this number is only a ceiling.
    pub fn admission_limit(&self, member: &MemberSpec) -> Option<u64> {
        match self.mode {
            CapacityMode::Quota => member.capacity_limit,
            CapacityMode::Virtual | CapacityMode::Provider => {
                member.capacity_limit.or(Some(u64::MAX))
            }
        }
    }

    /// The members that declare no limit. In quota mode each of them admits
    /// zero bytes until one is set; the caller prints this as a load warning
    /// rather than refusing the pool, because an unlimited member can still
    /// hold imported objects and serve reads.
    pub fn members_without_limit<'a>(&self, members: &'a MemberSet) -> Vec<&'a MemberId> {
        if self.mode != CapacityMode::Quota {
            return Vec::new();
        }
        members
            .iter()
            .filter(|member| member.capacity_limit.is_none())
            .map(|member| &member.id)
            .collect()
    }
}

/// How an object is going to be written: the part size the mount uses and the
/// most one PUT can carry.
///
/// Both are mount settings, not pool facts, so they are an argument rather than
/// a field. The defaults mirror the ones in the workspace document (128 MiB
/// parts, 8 MiB single-put threshold).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriteShape {
    /// bytes per part; the object ceiling is this times the member's parts.
    pub part_size: u64,
    /// the largest object one PUT may carry on this mount.
    pub single_put_max: u64,
}

impl Default for WriteShape {
    fn default() -> Self {
        Self {
            part_size: 128 * 1024 * 1024,
            single_put_max: 8 * 1024 * 1024,
        }
    }
}

/// Why a member will not take an object. Every variant names the member and the
/// number that decided it.
/// `#[error]` carries the message; the enum is exempt from per-variant docs.
#[allow(missing_docs)]
#[derive(Debug, Error, PartialEq, Eq)]
pub enum AdmissionRefusal {
    #[error(
        "member {id} cannot take new objects: conditional writes are {conditional_writes:?}, and a \
         pool write always carries a condition"
    )]
    ConditionalWritesUnconfirmed {
        id: MemberId,
        conditional_writes: ConditionalWriteSupport,
    },
    #[error("member {id} is {lifecycle} and takes no new objects")]
    Lifecycle {
        id: MemberId,
        lifecycle: MemberLifecycle,
    },
    #[error("member {id} is {health} and takes no new objects")]
    Health { id: MemberId, health: MemberHealth },
    #[error(
        "member {id} declares a {max_object_bytes}-byte object ceiling, and {size} does not fit"
    )]
    ObjectTooLarge {
        id: MemberId,
        size: u64,
        max_object_bytes: u64,
    },
    #[error(
        "member {id} has no confirmed multipart, so one PUT of at most {single_put_max} bytes is all \
         it can take; {size} is bigger"
    )]
    MultipartUnsupported {
        id: MemberId,
        size: u64,
        single_put_max: u64,
    },
    #[error(
        "member {id} would need {parts} parts of {part_size} bytes for {size} bytes, and it takes \
         {max_parts}"
    )]
    PartLimitExceeded {
        id: MemberId,
        size: u64,
        part_size: u64,
        parts: u64,
        max_parts: u32,
    },
    #[error("member {id} is at {used} of its {limit} bytes; {size} more does not fit")]
    CapacityExceeded {
        id: MemberId,
        limit: u64,
        used: u64,
        size: u64,
    },
    #[error(
        "member {id} declares no capacity_limit and the pool is in quota mode, so it admits nothing \
         until one is set"
    )]
    NoLimitDeclared { id: MemberId },
}

/// The largest single object a member could ever take, given how we write.
///
/// It is a structural ceiling — declared object size, multipart arithmetic or
/// the single-PUT bound — not free space. Whether it fits right now is a
/// separate question with a separate refusal.
pub fn member_max_object_bytes(member: &MemberSpec, shape: WriteShape) -> u64 {
    let declared = member.max_object_bytes.unwrap_or(u64::MAX);
    let write_limit = if member.supports_multipart {
        shape.part_size.saturating_mul(u64::from(member.max_parts))
    } else {
        shape.single_put_max
    };
    declared.min(write_limit)
}

/// May this member take one more object of `size` bytes right now?
///
/// Checks run from the cheapest and most fundamental to the narrowest, so the
/// refusal names the first thing that is wrong rather than the last: a member
/// that cannot honour a condition is not also blamed for capacity.
///
/// `limit` is the budget the pool applies here — see
/// [`CapacityPolicy::admission_limit`]. `used` is what the catalog already
/// counts against it. An empty object needs no room and passes the capacity
/// check on every member that may take objects at all.
pub fn member_admits_bytes(
    member: &MemberSpec,
    runtime: &MemberRuntime,
    size: u64,
    used: u64,
    limit: Option<u64>,
    shape: WriteShape,
) -> Result<(), AdmissionRefusal> {
    if !member.is_write_capable() {
        return Err(AdmissionRefusal::ConditionalWritesUnconfirmed {
            id: member.id.clone(),
            conditional_writes: member.conditional_writes,
        });
    }
    if !runtime.lifecycle.accepts_placements() {
        return Err(AdmissionRefusal::Lifecycle {
            id: member.id.clone(),
            lifecycle: runtime.lifecycle,
        });
    }
    if !runtime.health.accepts_placement() {
        return Err(AdmissionRefusal::Health {
            id: member.id.clone(),
            health: runtime.health,
        });
    }
    if size == 0 {
        return Ok(());
    }
    if let Some(max) = member.max_object_bytes
        && size > max
    {
        return Err(AdmissionRefusal::ObjectTooLarge {
            id: member.id.clone(),
            size,
            max_object_bytes: max,
        });
    }
    if member.supports_multipart {
        let ceiling = shape.part_size.saturating_mul(u64::from(member.max_parts));
        if size > ceiling {
            let part_size = shape.part_size.max(1);
            return Err(AdmissionRefusal::PartLimitExceeded {
                id: member.id.clone(),
                size,
                part_size,
                parts: size.div_ceil(part_size),
                max_parts: member.max_parts,
            });
        }
    } else if size > shape.single_put_max {
        return Err(AdmissionRefusal::MultipartUnsupported {
            id: member.id.clone(),
            size,
            single_put_max: shape.single_put_max,
        });
    }
    match limit {
        None => Err(AdmissionRefusal::NoLimitDeclared {
            id: member.id.clone(),
        }),
        Some(limit) if limit.saturating_sub(used) < size => {
            Err(AdmissionRefusal::CapacityExceeded {
                id: member.id.clone(),
                limit,
                used,
                size,
            })
        }
        Some(_) => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::endpoint::{Endpoint, HostPolicy};
    use crate::member::PROVIDER_MAX_PARTS;
    use crate::provider::ProviderKind;

    fn member(id: &str, limit: Option<u64>) -> MemberSpec {
        let mut spec = MemberSpec::new(
            MemberId::new(id).unwrap(),
            ProviderKind::R2,
            Endpoint::parse(
                &format!("https://{id}.r2.example.com"),
                &HostPolicy::strict(),
            )
            .unwrap(),
            "auto",
            "assets",
        )
        .unwrap();
        spec.capacity_limit = limit;
        spec
    }

    #[test]
    fn virtual_needs_a_limit_and_provider_refuses_one() {
        assert_eq!(
            CapacityPolicy {
                mode: CapacityMode::Virtual,
                limit: None,
                allow_overcommit: false
            }
            .validate_structure(),
            Err(CapacityError::VirtualWithoutLimit)
        );
        assert_eq!(
            CapacityPolicy::virtual_with_limit(0).validate_structure(),
            Err(CapacityError::ZeroVirtualLimit)
        );
        assert_eq!(
            CapacityPolicy {
                mode: CapacityMode::Provider,
                limit: Some(10),
                allow_overcommit: false
            }
            .validate_structure(),
            Err(CapacityError::ProviderWithLimit { limit: 10 })
        );
        assert!(CapacityPolicy::provider().validate_structure().is_ok());
        assert!(CapacityPolicy::quota().validate_structure().is_ok());
    }

    #[test]
    fn overcommit_only_means_something_in_virtual_mode() {
        assert_eq!(
            CapacityPolicy {
                mode: CapacityMode::Quota,
                limit: None,
                allow_overcommit: true
            }
            .validate_structure(),
            Err(CapacityError::OvercommitOutsideVirtual {
                mode: CapacityMode::Quota
            })
        );
    }

    #[test]
    fn a_virtual_limit_above_what_members_declare_is_an_overcommit() {
        let members = MemberSet::new([member("a", Some(100)), member("b", Some(100))]).unwrap();
        let mut policy = CapacityPolicy::virtual_with_limit(300);
        assert_eq!(
            policy.validate(&members),
            Err(CapacityError::LimitAboveConfigured {
                limit: 300,
                configured: 200
            })
        );
        policy.allow_overcommit = true;
        assert!(policy.validate(&members).is_ok());
        assert!(
            CapacityPolicy::virtual_with_limit(200)
                .validate(&members)
                .is_ok()
        );
    }

    #[test]
    fn only_quota_and_virtual_produce_a_budget() {
        assert!(CapacityPolicy::quota().is_admission_budget());
        assert!(CapacityPolicy::virtual_with_limit(1).is_admission_budget());
        assert!(!CapacityPolicy::provider().is_admission_budget());
    }

    #[test]
    fn quota_names_the_members_that_declare_no_limit() {
        let members = MemberSet::new([member("a", Some(100)), member("b", None)]).unwrap();
        let without = CapacityPolicy::quota().members_without_limit(&members);
        assert_eq!(without.len(), 1);
        assert_eq!(without[0].as_str(), "b");
        assert!(
            CapacityPolicy::provider()
                .members_without_limit(&members)
                .is_empty()
        );
        assert_eq!(
            CapacityPolicy::quota()
                .admission_limit(members.by_id(&MemberId::new("b").unwrap()).unwrap()),
            None,
            "quota makes no claim for a member that stated none"
        );
        assert_eq!(
            CapacityPolicy::quota()
                .admission_limit(members.by_id(&MemberId::new("a").unwrap()).unwrap()),
            Some(100)
        );
        assert_eq!(
            CapacityPolicy::virtual_with_limit(500)
                .admission_limit(members.by_id(&MemberId::new("b").unwrap()).unwrap()),
            Some(u64::MAX),
            "a virtual pool enforces the pool number, not a member one"
        );
    }

    #[test]
    fn human_sizes_parse_and_are_checked() {
        let policy = CapacityPolicy::from_human(CapacityMode::Virtual, Some("3.8TB")).unwrap();
        assert_eq!(policy.limit, Some(3_800_000_000_000));
        assert_eq!(
            CapacityPolicy::from_human(CapacityMode::Virtual, None),
            Err(CapacityError::VirtualWithoutLimit)
        );
        assert!(matches!(
            CapacityPolicy::from_human(CapacityMode::Quota, Some("lots")),
            Err(CapacityError::Size(_))
        ));
    }

    #[test]
    fn the_object_ceiling_is_the_smaller_of_declared_and_multipart() {
        let mut spec = member("a", Some(1 << 40));
        let shape = WriteShape {
            part_size: 128 * 1024 * 1024,
            single_put_max: 8 * 1024 * 1024,
        };
        assert_eq!(
            member_max_object_bytes(&spec, shape),
            128 * 1024 * 1024 * 10_000
        );
        spec.max_object_bytes = Some(1000);
        assert_eq!(member_max_object_bytes(&spec, shape), 1000);
        spec.max_object_bytes = None;
        spec.supports_multipart = false;
        assert_eq!(member_max_object_bytes(&spec, shape), 8 * 1024 * 1024);
        spec.max_parts = 1;
        spec.supports_multipart = true;
        assert_eq!(member_max_object_bytes(&spec, shape), 128 * 1024 * 1024);
    }

    #[test]
    fn admissions_refuse_by_name() {
        let shape = WriteShape::default();
        let mut spec = member("a", Some(1000));
        let attached = MemberRuntime::attached(spec.id.clone());
        let limit = Some(1000);

        assert_eq!(
            super::member_admits_bytes(&spec, &attached, 10, 0, limit, shape),
            Err(AdmissionRefusal::ConditionalWritesUnconfirmed {
                id: spec.id.clone(),
                conditional_writes: ConditionalWriteSupport::Unknown
            })
        );
        spec.conditional_writes = ConditionalWriteSupport::Confirmed;
        assert!(super::member_admits_bytes(&spec, &attached, 10, 0, limit, shape).is_ok());

        let full = MemberRuntime::new(
            spec.id.clone(),
            MemberHealth::Full,
            MemberLifecycle::Attached,
        );
        assert_eq!(
            super::member_admits_bytes(&spec, &full, 10, 0, limit, shape),
            Err(AdmissionRefusal::Health {
                id: spec.id.clone(),
                health: MemberHealth::Full
            })
        );
        let draining = MemberRuntime::new(
            spec.id.clone(),
            MemberHealth::Healthy,
            MemberLifecycle::Draining,
        );
        assert_eq!(
            super::member_admits_bytes(&spec, &draining, 10, 0, limit, shape),
            Err(AdmissionRefusal::Lifecycle {
                id: spec.id.clone(),
                lifecycle: MemberLifecycle::Draining
            })
        );
        assert_eq!(
            super::member_admits_bytes(&spec, &attached, 2000, 0, limit, shape),
            Err(AdmissionRefusal::CapacityExceeded {
                id: spec.id.clone(),
                limit: 1000,
                used: 0,
                size: 2000
            })
        );
        assert_eq!(
            super::member_admits_bytes(&spec, &attached, 501, 500, limit, shape),
            Err(AdmissionRefusal::CapacityExceeded {
                id: spec.id.clone(),
                limit: 1000,
                used: 500,
                size: 501
            })
        );
        assert!(super::member_admits_bytes(&spec, &attached, 500, 500, limit, shape).is_ok());
        assert_eq!(
            super::member_admits_bytes(&spec, &attached, 10, 0, None, shape),
            Err(AdmissionRefusal::NoLimitDeclared {
                id: spec.id.clone()
            })
        );
        assert!(
            super::member_admits_bytes(&spec, &attached, 0, 0, None, shape).is_ok(),
            "an empty object needs no room"
        );
    }

    #[test]
    fn object_and_part_ceilings_refuse_by_name() {
        let shape = WriteShape {
            part_size: 1000,
            single_put_max: 500,
        };
        let mut spec = member("a", Some(1 << 40));
        spec.conditional_writes = ConditionalWriteSupport::Confirmed;
        let attached = MemberRuntime::attached(spec.id.clone());
        let limit = Some(1 << 40);

        spec.max_object_bytes = Some(100);
        assert_eq!(
            super::member_admits_bytes(&spec, &attached, 200, 0, limit, shape),
            Err(AdmissionRefusal::ObjectTooLarge {
                id: spec.id.clone(),
                size: 200,
                max_object_bytes: 100
            })
        );

        spec.max_object_bytes = None;
        spec.max_parts = 2;
        assert_eq!(
            super::member_admits_bytes(&spec, &attached, 2500, 0, limit, shape),
            Err(AdmissionRefusal::PartLimitExceeded {
                id: spec.id.clone(),
                size: 2500,
                part_size: 1000,
                parts: 3,
                max_parts: 2
            })
        );
        assert!(super::member_admits_bytes(&spec, &attached, 2000, 0, limit, shape).is_ok());

        spec.supports_multipart = false;
        spec.max_parts = PROVIDER_MAX_PARTS;
        assert_eq!(
            super::member_admits_bytes(&spec, &attached, 501, 0, limit, shape),
            Err(AdmissionRefusal::MultipartUnsupported {
                id: spec.id.clone(),
                size: 501,
                single_put_max: 500
            })
        );
    }
}
