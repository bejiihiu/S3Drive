//! The one question the write path asks: may this object land, and where.
//!
//! The answer is never "well, mostly": an admission either names a member and the
//! exact byte count, or it is refused with the numbers that decided it. Nothing
//! here clamps a request to the free space, because a clamped write is a write
//! that silently lands partly somewhere and then fails at the multipart complete.

use s3drive_pool::{MemberHealth, MemberId};
use serde::{Deserialize, Serialize};

use crate::arithmetic::{free_of, member_total};
use crate::error::CapacityError;
use crate::limits::PoolLimits;
use crate::totals::PoolMember;

/// What a caller wants to write, and whom it asks.
#[derive(Debug, Clone, Copy)]
pub struct AdmissionRequest<'a> {
    /// the pool's mode and knobs.
    pub limits: &'a PoolLimits,
    /// the member set, in the caller's priority order.
    pub members: &'a [PoolMember],
    /// `Some` when placement has already chosen a member; `None` asks the pool
    /// whether *anybody* can take it.
    pub target: Option<&'a MemberId>,
    /// the object's size in bytes. An empty object needs no room.
    pub bytes: u64,
}

/// The write the pool will actually accept.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Admission {
    /// where it may land.
    pub member: MemberId,
    /// how many bytes were admitted.
    pub bytes: u64,
}

/// Decide whether one write may proceed.
///
/// Without a target this answers "is there room anywhere" and names the first
/// member in the caller's order that has it — the order is the caller's priority
/// and no balancing happens here. Placement owns the choice of member; this
/// function owns whether the chosen one can still take the bytes.
///
/// A member that is not eligible (full, read-only, draining, migrating) is
/// refused by name rather than reported as having no room, because "set a limit"
/// and "it is full" are different instructions to a human.
pub fn admit(request: &AdmissionRequest<'_>) -> Result<Admission, CapacityError> {
    if let Some(max) = request.limits.max_object_bytes
        && request.bytes > max
    {
        return Err(CapacityError::ObjectTooLarge {
            bytes: request.bytes,
            max_object_bytes: max,
        });
    }

    match request.target {
        Some(id) => admit_to(request, id),
        None => admit_anywhere(request),
    }
}

fn admit_to(request: &AdmissionRequest<'_>, id: &MemberId) -> Result<Admission, CapacityError> {
    let member = request
        .members
        .iter()
        .find(|member| &member.capacity.id == id)
        .ok_or_else(|| CapacityError::UnknownMember(id.clone()))?;

    if member.health == MemberHealth::Offline {
        return Err(CapacityError::MemberOffline(id.clone()));
    }
    if !member.write_eligible() {
        return Err(CapacityError::MemberNotEligible {
            member: id.clone(),
            health: member.health,
            lifecycle: member.lifecycle,
        });
    }
    if member_total(&member.capacity, request.limits).is_none() {
        return Err(CapacityError::NoLimitDeclared { member: id.clone() });
    }

    let free = free_of(&member.capacity, request.limits);
    if request.bytes > free {
        return Err(CapacityError::NoRoom {
            member: id.clone(),
            need: request.bytes,
            free,
        });
    }
    Ok(Admission {
        member: id.clone(),
        bytes: request.bytes,
    })
}

fn admit_anywhere(request: &AdmissionRequest<'_>) -> Result<Admission, CapacityError> {
    let mut any_eligible = false;
    let mut first_offline: Option<&MemberId> = None;
    for member in request.members {
        if member.health == MemberHealth::Offline {
            first_offline.get_or_insert(&member.capacity.id);
            continue;
        }
        if !member.write_eligible() {
            continue;
        }
        any_eligible = true;
        let free = free_of(&member.capacity, request.limits);
        if request.bytes <= free {
            return Ok(Admission {
                member: member.capacity.id.clone(),
                bytes: request.bytes,
            });
        }
    }

    Err(match (any_eligible, first_offline) {
        // Nothing to write to and nothing reachable: the honest answer is the
        // first member we could not reach, not "full".
        (false, Some(id)) => CapacityError::MemberOffline(id.clone()),
        _ => CapacityError::AllMembersFull,
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::info::MemberCapacity;
    use s3drive_pool::{CapacityPolicy, MemberLifecycle};

    fn id(raw: &str) -> MemberId {
        MemberId::new(raw).unwrap()
    }

    fn member(raw: &str, limit: Option<u64>, used: u64) -> PoolMember {
        let mut capacity = MemberCapacity::new(id(raw));
        capacity.limit = limit;
        capacity.indexed_used = used;
        PoolMember::new(capacity, MemberHealth::Healthy, MemberLifecycle::Attached)
    }

    fn ask<'a>(
        limits: &'a PoolLimits,
        members: &'a [PoolMember],
        target: Option<&'a MemberId>,
        bytes: u64,
    ) -> Result<Admission, CapacityError> {
        admit(&AdmissionRequest {
            limits,
            members,
            target,
            bytes,
        })
    }

    #[test]
    fn a_named_member_with_room_admits_the_exact_bytes() {
        let limits = PoolLimits::default();
        let members = [member("a", Some(1000), 100)];
        assert_eq!(
            ask(&limits, &members, Some(&id("a")), 900).unwrap(),
            Admission {
                member: id("a"),
                bytes: 900
            }
        );
    }

    #[test]
    fn a_named_member_without_room_is_refused_with_the_numbers() {
        let limits = PoolLimits::default();
        let members = [member("a", Some(1000), 100)];
        assert_eq!(
            ask(&limits, &members, Some(&id("a")), 901),
            Err(CapacityError::NoRoom {
                member: id("a"),
                need: 901,
                free: 900
            })
        );
    }

    #[test]
    fn a_member_that_states_no_limit_is_refused_for_that_reason() {
        let limits = PoolLimits::default();
        let members = [member("a", None, 0)];
        assert_eq!(
            ask(&limits, &members, Some(&id("a")), 1),
            Err(CapacityError::NoLimitDeclared { member: id("a") })
        );
        assert!(
            ask(&limits, &members, Some(&id("a")), 0).is_err(),
            "an empty object still has nowhere to land without a total"
        );
    }

    #[test]
    fn an_offline_member_is_refused_by_name_not_by_room() {
        let limits = PoolLimits::default();
        let mut offline = member("a", Some(1000), 0);
        offline.health = MemberHealth::Offline;
        assert_eq!(
            ask(&limits, &[offline], Some(&id("a")), 1),
            Err(CapacityError::MemberOffline(id("a")))
        );
    }

    #[test]
    fn a_full_or_draining_member_is_refused_as_ineligible() {
        let limits = PoolLimits::default();
        let mut full = member("a", Some(1000), 0);
        full.health = MemberHealth::Full;
        assert_eq!(
            ask(&limits, &[full], Some(&id("a")), 1),
            Err(CapacityError::MemberNotEligible {
                member: id("a"),
                health: MemberHealth::Full,
                lifecycle: MemberLifecycle::Attached
            })
        );

        let mut draining = member("a", Some(1000), 0);
        draining.lifecycle = MemberLifecycle::Draining;
        assert!(matches!(
            ask(&limits, &[draining], Some(&id("a")), 1),
            Err(CapacityError::MemberNotEligible { .. })
        ));
    }

    #[test]
    fn an_unknown_member_is_named() {
        let limits = PoolLimits::default();
        let members = [member("a", Some(1000), 0)];
        assert_eq!(
            ask(&limits, &members, Some(&id("b")), 1),
            Err(CapacityError::UnknownMember(id("b")))
        );
    }

    #[test]
    fn anywhere_takes_the_first_member_in_the_callers_order_that_fits() {
        let limits = PoolLimits::default();
        let members = [member("full", Some(100), 100), member("b", Some(1000), 0)];
        assert_eq!(
            ask(&limits, &members, None, 500).unwrap(),
            Admission {
                member: id("b"),
                bytes: 500
            }
        );
    }

    #[test]
    fn anywhere_reports_all_full_only_when_nobody_eligible_has_room() {
        let limits = PoolLimits::default();
        let members = [member("a", Some(100), 100), member("b", Some(100), 100)];
        assert_eq!(
            ask(&limits, &members, None, 1),
            Err(CapacityError::AllMembersFull)
        );

        let mut offline = member("c", Some(100), 0);
        offline.health = MemberHealth::Offline;
        assert_eq!(
            ask(&limits, &[members[0].clone(), offline], None, 1),
            Err(CapacityError::AllMembersFull),
            "one offline member does not make the pool 'offline' when another is merely full"
        );
    }

    #[test]
    fn an_unreachable_pool_says_offline() {
        let limits = PoolLimits::default();
        let mut offline = member("a", Some(100), 0);
        offline.health = MemberHealth::Offline;
        assert_eq!(
            ask(&limits, &[offline], None, 1),
            Err(CapacityError::MemberOffline(id("a")))
        );
    }

    #[test]
    fn an_object_over_the_pools_ceiling_is_refused_before_any_room_check() {
        let limits = PoolLimits::default().with_max_object_bytes(100);
        let members = [member("a", Some(0), 0)];
        assert_eq!(
            ask(&limits, &members, Some(&id("a")), 101),
            Err(CapacityError::ObjectTooLarge {
                bytes: 101,
                max_object_bytes: 100
            })
        );
    }

    #[test]
    fn an_empty_object_needs_no_room_but_still_needs_a_member() {
        let limits = PoolLimits::default();
        let members = [member("a", Some(0), 0)];
        assert_eq!(
            ask(&limits, &members, None, 0).unwrap(),
            Admission {
                member: id("a"),
                bytes: 0
            }
        );
    }

    #[test]
    fn provider_mode_admits_by_the_provider_total() {
        let limits = PoolLimits::new(CapacityPolicy::provider());
        let mut capacity = MemberCapacity::new(id("a"));
        capacity.limit = Some(1);
        capacity.provider_total = Some(1000);
        let members = [PoolMember::new(
            capacity,
            MemberHealth::Healthy,
            MemberLifecycle::Attached,
        )];
        assert!(ask(&limits, &members, None, 1000).is_ok());
        assert_eq!(
            ask(&limits, &members, None, 1001),
            Err(CapacityError::AllMembersFull)
        );
    }
}
