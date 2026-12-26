//! The piece-level admission question: may one piece of one chunk land, and where.
//!
//! A chunk is stored as pieces — one raw object, two mirror copies, or six EC
//! shards — and each piece is admitted on its own member before any bytes go
//! out. The arithmetic is not a second copy of the free-space formula: it is
//! the same [`crate::free_of`] the ledger and `pool status` use, with the
//! member's reserves, reserve floor and reservations already in its numbers.
//!
//! Domain placement is not decided here. `mirror-2` and `ec-4-2` need distinct
//! failure domains and the placement filter refuses a member whose domain is
//! already used; admission only answers whether the chosen member still has the
//! room for this piece.

use s3drive_pool::{MemberHealth, MemberId};
use serde::{Deserialize, Serialize};

use crate::arithmetic::{free_of, member_total};
use crate::error::CapacityError;
use crate::limits::PoolLimits;
use crate::totals::{PoolMember, PoolTotals, pool_totals};

/// The state of the pool at one instant: the limits and every member's numbers.
///
/// It is plain data with no I/O and no clock, so a caller that already holds the
/// ledger rows (the piece writer, a status command, a test) can ask the same
/// admission question without a second source of truth.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapacityView {
    /// the pool's mode and knobs.
    pub limits: PoolLimits,
    /// the members, in the caller's priority order.
    pub members: Vec<PoolMember>,
}

impl CapacityView {
    /// A view over the given limits and members.
    pub fn new(limits: PoolLimits, members: Vec<PoolMember>) -> Self {
        Self { limits, members }
    }

    /// The pool limits this view answers with.
    pub fn limits(&self) -> &PoolLimits {
        &self.limits
    }

    /// Every member in the view, in the order given.
    pub fn members(&self) -> &[PoolMember] {
        &self.members
    }

    /// The member with this id, if the view holds it.
    pub fn member(&self, id: &MemberId) -> Option<&PoolMember> {
        self.members.iter().find(|member| &member.capacity.id == id)
    }

    /// The four pool numbers for this view, through the existing totals
    /// arithmetic. A mode rule (provider total missing, virtual overcommit
    /// without `allow_overcommit`) refuses here exactly as it does for status.
    pub fn totals(&self, now_ms: u64) -> Result<PoolTotals, CapacityError> {
        pool_totals(&self.limits, &self.members, now_ms)
    }
}

/// The piece the pool will actually accept.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Admission {
    /// where it may land.
    pub member: MemberId,
    /// how many bytes were admitted.
    pub bytes: u64,
}

/// Decide whether one piece of `bytes` may be stored.
///
/// With a member named, that member must be write-eligible, state a total in
/// the pool's mode, and have room for the piece after its used bytes,
/// reservations, unfinished uploads and reserve floor. With `None` the call
/// answers "is there room anywhere" and names the first eligible member in the
/// view's order; placement owns the actual choice of member.
///
/// A zero-byte piece is refused: a chunk is never empty (the zero-byte file is a
/// manifest with no chunks at all), so admitting nothing would be a fake
/// success. Every other refusal carries the numbers that decided it, never a
/// clamped write.
pub fn admit_piece(
    view: &CapacityView,
    member: Option<&MemberId>,
    bytes: u64,
) -> Result<Admission, CapacityError> {
    if bytes == 0 {
        return Err(CapacityError::EmptyPiece);
    }
    if let Some(max) = view.limits.max_object_bytes
        && bytes > max
    {
        return Err(CapacityError::ObjectTooLarge {
            bytes,
            max_object_bytes: max,
        });
    }

    match member {
        Some(id) => admit_to(view, id, bytes),
        None => admit_anywhere(view, bytes),
    }
}

fn admit_to(view: &CapacityView, id: &MemberId, bytes: u64) -> Result<Admission, CapacityError> {
    let member = view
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
    if member_total(&member.capacity, &view.limits).is_none() {
        return Err(CapacityError::NoLimitDeclared { member: id.clone() });
    }

    let free = free_of(&member.capacity, &view.limits);
    if bytes > free {
        return Err(CapacityError::NoRoom {
            member: id.clone(),
            need: bytes,
            free,
        });
    }
    Ok(Admission {
        member: id.clone(),
        bytes,
    })
}

fn admit_anywhere(view: &CapacityView, bytes: u64) -> Result<Admission, CapacityError> {
    let mut any_eligible = false;
    let mut first_offline: Option<&MemberId> = None;
    for member in &view.members {
        if member.health == MemberHealth::Offline {
            first_offline.get_or_insert(&member.capacity.id);
            continue;
        }
        if !member.write_eligible() {
            continue;
        }
        any_eligible = true;
        let free = free_of(&member.capacity, &view.limits);
        if bytes <= free {
            return Ok(Admission {
                member: member.capacity.id.clone(),
                bytes,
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
    use s3drive_pool::{MemberHealth, MemberLifecycle};

    fn id(raw: &str) -> MemberId {
        MemberId::new(raw).unwrap()
    }

    fn member(raw: &str, limit: u64, used: u64) -> PoolMember {
        let mut capacity = MemberCapacity::new(id(raw));
        capacity.limit = Some(limit);
        capacity.indexed_used = used;
        PoolMember::new(capacity, MemberHealth::Healthy, MemberLifecycle::Attached)
    }

    #[test]
    fn the_view_finds_a_member_by_id_and_keeps_order() {
        let view = CapacityView::new(
            PoolLimits::default(),
            vec![member("a", 10, 0), member("b", 20, 0)],
        );
        assert_eq!(view.members().len(), 2);
        assert_eq!(view.member(&id("b")).unwrap().capacity.limit, Some(20));
        assert!(view.member(&id("c")).is_none());
        assert_eq!(view.limits().mode(), s3drive_pool::CapacityMode::Quota);
    }

    #[test]
    fn a_piece_cannot_be_empty() {
        let view = CapacityView::new(PoolLimits::default(), vec![member("a", 100, 0)]);
        assert_eq!(
            admit_piece(&view, Some(&id("a")), 0),
            Err(CapacityError::EmptyPiece)
        );
    }
}
