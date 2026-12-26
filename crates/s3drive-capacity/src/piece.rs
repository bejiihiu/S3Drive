//! The piece-level admission question: may one piece of one chunk land, and where.
//!
//! A chunk is stored as pieces — one raw object, two mirror copies, or six EC
//! shards — and each piece is admitted on its own member before any bytes go
//! out. The arithmetic is not a second copy of the free-space formula: it is
//! the same [`crate::free_of`] the object path and `pool status` use, with the
//! member's reserves, reserve floor and reservations already in its numbers.
//!
//! Domain placement is not decided here. `mirror-2` and `ec-4-2` need distinct
//! failure domains and the placement filter refuses a member whose domain is
//! already used; admission only answers whether the chosen member still has the
//! room for this piece.

use s3drive_pool::MemberId;
use serde::{Deserialize, Serialize};

use crate::admission::{Admission, AdmissionRequest, admit};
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
/// success. Everything else is the object admission's refusal set, carrying the
/// numbers that decided it.
pub fn admit_piece(
    view: &CapacityView,
    member: Option<&MemberId>,
    bytes: u64,
) -> Result<Admission, CapacityError> {
    if bytes == 0 {
        return Err(CapacityError::EmptyPiece);
    }
    admit(&AdmissionRequest {
        limits: &view.limits,
        members: &view.members,
        target: member,
        bytes,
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
