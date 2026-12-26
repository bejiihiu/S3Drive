//! The two inputs a plan is built from: what each member can hold, and where
//! every object's copies live right now.
//!
//! Both are plain data with no I/O: the store fills them from the capacity ledger
//! and a catalog pass, and [`crate::plan_balance`] is then a pure function of the
//! two. Nothing here reads a clock, a database or a bucket, which is what makes a
//! plan reproducible byte for byte from the same snapshot.

use s3drive_capacity::{MemberCapacity, PoolLimits, free_of};
use s3drive_pool::{FailureDomain, MemberHealth, MemberId, MemberLifecycle};

/// One member as the planner sees it: its share weight, the two axes that decide
/// what it may do, and the numbers that bound what it can take.
///
/// `used` and `free` are the capacity ledger's figures ([`free_of`] is the only
/// place the free formula lives); `max_object_bytes` is the per-object ceiling a
/// single write to this member may carry, which a move onto it must also respect.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberView {
    /// which member.
    pub id: MemberId,
    /// placement weight: its target share of the pool's used bytes is
    /// `weight / Σ weight`. Zero means "never a destination" but it still counts
    /// for the pool's size.
    pub weight: u32,
    /// the failure domain it sits in, when the caller knows it. A move between two
    /// members whose domains are both known and differ crosses a domain, which the
    /// policy may price.
    pub failure_domain: Option<FailureDomain>,
    /// can we talk to it, and is it taking writes.
    pub health: MemberHealth,
    /// where it sits in the remove-it-safely story.
    pub lifecycle: MemberLifecycle,
    /// bytes the ledger counts as held here (the larger of indexed and reported).
    pub used: u64,
    /// bytes this member can still take, after reservations and the reserve floor.
    pub free: u64,
    /// the largest object a single write to this member may carry.
    pub max_object_bytes: u64,
}

impl MemberView {
    /// A member with no capacity numbers yet: unbounded free space and no
    /// per-object ceiling. Fine for a pool whose members all state no limit;
    /// anything with a real ceiling should go through [`MemberView::tracked`].
    pub fn untracked(
        id: MemberId,
        weight: u32,
        health: MemberHealth,
        lifecycle: MemberLifecycle,
    ) -> Self {
        Self {
            id,
            weight,
            failure_domain: None,
            health,
            lifecycle,
            used: 0,
            free: u64::MAX,
            max_object_bytes: u64::MAX,
        }
    }

    /// A member whose `used` and `free` come from the capacity arithmetic.
    ///
    /// The free figure is computed here, from [`free_of`], so no caller can keep a
    /// second copy of the formula that drifts.
    pub fn tracked(
        id: MemberId,
        weight: u32,
        health: MemberHealth,
        lifecycle: MemberLifecycle,
        capacity: &MemberCapacity,
        limits: &PoolLimits,
    ) -> Self {
        let mut view = Self::untracked(id, weight, health, lifecycle);
        view.set_capacity(capacity, limits);
        view
    }

    /// Refill `used` and `free` from the capacity arithmetic, leaving the rest of
    /// the view alone.
    pub fn set_capacity(&mut self, capacity: &MemberCapacity, limits: &PoolLimits) {
        self.used = capacity.claimed_used();
        self.free = free_of(capacity, limits);
    }

    /// Record the failure domain without touching the rest.
    #[must_use]
    pub fn with_domain(mut self, domain: FailureDomain) -> Self {
        self.failure_domain = Some(domain);
        self
    }

    /// Record the per-object ceiling without touching the rest.
    #[must_use]
    pub fn with_max_object_bytes(mut self, max: u64) -> Self {
        self.max_object_bytes = max;
        self
    }

    /// May a new object land here? Both axes have to agree: a healthy member that
    /// is draining is on its way out.
    pub fn write_eligible(&self) -> bool {
        self.health.accepts_placement() && self.lifecycle.accepts_placements()
    }

    /// May a copy still be read here? Everything before detached, except a member
    /// that is not answering at all.
    pub fn readable(&self) -> bool {
        self.health.serves_reads() && self.lifecycle.accepts_reads()
    }
}

/// The capacity view: every member the plan may move bytes between, by id.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CapacityView {
    /// the members, in any order (the planner sorts them by id).
    pub members: Vec<MemberView>,
}

impl CapacityView {
    /// A view over the given members.
    pub fn new(members: Vec<MemberView>) -> Self {
        Self { members }
    }

    /// The member with this id, if the view holds it.
    pub fn get(&self, id: &MemberId) -> Option<&MemberView> {
        self.members.iter().find(|member| &member.id == id)
    }

    /// How many members the view holds.
    pub fn len(&self) -> usize {
        self.members.len()
    }

    /// Is the view empty?
    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }
}
