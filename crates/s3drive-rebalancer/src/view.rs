//! The two inputs a plan is built from: what each member can hold, and where
//! every object's copies live right now.
//!
//! Both are plain data with no I/O: the store fills them from the capacity ledger
//! and a catalog pass, and [`crate::plan_balance`] is then a pure function of the
//! two. Nothing here reads a clock, a database or a bucket, which is what makes a
//! plan reproducible byte for byte from the same snapshot.

use s3drive_capacity::{MemberCapacity, PoolLimits, free_of};
use s3drive_catalog::federation::Checksum;
use s3drive_catalog::federation::LocationState;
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

/// One physical copy of one object, as the scan found it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScannedLocation {
    /// the member holding the bytes.
    pub member: MemberId,
    /// the key the member really stores.
    pub physical_key: String,
    /// what the catalog believes about this copy.
    pub state: LocationState,
    /// the member's own etag, when a read would need `If-Match`.
    pub etag: Option<String>,
    /// when this copy was last verified against the member, if ever.
    pub verified_at_ms: Option<u64>,
}

impl ScannedLocation {
    /// A copy with no etag and no verification stamp yet.
    pub fn new(member: MemberId, physical_key: impl Into<String>, state: LocationState) -> Self {
        Self {
            member,
            physical_key: physical_key.into(),
            state,
            etag: None,
            verified_at_ms: None,
        }
    }

    /// Attach the member's etag, as a read of this copy would see it.
    #[must_use]
    pub fn with_etag(mut self, etag: Option<String>) -> Self {
        self.etag = etag;
        self
    }

    /// Attach the verification stamp.
    #[must_use]
    pub fn with_verified(mut self, at_ms: Option<u64>) -> Self {
        self.verified_at_ms = at_ms;
        self
    }

    /// Does this row stand for bytes that exist? A `Missing` row is a member that
    /// said the object is gone; every other state is a copy somebody believes is there.
    pub fn counts_as_copy(&self) -> bool {
        self.state != LocationState::Missing
    }

    /// Is this a copy the catalog has verified against the member? Only such a
    /// copy may be the one left behind when a redundant copy is dropped.
    pub fn is_verified_present(&self) -> bool {
        self.state == LocationState::Present && self.verified_at_ms.is_some()
    }
}

/// One object the scan saw, with every copy of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScannedObject {
    /// the federation key.
    pub key: String,
    /// logical size in bytes.
    pub size: u64,
    /// pool revision, so a planned move can name the version it expects.
    pub version: u64,
    /// content checksum, when known, carried onto the move for verification.
    pub checksum: Option<Checksum>,
    /// how many copies the replication policy asked for at the last write.
    pub copies_expected: u8,
    /// whether an unfinished journal intent (place/move/replicate) already names
    /// this object: a placement is in flight, so balancing it now would collide.
    pub intent_open: bool,
    /// every copy, in any order.
    pub locations: Vec<ScannedLocation>,
}

impl ScannedObject {
    /// An object with these numbers and no copies yet.
    pub fn new(key: impl Into<String>, size: u64, version: u64, copies_expected: u8) -> Self {
        Self {
            key: key.into(),
            size,
            version,
            checksum: None,
            copies_expected,
            intent_open: false,
            locations: Vec::new(),
        }
    }

    /// Add a copy.
    #[must_use]
    pub fn with_location(mut self, location: ScannedLocation) -> Self {
        self.locations.push(location);
        self
    }

    /// Attach the content checksum.
    #[must_use]
    pub fn with_checksum(mut self, checksum: Option<Checksum>) -> Self {
        self.checksum = checksum;
        self
    }

    /// Mark whether an intent is already in flight for this key.
    #[must_use]
    pub fn with_intent_open(mut self, open: bool) -> Self {
        self.intent_open = open;
        self
    }

    /// How many copies stand for existing bytes (everything but `Missing`).
    pub fn present_copies(&self) -> u8 {
        let count = self
            .locations
            .iter()
            .filter(|location| location.counts_as_copy())
            .count();
        u8::try_from(count).unwrap_or(u8::MAX)
    }

    /// How many copies are verified against their member.
    pub fn verified_copies(&self) -> u8 {
        let count = self
            .locations
            .iter()
            .filter(|location| location.is_verified_present())
            .count();
        u8::try_from(count).unwrap_or(u8::MAX)
    }

    /// The copy held by the given member, if any.
    pub fn location_on(&self, member: &MemberId) -> Option<&ScannedLocation> {
        self.locations
            .iter()
            .find(|location| &location.member == member)
    }
}

/// The scan: every live object and where its copies are.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LocationScan {
    /// the objects, in any order.
    pub objects: Vec<ScannedObject>,
}

impl LocationScan {
    /// An empty scan.
    pub fn new() -> Self {
        Self::default()
    }

    /// Add an object.
    #[must_use]
    pub fn with_object(mut self, object: ScannedObject) -> Self {
        self.objects.push(object);
        self
    }

    /// Is there anything to look at?
    pub fn is_empty(&self) -> bool {
        self.objects.is_empty()
    }
}
