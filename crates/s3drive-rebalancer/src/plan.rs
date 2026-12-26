//! The balance plan: given a capacity view and a scan, the moves and drops that
//! even out fill — and a named reason for every candidate that was left alone.
//!
//! ## How "even" is measured
//!
//! Every member has a target share of the pool's used bytes, `weight / Σ weight`,
//! and a deviation `used - target`. The spread of the pool is the sum of the
//! absolute deviations, in bytes. Because a plan only ever moves bytes off a
//! member that is *over* its target and onto one that is *under* it, and never by
//! more than either gap, every planned move removes `2 × bytes` of spread (and
//! every planned drop removes `bytes`, since those bytes leave the pool). So the
//! plan can never leave a pool less even than it found it, and it stops as soon as
//! no candidate would still reduce the spread.
//!
//! ## Determinism
//!
//! Members are handled in id order and objects in key order; candidates are taken
//! smallest-first (`bytes`, then key, then source member). The same view and scan
//! always produce the same plan, and so does a reordered scan.

use std::collections::HashSet;
use std::fmt;

use s3drive_catalog::federation::Checksum;
use s3drive_pool::MemberId;

use crate::error::RebalanceError;
use crate::view::{CapacityView, LocationScan, MemberView, ScannedLocation};

/// The default op budget for one run.
pub const DEFAULT_MAX_MOVES: usize = 1000;
/// The default byte budget for one run: 50 GiB of egress.
pub const DEFAULT_MAX_BYTES: u64 = 50 * 1024 * 1024 * 1024;

/// The knobs a balance run reads.
///
/// A default policy is `dry_run == false`: it produces the plan a real run would
/// execute, and the caller decides whether to execute it. Nothing here performs
/// I/O, so `dry_run` only changes the flag the plan carries.
#[derive(Debug, Clone, PartialEq)]
pub struct BalancePolicy {
    /// The fraction of a member's target share inside which it already counts as
    /// balanced, so the plan does not chase a gap it cannot close cleanly. `0.0`
    /// balances to the byte; values outside `0.0..=1.0` are clamped.
    pub target_fill_ratio: f64,
    /// The largest number of operations (moves + drops) one run may plan.
    pub max_moves: usize,
    /// The largest number of bytes one run may move. Drops cost no bytes, so they
    /// do not count against this.
    pub max_bytes: u64,
    /// How many moves the caller may run at once. The plan does not read it; it is
    /// carried here so the CLI builds the throttle from the same policy.
    pub max_concurrent: u32,
    /// The most bytes one run may pull *off a single member*, bounding egress from
    /// any one source. `None` means no per-member cap.
    pub per_member_bytes: Option<u64>,
    /// May a move land on a member in another failure domain? Balance never
    /// *needs* to cross domains, but crossing is usually metered egress, so this is
    /// the cost switch.
    pub allow_cross_domain: bool,
    /// When crossing is allowed, a move must still take at least this many bytes
    /// off the source, so a run does not pay inter-provider egress for a few bytes.
    pub cross_domain_min_gain_bytes: u64,
    /// Plan, but change nothing. The plan is identical; only this flag differs.
    pub dry_run: bool,
}

impl Default for BalancePolicy {
    fn default() -> Self {
        Self {
            target_fill_ratio: 0.0,
            max_moves: DEFAULT_MAX_MOVES,
            max_bytes: DEFAULT_MAX_BYTES,
            max_concurrent: crate::throttle::DEFAULT_MAX_CONCURRENT,
            per_member_bytes: None,
            allow_cross_domain: true,
            cross_domain_min_gain_bytes: 0,
            dry_run: false,
        }
    }
}

/// Which budget a run ran out of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunLimit {
    /// the operation budget (`max_moves`).
    Moves,
    /// the byte budget (`max_bytes`).
    Bytes,
}

impl fmt::Display for RunLimit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RunLimit::Moves => f.write_str("operation budget"),
            RunLimit::Bytes => f.write_str("byte budget"),
        }
    }
}

/// Why a candidate object was not planned. Every reason is named so a `--dry-run`
/// can explain itself without prose.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SkipReason {
    /// An object holds fewer copies than the replication policy expected; repair
    /// owns it, balance does not.
    BelowCopyExpectation {
        /// the object.
        key: String,
        /// copies that exist.
        present: u8,
        /// copies the policy asked for.
        expected: u8,
    },
    /// A journal intent (a placement, move or replicate) already names the object,
    /// so a second move would collide with it.
    IntentOpen {
        /// the object.
        key: String,
    },
    /// The source member cannot be read, so its bytes cannot be moved.
    SourceOffline {
        /// the unreadable member.
        member: MemberId,
        /// an object whose copy sits there.
        key: String,
    },
    /// The only members that could take the object are not eligible to receive a
    /// new copy.
    DestinationNotWritable {
        /// the object.
        key: String,
        /// the largest-gap member that was refused.
        member: MemberId,
    },
    /// The object is larger than the destination's free space or its per-object
    /// ceiling.
    TooBigForDestination {
        /// the object.
        key: String,
        /// the destination that could not take it.
        member: MemberId,
        /// the object's size.
        bytes: u64,
        /// what that member could still take (the smaller of free and ceiling).
        available: u64,
    },
    /// Moving the object would cross a failure domain and the policy does not allow
    /// it, or the object is smaller than the crossing threshold.
    CrossDomainBlocked {
        /// the object.
        key: String,
        /// where it is now.
        from: MemberId,
        /// the domain-crossing destination that was refused.
        to: MemberId,
    },
    /// Moving the object would not reduce the spread (the source or the destination
    /// gap is already smaller than the object).
    WouldNotImprove {
        /// the object.
        key: String,
    },
    /// The source member has already given its per-run egress budget.
    MemberBudgetExhausted {
        /// the source member.
        member: MemberId,
    },
    /// The run reached a budget; the rest of the candidates were not considered.
    BudgetExhausted {
        /// which budget.
        limit: RunLimit,
    },
}

impl fmt::Display for SkipReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SkipReason::BelowCopyExpectation {
                key,
                present,
                expected,
            } => write!(
                f,
                "skip {key:?}: {present} copies present, policy expects {expected}"
            ),
            SkipReason::IntentOpen { key } => {
                write!(f, "skip {key:?}: a move or placement is already in flight")
            }
            SkipReason::SourceOffline { member, key } => {
                write!(f, "skip {key:?}: source member {member} is not readable")
            }
            SkipReason::DestinationNotWritable { key, member } => {
                write!(f, "skip {key:?}: member {member} cannot take a new copy")
            }
            SkipReason::TooBigForDestination {
                key,
                member,
                bytes,
                available,
            } => write!(
                f,
                "skip {key:?}: {bytes} bytes do not fit on member {member} ({available} available)"
            ),
            SkipReason::CrossDomainBlocked { key, from, to } => write!(
                f,
                "skip {key:?}: moving from {from} to {to} crosses a failure domain"
            ),
            SkipReason::WouldNotImprove { key } => {
                write!(f, "skip {key:?}: moving it would not even out the pool")
            }
            SkipReason::MemberBudgetExhausted { member } => {
                write!(f, "member {member} reached its egress budget for this run")
            }
            SkipReason::BudgetExhausted { limit } => {
                write!(
                    f,
                    "the run reached its {limit}; remaining candidates were left"
                )
            }
        }
    }
}

/// One move the plan proposes: copy the object from `from` to `to`, verify, then
/// drop the source. The bytes are moved later, by the executor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MoveRequest {
    /// the object.
    pub key: String,
    /// where a copy lives now.
    pub from: MemberId,
    /// where the new copy should land.
    pub to: MemberId,
    /// the object's size.
    pub bytes: u64,
    /// the pool revision the move expects to find, so a concurrent overwrite can
    /// abort it.
    pub expected_version: u64,
    /// content checksum, when known, for verification.
    pub checksum: Option<Checksum>,
    /// the physical key on the source member to read.
    pub src_physical: String,
    /// the source member's etag, for the read condition.
    pub src_etag: Option<String>,
    /// whether the move crosses a failure domain.
    pub crosses_domain: bool,
}

/// One drop the plan proposes: a copy that is redundant (the object still meets its
/// copy count and the remaining copies are verified) is deleted from an over-full
/// member. No bytes move, which is why a drop is preferred over a move.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DropRequest {
    /// the object.
    pub key: String,
    /// the member to delete the redundant copy from.
    pub member: MemberId,
    /// the redundant copy's size.
    pub bytes: u64,
    /// the physical key on that member.
    pub physical: String,
    /// the member's etag, for the delete condition.
    pub etag: Option<String>,
    /// the pool revision the object is at.
    pub expected_version: u64,
}

/// What one member holds after the plan, and what it was aiming for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberFill {
    /// the member.
    pub member: MemberId,
    /// bytes it holds once the plan is applied.
    pub used: u64,
    /// its weighted share of the pool's used bytes (as it was when planning began).
    pub target: u64,
}

/// The result of planning: the moves, the drops, the skip reasons, and the fill
/// the plan would leave behind.
#[derive(Debug, Clone, PartialEq)]
pub struct BalancePlan {
    /// the moves, in the order they should run (smallest first).
    pub moves: Vec<MoveRequest>,
    /// the redundant copies to delete instead of moving.
    pub drops: Vec<DropRequest>,
    /// every candidate that was not planned, with its reason.
    pub skipped: Vec<SkipReason>,
    /// each member's projected fill, in id order.
    pub projected: Vec<MemberFill>,
    /// bytes the moves would transfer.
    pub moved_bytes: u64,
    /// bytes the drops would free.
    pub dropped_bytes: u64,
    /// the spread (sum of absolute deviations) before planning.
    pub spread_before: u128,
    /// the spread the plan would leave behind.
    pub spread_after: u128,
    /// whether a budget stopped the run before the pool was even.
    pub truncated: bool,
    /// whether this was a dry run (the plan is the same either way).
    pub dry_run: bool,
}

impl BalancePlan {
    /// Is there nothing to do?
    pub fn is_empty(&self) -> bool {
        self.moves.is_empty() && self.drops.is_empty()
    }

    /// How many operations the plan holds (moves + drops).
    pub fn operations(&self) -> usize {
        self.moves.len() + self.drops.len()
    }
}

/// Plan the moves and drops that even out a pool.
///
/// The rules, in order: an object with an open intent or too few copies is left to
/// the placement or repair path; an unreadable source cannot give up its bytes; a
/// destination must be write-eligible, have room, respect its per-object ceiling,
/// and be crossed only if the policy allows; and the run stops at `max_moves` /
/// `max_bytes` / the per-member egress cap.
///
/// # Errors
///
/// [`RebalanceError::DuplicateMember`] if the view lists a member twice, and
/// [`RebalanceError::UnknownMember`] if a location names a member the view does not.
pub fn plan_balance(
    view: &CapacityView,
    scan: &LocationScan,
    policy: &BalancePolicy,
) -> Result<BalancePlan, RebalanceError> {
    let members = sorted_members(view)?;
    let count = members.len();

    let targets = targets(&members);
    let dev: Vec<i128> = members
        .iter()
        .zip(&targets)
        .map(|(member, target)| member.used as i128 - *target as i128)
        .collect();
    let spread_before: u128 = dev.iter().map(|d| d.unsigned_abs()).sum();
    let tol = tolerances(&targets, policy.target_fill_ratio);

    let mut planner = Planner {
        members: &members,
        scan,
        policy,
        targets,
        tol,
        dev,
        skipped: Vec::new(),
        moves: Vec::new(),
        drops: Vec::new(),
        moved_from: vec![0u64; count],
        moved_bytes: 0,
        dropped_bytes: 0,
        source_offline_seen: HashSet::new(),
        member_budget_seen: HashSet::new(),
        truncated: false,
    };
    planner.run()?;

    let spread_after: u128 = planner.dev.iter().map(|d| d.unsigned_abs()).sum();
    let projected = planner
        .members
        .iter()
        .enumerate()
        .map(|(index, member)| MemberFill {
            member: member.id.clone(),
            used: (planner.targets[index] as i128 + planner.dev[index]).max(0) as u64,
            target: planner.targets[index] as u64,
        })
        .collect();

    Ok(BalancePlan {
        moves: planner.moves,
        drops: planner.drops,
        skipped: planner.skipped,
        projected,
        moved_bytes: planner.moved_bytes,
        dropped_bytes: planner.dropped_bytes,
        spread_before,
        spread_after,
        truncated: planner.truncated,
        dry_run: policy.dry_run,
    })
}

/// The mutable state of one planning run, kept out of [`plan_balance`] so the two
/// phases (drops, then moves) share it.
struct Planner<'a> {
    members: &'a [&'a MemberView],
    scan: &'a LocationScan,
    policy: &'a BalancePolicy,
    targets: Vec<u128>,
    tol: Vec<i128>,
    dev: Vec<i128>,
    skipped: Vec<SkipReason>,
    moves: Vec<MoveRequest>,
    drops: Vec<DropRequest>,
    moved_from: Vec<u64>,
    moved_bytes: u64,
    dropped_bytes: u64,
    source_offline_seen: HashSet<usize>,
    member_budget_seen: HashSet<usize>,
    truncated: bool,
}

impl Planner<'_> {
    fn run(&mut self) -> Result<(), RebalanceError> {
        let mut candidates = self.collect_candidates()?;
        // smallest objects first, so a byte-capped run leaves a balanced-ish pool
        candidates.sort_by(|left, right| {
            let a = &self.scan.objects[left.0];
            let b = &self.scan.objects[right.0];
            a.size
                .cmp(&b.size)
                .then_with(|| a.key.cmp(&b.key))
                .then_with(|| self.members[left.1].id.cmp(&self.members[right.1].id))
        });
        for (object, from) in candidates {
            if self.truncated {
                break;
            }
            self.consider_move(object, from);
        }
        Ok(())
    }

    /// Walk the scan once, plan every redundant copy we can drop, and return the
    /// copies still eligible to be moved. Object-level skips (open intent, short
    /// copy count) and member-level ones (offline source) are recorded here so the
    /// move phase does not repeat them.
    fn collect_candidates(&mut self) -> Result<Vec<(usize, usize)>, RebalanceError> {
        let mut move_candidates = Vec::new();
        let mut order: Vec<usize> = (0..self.scan.objects.len()).collect();
        order.sort_by(|&a, &b| self.scan.objects[a].key.cmp(&self.scan.objects[b].key));

        for object_index in order {
            if self.truncated {
                break;
            }
            let object = &self.scan.objects[object_index];
            let mut locations: Vec<Copy> = Vec::with_capacity(object.locations.len());
            for location in &object.locations {
                let member = member_index(self.members, &location.member).ok_or_else(|| {
                    RebalanceError::UnknownMember {
                        key: object.key.clone(),
                        member: location.member.clone(),
                    }
                })?;
                locations.push(Copy::of(location, member));
            }

            let over: Vec<usize> = locations
                .iter()
                .filter(|copy| copy.counts_as_copy && self.is_over(copy.member))
                .map(|copy| copy.member)
                .collect();
            if over.is_empty() {
                continue;
            }
            let key = object.key.clone();
            if object.intent_open {
                self.skipped.push(SkipReason::IntentOpen { key });
                continue;
            }
            let present = object.present_copies();
            if present < object.copies_expected {
                self.skipped.push(SkipReason::BelowCopyExpectation {
                    key,
                    present,
                    expected: object.copies_expected,
                });
                continue;
            }
            let verified = object.verified_copies();

            // process copies in member-id order so first-seen skips are stable
            locations.sort_by(|left, right| {
                self.members[left.member]
                    .id
                    .cmp(&self.members[right.member].id)
            });
            let expected = object.copies_expected;
            let mut remaining_present = present;
            let mut remaining_verified = verified;
            for copy in &locations {
                if !copy.counts_as_copy || !self.is_over(copy.member) {
                    continue;
                }
                if !self.members[copy.member].readable() {
                    if self.source_offline_seen.insert(copy.member) {
                        self.skipped.push(SkipReason::SourceOffline {
                            member: self.members[copy.member].id.clone(),
                            key: key.clone(),
                        });
                    }
                    continue;
                }
                // a copy may go only if enough verified copies remain without it,
                // counting the drops already planned for this same object
                let drop_verified =
                    remaining_verified.saturating_sub(u8::from(copy.verified_present));
                let droppable = expected > 0
                    && remaining_present >= expected.saturating_add(1)
                    && drop_verified >= expected
                    && object.size > 0
                    && self.dev[copy.member] >= object.size as i128;
                if droppable && self.try_drop(object_index, copy) {
                    remaining_present -= 1;
                    remaining_verified = drop_verified;
                    continue;
                }
                move_candidates.push((object_index, copy.member));
            }
        }
        Ok(move_candidates)
    }

    /// Plan a drop of one redundant copy: charge it, record it, and take its bytes
    /// off the source member. The caller has already checked that enough verified
    /// copies remain without it.
    fn try_drop(&mut self, object_index: usize, copy: &Copy) -> bool {
        let object = &self.scan.objects[object_index];
        let bytes = object.size;
        if !self.charge_op() {
            return false;
        }
        self.drops.push(DropRequest {
            key: object.key.clone(),
            member: self.members[copy.member].id.clone(),
            bytes,
            physical: copy.physical.clone(),
            etag: copy.etag.clone(),
            expected_version: object.version,
        });
        self.dev[copy.member] -= bytes as i128;
        self.dropped_bytes = self.dropped_bytes.saturating_add(bytes);
        true
    }

    /// Plan a move of this object off `from`, or record why not.
    fn consider_move(&mut self, object_index: usize, from: usize) {
        let object = &self.scan.objects[object_index];
        let bytes = object.size;
        let key = object.key.clone();
        let from_id = self.members[from].id.clone();

        if bytes == 0 || self.dev[from] <= self.tol[from] || self.dev[from] < bytes as i128 {
            self.skipped.push(SkipReason::WouldNotImprove { key });
            return;
        }
        if self.moved_bytes.saturating_add(bytes) > self.policy.max_bytes {
            self.stopped(RunLimit::Bytes);
            return;
        }
        if let Some(budget) = self.policy.per_member_bytes
            && self.moved_from[from].saturating_add(bytes) > budget
        {
            if self.member_budget_seen.insert(from) {
                self.skipped
                    .push(SkipReason::MemberBudgetExhausted { member: from_id });
            }
            return;
        }
        if !self.charge_op() {
            return;
        }

        match self.choose_destination(from, bytes, &key) {
            Ok(to) => {
                let Some(location) = object.location_on(&from_id) else {
                    // the scan said the copy is here but no location matches; leave it
                    return;
                };
                let src_physical = location.physical_key.clone();
                let src_etag = location.etag.clone();
                self.moves.push(MoveRequest {
                    key,
                    from: from_id,
                    to: self.members[to].id.clone(),
                    bytes,
                    expected_version: object.version,
                    checksum: object.checksum.clone(),
                    src_physical,
                    src_etag,
                    crosses_domain: domains_differ(self.members[from], self.members[to]),
                });
                self.dev[from] -= bytes as i128;
                self.dev[to] += bytes as i128;
                self.moved_from[from] = self.moved_from[from].saturating_add(bytes);
                self.moved_bytes = self.moved_bytes.saturating_add(bytes);
            }
            Err(reason) => self.skipped.push(reason),
        }
    }

    /// Charge one operation against `max_moves`; returns `false` (and truncates the
    /// run) when the budget is already spent.
    fn charge_op(&mut self) -> bool {
        if self.moves.len() + self.drops.len() >= self.policy.max_moves {
            self.stopped(RunLimit::Moves);
            return false;
        }
        true
    }

    fn stopped(&mut self, limit: RunLimit) {
        if !self.truncated {
            self.skipped.push(SkipReason::BudgetExhausted { limit });
            self.truncated = true;
        }
    }

    fn is_over(&self, member: usize) -> bool {
        self.dev[member] > self.tol[member]
    }

    /// Pick the best destination for `bytes` off `from`, or say why none fits.
    ///
    /// "Best" is the member with the largest gap under its target; ties go to the
    /// lower id (members are id-sorted, so the earlier index wins).
    fn choose_destination(&self, from: usize, bytes: u64, key: &str) -> Result<usize, SkipReason> {
        let mut any_eligible = false;
        let mut best_same: Option<usize> = None;
        let mut best_cross: Option<usize> = None;
        let mut best_ineligible: Option<usize> = None;
        let mut best_size_short: Option<usize> = None;
        let mut best_deficit_short: Option<usize> = None;

        for member in 0..self.members.len() {
            if member == from {
                continue;
            }
            let deficit = -self.dev[member];
            if self.dev[member] >= -self.tol[member] {
                continue; // not under its target beyond tolerance
            }

            if !self.members[member].write_eligible() {
                if better(deficit, best_ineligible, &self.dev) {
                    best_ineligible = Some(member);
                }
                continue;
            }
            any_eligible = true;

            let view = self.members[member];
            if bytes > view.free || bytes > view.max_object_bytes {
                if better(deficit, best_size_short, &self.dev) {
                    best_size_short = Some(member);
                }
                continue;
            }
            if bytes as i128 > deficit {
                if better(deficit, best_deficit_short, &self.dev) {
                    best_deficit_short = Some(member);
                }
                continue;
            }

            if domains_differ(self.members[from], view) {
                if better(deficit, best_cross, &self.dev) {
                    best_cross = Some(member);
                }
            } else if better(deficit, best_same, &self.dev) {
                best_same = Some(member);
            }
        }

        if let Some(member) = best_same {
            return Ok(member);
        }
        if let Some(member) = best_cross {
            if self.policy.allow_cross_domain && bytes >= self.policy.cross_domain_min_gain_bytes {
                return Ok(member);
            }
            return Err(SkipReason::CrossDomainBlocked {
                key: key.to_owned(),
                from: self.members[from].id.clone(),
                to: self.members[member].id.clone(),
            });
        }
        if any_eligible {
            if let Some(member) = best_size_short {
                let view = self.members[member];
                return Err(SkipReason::TooBigForDestination {
                    key: key.to_owned(),
                    member: view.id.clone(),
                    bytes,
                    available: view.free.min(view.max_object_bytes),
                });
            }
            if best_deficit_short.is_some() {
                return Err(SkipReason::WouldNotImprove {
                    key: key.to_owned(),
                });
            }
        }
        if let Some(member) = best_ineligible {
            return Err(SkipReason::DestinationNotWritable {
                key: key.to_owned(),
                member: self.members[member].id.clone(),
            });
        }
        Err(SkipReason::WouldNotImprove {
            key: key.to_owned(),
        })
    }
}

/// The fields of one copy the planner needs, lifted out of the scan so the borrow
/// of it does not outlive the moment the plan starts mutating.
struct Copy {
    member: usize,
    physical: String,
    etag: Option<String>,
    counts_as_copy: bool,
    verified_present: bool,
}

impl Copy {
    fn of(location: &ScannedLocation, member: usize) -> Self {
        Self {
            member,
            physical: location.physical_key.clone(),
            etag: location.etag.clone(),
            counts_as_copy: location.counts_as_copy(),
            verified_present: location.is_verified_present(),
        }
    }
}

/// The members, sorted by id, refusing a duplicate.
pub(crate) fn sorted_members(view: &CapacityView) -> Result<Vec<&MemberView>, RebalanceError> {
    let mut members: Vec<&MemberView> = view.members.iter().collect();
    members.sort_by(|a, b| a.id.cmp(&b.id));
    for pair in members.windows(2) {
        if pair[0].id == pair[1].id {
            return Err(RebalanceError::DuplicateMember {
                id: pair[0].id.clone(),
            });
        }
    }
    Ok(members)
}

pub(crate) fn member_index(members: &[&MemberView], id: &MemberId) -> Option<usize> {
    members
        .binary_search_by(|member| member.id.as_str().cmp(id.as_str()))
        .ok()
}

/// Each member's target share: `weight × pool_used / Σ weight`, floored. When no
/// member states a weight the shares are uniform, which is the only honest reading
/// of "equal".
pub(crate) fn targets(members: &[&MemberView]) -> Vec<u128> {
    let weight_sum: u128 = members.iter().map(|m| m.weight as u128).sum();
    let uniform = weight_sum == 0;
    let divisor = if uniform {
        members.len() as u128
    } else {
        weight_sum
    };
    let pool_used: u128 = members.iter().map(|m| m.used as u128).sum();
    members
        .iter()
        .map(|m| {
            if divisor == 0 {
                return 0;
            }
            let weight = if uniform { 1 } else { m.weight as u128 };
            weight.saturating_mul(pool_used) / divisor
        })
        .collect()
}

/// How far around its target a member counts as balanced, in bytes.
pub(crate) fn tolerances(targets: &[u128], ratio: f64) -> Vec<i128> {
    let ratio = if ratio.is_finite() {
        ratio.clamp(0.0, 1.0)
    } else {
        0.0
    };
    targets
        .iter()
        .map(|target| (*target as f64 * ratio) as i128)
        .collect()
}

pub(crate) fn domains_differ(from: &MemberView, to: &MemberView) -> bool {
    match (&from.failure_domain, &to.failure_domain) {
        (Some(a), Some(b)) => a != b,
        _ => false,
    }
}

/// Is `candidate` a better pick than the current `best`? Better is a larger gap
/// under target; ties keep the earlier (lower-id) member.
pub(crate) fn better(candidate: i128, best: Option<usize>, dev: &[i128]) -> bool {
    match best {
        None => true,
        Some(member) => candidate > -dev[member],
    }
}
