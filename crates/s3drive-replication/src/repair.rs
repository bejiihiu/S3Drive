//! Which object needs another copy, where that copy goes, and what to copy it
//! from.
//!
//! A repair is not "make the count right", it is "make the promise right". Two
//! copies of one object in two buckets of the same provider are two copies and one
//! failure domain, so a repair that only counted copies would declare the object
//! healthy after putting the second copy right next to the first. This module
//! therefore keeps two ledgers — copies and domains — and adds a copy until both
//! match the policy the pool resolved.
//!
//! What it must never do:
//!
//! - treat an offline member as a lost copy: the copy exists, we cannot see it,
//!   and repairing it would leave a stray third copy behind when the member
//!   returns;
//! - put a second copy on a member that already holds one, or in a domain the
//!   object already occupies: that is a repair that repairs nothing;
//! - read from a member that is not answering, or from a copy nobody verified;
//! - invent a target when the member set cannot offer one: it refuses with
//!   [`ReplicationError::PolicyUnsatisfiable`] and names the numbers.

use std::collections::BTreeSet;

use s3drive_catalog::federation::{LocationRow, LocationState, ObjectRow};
use s3drive_pool::{DomainScope, MemberId, PieceCandidate, Pool};

use crate::copies::{Copy, copies_of, role_rank};
use crate::error::ReplicationError;
use crate::health_map::MemberHealthMap;

/// One copy that has to be made.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepairTask {
    /// the object the copy belongs to.
    pub key: String,
    /// the member whose copy this replaces, when a copy was lost there. `None`
    /// means the copy was never written in the first place.
    pub missing_member: Option<MemberId>,
    /// the member the new copy goes to.
    pub target: MemberId,
    /// the object's logical size: what the copy costs on the target.
    pub bytes: u64,
    /// the member to copy from. Its copy is `present` and the member answers.
    pub source: MemberId,
}

/// Plan the copies an object is short of.
///
/// This is the legacy whole-object repair path (the piece engine has its own
/// `pieces::repair_tasks`): the copy count is read from the pool's protection
/// policy (`single` = 1, `mirror-2` = 2, `ec-4-2` = 6) and every path rule picks
/// protection the same way, with the provider scope as its domain. The promise
/// checked is `max(protection pieces, object.copies_expected)`: a repair adds
/// bytes and never removes them, so a policy lowered after the last write takes
/// effect on the next write, not by letting a copy rot.
///
/// `candidates` is the caller's view of the members: every member that could hold
/// a copy, with its health and free space. Members the caller has excluded for
/// policy reasons (draining, detached) must simply not be in the list.
///
/// # Errors
///
/// - [`ReplicationError::NoSourceCopy`] when the object needs a copy but no copy of
///   it is both `present` and readable — waiting is the honest answer, not making a
///   copy out of nothing;
/// - [`ReplicationError::PolicyUnsatisfiable`] when no member can take a copy in a
///   domain the object does not already occupy;
/// - [`ReplicationError::UnreadableMember`] when a location row names a member the
///   pool cannot read back.
pub fn repair_tasks(
    obj: &ObjectRow,
    locs: &[LocationRow],
    pool: &Pool,
    path: Option<&str>,
    health: &MemberHealthMap,
    candidates: &[PieceCandidate],
) -> Result<Vec<RepairTask>, ReplicationError> {
    if obj.is_deleted() {
        // a tombstone keeps no promise; repairing it would resurrect the object.
        return Ok(Vec::new());
    }
    let failure_domain = DomainScope::Provider;
    let copies = pool.resolve_protection(path).piece_count();
    let expected = copies.max(obj.copies_expected);
    let copies = copies_of(locs, health)?;

    // two ledgers: copies that exist, and domains those copies occupy.
    let present: Vec<&Copy> = copies.iter().filter(|copy| copy.holds_bytes()).collect();
    let mut domains: BTreeSet<String> = BTreeSet::new();
    for copy in &present {
        if let Some(domain) = domain_of(pool, failure_domain, &copy.member) {
            domains.insert(domain);
        }
    }

    let copy_gap = usize::from(expected).saturating_sub(present.len());
    let domain_gap = usize::from(expected).saturating_sub(domains.len());
    let needed = copy_gap.max(domain_gap);
    if needed == 0 {
        return Ok(Vec::new());
    }

    let source =
        readable_source(&present, health).ok_or_else(|| ReplicationError::NoSourceCopy {
            key: obj.key.clone(),
        })?;

    let mut taken: BTreeSet<MemberId> = present.iter().map(|copy| copy.member.clone()).collect();
    let lost: Vec<&MemberId> = copies
        .iter()
        .filter(|copy| !copy.holds_bytes())
        .map(|copy| &copy.member)
        .collect();

    let mut tasks = Vec::with_capacity(needed);
    for slot in 0..needed {
        let restore = lost.get(slot).map(|member| (*member).clone());
        let target = pick_target(
            pool,
            failure_domain,
            candidates,
            &domains,
            &taken,
            obj.size,
            restore.as_ref(),
        )
        .ok_or_else(|| ReplicationError::PolicyUnsatisfiable {
            key: obj.key.clone(),
            needed: clamp(needed),
            domain: failure_domain,
            used: clamp_u32(domains.len()),
            available: unused_domains(pool, failure_domain, candidates, &domains),
        })?;
        domains.insert(target.domain);
        taken.insert(target.member.clone());
        tasks.push(RepairTask {
            key: obj.key.clone(),
            missing_member: restore,
            target: target.member,
            bytes: obj.size,
            source: source.clone(),
        });
    }
    Ok(tasks)
}

/// A member the new copy could go to, and the domain it would occupy.
struct Pick {
    member: MemberId,
    domain: String,
}

/// The domain a member sits in under this scope, as the pool derives it.
///
/// `None` means the member cannot answer this scope: it is no longer in the member
/// set, or the scope needs a label it never carried. A copy there still counts as a
/// copy, but guessing which domain it covers would make domain accounting
/// worthless.
fn domain_of(pool: &Pool, scope: DomainScope, member: &MemberId) -> Option<String> {
    pool.member(member)
        .and_then(|spec| scope.distinct_key(spec))
}

/// The copy to read from: verified, on a member that answers, the primary first.
fn readable_source(present: &[&Copy], health: &MemberHealthMap) -> Option<MemberId> {
    let mut readable: Vec<&&Copy> = present
        .iter()
        .filter(|copy| copy.state == LocationState::Present)
        .filter(|copy| health.is_answering(copy.member.as_str()))
        .collect();
    readable.sort_by(|left, right| {
        role_rank(left.role)
            .cmp(&role_rank(right.role))
            .then_with(|| left.member.cmp(&right.member))
    });
    readable.first().map(|copy| copy.member.clone())
}

/// The best member for one new copy.
///
/// A member that already holds bytes of this object is never a target — that is
/// what `taken` carries — but a member whose copy is `missing` holds none, so the
/// copy it lost may be written back there.
///
/// A copy that was lost is regrown on the member that lost it when that member can
/// take one — the object was placed there for a reason, and regrowing it in place
/// keeps the pool from drifting one repair at a time. Otherwise the roomiest member
/// wins and the id breaks the tie, so the same rows always give the same plan.
fn pick_target(
    pool: &Pool,
    scope: DomainScope,
    candidates: &[PieceCandidate],
    used: &BTreeSet<String>,
    taken: &BTreeSet<MemberId>,
    bytes: u64,
    restore: Option<&MemberId>,
) -> Option<Pick> {
    let mut eligible: Vec<(&PieceCandidate, String)> = candidates
        .iter()
        .filter(|candidate| candidate.health.accepts_placement())
        .filter(|candidate| !taken.contains(&candidate.id))
        .filter(|candidate| candidate.free >= bytes && candidate.max_object_bytes >= bytes)
        .filter_map(|candidate| {
            let domain = domain_of(pool, scope, &candidate.id)?;
            (!used.contains(&domain)).then_some((candidate, domain))
        })
        .collect();
    eligible.sort_by(|left, right| {
        let in_place = |candidate: &PieceCandidate| u8::from(restore != Some(&candidate.id));
        in_place(left.0)
            .cmp(&in_place(right.0))
            .then_with(|| right.0.free.cmp(&left.0.free))
            .then_with(|| left.0.id.cmp(&right.0.id))
    });
    eligible.first().map(|(candidate, domain)| Pick {
        member: candidate.id.clone(),
        domain: domain.clone(),
    })
}

/// How many domains the object does not occupy yet but could still reach.
fn unused_domains(
    pool: &Pool,
    scope: DomainScope,
    candidates: &[PieceCandidate],
    used: &BTreeSet<String>,
) -> u32 {
    let mut domains: BTreeSet<String> = BTreeSet::new();
    for candidate in candidates
        .iter()
        .filter(|candidate| candidate.health.accepts_placement())
    {
        if let Some(domain) = domain_of(pool, scope, &candidate.id)
            && !used.contains(&domain)
        {
            domains.insert(domain);
        }
    }
    clamp_u32(domains.len())
}

fn clamp(found: usize) -> u8 {
    u8::try_from(found).unwrap_or(u8::MAX)
}

fn clamp_u32(found: usize) -> u32 {
    u32::try_from(found).unwrap_or(u32::MAX)
}
