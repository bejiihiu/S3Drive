//! Where a repaired piece may go: the target picker shared by raw and EC plans.
//!
//! The gates are the piece writer's own hard filters, checked here so the plan
//! never names a member that would refuse the `CreateNew` put: health must
//! accept placement, the lifecycle must be attached, conditional writes must be
//! confirmed, and the member must have room for the piece's bytes. On top of
//! that a target is never a member that already holds bytes of this chunk and
//! never a failure domain a surviving piece occupies.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};

use s3drive_catalog::pool::PieceRow;
use s3drive_pool::{FailureDomain, MemberId, PieceCandidate};

use crate::error::ReplicationError;

/// A chosen target and the domain it would occupy.
pub(crate) struct Choice {
    pub(crate) member: MemberId,
    pub(crate) domain: FailureDomain,
}

/// Member ids of the candidate list, so a row's member resolves to its domain.
pub(crate) struct Domains<'a> {
    by_member: BTreeMap<&'a str, &'a FailureDomain>,
}

impl<'a> Domains<'a> {
    /// Index the candidates by member id; the first candidate for an id wins.
    pub(crate) fn of(candidates: &'a [PieceCandidate]) -> Self {
        let mut by_member = BTreeMap::new();
        for candidate in candidates {
            by_member
                .entry(candidate.id.as_str())
                .or_insert(&candidate.failure_domain);
        }
        Self { by_member }
    }

    /// The declared domain of a member, when the candidate list names it.
    pub(crate) fn get(&self, member: &str) -> Option<&'a FailureDomain> {
        self.by_member.get(member).copied()
    }
}

/// May this member take a new piece at all? Health, lifecycle and conditional
/// writes are the placement hard gates (pieces are `CreateNew`); room and the
/// piece ceiling are checked against the piece's own bytes.
pub(crate) fn can_take(candidate: &PieceCandidate, bytes: u64) -> bool {
    candidate.health.accepts_placement()
        && candidate.lifecycle.accepts_placements()
        && candidate.conditional_writes.is_confirmed()
        && candidate.free >= bytes
        && candidate.max_object_bytes >= bytes
}

/// The best member for one piece.
///
/// Order: the member that held the slot before (`missing_member`), then a
/// member in the slot's own domain once that domain is free again, then the
/// roomiest member, then the member id. A member holding bytes of this chunk
/// is never a target; a member whose piece answered `missing` holds none and
/// may regrow it in place.
pub(crate) fn pick_target(
    candidates: &[PieceCandidate],
    taken: &BTreeSet<MemberId>,
    used_domains: &BTreeSet<FailureDomain>,
    bytes: u64,
    in_place: Option<&MemberId>,
    preferred_domain: Option<&FailureDomain>,
) -> Option<Choice> {
    let mut eligible: Vec<&PieceCandidate> = candidates
        .iter()
        .filter(|candidate| can_take(candidate, bytes))
        .filter(|candidate| !taken.contains(&candidate.id))
        .filter(|candidate| !used_domains.contains(&candidate.failure_domain))
        .collect();
    eligible.sort_by(|left, right| {
        (
            u8::from(in_place != Some(&left.id)),
            u8::from(preferred_domain != Some(&left.failure_domain)),
            Reverse(left.free),
            &left.id,
        )
            .cmp(&(
                u8::from(in_place != Some(&right.id)),
                u8::from(preferred_domain != Some(&right.failure_domain)),
                Reverse(right.free),
                &right.id,
            ))
    });
    eligible.first().map(|candidate| Choice {
        member: candidate.id.clone(),
        domain: candidate.failure_domain.clone(),
    })
}

/// How many further domains the candidates that may take new pieces could
/// offer: health, lifecycle and conditional writes pass and the domain is not
/// held by a surviving piece. Room is not counted here — a free domain whose
/// members are full is still a free domain in this number, like the object
/// crate's `PolicyUnsatisfiable` did.
pub(crate) fn free_domains(candidates: &[PieceCandidate], used: &BTreeSet<FailureDomain>) -> u32 {
    let mut domains: BTreeSet<&FailureDomain> = BTreeSet::new();
    for candidate in candidates {
        if candidate.health.accepts_placement()
            && candidate.lifecycle.accepts_placements()
            && candidate.conditional_writes.is_confirmed()
            && !used.contains(&candidate.failure_domain)
        {
            domains.insert(&candidate.failure_domain);
        }
    }
    clamp_u32(domains.len())
}

/// A row's member id as the pool's closed type.
pub(crate) fn member_of(row: &PieceRow) -> Result<MemberId, ReplicationError> {
    MemberId::new(row.member_id.clone()).map_err(|error| ReplicationError::UnreadableMember {
        value: row.member_id.clone(),
        reason: error.to_string(),
    })
}

/// A count as a `u8`, saturating instead of wrapping.
pub(crate) fn clamp_u8(found: usize) -> u8 {
    u8::try_from(found).unwrap_or(u8::MAX)
}

/// A count as a `u32`, saturating instead of wrapping.
pub(crate) fn clamp_u32(found: usize) -> u32 {
    u32::try_from(found).unwrap_or(u32::MAX)
}
