//! One reading of a location list that every decision in this crate shares.
//!
//! The rows come from the catalog and the health comes from the caller, and both
//! are easy to misread in the same way: a copy on an offline member is not a lost
//! copy, and a row that says `present` on a member nobody can reach is not a copy
//! we can read. This module turns the two inputs into one list where every copy
//! knows three things — does it hold bytes, can we reach it right now, has anybody
//! verified it — so [`crate::status_of`], [`crate::read_order`] and
//! [`crate::repair_tasks`] cannot disagree about what a copy is.

use std::collections::BTreeMap;

use s3drive_catalog::federation::{LocationRole, LocationRow, LocationState};
use s3drive_pool::MemberId;

use crate::error::ReplicationError;
use crate::health_map::MemberHealthMap;

/// One copy of one object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Copy {
    /// the member holding the bytes.
    pub(crate) member: MemberId,
    /// primary or extra.
    pub(crate) role: LocationRole,
    /// what the catalog says about the bytes.
    pub(crate) state: LocationState,
    /// the member is not answering, so the bytes are out of sight for now.
    pub(crate) unreachable: bool,
}

impl Copy {
    /// Is there a copy here at all?
    ///
    /// A `missing` row is a copy the member answered `404` for, so it does not
    /// count. Everything else does — including a copy we cannot see right now,
    /// because the whole point is that it probably still exists.
    pub(crate) fn holds_bytes(&self) -> bool {
        self.state != LocationState::Missing
    }

    /// Is this copy trustworthy right now: reachable and verified?
    pub(crate) fn verified(&self) -> bool {
        !self.unreachable && self.state == LocationState::Present
    }
}

/// How much a row state is worth when the same member turns up twice.
pub(crate) fn authority(state: LocationState) -> u8 {
    match state {
        LocationState::Present => 3,
        LocationState::Unverified => 2,
        LocationState::Stale => 1,
        LocationState::Missing => 0,
    }
}

/// The primary is preferred, everything else is an extra copy.
pub(crate) fn role_rank(role: LocationRole) -> u8 {
    match role {
        LocationRole::Primary => 0,
        LocationRole::Replica => 1,
    }
}

/// Normalise the rows: one entry per member, ids parsed, reachability resolved,
/// sorted by member id so every caller starts from the same order.
///
/// The catalog's primary key is `(object_key, member_id)`, so a duplicate cannot
/// be written. This pass removes one anyway: a count a bug can inflate is a count
/// nobody should trust.
pub(crate) fn copies_of(
    rows: &[LocationRow],
    health: &MemberHealthMap,
) -> Result<Vec<Copy>, ReplicationError> {
    let mut best: BTreeMap<MemberId, (LocationState, LocationRole)> = BTreeMap::new();
    for row in rows {
        let member = MemberId::new(row.member_id.clone()).map_err(|error| {
            ReplicationError::UnreadableMember {
                value: row.member_id.clone(),
                reason: error.to_string(),
            }
        })?;
        let kept = best.entry(member).or_insert((row.state, row.role));
        let stronger = authority(row.state) > authority(kept.0)
            || (authority(row.state) == authority(kept.0)
                && kept.1 == LocationRole::Replica
                && row.role == LocationRole::Primary);
        if stronger {
            *kept = (row.state, row.role);
        }
    }
    Ok(best
        .into_iter()
        .map(|(member, (state, role))| Copy {
            unreachable: !health.is_answering(member.as_str()),
            member,
            role,
            state,
        })
        .collect())
}
