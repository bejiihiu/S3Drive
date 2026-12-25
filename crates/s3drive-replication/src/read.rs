//! Which copy to try first when the bytes are wanted.
//!
//! A read falls back, but it must fall back *in the open*: the order this module
//! returns is a statement about trust, and the caller can log the step where it
//! dropped from a verified copy to an unverified one. What the order may never do
//! is put a member that is not answering in front of a member that is, or spend a
//! round trip on a copy the catalog already told us is gone.

use s3drive_catalog::federation::{LocationRole, LocationRow};
use s3drive_pool::{MemberHealth, MemberId};

use crate::copies::{Copy, copies_of};
use crate::error::ReplicationError;
use crate::health_map::MemberHealthMap;

/// The order to try an object's copies in, best first, as `(member, role)` pairs.
///
/// The rules, in the order they are applied:
///
/// 1. **reachable before unreachable** — an offline member is tried last however
///    important the copy it holds, and it is never first;
/// 2. **verified before unverified** — a `stale` or `unverified` copy is still
///    readable, so it stays in the order, but behind every copy the catalog
///    vouches for. A read that ends up there is a decision the caller can see;
/// 3. **the primary before the replicas** — within one tier, the copy the write
///    path created first is the one most likely to be current;
/// 4. **the healthier member before the less healthy one**;
/// 5. **the lower measured latency before the higher**, an unmeasured member
///    after every measured one — no sample is not evidence of speed;
/// 6. **the member id**, so two equal inputs give two equal orders.
///
/// A `missing` row is not in the list: the catalog says the bytes are gone, and
/// trying a copy we have already been told is not there turns liberty into a
/// wasted round trip on every read. Proving the catalog wrong is `pool verify`'s
/// job, not the read path's.
///
/// # Errors
///
/// [`ReplicationError::UnreadableMember`] if a location row names a member the
/// pool cannot read back: an order that silently dropped such a row would hide a
/// corrupt catalog behind a slow read.
pub fn read_order(
    locs: &[LocationRow],
    health: &MemberHealthMap,
    latency: &dyn Fn(&MemberId) -> Option<u32>,
) -> Result<Vec<(MemberId, LocationRole)>, ReplicationError> {
    let mut ranked: Vec<(Preference, (MemberId, LocationRole))> = copies_of(locs, health)?
        .into_iter()
        .filter(Copy::holds_bytes)
        .map(|copy| {
            let preference = Preference {
                unreachable: copy.unreachable,
                unverified: !copy.verified(),
                role: role_rank(copy.role),
                health: health
                    .health_of(copy.member.as_str())
                    .unwrap_or(MemberHealth::Offline),
                latency: latency(&copy.member).unwrap_or(u32::MAX),
                member: copy.member.clone(),
            };
            (preference, (copy.member, copy.role))
        })
        .collect();
    ranked.sort_by(|left, right| left.0.cmp(&right.0));
    Ok(ranked.into_iter().map(|(_, target)| target).collect())
}

/// The whole tie-break in one `Ord`, in the order the doc comment lists it.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Preference {
    /// `false` first: an answering member beats a silent one.
    unreachable: bool,
    /// `false` (verified) first.
    unverified: bool,
    /// `0` for the primary, `1` for a replica.
    role: u8,
    /// the derived order of [`MemberHealth`] is the order we want.
    health: MemberHealth,
    /// microseconds; `u32::MAX` is the "no sample" sentinel and sorts last.
    latency: u32,
    /// total, so the order never depends on the input order.
    member: MemberId,
}

/// The primary is preferred, everything else is a replica.
fn role_rank(role: LocationRole) -> u8 {
    match role {
        LocationRole::Primary => 0,
        LocationRole::Replica => 1,
    }
}
