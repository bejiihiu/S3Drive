//! What an object's copies add up to, against the number its write promised.
//!
//! `copies_expected` comes from the object row: the count the policy asked for at
//! the last write, not the count the policy asks for now. That is deliberate — the
//! promise was made to the user when the bytes landed, and a policy edited
//! afterwards must not retroactively turn a healthy object into a broken one.

use s3drive_catalog::federation::{LocationRow, ObjectRow};

use crate::copies::{Copy, copies_of};
use crate::error::ReplicationError;
use crate::health_map::MemberHealthMap;

/// How an object's copies stand against the count the write recorded.
///
/// `degraded` speaks about **copies**, and only about copies: it is
/// `copies_present < copies_expected`, or the case where a copy exists but every
/// one of them is out of reach. Whether those copies sit in failure domains far
/// enough apart is a different question, and answering it needs the pool's policy
/// and member set — that is [`crate::repair_tasks`]'s job, not this count's.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CopyStatus {
    /// the count the write promised.
    pub copies_expected: u8,
    /// copies whose bytes exist, reachable or not.
    pub copies_present: u8,
    /// copies that are both reachable and verified against the member.
    pub copies_verified: u8,
    /// copies whose member is not answering: present, but out of sight.
    pub copies_unreachable: u8,
    /// the object is below its promise, or no copy of it can be read right now.
    pub degraded: bool,
}

impl CopyStatus {
    /// Is the object holding the number of copies it promised?
    pub fn is_satisfied(&self) -> bool {
        !self.degraded
    }
}

/// Count an object's copies.
///
/// Pass a live object: a tombstone's copy rows are a sweep's business, and its
/// `copies_expected` is not a promise anybody is keeping.
///
/// # Errors
///
/// [`ReplicationError::UnreadableMember`] if a location row names a member the
/// pool cannot read back — a catalog row nobody can act on must not be counted as
/// a copy.
pub fn status_of(
    obj: &ObjectRow,
    locs: &[LocationRow],
    health: &MemberHealthMap,
) -> Result<CopyStatus, ReplicationError> {
    let copies = copies_of(locs, health)?;
    Ok(status_of_copies(obj.copies_expected, &copies))
}

/// The count itself, over rows already normalised.
pub(crate) fn status_of_copies(expected: u8, copies: &[Copy]) -> CopyStatus {
    let present: Vec<&Copy> = copies.iter().filter(|copy| copy.holds_bytes()).collect();
    let present_count = count(present.len());
    let unreachable = count(present.iter().filter(|copy| copy.unreachable).count());
    CopyStatus {
        copies_expected: expected,
        copies_present: present_count,
        copies_verified: count(present.iter().filter(|copy| copy.verified()).count()),
        copies_unreachable: unreachable,
        // "out of sight" is not the same as "gone", but a pool where every copy
        // is out of sight is degraded by any honest reading: nothing can be read.
        degraded: present_count < expected || (present_count > 0 && unreachable == present_count),
    }
}

/// A row count as a `u8`, saturating rather than wrapping: a pool with 300 copies
/// of one object is not something to panic a status command over.
pub(crate) fn count(found: usize) -> u8 {
    u8::try_from(found).unwrap_or(u8::MAX)
}
