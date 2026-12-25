//! The honest summary of how much of the pool is below its promise.
//!
//! `pool status` needs one answer it can print without a paragraph of caveats:
//! *how many objects, and how many bytes, are holding fewer copies than their write
//! promised, and which members have to grow back to fix it*. That is what this
//! module aggregates — from the same rows and the same reading of them as
//! [`crate::status_of`], so the two cannot disagree about what "present" means.

use std::collections::BTreeMap;

use s3drive_catalog::federation::{LocationRow, LocationState, ObjectRow};
use s3drive_pool::MemberId;

use crate::copies::authority;
use crate::error::ReplicationError;

/// How much of the pool is under-replicated, and who has to grow.
///
/// Three numbers, none of them guessed:
///
/// - [`UnderReplicationReport::objects`] and [`UnderReplicationReport::bytes`]
///   are the objects whose copies are fewer than the count their write recorded,
///   and those objects' logical bytes;
/// - [`UnderReplicationReport::members_missing`] names, per member, the bytes of
///   the copies that were there and then answered `404` — the members that have to
///   grow back.
///
/// A shortfall with no member behind it — a replica that never landed — counts in
/// the two totals and in no map entry: naming a member there would be inventing a
/// plan, and the plan is [`crate::repair_tasks`]'s job.
///
/// Health is deliberately not an input. An object whose every copy is on an offline
/// member is under no *shortfall of copies*: nothing has to grow back, and
/// [`crate::status_of`] is where "is it readable right now" is asked.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UnderReplicationReport {
    /// How many objects hold fewer copies than they promised.
    pub objects: u64,
    /// Those objects' logical bytes, summed.
    pub bytes: u64,
    /// Per member, the bytes of the copies it lost.
    pub members_missing: BTreeMap<MemberId, u64>,
}

impl UnderReplicationReport {
    /// An empty report: nothing is under-replicated yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// Fold one object and its copies in.
    ///
    /// Pass live objects; a tombstone keeps no promise and is ignored.
    ///
    /// # Errors
    ///
    /// [`ReplicationError::UnreadableMember`] when an under-replicated object lost a
    /// copy on a member the pool cannot read back: a member nobody can name is not
    /// a member anybody can grow.
    pub fn record(
        &mut self,
        obj: &ObjectRow,
        locs: &[LocationRow],
    ) -> Result<(), ReplicationError> {
        if obj.is_deleted() {
            return Ok(());
        }
        // one entry per member, as `status_of` counts them: the catalog cannot hold
        // a duplicate and a count a bug can inflate is a count nobody should trust.
        let mut by_member: BTreeMap<&str, LocationState> = BTreeMap::new();
        for row in locs {
            let kept = by_member.entry(row.member_id.as_str()).or_insert(row.state);
            if authority(row.state) > authority(*kept) {
                *kept = row.state;
            }
        }
        let mut present = 0_usize;
        let mut lost: Vec<&str> = Vec::new();
        for (member, state) in by_member {
            if state == LocationState::Missing {
                lost.push(member);
            } else {
                present += 1;
            }
        }
        if present >= usize::from(obj.copies_expected) {
            return Ok(());
        }

        self.objects += 1;
        self.bytes = self.bytes.saturating_add(obj.size);
        for member in lost {
            let member =
                MemberId::new(member).map_err(|error| ReplicationError::UnreadableMember {
                    value: member.to_owned(),
                    reason: error.to_string(),
                })?;
            let bytes = self.members_missing.entry(member).or_insert(0);
            *bytes = bytes.saturating_add(obj.size);
        }
        Ok(())
    }

    /// Is there nothing to report?
    pub fn is_empty(&self) -> bool {
        self.objects == 0 && self.bytes == 0 && self.members_missing.is_empty()
    }
}
