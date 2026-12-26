//! The six shards of an ec-4-2 chunk, read through the same rules as every
//! other piece: a shard whose member is silent is *unreachable*, not *missing*;
//! a shard the member answered `404` for (or that never landed) is missing;
//! a shard that was written but not verified yet is present without being
//! trusted.
//!
//! Four of six is the Reed-Solomon quorum. With four shards reachable the chunk
//! can be read whole — one data shard directly, any four by reconstruction —
//! and with fewer than four shards still holding bytes it can never be rebuilt
//! again, however many members come back. Those are two different lines:
//! `readable` is about right now, `unrecoverable` is about what is left.

use s3drive_catalog::pool::{PieceRole, PieceRow, PieceState};

use crate::health_map::MemberHealthMap;
use crate::pieces::authority;

/// Four data shards hold the content in systematic order (0..=3).
pub const DATA_SHARDS: u8 = 4;

/// Two parity shards (4, 5) repair any two lost data shards.
pub const PARITY_SHARDS: u8 = 2;

/// All shards of an ec-4-2 chunk.
pub const SHARDS: u8 = 6;

/// How many shards have to be readable to read or reconstruct the chunk: `K`.
pub const READ_QUORUM: u8 = DATA_SHARDS;

/// How an ec-4-2 chunk's shards stand right now.
///
/// Every count speaks about one shard index: when the catalog is corrupt and
/// two rows claim the same shard, the strongest row (a verified one over an
/// unverified one, an answering member over a silent one, then member id)
/// represents that shard and the duplicate is ignored. The check on
/// `(chunk_id, piece_index)` is the writer's job; this reading is the last line
/// that keeps a doubled row from inflating the count.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EcStatus {
    /// shards that hold bytes somewhere (present, unverified or stale),
    /// reachable or not: `0..=6`.
    pub present: u8,
    /// shards both verified (`state = present`) and reachable right now.
    pub verified: u8,
    /// shards whose bytes are on a member that answers reads right now.
    pub reachable: u8,
    /// indexed by shard number 0..=5: `true` when no piece holds bytes for it
    /// (the row says `missing`, or there is no row at all). A shard on an
    /// offline member is not missing — its bytes are out of sight.
    pub missing: [bool; 6],
    /// at least [`READ_QUORUM`] shards are reachable: the chunk can be read
    /// (one data shard directly, any four by reconstruction).
    pub readable: bool,
    /// fewer than [`READ_QUORUM`] shards hold bytes at all, so not even every
    /// member coming back could rebuild the chunk.
    pub unrecoverable: bool,
    /// some shard is not settled (`state = present`): it is missing or its
    /// bytes were never verified — `repair_tasks` has something to rebuild.
    /// A verified shard on a silent member does not ask for repair: waiting
    /// for the member is the honest move.
    pub repair_needed: bool,
    /// below full protection: fewer than six shards present, or not all of
    /// them verified and answering.
    pub degraded: bool,
}

/// How the shards stand: the six indices folded into one verdict.
///
/// `shards` is expected to be one chunk's `chunk_pieces` rows; rows whose role
/// is not `shard` are ignored (a raw piece is not an EC shard).
pub fn ec_status(shards: &[PieceRow], health: &MemberHealthMap) -> EcStatus {
    let slots = shard_slots(shards.iter(), health);
    let mut present = 0_u8;
    let mut verified = 0_u8;
    let mut reachable = 0_u8;
    let mut trusted = 0_u8;
    let mut missing = [false; 6];
    for slot in &slots {
        if slot.present() {
            present += 1;
            if slot.reachable() {
                reachable += 1;
            }
            if slot.verified() {
                verified += 1;
            }
            if slot.trusted() {
                trusted += 1;
            }
        } else {
            missing[usize::from(slot.index)] = true;
        }
    }
    EcStatus {
        present,
        verified,
        reachable,
        missing,
        readable: reachable >= READ_QUORUM,
        unrecoverable: present < READ_QUORUM,
        repair_needed: trusted < SHARDS,
        degraded: present < SHARDS || verified < SHARDS,
    }
}

/// One shard index with the row that represents it, if any.
pub(crate) struct SlotView<'a> {
    /// shard number 0..=5.
    pub(crate) index: u8,
    /// the strongest row claiming this shard, `None` when no row does.
    row: Option<&'a PieceRow>,
    /// does the row's member answer reads right now?
    answering: bool,
}

impl<'a> SlotView<'a> {
    /// The representing row, when one exists.
    pub(crate) fn row(&self) -> Option<&'a PieceRow> {
        self.row
    }

    /// Does the shard hold bytes at all?
    pub(crate) fn present(&self) -> bool {
        self.row.is_some_and(|row| row.state != PieceState::Missing)
    }

    /// Is the shard verified in the catalog (member reachable or not)?
    pub(crate) fn trusted(&self) -> bool {
        self.row.is_some_and(|row| row.state == PieceState::Present)
    }

    /// Are the shard's bytes on an answering member, whatever the catalog says?
    pub(crate) fn reachable(&self) -> bool {
        self.present() && self.answering
    }

    /// Is the shard verified and reachable right now?
    pub(crate) fn verified(&self) -> bool {
        self.reachable() && self.trusted()
    }

    /// The state of the representing row, when one exists.
    pub(crate) fn state(&self) -> Option<PieceState> {
        self.row.map(|row| row.state)
    }
}

/// The six shard slots of one chunk.
///
/// Rows with another role or an index outside 0..=5 are skipped; among several
/// rows for one shard the strongest wins: a `present` row over an unverified
/// or stale one, an answering member over a silent one, then the smaller
/// member id. Ordering of the input never matters.
pub(crate) fn shard_slots<'a, I>(rows: I, health: &MemberHealthMap) -> [SlotView<'a>; 6]
where
    I: IntoIterator<Item = &'a PieceRow>,
{
    let mut best: [Option<(&'a PieceRow, bool)>; 6] = [None; 6];
    for row in rows {
        if row.role != PieceRole::Shard {
            continue;
        }
        let Some(slot) = best.get_mut(usize::from(row.piece_index)) else {
            continue;
        };
        let answering = health.is_answering(&row.member_id);
        let replace = match slot {
            None => true,
            Some((kept, kept_answering)) => {
                rank(row, answering) > rank(kept, *kept_answering)
                    || (rank(row, answering) == rank(kept, *kept_answering)
                        && row.member_id < kept.member_id)
            }
        };
        if replace {
            *slot = Some((row, answering));
        }
    }
    std::array::from_fn(|index| SlotView {
        index: u8::try_from(index).unwrap_or(u8::MAX),
        row: best[index].map(|(row, _)| row),
        answering: best[index].is_some_and(|(_, answering)| answering),
    })
}

/// What makes one row a stronger claim on a shard index than another.
fn rank(row: &PieceRow, answering: bool) -> (bool, bool, u8) {
    (
        row.state == PieceState::Present,
        answering,
        authority(row.state),
    )
}
