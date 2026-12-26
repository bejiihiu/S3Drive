//! What a chunk's pieces add up to, and which one to read first.
//!
//! The chunk model stores every chunk as pieces: one raw copy (`single`), two
//! raw copies on distinct domains (`mirror-2`), or six Reed-Solomon shards
//! (`ec-4-2`). This module is the piece accounting: status, read order and
//! domain report. The repair half ([`repair_tasks`], [`RepairTask`]) is defined
//! beside this module and re-exported here under the same names.
//!
//! The reading is the one the crate is built around, applied to pieces:
//! a piece whose member is **offline** is *unreachable*, not *missing* — the
//! bytes very probably exist and we cannot see them; a piece the member
//! answered `404` for (or that never landed) is `missing`; a piece written but
//! never verified is `present` without being `verified`. Conflating those is
//! how a repair puts a piece next to a healthy one that was merely out of sight.
//!
//! Piece-level facts the rest of the chunk engine relies on:
//!
//! - `degraded` is `present < expected || verified < expected`: a chunk that
//!   is short a piece, or whose pieces are not all verified **and answering
//!   right now**, is below the promise it made;
//! - `readable` means enough pieces are reachable right now — one for raw, four
//!   for EC — whether their catalog state is `present` or merely unverified (the
//!   reader verifies every byte it serves anyway);
//! - `unrecoverable` means fewer pieces still hold bytes than the read quorum
//!   (one for raw, four for EC): no member coming back can rebuild the chunk.
//!
//! No I/O, no database, no async, no clock: rows in, decision out. The repair
//! half ([`repair_tasks`], [`RepairTask`]) is defined beside this module and
//! re-exported here under the names of the design.

use std::collections::{BTreeMap, BTreeSet};

use s3drive_catalog::pool::{ChunkEncoding, ChunkRow, PieceRole, PieceRow, PieceState};
use s3drive_pool::{FailureDomain, MemberHealth, MemberId, PieceCandidate};

use crate::ec::{self, DATA_SHARDS, READ_QUORUM, SHARDS};
use crate::health_map::MemberHealthMap;

/// Narrow a count into a `u8` without wrapping.
pub(crate) fn count(found: usize) -> u8 {
    u8::try_from(found.min(usize::from(u8::MAX))).unwrap_or(u8::MAX)
}

pub use crate::piece_repair::{RepairTask, repair_tasks};

/// How much one piece state is worth when several rows claim the same slot:
/// a verified row beats an unverified one, which beats a stale one, which
/// beats a member answering "gone".
pub(crate) fn authority(state: PieceState) -> u8 {
    match state {
        PieceState::Present => 3,
        PieceState::Unverified => 2,
        PieceState::Stale => 1,
        PieceState::Missing => 0,
    }
}

/// How a chunk's pieces stand against the count its write recorded.
///
/// `pieces_expected` comes from the chunk row: `copies` for raw (1 for
/// `single`, 2 for `mirror-2`) and six for `ec-4-2`. Every other count speaks
/// about slots: a raw row is one slot (a member can hold one copy), an EC
/// shard index 0..=5 is one slot, and a duplicate row for the same slot is
/// collapsed onto the strongest one.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PieceStatus {
    /// the count the write promised: 1, 2 or 6.
    pub pieces_expected: u8,
    /// pieces whose bytes exist, reachable or not (present + unverified +
    /// stale).
    pub pieces_present: u8,
    /// pieces both verified in the catalog and reachable right now.
    pub pieces_verified: u8,
    /// pieces that hold bytes but whose member is not answering: out of
    /// sight, not lost.
    pub pieces_unreachable: u8,
    /// expected pieces nothing holds bytes for: the row says `missing`, or
    /// there is no row at all.
    pub pieces_missing: u8,
    /// pieces holding bytes that were written and never verified.
    pub pieces_unverified: u8,
    /// pieces holding bytes the member has moved on from since verification.
    pub pieces_stale: u8,
    /// below the promise: short a piece, or not every piece is verified and
    /// answering right now.
    pub degraded: bool,
    /// enough pieces reachable right now to read: one for raw, four for EC.
    pub readable: bool,
    /// fewer pieces hold bytes than the read quorum (one for raw, four for
    /// EC), so the chunk can never be rebuilt again.
    pub unrecoverable: bool,
}

impl PieceStatus {
    /// Is the chunk holding the protection its write promised, fully verified
    /// and reachable right now?
    pub fn is_satisfied(&self) -> bool {
        !self.degraded
    }
}

/// Count a chunk's pieces against the count its write recorded.
///
/// Rows of another chunk are ignored, as are rows whose role does not match the
/// chunk's encoding (a shard row on a raw chunk, a raw row on an EC chunk).
/// Never fails: an unreadable member id is simply a member that does not
/// answer, and counts saturate instead of wrapping.
pub fn status_of(chunk: &ChunkRow, pieces: &[PieceRow], health: &MemberHealthMap) -> PieceStatus {
    let rows = pieces.iter().filter(|row| row.chunk_id == chunk.id);
    match chunk.encoding {
        ChunkEncoding::Raw => raw_status(chunk, rows, health),
        ChunkEncoding::Ec42 => ec_piece_status(rows, health),
    }
}

/// Raw status: one member one copy, the strongest row per member wins.
fn raw_status<'a>(
    chunk: &ChunkRow,
    rows: impl Iterator<Item = &'a PieceRow>,
    health: &MemberHealthMap,
) -> PieceStatus {
    let expected = chunk.copies.clamp(1, 2);
    let mut by_member: BTreeMap<&str, (&PieceRow, bool)> = BTreeMap::new();
    for row in rows {
        if row.role == PieceRole::Shard {
            continue;
        }
        let answering = health.is_answering(&row.member_id);
        let replace = match by_member.get(row.member_id.as_str()) {
            None => true,
            Some((kept, _)) => raw_rank(row) > raw_rank(kept),
        };
        if replace {
            by_member.insert(row.member_id.as_str(), (row, answering));
        }
    }
    let slots: Vec<(&PieceRow, bool)> = by_member.into_values().collect();
    let present = slots
        .iter()
        .filter(|(row, _)| row.state != PieceState::Missing)
        .count();
    let verified = slots
        .iter()
        .filter(|(row, answering)| row.state == PieceState::Present && *answering)
        .count();
    let unreachable = slots
        .iter()
        .filter(|(row, answering)| row.state != PieceState::Missing && !*answering)
        .count();
    let unverified = slots
        .iter()
        .filter(|(row, _)| row.state == PieceState::Unverified)
        .count();
    let stale = slots
        .iter()
        .filter(|(row, _)| row.state == PieceState::Stale)
        .count();
    let present = count(present);
    let verified = count(verified);
    PieceStatus {
        pieces_expected: expected,
        pieces_present: present,
        pieces_verified: verified,
        pieces_unreachable: count(unreachable),
        pieces_missing: expected.saturating_sub(present),
        pieces_unverified: count(unverified),
        pieces_stale: count(stale),
        degraded: present < expected || verified < expected,
        readable: slots
            .iter()
            .any(|(row, answering)| row.state != PieceState::Missing && *answering),
        unrecoverable: present == 0,
    }
}

/// Raw rows: state first, then the primary role on a tie.
fn raw_rank(row: &PieceRow) -> (u8, u8) {
    (
        authority(row.state),
        u8::from(row.role == PieceRole::Primary),
    )
}

/// EC status: one shard index one slot, folded through the same slot reading
/// as [`ec::ec_status`].
fn ec_piece_status<'a>(
    rows: impl Iterator<Item = &'a PieceRow>,
    health: &MemberHealthMap,
) -> PieceStatus {
    let slots = ec::shard_slots(rows, health);
    let mut present = 0_u8;
    let mut verified = 0_u8;
    let mut unreachable = 0_u8;
    let mut unverified = 0_u8;
    let mut stale = 0_u8;
    let mut reachable = 0_usize;
    for slot in &slots {
        if !slot.present() {
            continue;
        }
        present += 1;
        if slot.reachable() {
            reachable += 1;
        } else {
            unreachable += 1;
        }
        if slot.verified() {
            verified += 1;
        }
        match slot.state() {
            Some(PieceState::Unverified) => unverified += 1,
            Some(PieceState::Stale) => stale += 1,
            _ => {}
        }
    }
    PieceStatus {
        pieces_expected: SHARDS,
        pieces_present: present,
        pieces_verified: verified,
        pieces_unreachable: unreachable,
        pieces_missing: SHARDS - present,
        pieces_unverified: unverified,
        pieces_stale: stale,
        degraded: present < SHARDS || verified < SHARDS,
        readable: reachable >= usize::from(READ_QUORUM),
        unrecoverable: present < READ_QUORUM,
    }
}

/// The order to try a chunk's pieces in, best first, as indices into
/// `pieces`.
///
/// The rules, in the order they are applied:
///
/// 1. **reachable before unreachable** — a silent member is tried last
///    however important the piece it holds, and is never first;
/// 2. **verified before unverified** — a `stale` or `unverified` piece is still
///    a valid fallback (the reader verifies every byte), so it stays in the
///    list behind every piece the catalog vouches for;
/// 3. **role**: the primary before the replica; for `ec-4-2` a data shard
///    (0..=3) before a parity shard (4, 5) — a data shard is one GET, parity
///    means four shards and a decode;
/// 4. **the healthier member before the less healthy one**;
/// 5. **the lower measured latency before the higher**, an unmeasured member
///    after every measured one — no sample is not evidence of speed;
/// 6. **the shard index**, then **the member id**, so two equal inputs give
///    two equal orders.
///
/// A `missing` row is not in the list: the catalog already said the bytes are
/// gone. A row whose member id does not parse is treated as a silent member
/// and its latency hook is never called. This function never fails and never
/// panics; the cost is a member id parse per row for the latency hook.
pub fn read_order(
    pieces: &[PieceRow],
    health: &MemberHealthMap,
    latency: &dyn Fn(&MemberId) -> Option<u32>,
) -> Vec<usize> {
    let mut ranked: Vec<(Preference, usize)> = pieces
        .iter()
        .enumerate()
        .filter(|(_, row)| row.state != PieceState::Missing)
        .map(|(index, row)| {
            let answering = health.is_answering(&row.member_id);
            let verified = answering && row.state == PieceState::Present;
            let measured = MemberId::new(row.member_id.clone())
                .ok()
                .and_then(|member| latency(&member))
                .unwrap_or(u32::MAX);
            let preference = Preference {
                unreachable: !answering,
                unverified: !verified,
                kind: kind_rank(row),
                health: health
                    .health_of(&row.member_id)
                    .unwrap_or(MemberHealth::Offline),
                latency: measured,
                shard: row.piece_index,
                member: row.member_id.clone(),
                index,
            };
            (preference, index)
        })
        .collect();
    ranked.sort_by(|left, right| left.0.cmp(&right.0));
    ranked.into_iter().map(|(_, index)| index).collect()
}

/// The whole tie-break in one `Ord`, in the order the doc comment lists it.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Preference {
    /// `false` first: an answering member beats a silent one.
    unreachable: bool,
    /// `false` (verified) first.
    unverified: bool,
    /// role tier: primary, replica, data shard, parity shard.
    kind: u8,
    /// the derived order of [`MemberHealth`] is the order we want.
    health: MemberHealth,
    /// microseconds; `u32::MAX` is the "no sample" sentinel and sorts last.
    latency: u32,
    /// shard number for EC, 0 for raw pieces.
    shard: u8,
    /// total, so the order never depends on the input order.
    member: String,
    /// exact duplicates (impossible under the catalog's primary key) keep a
    /// stable order instead of jumping around.
    index: usize,
}

/// The role tier of one piece, in read preference order.
fn kind_rank(row: &PieceRow) -> u8 {
    match row.role {
        PieceRole::Primary => 0,
        PieceRole::Replica => 1,
        PieceRole::Shard if row.piece_index < DATA_SHARDS => 2,
        PieceRole::Shard => 3,
    }
}

/// Which failure domains a chunk's pieces occupy, split by whether the piece
/// still holds bytes.
///
/// A domain is named as the candidate list knows it: a member the caller did
/// not offer has no resolvable domain and is skipped, which is why the caller
/// should hand this every member it knows, not only the write-eligible ones.
/// `held` gathers the domains of pieces that still hold bytes (present,
/// unverified and stale — out of sight still counts as held); `lost` gathers
/// the domains where a piece answered `missing`, minus any domain also in
/// `held`. Both lists are sorted and contain each domain once.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DomainReport {
    /// domains holding at least one piece whose bytes are still there.
    pub held: Vec<FailureDomain>,
    /// domains that lost their piece, and hold nothing else of this chunk.
    pub lost: Vec<FailureDomain>,
}

/// Read a chunk's pieces into [`DomainReport`].
pub fn domain_report(pieces: &[PieceRow], candidates: &[PieceCandidate]) -> DomainReport {
    let by_member: BTreeMap<&str, &FailureDomain> = candidates
        .iter()
        .map(|candidate| (candidate.id.as_str(), &candidate.failure_domain))
        .collect();
    let mut held: BTreeSet<FailureDomain> = BTreeSet::new();
    let mut lost: BTreeSet<FailureDomain> = BTreeSet::new();
    for row in pieces {
        let Some(domain) = by_member.get(row.member_id.as_str()) else {
            continue;
        };
        if row.state == PieceState::Missing {
            lost.insert((*domain).clone());
        } else {
            held.insert((*domain).clone());
        }
    }
    lost.retain(|domain| !held.contains(domain));
    DomainReport {
        held: held.into_iter().collect(),
        lost: lost.into_iter().collect(),
    }
}
