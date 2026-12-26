//! Which piece needs rebuilding, where it goes, and what to rebuild it from.
//!
//! A repair is a promise, not a count. The chunk row is the promise (one raw
//! piece, two mirror pieces, six EC shards); the piece rows say what is left of
//! it. What must never happen:
//!
//! - **treat an offline member as a lost piece** — the bytes very probably
//!   exist; repairing them would leave a stray copy behind when the member
//!   returns, so an `unverified`/`stale` piece on a silent member does not ask
//!   for a rebuild;
//! - **rebuild from a piece nobody vouched for** — sources are `present`
//!   pieces on answering members; anything else waits (`NoPieceSource`) rather
//!   than making a copy out of unverified bytes;
//! - **put two pieces of one chunk in the same failure domain** — every target
//!   domain is taken out of play the moment a surviving (or already planned)
//!   piece sits in it;
//! - **call a chunk unrecoverable while it is not** — a chunk is only
//!   unrecoverable when fewer pieces hold bytes than the read quorum (one for
//!   raw, four for EC); an offline or stale copy is not gone.
//!
//! An `unverified` or `stale` piece counts as a defect to rebuild, not as a
//! surviving piece: the catalog has bytes for it, but nobody can vouch for
//! them. The task names the member whose slot is replaced in
//! [`RepairTask::missing_member`]; the executor puts the new piece, verifies
//! it, and only then drops the old row — this crate moves no bytes and deletes
//! nothing.

use std::collections::{BTreeMap, BTreeSet};

use s3drive_catalog::pool::{ChunkEncoding, ChunkId, ChunkRow, PieceRole, PieceRow, PieceState};
use s3drive_pool::{FailureDomain, MemberId, PieceCandidate};

use crate::ec::{self, DATA_SHARDS, READ_QUORUM};
use crate::error::ReplicationError;
use crate::health_map::MemberHealthMap;
use crate::piece_target::{Domains, clamp_u8, clamp_u32, free_domains, member_of, pick_target};
use crate::pieces::authority;

/// One piece that has to be (re)written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepairTask {
    /// the chunk the piece belongs to.
    pub chunk_id: ChunkId,
    /// piece index: the shard number 0..=5 for EC, 0 for every raw piece.
    pub piece_index: u8,
    /// what piece to write: the primary or the replica of a raw chunk, or a
    /// shard.
    pub role: PieceRole,
    /// the member the new piece goes to.
    pub target: MemberId,
    /// the member whose slot this task replaces — a lost piece, or one that
    /// holds untrusted bytes (`unverified`/`stale`). `None` when the piece
    /// never landed anywhere. The old row is the executor's to drop after the
    /// new piece is verified.
    pub missing_member: Option<MemberId>,
    /// which pieces to rebuild from: for `ec-4-2` the shard indices of the
    /// four verified shards (data shards first), for raw `[0]` — the verified
    /// raw piece of the chunk. [`RepairTask::source_members`] is aligned with
    /// this list, index for index.
    pub source: Vec<u8>,
    /// the members holding the pieces named in [`RepairTask::source`], in the
    /// same order.
    pub source_members: Vec<MemberId>,
    /// bytes the new piece costs: the chunk's size for raw, the even-rounded
    /// shard size for EC.
    pub bytes: u64,
}

/// Plan the pieces a chunk is short of, or that hold untrusted bytes.
///
/// `chunk` is the promise: raw with `copies` 1 or 2, or `ec-4-2` with six
/// shards. `pieces` are the chunk's `chunk_pieces` rows (rows of another chunk
/// are ignored). `health` says which members answer right now. `candidates` is
/// the caller's view of **every** member it knows, with health, lifecycle,
/// conditional-write support, free room, object ceiling and failure domain:
/// eligibility is decided here, and a piece on a member the list does not
/// mention still counts as present, but its domain cannot be excluded from
/// targets — so hand this the whole member set, not only the write-eligible
/// part.
///
/// A plan is all or nothing: if one piece cannot be placed, the whole call
/// refuses with [`ReplicationError::PieceUnsatisfiable`]. A chunk that owes
/// nothing returns `Ok(vec![])`.
///
/// # Errors
///
/// - [`ReplicationError::Unrecoverable`] — fewer pieces hold bytes than the
///   read quorum (one for raw, four for EC): the chunk cannot be rebuilt;
/// - [`ReplicationError::NoPieceSource`] — bytes remain but no verified piece
///   is readable right now (silent members, unverified or stale copies only):
///   wait for a member instead of rebuilding from nothing;
/// - [`ReplicationError::PieceUnsatisfiable`] — no candidate can take the
///   piece: every eligible member already holds bytes of this chunk, sits in
///   a failure domain a surviving piece occupies, is not taking pieces, or
///   lacks the room;
/// - [`ReplicationError::UnreadableMember`] — a piece row names a member id
///   the pool cannot read back.
pub fn repair_tasks(
    chunk: &ChunkRow,
    pieces: &[PieceRow],
    health: &MemberHealthMap,
    candidates: &[PieceCandidate],
) -> Result<Vec<RepairTask>, ReplicationError> {
    let rows: Vec<&PieceRow> = pieces
        .iter()
        .filter(|row| row.chunk_id == chunk.id)
        .collect();
    // a row we cannot even name must not be silently dropped from a repair
    for row in &rows {
        member_of(row)?;
    }
    match chunk.encoding {
        ChunkEncoding::Raw => raw_repair(chunk, &rows, health, candidates),
        ChunkEncoding::Ec42 => ec_repair(chunk, &rows, health, candidates),
    }
}

/// One piece the plan still owes a target for.
struct Pending {
    piece_index: u8,
    role: PieceRole,
    missing_member: Option<MemberId>,
    preferred_domain: Option<FailureDomain>,
}

/// Plan raw chunks: one copy cannot be repaired, two copies rebuild from the
/// verified sibling.
fn raw_repair(
    chunk: &ChunkRow,
    rows: &[&PieceRow],
    health: &MemberHealthMap,
    candidates: &[PieceCandidate],
) -> Result<Vec<RepairTask>, ReplicationError> {
    let domains = Domains::of(candidates);
    let expected = usize::from(chunk.copies.clamp(1, 2));

    // one entry per member, strongest state wins (primary preferred on a tie)
    let mut by_member: BTreeMap<MemberId, &PieceRow> = BTreeMap::new();
    for row in rows {
        if row.role == PieceRole::Shard {
            continue;
        }
        let member = member_of(row)?;
        let replace = match by_member.get(&member) {
            None => true,
            Some(kept) => raw_rank(row) > raw_rank(kept),
        };
        if replace {
            by_member.insert(member, row);
        }
    }
    let seated: Vec<(&MemberId, &PieceRow)> = by_member.iter().map(|(m, row)| (m, *row)).collect();
    let holding = seated
        .iter()
        .filter(|(_, row)| row.state != PieceState::Missing)
        .count();

    // a single copy has nothing to be rebuilt from: loss is loss, and an
    // unverified or stale copy is the verify pass's business, not repair's
    if expected == 1 {
        if holding == 0 {
            return Err(ReplicationError::Unrecoverable {
                chunk_id: chunk.id.to_string(),
                available: 0,
                needed: 1,
            });
        }
        return Ok(Vec::new());
    }

    // two slots: primary (0) and replica (1); the strongest row claims a slot
    let mut slots: [Option<(&MemberId, &PieceRow)>; 2] = [None, None];
    for &(member, row) in &seated {
        let slot = usize::from(row.role != PieceRole::Primary);
        let replace = match slots[slot] {
            None => true,
            Some((kept_member, kept_row)) => {
                let candidate = (authority(row.state), health.is_answering(member.as_str()));
                let kept = (
                    authority(kept_row.state),
                    health.is_answering(kept_member.as_str()),
                );
                candidate > kept || (candidate == kept && member < kept_member)
            }
        };
        if replace {
            slots[slot] = Some((member, row));
        }
    }

    let mut taken: BTreeSet<MemberId> = seated
        .iter()
        .filter(|(_, row)| row.state != PieceState::Missing)
        .map(|&(member, _)| member.clone())
        .collect();
    let mut used_domains: BTreeSet<FailureDomain> = BTreeSet::new();
    let mut pending: Vec<Pending> = Vec::new();
    for (index, slot) in slots.iter().enumerate() {
        let role = if index == 0 {
            PieceRole::Primary
        } else {
            PieceRole::Replica
        };
        if let Some((member, row)) = *slot
            && row.state == PieceState::Present
        {
            if let Some(domain) = domains.get(member.as_str()) {
                used_domains.insert(domain.clone());
            }
            continue;
        }
        pending.push(Pending {
            piece_index: 0,
            role,
            missing_member: slot.map(|(member, _)| member.clone()),
            preferred_domain: None,
        });
    }
    if pending.is_empty() {
        return Ok(Vec::new());
    }
    for task in &mut pending {
        task.preferred_domain = task
            .missing_member
            .as_ref()
            .and_then(|member| domains.get(member.as_str()))
            .filter(|domain| !used_domains.contains(*domain))
            .cloned();
    }

    // the source: a verified piece on an answering member, primary first
    let mut sources: Vec<(u8, MemberId)> = seated
        .iter()
        .filter(|(member, row)| {
            row.state == PieceState::Present && health.is_answering(member.as_str())
        })
        .map(|&(member, row)| (u8::from(row.role != PieceRole::Primary), member.clone()))
        .collect();
    sources.sort();
    let Some((_, source_member)) = sources.first() else {
        if holding == 0 {
            return Err(ReplicationError::Unrecoverable {
                chunk_id: chunk.id.to_string(),
                available: 0,
                needed: 1,
            });
        }
        return Err(ReplicationError::NoPieceSource {
            chunk_id: chunk.id.to_string(),
            piece_index: 0,
        });
    };
    let source_member = source_member.clone();
    let mut tasks = Vec::with_capacity(pending.len());
    for task in pending {
        let choice = pick_target(
            candidates,
            &taken,
            &used_domains,
            chunk.size,
            task.missing_member.as_ref(),
            task.preferred_domain.as_ref(),
        )
        .ok_or_else(|| ReplicationError::PieceUnsatisfiable {
            chunk_id: chunk.id.to_string(),
            piece_index: 0,
            domains_used: clamp_u32(used_domains.len()),
            domains_free: free_domains(candidates, &used_domains),
            candidates: clamp_u32(candidates.len()),
        })?;
        taken.insert(choice.member.clone());
        used_domains.insert(choice.domain);
        tasks.push(RepairTask {
            chunk_id: chunk.id.clone(),
            piece_index: 0,
            role: task.role,
            target: choice.member,
            missing_member: task.missing_member,
            source: vec![0],
            source_members: vec![source_member.clone()],
            bytes: chunk.size,
        });
    }
    Ok(tasks)
}

/// Raw rows: state first, then the primary role on a tie.
fn raw_rank(row: &PieceRow) -> (u8, u8) {
    (
        authority(row.state),
        u8::from(row.role == PieceRole::Primary),
    )
}

/// Plan EC chunks: every shard that is missing or untrusted is rebuilt from
/// four verified, reachable shards; targets stay out of surviving domains.
fn ec_repair(
    chunk: &ChunkRow,
    rows: &[&PieceRow],
    health: &MemberHealthMap,
    candidates: &[PieceCandidate],
) -> Result<Vec<RepairTask>, ReplicationError> {
    let domains = Domains::of(candidates);
    let slots = ec::shard_slots(rows.iter().copied(), health);
    let slot_members: Vec<Option<MemberId>> = slots
        .iter()
        .map(|slot| slot.row().map(member_of).transpose())
        .collect::<Result<_, _>>()?;

    let mut taken: BTreeSet<MemberId> = BTreeSet::new();
    let mut used_domains: BTreeSet<FailureDomain> = BTreeSet::new();
    let mut pending: Vec<Pending> = Vec::new();
    for (slot, member) in slots.iter().zip(&slot_members) {
        if slot.present()
            && let Some(member) = member
        {
            taken.insert(member.clone());
        }
        if slot.trusted() {
            if let Some(domain) = member
                .as_ref()
                .and_then(|member| domains.get(member.as_str()))
            {
                used_domains.insert(domain.clone());
            }
            continue;
        }
        pending.push(Pending {
            piece_index: slot.index,
            role: PieceRole::Shard,
            missing_member: member.clone(),
            preferred_domain: None,
        });
    }
    if pending.is_empty() {
        return Ok(Vec::new());
    }
    for task in &mut pending {
        task.preferred_domain = task
            .missing_member
            .as_ref()
            .and_then(|member| domains.get(member.as_str()))
            .filter(|domain| !used_domains.contains(*domain))
            .cloned();
    }

    // sources: verified shards on answering members, data shards before parity
    let mut sources: Vec<(bool, u8, MemberId)> = Vec::new();
    for (slot, member) in slots.iter().zip(&slot_members) {
        if slot.verified()
            && let Some(member) = member
        {
            sources.push((slot.index >= DATA_SHARDS, slot.index, member.clone()));
        }
    }
    sources.sort();
    if sources.len() < usize::from(READ_QUORUM) {
        let held = slots.iter().filter(|slot| slot.present()).count();
        if held < usize::from(READ_QUORUM) {
            return Err(ReplicationError::Unrecoverable {
                chunk_id: chunk.id.to_string(),
                available: clamp_u8(held),
                needed: READ_QUORUM,
            });
        }
        return Err(ReplicationError::NoPieceSource {
            chunk_id: chunk.id.to_string(),
            piece_index: pending.first().map_or(0, |task| task.piece_index),
        });
    }
    let chosen: Vec<&(bool, u8, MemberId)> =
        sources.iter().take(usize::from(READ_QUORUM)).collect();
    let source: Vec<u8> = chosen.iter().map(|(_, index, _)| *index).collect();
    let source_members: Vec<MemberId> =
        chosen.iter().map(|(_, _, member)| member.clone()).collect();

    let shard_bytes = u64::from(s3drive_capacity::shard_size_for(chunk.size));
    let mut tasks = Vec::with_capacity(pending.len());
    for task in pending {
        let choice = pick_target(
            candidates,
            &taken,
            &used_domains,
            shard_bytes,
            task.missing_member.as_ref(),
            task.preferred_domain.as_ref(),
        )
        .ok_or_else(|| ReplicationError::PieceUnsatisfiable {
            chunk_id: chunk.id.to_string(),
            piece_index: task.piece_index,
            domains_used: clamp_u32(used_domains.len()),
            domains_free: free_domains(candidates, &used_domains),
            candidates: clamp_u32(candidates.len()),
        })?;
        taken.insert(choice.member.clone());
        used_domains.insert(choice.domain);
        tasks.push(RepairTask {
            chunk_id: chunk.id.clone(),
            piece_index: task.piece_index,
            role: task.role,
            target: choice.member,
            missing_member: task.missing_member,
            source: source.clone(),
            source_members: source_members.clone(),
            bytes: shard_bytes,
        });
    }
    Ok(tasks)
}
