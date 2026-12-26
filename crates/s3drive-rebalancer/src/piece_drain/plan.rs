//! The pure drain planner: which pieces on one member can move, where, and what
//! refuses each one.

use std::collections::{BTreeMap, BTreeSet};

use s3drive_catalog::pool::{ChunkEncoding, ChunkId, ChunkRow, PieceRow, PieceState};
use s3drive_core::Etag;
use s3drive_pool::{FailureDomain, MemberId};

use super::DrainPlan;
use crate::error::RebalanceError;
use crate::piece::{
    BalancePolicy, MIN_EC_READABLE, MemberFill, MoveRequest, PieceScan, SkipReason,
};
use crate::piece_plan::{expected_pieces, piece_bytes, present_pieces};
use crate::plan::{RunLimit, domains_differ, sorted_members, targets};
use crate::view::{CapacityView, MemberView};

/// Plan the moves that empty one member of its pieces.
///
/// A destination only has to be write-eligible with room and a free failure
/// domain; it does not have to be under its balance target (draining is not
/// balancing). The largest free space wins, ties go to the lower member id.
///
/// # Errors
///
/// same as [`crate::piece::plan_balance`], plus an unknown member or a member
/// the view does not list.
pub fn plan_drain(
    scan: &PieceScan,
    view: &CapacityView,
    member: &MemberId,
    policy: &BalancePolicy,
) -> Result<DrainPlan, RebalanceError> {
    let members = sorted_members(view)?;
    let member_pos: BTreeMap<&str, usize> = members
        .iter()
        .enumerate()
        .map(|(index, entry)| (entry.id.as_str(), index))
        .collect();
    let Some(&source) = member_pos.get(member.as_str()) else {
        return Err(RebalanceError::UnknownMember {
            key: String::from("drain"),
            member: member.clone(),
        });
    };
    let chunk_at: BTreeMap<ChunkId, &ChunkRow> = scan
        .chunks
        .iter()
        .map(|chunk| (chunk.id.clone(), chunk))
        .collect();
    let mut row_member = Vec::with_capacity(scan.pieces.len());
    let mut row_etag = Vec::with_capacity(scan.pieces.len());
    let mut rows_by_chunk: BTreeMap<ChunkId, Vec<usize>> = BTreeMap::new();
    for (index, row) in scan.pieces.iter().enumerate() {
        let Some(chunk) = chunk_at.get(&row.chunk_id) else {
            return Err(RebalanceError::UnknownChunk {
                chunk: row.chunk_id.to_string(),
            });
        };
        let parsed =
            MemberId::new(row.member_id.clone()).map_err(|_| RebalanceError::InvalidMember {
                chunk: chunk.id.to_string(),
                member: row.member_id.clone(),
            })?;
        let Some(&position) = member_pos.get(parsed.as_str()) else {
            return Err(RebalanceError::UnknownMember {
                key: chunk.id.to_string(),
                member: parsed,
            });
        };
        row_member.push(position);
        row_etag.push(
            row.member_etag
                .as_deref()
                .and_then(|raw| Etag::new(raw).ok()),
        );
        rows_by_chunk
            .entry(row.chunk_id.clone())
            .or_default()
            .push(index);
    }
    for rows in rows_by_chunk.values_mut() {
        rows.sort_by(|left, right| {
            let a = &scan.pieces[*left];
            let b = &scan.pieces[*right];
            a.piece_index
                .cmp(&b.piece_index)
                .then_with(|| a.role.as_str().cmp(b.role.as_str()))
                .then_with(|| a.member_id.cmp(&b.member_id))
        });
    }

    let targets = targets(&members);
    let mut used: Vec<u64> = members.iter().map(|entry| entry.used).collect();
    let mut free_left: Vec<u64> = members.iter().map(|entry| entry.free).collect();
    let mut projected_member: Vec<Option<usize>> = vec![None; scan.pieces.len()];
    let mut skipped = Vec::new();
    let mut moves = Vec::new();
    let mut moved_bytes = 0_u64;
    let mut moved_from = 0_u64;
    let mut truncated = false;
    let mut member_budget_seen = false;
    let mut offline_seen = false;
    let mut candidates: Vec<(usize, ChunkId, u8, u64)> = Vec::new();

    for (chunk_id, rows) in &rows_by_chunk {
        let Some(chunk) = chunk_at.get(chunk_id) else {
            continue;
        };
        // a missing row on the source still blocks detach and is named even when
        // the chunk has other live pieces on the member
        for &idx in rows {
            let row = &scan.pieces[idx];
            if row_member[idx] == source && row.state == PieceState::Missing {
                skipped.push(SkipReason::SourceMissing {
                    chunk: chunk_id.to_string(),
                    piece_index: row.piece_index,
                    member: member.clone(),
                });
            }
        }
        let on_source: Vec<usize> = rows
            .iter()
            .copied()
            .filter(|&idx| {
                scan.pieces[idx].state != PieceState::Missing && row_member[idx] == source
            })
            .collect();
        if on_source.is_empty() {
            continue;
        }
        let key = chunk_id.to_string();
        if scan.open_chunks.contains(chunk_id) {
            skipped.push(SkipReason::IntentOpen { chunk: key });
            continue;
        }
        let present = present_pieces(chunk, rows, &scan.pieces);
        let expected = expected_pieces(chunk);
        if present < expected {
            skipped.push(SkipReason::BelowCopyExpectation {
                chunk: key,
                present,
                expected,
            });
            continue;
        }
        for idx in on_source {
            let row = &scan.pieces[idx];
            if !members[source].readable() {
                if !offline_seen {
                    offline_seen = true;
                    skipped.push(SkipReason::SourceOffline {
                        member: member.clone(),
                        chunk: key.clone(),
                    });
                }
                continue;
            }
            if row_etag[idx].is_none() {
                skipped.push(SkipReason::SourceEtagMissing {
                    chunk: key.clone(),
                    piece_index: row.piece_index,
                    member: member.clone(),
                });
                continue;
            }
            candidates.push((
                idx,
                chunk_id.clone(),
                row.piece_index,
                piece_bytes(chunk, row.piece_index),
            ));
        }
    }

    candidates.sort_by(|left, right| {
        left.3
            .cmp(&right.3)
            .then_with(|| left.1.as_str().cmp(right.1.as_str()))
            .then_with(|| left.2.cmp(&right.2))
    });

    for (row_idx, chunk_id, piece_index, bytes) in candidates {
        if truncated {
            break;
        }
        let Some(chunk) = chunk_at.get(&chunk_id) else {
            continue;
        };
        let key = chunk_id.to_string();
        if bytes == 0 {
            skipped.push(SkipReason::WouldNotImprove { chunk: key });
            continue;
        }
        if moved_bytes.saturating_add(bytes) > policy.max_bytes {
            skipped.push(SkipReason::BudgetExhausted {
                limit: RunLimit::Bytes,
            });
            truncated = true;
            break;
        }
        if let Some(budget) = policy.per_member_bytes
            && moved_from.saturating_add(bytes) > budget
        {
            if !member_budget_seen {
                member_budget_seen = true;
                skipped.push(SkipReason::MemberBudgetExhausted {
                    member: member.clone(),
                });
            }
            continue;
        }
        if moves.len() >= policy.max_moves {
            skipped.push(SkipReason::BudgetExhausted {
                limit: RunLimit::Moves,
            });
            truncated = true;
            break;
        }
        if chunk.encoding == ChunkEncoding::Ec42 {
            let available = other_ec_shards(
                chunk,
                rows_by_chunk
                    .get(&chunk_id)
                    .map(Vec::as_slice)
                    .unwrap_or(&[]),
                row_idx,
                piece_index,
                &scan.pieces,
                &members,
                &row_member,
                &projected_member,
            );
            if available < MIN_EC_READABLE {
                skipped.push(SkipReason::ChunkUnavailableInFlight {
                    chunk: key,
                    available,
                    needed: MIN_EC_READABLE,
                });
                continue;
            }
        }
        match choose_drain_destination(
            chunk,
            rows_by_chunk
                .get(&chunk_id)
                .map(Vec::as_slice)
                .unwrap_or(&[]),
            row_idx,
            source,
            bytes,
            &key,
            policy,
            &scan.pieces,
            &members,
            &row_member,
            &projected_member,
            &free_left,
        ) {
            Ok(to) => {
                let piece = &scan.pieces[row_idx];
                moves.push(MoveRequest {
                    chunk_id: chunk_id.clone(),
                    piece_index,
                    from_member: member.clone(),
                    to_member: members[to].id.clone(),
                    bytes,
                    checksum: piece.checksum.clone(),
                    physical_key: piece.physical_key.clone(),
                    expected_etag: row_etag[row_idx].clone(),
                });
                projected_member[row_idx] = Some(to);
                used[source] = used[source].saturating_sub(bytes);
                used[to] = used[to].saturating_add(bytes);
                free_left[to] = free_left[to].saturating_sub(bytes);
                free_left[source] = free_left[source].saturating_add(bytes);
                moved_bytes = moved_bytes.saturating_add(bytes);
                moved_from = moved_from.saturating_add(bytes);
            }
            Err(reason) => skipped.push(reason),
        }
    }

    let projected = members
        .iter()
        .enumerate()
        .map(|(index, entry)| MemberFill {
            member: entry.id.clone(),
            used: used[index],
            target: targets[index] as u64,
        })
        .collect();
    Ok(DrainPlan {
        member: member.clone(),
        moves,
        skipped,
        projected,
        moved_bytes,
        truncated,
    })
}

#[allow(clippy::too_many_arguments)]
fn other_ec_shards(
    chunk: &ChunkRow,
    rows: &[usize],
    moving_row: usize,
    moving_index: u8,
    pieces: &[PieceRow],
    members: &[&MemberView],
    row_member: &[usize],
    projected_member: &[Option<usize>],
) -> u8 {
    let mut slots: BTreeSet<u8> = BTreeSet::new();
    for &idx in rows {
        if idx == moving_row {
            continue;
        }
        let row = &pieces[idx];
        if row.chunk_id != chunk.id
            || row.piece_index == moving_index
            || row.state == PieceState::Missing
        {
            continue;
        }
        let member = projected_member[idx].unwrap_or(row_member[idx]);
        if members[member].readable() {
            slots.insert(row.piece_index);
        }
    }
    u8::try_from(slots.len()).unwrap_or(u8::MAX)
}

#[allow(clippy::too_many_arguments)]
fn choose_drain_destination(
    chunk: &ChunkRow,
    rows: &[usize],
    moving_row: usize,
    source: usize,
    bytes: u64,
    key: &str,
    policy: &BalancePolicy,
    pieces: &[PieceRow],
    members: &[&MemberView],
    row_member: &[usize],
    projected_member: &[Option<usize>],
    free_left: &[u64],
) -> Result<usize, SkipReason> {
    let needs_guard = chunk.encoding == ChunkEncoding::Ec42 || chunk.copies >= 2;
    let held: Option<BTreeSet<FailureDomain>> = if needs_guard {
        let mut domains = BTreeSet::new();
        let mut proven = true;
        for &idx in rows {
            if idx == moving_row {
                continue;
            }
            let row = &pieces[idx];
            if row.chunk_id != chunk.id || row.state == PieceState::Missing {
                continue;
            }
            let member = projected_member[idx].unwrap_or(row_member[idx]);
            match &members[member].failure_domain {
                Some(domain) => {
                    domains.insert(domain.clone());
                }
                None => proven = false,
            }
        }
        if proven { Some(domains) } else { None }
    } else {
        Some(BTreeSet::new())
    };

    let mut any_other = false;
    let mut any_eligible = false;
    let mut best_same: Option<usize> = None;
    let mut best_cross: Option<usize> = None;
    let mut best_ineligible: Option<usize> = None;
    let mut best_domain: Option<usize> = None;
    let mut best_size_short: Option<usize> = None;

    for member in 0..members.len() {
        if member == source {
            continue;
        }
        any_other = true;
        if !members[member].write_eligible() {
            if better_free(free_left, member, best_ineligible) {
                best_ineligible = Some(member);
            }
            continue;
        }
        any_eligible = true;
        if needs_guard {
            let dest_domain = members[member].failure_domain.as_ref();
            let conflict = match (dest_domain, held.as_ref()) {
                (Some(domain), Some(domains)) => domains.contains(domain),
                _ => true,
            };
            if conflict {
                if better_free(free_left, member, best_domain) {
                    best_domain = Some(member);
                }
                continue;
            }
        }
        if bytes > free_left[member] || bytes > members[member].max_object_bytes {
            if better_free(free_left, member, best_size_short) {
                best_size_short = Some(member);
            }
            continue;
        }
        if domains_differ(members[source], members[member]) {
            if better_free(free_left, member, best_cross) {
                best_cross = Some(member);
            }
        } else if better_free(free_left, member, best_same) {
            best_same = Some(member);
        }
    }

    if let Some(member) = best_same {
        return Ok(member);
    }
    if let Some(member) = best_cross {
        if policy.allow_cross_domain && bytes >= policy.cross_domain_min_gain_bytes {
            return Ok(member);
        }
        return Err(SkipReason::CrossDomainBlocked {
            chunk: key.to_owned(),
            from: members[source].id.clone(),
            to: members[member].id.clone(),
        });
    }
    if any_eligible {
        if best_domain.is_some() {
            return Err(SkipReason::ChunkDomainConflict {
                chunk: key.to_owned(),
            });
        }
        if let Some(member) = best_size_short {
            return Err(SkipReason::TooBigForDestination {
                chunk: key.to_owned(),
                member: members[member].id.clone(),
                bytes,
                available: free_left[member].min(members[member].max_object_bytes),
            });
        }
    }
    if let Some(member) = best_ineligible {
        return Err(SkipReason::DestinationNotWritable {
            chunk: key.to_owned(),
            member: members[member].id.clone(),
        });
    }
    if !any_other {
        return Err(SkipReason::NoDestination {
            chunk: key.to_owned(),
        });
    }
    Err(SkipReason::NoDestination {
        chunk: key.to_owned(),
    })
}

fn better_free(free_left: &[u64], candidate: usize, best: Option<usize>) -> bool {
    match best {
        None => true,
        Some(current) => free_left[candidate] > free_left[current],
    }
}
