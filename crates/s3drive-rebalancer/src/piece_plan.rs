//! The piece balance plan: given a capacity view and a scan of placed pieces, the
//! moves that even out each member's *piece* bytes — with a named reason for every
//! candidate left alone.
//!
//! The shared planning arithmetic drives the piece planner and the piece drain
//! planner alike: every member has a target share of the pool's used bytes
//! (`weight / Σ weight`), a deviation `used - target`, and the spread is
//! `Σ|deviation|` in bytes. A move only goes from an over-target member to an
//! under-target one and never by more than either gap, so it removes `2 × bytes`
//! of spread.
//!
//! What the plan adds is the **chunk domain guard**: a mirror replica or an EC
//! shard may not land in a failure domain that already holds another live piece
//! of the same chunk (design §5.12). The plan tracks the projected member of
//! every piece a prior move relocated, so two planned moves of one chunk cannot
//! collide either. An EC shard additionally only moves when at least four other
//! shards stay readable, so the chunk is never left below its read quorum in
//! flight.
//!
//! Drops are deliberately absent: a valid catalog cannot hold a raw piece beyond
//! its `copies` (the chunk statements refuse a third row or a replica on a single
//! chunk), and EC shards are never dropped — they are only moved or repaired.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use s3drive_capacity::shard_size_for;
use s3drive_catalog::pool::{ChunkEncoding, ChunkId, ChunkRow, PieceRow, PieceState};
use s3drive_core::Etag;
use s3drive_pool::{FailureDomain, MemberId};

use crate::error::RebalanceError;
use crate::piece::{BalancePlan, MIN_EC_READABLE, MoveRequest, PieceScan, SkipReason};
use crate::plan::{
    BalancePolicy, MemberFill, RunLimit, better, domains_differ, sorted_members, targets,
    tolerances,
};
use crate::view::{CapacityView, MemberView};

/// Plan the piece moves that even out a pool.
///
/// The rules, in order: a chunk with an open intent or fewer live pieces than
/// promised is left to placement or repair; an unreadable source cannot give up
/// its bytes; a piece with no recorded etag cannot be deleted safely; a mirror
/// replica or EC shard must land in a free failure domain and an EC shard only
/// moves while four other shards stay readable; a destination must be
/// write-eligible, have room (free is tracked across the planned moves) and
/// respect its per-member object ceiling; and the run stops at `max_moves` /
/// `max_bytes` / the per-member egress cap.
///
/// # Errors
///
/// [`RebalanceError::DuplicateMember`] if the view lists a member twice,
/// [`RebalanceError::InvalidMember`]/[`RebalanceError::UnknownMember`] if a
/// piece row names a member the view cannot resolve, and
/// [`RebalanceError::UnknownChunk`] if a piece names a chunk the scan lacks.
pub fn plan_balance(
    scan: &PieceScan,
    view: &CapacityView,
    policy: &BalancePolicy,
) -> Result<BalancePlan, RebalanceError> {
    let members = sorted_members(view)?;
    let count = members.len();
    let member_pos: BTreeMap<&str, usize> = members
        .iter()
        .enumerate()
        .map(|(index, member)| (member.id.as_str(), index))
        .collect();

    let chunk_map: BTreeMap<ChunkId, &ChunkRow> = scan
        .chunks
        .iter()
        .map(|chunk| (chunk.id.clone(), chunk))
        .collect();

    // validate every piece row once: a chunk the scan lacks and a member the
    // view cannot resolve are errors of the inputs, not reasons to skip
    let mut row_member = Vec::with_capacity(scan.pieces.len());
    let mut row_etag: Vec<Option<Etag>> = Vec::with_capacity(scan.pieces.len());
    let mut rows_by_chunk: BTreeMap<ChunkId, Vec<usize>> = BTreeMap::new();
    for (index, row) in scan.pieces.iter().enumerate() {
        let Some(chunk) = chunk_map.get(&row.chunk_id) else {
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
    // a deterministic row order inside every chunk, independent of scan order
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
    let dev: Vec<i128> = members
        .iter()
        .zip(&targets)
        .map(|(member, target)| member.used as i128 - *target as i128)
        .collect();
    let spread_before: u128 = dev.iter().map(|d| d.unsigned_abs()).sum();
    let tol = tolerances(&targets, policy.target_fill_ratio);

    let mut planner = Planner {
        members: &members,
        scan,
        chunk_map: &chunk_map,
        rows_by_chunk: &rows_by_chunk,
        row_member: &row_member,
        row_etag: &row_etag,
        policy,
        targets,
        tol,
        dev,
        skipped: Vec::new(),
        moves: Vec::new(),
        moved_from: vec![0u64; count],
        moved_bytes: 0,
        projected_member: vec![None; scan.pieces.len()],
        free_left: members.iter().map(|member| member.free).collect(),
        offline_seen: HashSet::new(),
        member_budget_seen: HashSet::new(),
        truncated: false,
    };
    planner.run();

    let spread_after: u128 = planner.dev.iter().map(|d| d.unsigned_abs()).sum();
    let projected = planner
        .members
        .iter()
        .enumerate()
        .map(|(index, member)| MemberFill {
            member: member.id.clone(),
            used: (planner.targets[index] as i128 + planner.dev[index]).max(0) as u64,
            target: planner.targets[index] as u64,
        })
        .collect();

    Ok(BalancePlan {
        moves: planner.moves,
        skipped: planner.skipped,
        projected,
        moved_bytes: planner.moved_bytes,
        spread_before,
        spread_after,
        truncated: planner.truncated,
        dry_run: policy.dry_run,
    })
}

struct Candidate {
    row: usize,
    chunk: ChunkId,
    piece_index: u8,
    from: usize,
    bytes: u64,
}

struct Planner<'a> {
    members: &'a [&'a MemberView],
    scan: &'a PieceScan,
    chunk_map: &'a BTreeMap<ChunkId, &'a ChunkRow>,
    rows_by_chunk: &'a BTreeMap<ChunkId, Vec<usize>>,
    row_member: &'a [usize],
    row_etag: &'a [Option<Etag>],
    policy: &'a BalancePolicy,
    targets: Vec<u128>,
    tol: Vec<i128>,
    dev: Vec<i128>,
    skipped: Vec<SkipReason>,
    moves: Vec<MoveRequest>,
    moved_from: Vec<u64>,
    moved_bytes: u64,
    projected_member: Vec<Option<usize>>,
    free_left: Vec<u64>,
    offline_seen: HashSet<usize>,
    member_budget_seen: HashSet<usize>,
    truncated: bool,
}

impl Planner<'_> {
    fn run(&mut self) {
        let mut candidates = self.collect_candidates();
        // smallest pieces first, so a byte-capped run leaves a balanced-ish pool
        candidates.sort_by(|left, right| {
            left.bytes
                .cmp(&right.bytes)
                .then_with(|| left.chunk.as_str().cmp(right.chunk.as_str()))
                .then_with(|| left.piece_index.cmp(&right.piece_index))
                .then_with(|| {
                    self.members[left.from]
                        .id
                        .as_str()
                        .cmp(self.members[right.from].id.as_str())
                })
        });
        for candidate in candidates {
            if self.truncated {
                break;
            }
            self.consider_move(candidate);
        }
    }

    fn collect_candidates(&mut self) -> Vec<Candidate> {
        let mut out = Vec::new();
        let chunk_ids: Vec<ChunkId> = self.rows_by_chunk.keys().cloned().collect();
        for chunk_id in chunk_ids {
            let Some(chunk) = self.chunk_map.get(&chunk_id) else {
                continue;
            };
            let rows = &self.rows_by_chunk[&chunk_id];
            let over: Vec<usize> = rows
                .iter()
                .copied()
                .filter(|&idx| {
                    let row = &self.scan.pieces[idx];
                    row.state != PieceState::Missing && self.is_over(self.row_member[idx])
                })
                .collect();
            if over.is_empty() {
                continue;
            }
            let key = chunk.id.to_string();
            if self.scan.open_chunks.contains(&chunk.id) {
                self.skipped.push(SkipReason::IntentOpen { chunk: key });
                continue;
            }
            let present = present_pieces(chunk, rows, &self.scan.pieces);
            let expected = expected_pieces(chunk);
            if present < expected {
                self.skipped.push(SkipReason::BelowCopyExpectation {
                    chunk: key,
                    present,
                    expected,
                });
                continue;
            }
            for idx in rows.iter().copied() {
                let row = &self.scan.pieces[idx];
                if row.state == PieceState::Missing {
                    continue;
                }
                let from = self.row_member[idx];
                if !self.is_over(from) {
                    continue;
                }
                if !self.members[from].readable() {
                    if self.offline_seen.insert(from) {
                        self.skipped.push(SkipReason::SourceOffline {
                            member: self.members[from].id.clone(),
                            chunk: key.clone(),
                        });
                    }
                    continue;
                }
                if self.row_etag[idx].is_none() {
                    self.skipped.push(SkipReason::SourceEtagMissing {
                        chunk: key.clone(),
                        piece_index: row.piece_index,
                        member: self.members[from].id.clone(),
                    });
                    continue;
                }
                let bytes = piece_bytes(chunk, row.piece_index);
                out.push(Candidate {
                    row: idx,
                    chunk: chunk.id.clone(),
                    piece_index: row.piece_index,
                    from,
                    bytes,
                });
            }
        }
        out
    }

    fn consider_move(&mut self, candidate: Candidate) {
        let Candidate {
            row,
            chunk,
            piece_index,
            from,
            bytes,
        } = candidate;
        let key = chunk.to_string();
        let from_id = self.members[from].id.clone();

        if bytes == 0 || self.dev[from] <= self.tol[from] || self.dev[from] < bytes as i128 {
            self.skipped
                .push(SkipReason::WouldNotImprove { chunk: key });
            return;
        }
        if self.moved_bytes.saturating_add(bytes) > self.policy.max_bytes {
            self.stopped(RunLimit::Bytes);
            return;
        }
        if let Some(budget) = self.policy.per_member_bytes
            && self.moved_from[from].saturating_add(bytes) > budget
        {
            if self.member_budget_seen.insert(from) {
                self.skipped
                    .push(SkipReason::MemberBudgetExhausted { member: from_id });
            }
            return;
        }
        if !self.charge_op() {
            return;
        }

        let Some(chunk_row) = self.chunk_map.get(&chunk) else {
            return;
        };
        if chunk_row.encoding == ChunkEncoding::Ec42 {
            let available = self.other_ec_shards(chunk_row, row, piece_index);
            if available < MIN_EC_READABLE {
                self.skipped.push(SkipReason::ChunkUnavailableInFlight {
                    chunk: key,
                    available,
                    needed: MIN_EC_READABLE,
                });
                return;
            }
        }

        match self.choose_destination(chunk_row, row, from, bytes, &key) {
            Ok(to) => {
                let piece = &self.scan.pieces[row];
                let Some(etag) = self.row_etag[row].clone() else {
                    return;
                };
                self.moves.push(MoveRequest {
                    chunk_id: chunk,
                    piece_index,
                    from_member: from_id,
                    to_member: self.members[to].id.clone(),
                    bytes,
                    checksum: piece.checksum.clone(),
                    physical_key: piece.physical_key.clone(),
                    expected_etag: Some(etag),
                });
                self.projected_member[row] = Some(to);
                self.dev[from] -= bytes as i128;
                self.dev[to] += bytes as i128;
                self.moved_from[from] = self.moved_from[from].saturating_add(bytes);
                self.moved_bytes = self.moved_bytes.saturating_add(bytes);
                self.free_left[to] = self.free_left[to].saturating_sub(bytes);
                self.free_left[from] = self.free_left[from].saturating_add(bytes);
            }
            Err(reason) => self.skipped.push(reason),
        }
    }

    fn charge_op(&mut self) -> bool {
        if self.moves.len() >= self.policy.max_moves {
            self.stopped(RunLimit::Moves);
            return false;
        }
        true
    }

    fn stopped(&mut self, limit: RunLimit) {
        if !self.truncated {
            self.skipped.push(SkipReason::BudgetExhausted { limit });
            self.truncated = true;
        }
    }

    fn is_over(&self, member: usize) -> bool {
        self.dev[member] > self.tol[member]
    }

    /// The effective member of a piece row after the moves planned so far.
    fn effective_member(&self, row: usize) -> usize {
        self.projected_member[row].unwrap_or(self.row_member[row])
    }

    /// How many other shard slots of this chunk stay readable without the shard
    /// being moved (the source copy is the one in flight; it must not be the
    /// fourth quorum member that disappears).
    fn other_ec_shards(&self, chunk: &ChunkRow, moving_row: usize, moving_index: u8) -> u8 {
        let Some(rows) = self.rows_by_chunk.get(&chunk.id) else {
            return 0;
        };
        let mut slots: BTreeSet<u8> = BTreeSet::new();
        for &idx in rows {
            if idx == moving_row {
                continue;
            }
            let row = &self.scan.pieces[idx];
            if row.piece_index == moving_index || row.state == PieceState::Missing {
                continue;
            }
            let member = self.effective_member(idx);
            if self.members[member].readable() {
                slots.insert(row.piece_index);
            }
        }
        u8::try_from(slots.len()).unwrap_or(u8::MAX)
    }

    /// Failure domains other live pieces of this chunk occupy (after planned
    /// moves). `None` means the guard cannot be proven: some member's domain is
    /// unknown.
    fn held_domains(&self, chunk: &ChunkRow, moving_row: usize) -> Option<BTreeSet<FailureDomain>> {
        let rows = self.rows_by_chunk.get(&chunk.id)?;
        let mut domains = BTreeSet::new();
        for &idx in rows {
            if idx == moving_row {
                continue;
            }
            let row = &self.scan.pieces[idx];
            if row.state == PieceState::Missing {
                continue;
            }
            let member = self.effective_member(idx);
            let domain = self.members[member].failure_domain.clone()?;
            domains.insert(domain);
        }
        Some(domains)
    }

    fn choose_destination(
        &self,
        chunk: &ChunkRow,
        row: usize,
        from: usize,
        bytes: u64,
        key: &str,
    ) -> Result<usize, SkipReason> {
        let needs_guard = chunk.encoding == ChunkEncoding::Ec42 || chunk.copies >= 2;
        let held = if needs_guard {
            self.held_domains(chunk, row)
        } else {
            Some(BTreeSet::new())
        };
        let mut any_eligible = false;
        let mut best_same: Option<usize> = None;
        let mut best_cross: Option<usize> = None;
        let mut best_ineligible: Option<usize> = None;
        let mut best_domain: Option<usize> = None;
        let mut best_size_short: Option<usize> = None;
        let mut best_deficit_short: Option<usize> = None;

        for member in 0..self.members.len() {
            if member == from {
                continue;
            }
            let deficit = -self.dev[member];
            if self.dev[member] >= -self.tol[member] {
                continue; // not under its target beyond tolerance
            }
            if !self.members[member].write_eligible() {
                if better(deficit, best_ineligible, &self.dev) {
                    best_ineligible = Some(member);
                }
                continue;
            }
            any_eligible = true;

            if needs_guard {
                let dest_domain = self.members[member].failure_domain.as_ref();
                let conflict = match (dest_domain, held.as_ref()) {
                    (Some(domain), Some(domains)) => domains.contains(domain),
                    _ => true,
                };
                if conflict {
                    if better(deficit, best_domain, &self.dev) {
                        best_domain = Some(member);
                    }
                    continue;
                }
            }

            let view = self.members[member];
            if bytes > self.free_left[member] || bytes > view.max_object_bytes {
                if better(deficit, best_size_short, &self.dev) {
                    best_size_short = Some(member);
                }
                continue;
            }
            if bytes as i128 > deficit {
                if better(deficit, best_deficit_short, &self.dev) {
                    best_deficit_short = Some(member);
                }
                continue;
            }

            if domains_differ(self.members[from], view) {
                if better(deficit, best_cross, &self.dev) {
                    best_cross = Some(member);
                }
            } else if better(deficit, best_same, &self.dev) {
                best_same = Some(member);
            }
        }

        if let Some(member) = best_same {
            return Ok(member);
        }
        if let Some(member) = best_cross {
            if self.policy.allow_cross_domain && bytes >= self.policy.cross_domain_min_gain_bytes {
                return Ok(member);
            }
            return Err(SkipReason::CrossDomainBlocked {
                chunk: key.to_owned(),
                from: self.members[from].id.clone(),
                to: self.members[member].id.clone(),
            });
        }
        if any_eligible {
            if best_domain.is_some() {
                return Err(SkipReason::ChunkDomainConflict {
                    chunk: key.to_owned(),
                });
            }
            if let Some(member) = best_size_short {
                let view = self.members[member];
                return Err(SkipReason::TooBigForDestination {
                    chunk: key.to_owned(),
                    member: view.id.clone(),
                    bytes,
                    available: self.free_left[member].min(view.max_object_bytes),
                });
            }
            if best_deficit_short.is_some() {
                return Err(SkipReason::WouldNotImprove {
                    chunk: key.to_owned(),
                });
            }
        }
        if let Some(member) = best_ineligible {
            return Err(SkipReason::DestinationNotWritable {
                chunk: key.to_owned(),
                member: self.members[member].id.clone(),
            });
        }
        Err(SkipReason::WouldNotImprove {
            chunk: key.to_owned(),
        })
    }
}

/// How many pieces the chunk's write promised: `copies` for raw (1 or 2), six
/// for ec-4-2.
pub(crate) fn expected_pieces(chunk: &ChunkRow) -> u8 {
    match chunk.encoding {
        ChunkEncoding::Ec42 => 6,
        ChunkEncoding::Raw => chunk.copies.clamp(1, 2),
    }
}

/// How many live pieces the chunk has: raw rows that still hold bytes, or
/// distinct EC shard indices that still hold bytes.
pub(crate) fn present_pieces(chunk: &ChunkRow, rows: &[usize], pieces: &[PieceRow]) -> u8 {
    match chunk.encoding {
        ChunkEncoding::Ec42 => {
            let mut slots = BTreeSet::new();
            for &idx in rows {
                let row = &pieces[idx];
                if row.state != PieceState::Missing {
                    slots.insert(row.piece_index);
                }
            }
            u8::try_from(slots.len()).unwrap_or(u8::MAX)
        }
        ChunkEncoding::Raw => {
            let count = rows
                .iter()
                .filter(|&&idx| pieces[idx].state != PieceState::Missing)
                .count();
            u8::try_from(count).unwrap_or(u8::MAX)
        }
    }
}

/// The bytes one piece row accounts for: the whole chunk for raw, the shard
/// size for ec-4-2 (one formula: `s3drive_capacity::shard_size_for`).
pub(crate) fn piece_bytes(chunk: &ChunkRow, _piece_index: u8) -> u64 {
    match chunk.encoding {
        ChunkEncoding::Raw => chunk.size,
        ChunkEncoding::Ec42 => u64::from(shard_size_for(chunk.size)),
    }
}
