//! Draining a member's pieces, and the hard rule that a member still holding a
//! `chunk_pieces` row is never told to detach.
//!
//! [`plan_drain`] is the pure half: which pieces on one member can move, where
//! they go (write-eligible, room left after prior planned moves, domain guard and
//! EC read-quorum respected), and what refuses each one. [`drain_step`] loads the
//! catalog around the member, runs that plan through [`crate::piece::execute_move`]
//! under the caller's throttle and budgets, then reads the catalog again and
//! hands the remaining piece count to the lifecycle rule in [`crate::drain_step`]:
//! `verifying -> detached` only when the member holds no piece row and has no
//! open intent, whatever the verification report says.

mod plan;

pub use plan::plan_drain;

use std::collections::{BTreeMap, BTreeSet};

use s3drive_catalog::pool::journal;
use s3drive_catalog::pool::{
    CatalogError, ChunkId, ChunkRow, PieceIntentRow, chunk_get, pieces_of_chunk, shown,
};
use s3drive_pool::{MemberId, MemberLifecycle};
use tokio_util::sync::CancellationToken;

use crate::drain::{DrainNext, DrainState, drain_step as lifecycle_step};
use crate::piece::{BalancePolicy, MemberFill, MoveRequest, PieceScan, SkipReason, execute_move};
use crate::piece_plan::piece_bytes;
use crate::throttle::{Throttle, ThrottleError};
use crate::view::CapacityView;
use crate::{MoveCtx, MoveError};

/// The pure drain plan: the moves off one member, the refusals, and the fill the
/// plan would leave behind.
#[derive(Debug, Clone, PartialEq)]
pub struct DrainPlan {
    /// The member being emptied.
    pub member: MemberId,
    /// The piece moves, smallest first.
    pub moves: Vec<MoveRequest>,
    /// Every piece or chunk left alone, with its reason.
    pub skipped: Vec<SkipReason>,
    /// Each member's projected fill after the plan, in id order.
    pub projected: Vec<MemberFill>,
    /// Bytes the moves would transfer.
    pub moved_bytes: u64,
    /// Whether a budget stopped the plan before the member was empty.
    pub truncated: bool,
}

impl DrainPlan {
    /// Is there nothing to move?
    pub fn is_empty(&self) -> bool {
        self.moves.is_empty()
    }
}

/// What one drain step runs with.
#[derive(Debug, Clone, PartialEq)]
pub struct PieceDrainOptions {
    /// The member to empty.
    pub member: MemberId,
    /// Its lifecycle state now; the step only reports the next legal transition.
    pub lifecycle: MemberLifecycle,
    /// Whether a verification pass over the member came back clean.
    pub verification_clean: bool,
    /// Budgets and dry-run flag: `max_moves`, `max_bytes`, `per_member_bytes`,
    /// cross-domain policy and `dry_run`.
    pub policy: BalancePolicy,
}

/// One planned move the drain could not finish, kept so a caller sees every
/// failure instead of only the first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PieceDrainFailure {
    /// The chunk whose piece failed.
    pub chunk_id: ChunkId,
    /// The piece index.
    pub piece_index: u8,
    /// The planned destination.
    pub to_member: MemberId,
    /// What the executor said, in one sentence.
    pub error: String,
}

/// What one drain step did and what is left.
#[derive(Debug, Clone, PartialEq)]
pub struct PieceDrainProgress {
    /// The member this is about.
    pub member: MemberId,
    /// Its lifecycle state as read before the step.
    pub lifecycle: MemberLifecycle,
    /// The next legal lifecycle step, from the piece count after the run.
    pub next: DrainNext,
    /// Pieces moved off the member.
    pub moved_pieces: u64,
    /// Bytes moved off the member.
    pub moved_bytes: u64,
    /// Planned moves (equal to `moved_pieces` when nothing failed or stopped).
    pub planned_pieces: u64,
    /// Planned bytes.
    pub planned_bytes: u64,
    /// `chunk_pieces` rows still on the member after the step.
    pub remaining_pieces: u64,
    /// Piece bytes those rows account for.
    pub remaining_bytes: u64,
    /// Open piece intents still naming the member.
    pub open_intents: u64,
    /// Refusals the planner recorded.
    pub skipped: Vec<SkipReason>,
    /// Moves that were planned but failed in the executor.
    pub failed: Vec<PieceDrainFailure>,
    /// Moves committed in the catalog whose source delete did not confirm.
    pub unremoved_sources: u64,
    /// A budget stopped the plan before the member was empty.
    pub truncated: bool,
    /// The throttle's operation budget stopped the run.
    pub budget_exhausted: bool,
    /// The caller cancelled.
    pub cancelled: bool,
    /// Whether the verification report was clean.
    pub verification_clean: bool,
    /// May the member detach right now? Only when the lifecycle rule agrees:
    /// `verifying`, a clean report, no piece row and no open intent.
    pub can_detach: bool,
}

struct DrainLoad {
    scan: PieceScan,
    open_intents: Vec<PieceIntentRow>,
}

async fn load_member_scan(ctx: &MoveCtx, member: &MemberId) -> Result<DrainLoad, MoveError> {
    let member_text = member.as_str().to_owned();
    ctx.catalog_call(move |catalog| {
        catalog.read_with(|conn| -> Result<DrainLoad, MoveError> {
            let mut statement = conn.prepare(
                "SELECT DISTINCT chunk_id FROM chunk_pieces WHERE member_id = ?1 ORDER BY chunk_id",
            )?;
            let mut ids = Vec::new();
            let mut rows = statement.query(rusqlite::params![member_text])?;
            while let Some(row) = rows.next()? {
                let raw: String = row.get(0)?;
                let id = ChunkId::parse(&raw).map_err(|_| CatalogError::InvalidKey {
                    field: "chunk id",
                    value: shown(&raw),
                    reason: "it must be 64 lowercase hex characters",
                })?;
                ids.push(id);
            }
            let mut chunks = Vec::new();
            let mut pieces = Vec::new();
            for id in ids {
                if let Some(chunk) = chunk_get(conn, &id)? {
                    chunks.push(chunk);
                    let mut chunk_pieces = pieces_of_chunk(conn, &id)?;
                    pieces.append(&mut chunk_pieces);
                }
            }
            // stale_before above any stored stamp returns every non-terminal intent
            let all_open = journal::open_piece_intents(conn, i64::MAX as u64, 0)?;
            let mut open_chunks = BTreeSet::new();
            for row in &all_open {
                open_chunks.insert(row.chunk_id.clone());
            }
            let mut scan = PieceScan::new(chunks, pieces);
            scan.open_chunks = open_chunks;
            Ok(DrainLoad {
                scan,
                open_intents: all_open,
            })
        })
    })
    .await
}

fn remaining_on_member(load: &DrainLoad, member: &MemberId) -> (u64, u64) {
    let chunk_at: BTreeMap<&ChunkId, &ChunkRow> = load
        .scan
        .chunks
        .iter()
        .map(|chunk| (&chunk.id, chunk))
        .collect();
    let mut pieces = 0_u64;
    let mut bytes = 0_u64;
    for row in &load.scan.pieces {
        if row.member_id != member.as_str() {
            continue;
        }
        pieces += 1;
        if let Some(chunk) = chunk_at.get(&row.chunk_id) {
            bytes = bytes.saturating_add(piece_bytes(chunk, row.piece_index));
        }
    }
    (pieces, bytes)
}

fn open_intents_for(load: &DrainLoad, member: &MemberId) -> u64 {
    let count = load
        .open_intents
        .iter()
        .filter(|row| {
            row.src_member.as_deref() == Some(member.as_str())
                || row.dst_member.as_deref() == Some(member.as_str())
        })
        .count();
    u64::try_from(count).unwrap_or(u64::MAX)
}

/// Move the pieces off one member as the plan and budgets allow, then report what
/// is left and whether the member may detach.
///
/// # Errors
///
/// [`MoveError`] only when the catalog cannot be read or a plan cannot be built
/// from the view; a failed move is recorded in [`PieceDrainProgress::failed`] and
/// the rest of the plan still runs.
pub async fn drain_step(
    ctx: &MoveCtx,
    view: &CapacityView,
    options: &PieceDrainOptions,
    throttle: &Throttle,
    cancel: &CancellationToken,
) -> Result<PieceDrainProgress, MoveError> {
    let load = load_member_scan(ctx, &options.member).await?;
    let plan = plan_drain(&load.scan, view, &options.member, &options.policy)?;
    let planned_pieces = u64::try_from(plan.moves.len()).unwrap_or(u64::MAX);
    let planned_bytes = plan.moved_bytes;

    let mut moved_pieces = 0_u64;
    let mut moved_bytes = 0_u64;
    let mut failed = Vec::new();
    let mut unremoved_sources = 0_u64;
    let mut budget_exhausted = false;
    let mut cancelled = false;

    if !options.policy.dry_run {
        for request in &plan.moves {
            if cancel.is_cancelled() {
                cancelled = true;
                break;
            }
            match execute_move(ctx, request, throttle, cancel).await {
                Ok(outcome) => {
                    moved_pieces += 1;
                    moved_bytes = moved_bytes.saturating_add(outcome.bytes);
                    if !outcome.source_removed {
                        unremoved_sources += 1;
                    }
                }
                Err(MoveError::Cancelled) | Err(MoveError::Throttle(ThrottleError::Cancelled)) => {
                    cancelled = true;
                    break;
                }
                Err(MoveError::Throttle(ThrottleError::BudgetExhausted)) => {
                    budget_exhausted = true;
                    break;
                }
                Err(error) => failed.push(PieceDrainFailure {
                    chunk_id: request.chunk_id.clone(),
                    piece_index: request.piece_index,
                    to_member: request.to_member.clone(),
                    error: error.to_string(),
                }),
            }
        }
    }

    let after = load_member_scan(ctx, &options.member).await?;
    let (remaining_pieces, remaining_bytes) = remaining_on_member(&after, &options.member);
    let open_intents = open_intents_for(&after, &options.member);
    let state = DrainState {
        member: options.member.clone(),
        lifecycle: options.lifecycle,
        live_objects: remaining_pieces,
        bytes_remaining: remaining_bytes,
        open_intents,
        verification_clean: options.verification_clean,
    };
    let decided = lifecycle_step(&state);

    Ok(PieceDrainProgress {
        member: options.member.clone(),
        lifecycle: options.lifecycle,
        next: decided.next,
        moved_pieces,
        moved_bytes,
        planned_pieces,
        planned_bytes,
        remaining_pieces,
        remaining_bytes,
        open_intents,
        skipped: plan.skipped,
        failed,
        unremoved_sources,
        truncated: plan.truncated,
        budget_exhausted,
        cancelled,
        verification_clean: options.verification_clean,
        can_detach: decided.can_detach(),
    })
}
