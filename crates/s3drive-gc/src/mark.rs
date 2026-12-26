//! The mark phase: walk the catalog once and record every unreachable chunk as
//! a GC candidate.
//!
//! # What pins a chunk
//!
//! Reachability is [`gc_reachable`]: the four design §5.8 sources (current
//! generation of every live file, active snapshot refs, non-terminal chunk
//! transactions, open uploads) plus chunks an open `write_piece`, `move_piece`
//! or `repair_piece` intent still names, so recovery can settle those intents
//! before the sweep takes the bytes away. An open `delete_piece` intent does not
//! pin: the sweep writes those itself.
//!
//! # Candidates keep their first mark
//!
//! A chunk that is unreachable and not a candidate yet is inserted with
//! `marked_at_ms = now_ms`. One that already is a candidate keeps its original
//! `marked_at_ms` (only the `bytes_estimate` is refreshed) so a pass that keeps
//! seeing it unreachable does not push the grace deadline forward. A candidate
//! that is reachable again is unmarked.
//!
//! # One transaction
//!
//! The whole mark pass is one `BEGIN IMMEDIATE` transaction: the reachability
//! snapshot and the candidate rows cannot disagree, and a commit that lands
//! while the pass runs either happens before it (and is seen) or waits behind it.

use std::collections::{HashMap, HashSet};
use std::sync::PoisonError;

use s3drive_catalog::pool::gc::{
    chunk_sizes, gc_candidates, gc_summary, mark_candidate_tx, unmark_candidate,
};
use s3drive_catalog::pool::model::ChunkId;
use s3drive_catalog::pool::reach::gc_reachable;
use tokio_util::sync::CancellationToken;

use crate::{GcCtx, GcError, GcPlan};

/// Mark every unreachable chunk as a GC candidate and answer what the sweep
/// would see right now.
///
/// `run_id` is the caller's label for this pass (the CLI prints it next to the
/// plan); the catalog has no column for it, so it is not stored.
///
/// # Errors
///
/// [`GcError::Cancelled`] when the token already fired, catalog refusals
/// ([`GcError::Catalog`], [`GcError::Candidates`]), and the candidate table's
/// own bounds.
pub async fn mark(
    ctx: &GcCtx<'_>,
    now_ms: u64,
    run_id: &str,
    cancel: &CancellationToken,
) -> Result<GcPlan, GcError> {
    if cancel.is_cancelled() {
        return Err(GcError::Cancelled);
    }
    // nothing in the catalog records a run label; the caller owns the log line
    let _ = run_id;
    let mut catalog = ctx.catalog.lock().unwrap_or_else(PoisonError::into_inner);
    let plan = catalog.write_immediate(|tx| {
        let reachable = gc_reachable(tx)?;
        let sizes: HashMap<ChunkId, u64> = chunk_sizes(tx)?.into_iter().collect();
        let existing = gc_candidates(tx)?;
        let mut candidates: HashSet<ChunkId> = HashSet::with_capacity(existing.len());
        for candidate in existing {
            if reachable.contains(&candidate.chunk_id) {
                unmark_candidate(tx, &candidate.chunk_id)?;
                continue;
            }
            // keep the first marked_at_ms; refresh the estimate from the row
            if let Some(&size) = sizes.get(&candidate.chunk_id) {
                mark_candidate_tx(tx, &candidate.chunk_id, size, now_ms)?;
            }
            candidates.insert(candidate.chunk_id);
        }
        for (chunk_id, size) in &sizes {
            if reachable.contains(chunk_id) || candidates.contains(chunk_id) {
                continue;
            }
            mark_candidate_tx(tx, chunk_id, *size, now_ms)?;
        }
        let summary = gc_summary(tx)?;
        Ok::<_, GcError>(GcPlan {
            candidates: summary.candidates,
            bytes: summary.bytes_estimate,
        })
    })?;
    crate::observe::candidates(plan.candidates);
    Ok(plan)
}
