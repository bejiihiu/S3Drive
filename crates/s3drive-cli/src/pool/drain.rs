//! `s3drive pool member drain|detach`: empty one member, then let it go.
//!
//! `drain` moves the member's pieces off it through the piece mover
//! (`drain_step`: plan_drain + execute_move under the throttle) and walks the
//! catalog's lifecycle `attached -> draining -> migrating -> verifying`; it
//! stops when the member holds no piece and no open intent (`verifying`), or
//! when a budget/cancellation/no-destination stops the run. `--dry-run` prints
//! the plan and changes nothing. `detach` refuses with exit 23 while any
//! `chunk_pieces` row or open intent still names the member, and only then
//! advances the catalog's lifecycle to `detached`.
//!
//! Exit codes: 0 done/dry run; 23 the member still holds pieces or open intents;
//! 20/21/22 as the assembly refuses them; 26 a plan/move refusal.

use std::sync::PoisonError;

use s3drive_pool::{MemberId, MemberLifecycle};
use s3drive_rebalancer::DrainNext;
use s3drive_rebalancer::piece::{PieceDrainOptions, drain_step, plan_drain};
use tokio_util::sync::CancellationToken;

use super::catalog::lifecycle_of;
use super::command::{DetachArgs, DrainArgs};
use super::error::PoolError;
use super::store;
use super::{Context, Report, bytes_of, load_document, open_assembly, pool_of, runtime};
use crate::engine::pool::{Adapters, Assembly};
use crate::error::{CliError, Outcome};

/// `pool member drain <pool> <id> [...]`.
pub(crate) fn drain(
    context: &Context,
    args: &DrainArgs,
    adapters: &dyn Adapters,
) -> Result<Report, CliError> {
    let config = load_document(context)?;
    let document = pool_of(&config, context, Some(&args.pool))?;
    let assembly = open_assembly(context, &document, &config, adapters)?;
    let member = MemberId::new(args.id.clone())
        .map_err(|error| CliError::Pool(PoolError::Document(format!("member id: {error}"))))?;
    let lifecycle = catalog_lifecycle(&assembly, &member)?;
    let view = store::capacity_view(&assembly)?;
    if args.dry_run {
        let scan = store::piece_scan(&assembly)?;
        let policy = store::balance_policy(None, args.max_bytes, args.max_concurrency, true);
        let plan = plan_drain(&scan, &view, &member, &policy).map_err(|error| {
            CliError::Pool(PoolError::ChunkRefusal(format!(
                "the drain plan could not be built: {error}"
            )))
        })?;
        let mut text = format!(
            "pool:      {}\nmember:    {member} (lifecycle {})\nmode:      dry run\nplanned:   \
             {} move(s), {} to move\n",
            document.name,
            lifecycle.as_str(),
            plan.moves.len(),
            bytes_of(Some(plan.moved_bytes))
        );
        for request in &plan.moves {
            text.push_str(&format!(
                "  chunk {} piece {}: {member} -> {} ({} bytes)\n",
                request.chunk_id, request.piece_index, request.to_member, request.bytes
            ));
        }
        if !plan.skipped.is_empty() {
            text.push_str(&format!("skipped:   {}\n", plan.skipped.len()));
            for reason in &plan.skipped {
                text.push_str(&format!("  {reason}\n"));
            }
        }
        return Ok(Report::done(text));
    }
    let mut lifecycle = lifecycle;
    if lifecycle == MemberLifecycle::Attached {
        set_lifecycle(&assembly, &member, MemberLifecycle::Draining)?;
        lifecycle = MemberLifecycle::Draining;
    }
    if lifecycle == MemberLifecycle::Verifying {
        lifecycle = MemberLifecycle::Migrating;
        set_lifecycle(&assembly, &member, lifecycle)?;
    }
    if lifecycle == MemberLifecycle::Detached {
        return Err(CliError::message(format!(
            "member {member} is already detached"
        )));
    }
    let throttle = store::throttle(args.max_bandwidth, args.max_concurrency, None)?;
    let ctx = store::move_ctx(&assembly)?;
    let cancel = CancellationToken::new();
    let policy = store::balance_policy(args.max_moves, args.max_bytes, args.max_concurrency, false);
    let runtime = runtime()?;
    let mut moved_pieces = 0u64;
    let mut moved_bytes = 0u64;
    let mut failed = Vec::new();
    let mut skipped = Vec::new();
    let mut remaining_pieces = 0u64;
    let mut remaining_bytes = 0u64;
    let mut open_intents = 0u64;
    let mut truncated = false;
    let mut cancelled = false;
    if lifecycle == MemberLifecycle::Draining {
        let options = PieceDrainOptions {
            member: member.clone(),
            lifecycle,
            verification_clean: false,
            policy: policy.clone(),
        };
        let progress = runtime
            .block_on(drain_step(&ctx, &view, &options, &throttle, &cancel))
            .map_err(drain_error)?;
        moved_pieces += progress.moved_pieces;
        moved_bytes = moved_bytes.saturating_add(progress.moved_bytes);
        crate::metrics::rebalance_bytes_moved(progress.moved_bytes);
        failed.extend(progress.failed.iter().map(|failure| failure.error.clone()));
        skipped.extend(progress.skipped.iter().map(ToString::to_string));
        remaining_pieces = progress.remaining_pieces;
        remaining_bytes = progress.remaining_bytes;
        open_intents = progress.open_intents;
        cancelled = progress.cancelled;
        truncated = progress.truncated || progress.budget_exhausted;
        if !cancelled && !truncated && progress.remaining_pieces == 0 && progress.open_intents == 0
        {
            set_lifecycle(&assembly, &member, MemberLifecycle::Migrating)?;
            lifecycle = MemberLifecycle::Migrating;
        }
    }
    while lifecycle == MemberLifecycle::Migrating && !cancelled && !truncated {
        let options = PieceDrainOptions {
            member: member.clone(),
            lifecycle,
            verification_clean: false,
            policy: policy.clone(),
        };
        let progress = runtime
            .block_on(drain_step(&ctx, &view, &options, &throttle, &cancel))
            .map_err(drain_error)?;
        moved_pieces += progress.moved_pieces;
        moved_bytes = moved_bytes.saturating_add(progress.moved_bytes);
        crate::metrics::rebalance_bytes_moved(progress.moved_bytes);
        failed.extend(progress.failed.iter().map(|failure| failure.error.clone()));
        skipped.extend(progress.skipped.iter().map(ToString::to_string));
        remaining_pieces = progress.remaining_pieces;
        remaining_bytes = progress.remaining_bytes;
        open_intents = progress.open_intents;
        cancelled = progress.cancelled;
        truncated = progress.truncated || progress.budget_exhausted;
        if progress.can_detach {
            break;
        }
        match progress.next {
            DrainNext::BeginVerification => {
                set_lifecycle(&assembly, &member, MemberLifecycle::Verifying)?;
                lifecycle = MemberLifecycle::Verifying;
            }
            DrainNext::KeepMoving { .. } => {
                if progress.moved_pieces == 0
                    || cancelled
                    || truncated
                    || !progress.failed.is_empty()
                {
                    break;
                }
            }
            _ => break,
        }
    }
    let outcome = if failed.is_empty() && !cancelled && !truncated {
        Outcome::DONE
    } else {
        Outcome::new(super::error::EXIT_CHUNK_REFUSAL)
    };
    let mut text = format!(
        "pool:      {}\nmember:    {member}\nlifecycle: {}\nmoved:     {} piece(s), {}\n\
         remaining: {} piece(s) ({}), {} open intent(s)\n",
        document.name,
        lifecycle.as_str(),
        moved_pieces,
        bytes_of(Some(moved_bytes)),
        remaining_pieces,
        bytes_of(Some(remaining_bytes)),
        open_intents
    );
    if truncated {
        text.push_str("stop:      a budget stopped the run; run drain again to continue\n");
    }
    if cancelled {
        text.push_str("stop:      cancelled; open intents stay for the recovery pass\n");
    }
    if !skipped.is_empty() {
        text.push_str(&format!("skipped:   {}\n", skipped.len()));
        for reason in skipped.iter().take(20) {
            text.push_str(&format!("  {reason}\n"));
        }
    }
    if !failed.is_empty() {
        text.push_str(&format!("failures:  {}\n", failed.len()));
        for reason in failed.iter().take(20) {
            text.push_str(&format!("  {reason}\n"));
        }
    }
    if remaining_pieces == 0 && open_intents == 0 && lifecycle == MemberLifecycle::Verifying {
        text.push_str(
            "next:      the member holds no pieces; run `s3drive pool member detach` to let it \
             go\n",
        );
    } else if lifecycle == MemberLifecycle::Migrating {
        text.push_str("next:      run drain again (or detach once it is empty) to continue\n");
    }
    Ok(Report { text, outcome })
}

fn drain_error(error: s3drive_rebalancer::MoveError) -> CliError {
    CliError::Pool(PoolError::ChunkRefusal(format!(
        "the drain step refused: {error}"
    )))
}

fn catalog_lifecycle(assembly: &Assembly, member: &MemberId) -> Result<MemberLifecycle, CliError> {
    let guard = assembly
        .catalog()
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    let rows = guard
        .members()
        .map_err(|error| CliError::message(format!("the pool catalog: {error}")))?;
    let row = rows
        .iter()
        .find(|row| row.id == member.as_str())
        .ok_or_else(|| {
            CliError::message(format!(
                "member {member} is not in the pool catalog; nothing to drain"
            ))
        })?;
    lifecycle_of(row)
}

/// Persist a lifecycle state in the catalog after checking the pool crate's
/// transition table allows it.
fn set_lifecycle(
    assembly: &Assembly,
    member: &MemberId,
    next: MemberLifecycle,
) -> Result<(), CliError> {
    let mut guard = assembly
        .catalog()
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    let current = {
        let rows = guard
            .members()
            .map_err(|error| CliError::message(format!("the pool catalog: {error}")))?;
        let row = rows
            .iter()
            .find(|row| row.id == member.as_str())
            .ok_or_else(|| CliError::message(format!("member {member} is not in the catalog")))?;
        lifecycle_of(row)?
    };
    current.advance(next).map_err(|error| {
        CliError::Pool(PoolError::ChunkRefusal(format!(
            "member {member} cannot move from {} to {}: {error}",
            current.as_str(),
            next.as_str()
        )))
    })?;
    let now = i64::try_from(super::now_ms()).unwrap_or(i64::MAX);
    guard
        .write_immediate(|tx| -> Result<(), store::TxError> {
            let updated = tx.execute(
                "UPDATE members SET lifecycle = ?2,
                        detached_at_ms = CASE WHEN ?2 = 'detached' THEN ?3 ELSE detached_at_ms END
                  WHERE id = ?1",
                rusqlite::params![member.as_str(), next.as_str(), now],
            )?;
            if updated == 0 {
                return Err(store::TxError::Detail(format!(
                    "member {member} is not in the catalog"
                )));
            }
            Ok(())
        })
        .map_err(|error| {
            CliError::message(format!("the catalog refused the lifecycle: {error}"))
        })?;
    Ok(())
}

/// `pool member detach <pool> <id>`.
pub(crate) fn detach(
    context: &Context,
    args: &DetachArgs,
    adapters: &dyn Adapters,
) -> Result<Report, CliError> {
    let config = load_document(context)?;
    let document = pool_of(&config, context, Some(&args.pool))?;
    let assembly = open_assembly(context, &document, &config, adapters)?;
    let member = MemberId::new(args.id.clone())
        .map_err(|error| CliError::Pool(PoolError::Document(format!("member id: {error}"))))?;
    let (pieces, intents) = {
        let guard = assembly
            .catalog()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let rows = guard
            .members()
            .map_err(|error| CliError::message(format!("the pool catalog: {error}")))?;
        if !rows.iter().any(|row| row.id == member.as_str()) {
            return Err(CliError::message(format!(
                "member {member} is not in the pool catalog"
            )));
        }
        guard.read_with(|conn| -> Result<(u64, u64), CliError> {
            let pieces: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM chunk_pieces WHERE member_id = ?1",
                    rusqlite::params![member.as_str()],
                    |row| row.get(0),
                )
                .map_err(|error| CliError::message(format!("the pool catalog: {error}")))?;
            let intents: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM piece_journal
                          WHERE state NOT IN ('committed', 'abandoned')
                            AND (src_member = ?1 OR dst_member = ?1)",
                    rusqlite::params![member.as_str()],
                    |row| row.get(0),
                )
                .map_err(|error| CliError::message(format!("the pool catalog: {error}")))?;
            Ok((
                u64::try_from(pieces).unwrap_or(0),
                u64::try_from(intents).unwrap_or(0),
            ))
        })?
    };
    if pieces > 0 || intents > 0 {
        return Err(CliError::Pool(PoolError::MemberHoldsLocations(format!(
            "member {member} still holds {pieces} piece row(s) and {intents} open piece intent(s); \
             drain it and let the moves settle before detaching"
        ))));
    }
    let lifecycle = catalog_lifecycle(&assembly, &member)?;
    if lifecycle == MemberLifecycle::Detached {
        return Ok(Report::done(format!(
            "pool:     {}\nmember:   {member} is already detached\n",
            document.name
        )));
    }
    set_lifecycle(&assembly, &member, MemberLifecycle::Detached)?;
    Ok(Report::done(format!(
        "pool:     {}\nmember:   {member} detached (no pieces, no open intents)\n",
        document.name
    )))
}
