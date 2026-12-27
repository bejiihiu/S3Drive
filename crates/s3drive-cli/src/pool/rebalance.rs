//! `s3drive pool rebalance`: even the pool out by moving pieces.
//!
//! The plan is `s3drive_rebalancer::piece::plan_balance` over the ledger as a
//! `CapacityView` and every `chunk_pieces` row; the execution is `execute_move`
//! per planned piece under a `MoveCtx` that carries every member's failure
//! domain, health and endpoint fingerprint. `--dry-run` prints the plan and
//! changes nothing. `--resume` takes the pool lock, settles the open piece
//! intents and chunk transactions with the recovery matrix (a move left open by
//! a crash or Ctrl+C), releases the lock and then plans fresh.
//!
//! Exit codes: 0 done or a clean plan; 21 a member the plan needed did not
//! answer; 26 a refusal (a mounted pool blocking `--resume`, a plan that cannot
//! be built, a move the catalog refused).

use s3drive_rebalancer::piece::{
    BalancePlan, MoveRequest as PieceMoveRequest, execute_move, plan_balance,
};
use s3drive_rebalancer::{MoveError, ThrottleError};
use s3drive_storage::StorageError;
use tokio_util::sync::CancellationToken;

use super::command::RebalanceArgs;
use super::error::PoolError;
use super::store;
use super::{Context, Report, bytes_of, load_document, open_assembly, pool_of, runtime};
use crate::engine::pool::Adapters;
use crate::error::{CliError, Outcome};
use crate::exclusive;

/// `pool rebalance <name> [--dry-run] [--resume] [--max-bytes] [--max-moves]
/// [--max-bandwidth] [--max-concurrency]`.
pub(crate) fn run(
    context: &Context,
    args: &RebalanceArgs,
    adapters: &dyn Adapters,
) -> Result<Report, CliError> {
    let config = load_document(context)?;
    let document = pool_of(&config, context, Some(&args.name))?;
    let assembly = open_assembly(context, &document, &config, adapters)?;
    let runtime = runtime()?;
    let cancel = CancellationToken::new();
    let mut notes = Vec::new();
    if args.resume {
        let label = format!("pool rebalance {}", document.name);
        let taken = runtime
            .block_on(exclusive::take_at(&label, "", assembly.control_store()))
            .map_err(|error| {
                CliError::Pool(PoolError::ChunkRefusal(format!(
                    "--resume needs the pool exclusively and another run holds it: {error}"
                )))
            })?;
        let recovery = runtime
            .block_on(assembly.store().recover(
                context.now_ms,
                context.now_ms.saturating_add(1),
                cancel.clone(),
            ))
            .map_err(|error| {
                CliError::Pool(PoolError::ChunkRefusal(format!(
                    "the open moves could not be settled: {error}"
                )))
            })?;
        if let Some(taken) = taken {
            let key = taken.lock.key().clone();
            let released = runtime.block_on(taken.lock.release());
            if let Some(note) = exclusive::release_note(&key, released) {
                notes.push(note);
            }
        }
        notes.insert(
            0,
            format!(
                "resume: settled {} piece intent(s) and {} transaction(s) ({} rolled forward, \
                 {} rolled back, {} left pending)",
                recovery.intents.len(),
                recovery.txns.len(),
                recovery.rolled_forward,
                recovery.rolled_back,
                recovery.left_pending
            ),
        );
    }
    let view = store::capacity_view(&assembly)?;
    let scan = store::piece_scan(&assembly)?;
    let policy = store::balance_policy(
        args.max_moves,
        args.max_bytes,
        args.max_concurrency,
        args.dry_run,
    );
    let plan = plan_balance(&scan, &view, &policy).map_err(|error| {
        CliError::Pool(PoolError::ChunkRefusal(format!(
            "the pool cannot be planned for rebalancing: {error}"
        )))
    })?;
    if args.dry_run {
        return Ok(Report::done(render(&document.name, &plan, None, &notes)));
    }
    let throttle = store::throttle(
        args.max_bandwidth,
        args.max_concurrency,
        args.max_moves
            .map(|moves| u64::try_from(moves).unwrap_or(u64::MAX)),
    )?;
    let ctx = store::move_ctx(&assembly)?;
    let outcome = runtime.block_on(execute_plan(&ctx, &plan, &throttle, &cancel));
    let code = outcome.exit_code();
    let report = render(&document.name, &plan, Some(&outcome), &notes);
    match code {
        None => Ok(Report::done(report)),
        Some(code) => Ok(Report {
            text: report,
            outcome: Outcome::new(code),
        }),
    }
}

/// What running the plan did.
struct Execution {
    moved: usize,
    moved_bytes: u64,
    failures: Vec<(PieceMoveRequest, String)>,
    unreachable: bool,
    cancelled: bool,
    budget_exhausted: bool,
}

impl Execution {
    /// The exit code the run earns, or `None` for a clean run.
    fn exit_code(&self) -> Option<u8> {
        if self.failures.is_empty() && !self.cancelled && !self.budget_exhausted {
            return None;
        }
        if self.unreachable {
            Some(super::error::EXIT_MEMBER_UNREACHABLE)
        } else {
            Some(super::error::EXIT_CHUNK_REFUSAL)
        }
    }
}

async fn execute_plan(
    ctx: &s3drive_rebalancer::MoveCtx,
    plan: &BalancePlan,
    throttle: &s3drive_rebalancer::Throttle,
    cancel: &CancellationToken,
) -> Execution {
    let mut execution = Execution {
        moved: 0,
        moved_bytes: 0,
        failures: Vec::new(),
        unreachable: false,
        cancelled: false,
        budget_exhausted: false,
    };
    for request in &plan.moves {
        if cancel.is_cancelled() {
            execution.cancelled = true;
            break;
        }
        match execute_move(ctx, request, throttle, cancel).await {
            Ok(outcome) => {
                execution.moved += 1;
                execution.moved_bytes = execution.moved_bytes.saturating_add(outcome.bytes);
                crate::metrics::rebalance_bytes_moved(outcome.bytes);
            }
            Err(MoveError::Cancelled) | Err(MoveError::Throttle(ThrottleError::Cancelled)) => {
                execution.cancelled = true;
                break;
            }
            Err(MoveError::Throttle(ThrottleError::BudgetExhausted)) => {
                execution.budget_exhausted = true;
                break;
            }
            Err(error) => {
                if is_unreachable(&error) {
                    execution.unreachable = true;
                }
                execution
                    .failures
                    .push((request.clone(), error.to_string()));
            }
        }
    }
    execution
}

fn is_unreachable(error: &MoveError) -> bool {
    match error {
        MoveError::UnknownMember { .. } => true,
        MoveError::Storage(error) => matches!(error, StorageError::Unavailable { .. }),
        _ => false,
    }
}

fn render(
    pool: &str,
    plan: &BalancePlan,
    execution: Option<&Execution>,
    notes: &[String],
) -> String {
    let mut out = format!("pool:       {pool}\n");
    for note in notes {
        out.push_str(&format!("{note}\n"));
    }
    out.push_str(&format!(
        "plan:       {} move(s), {} to transfer; spread {} -> {}{}\n",
        plan.moves.len(),
        bytes_of(Some(plan.moved_bytes)),
        plan.spread_before,
        plan.spread_after,
        if plan.truncated {
            " (budget-stopped)"
        } else {
            ""
        }
    ));
    if plan.moves.is_empty() {
        out.push_str("moves:      none; the pool is already even\n");
    } else {
        out.push_str("moves:\n");
        for request in &plan.moves {
            out.push_str(&format!(
                "  chunk {} piece {}: {} -> {} ({} bytes)\n",
                request.chunk_id,
                request.piece_index,
                request.from_member,
                request.to_member,
                request.bytes
            ));
        }
    }
    if !plan.skipped.is_empty() {
        out.push_str(&format!("skipped:    {}\n", plan.skipped.len()));
        for reason in &plan.skipped {
            out.push_str(&format!("  {reason}\n"));
        }
    }
    if !plan.projected.is_empty() {
        out.push_str("projected:\n");
        for fill in &plan.projected {
            out.push_str(&format!(
                "  {}: {} bytes projected (target {} bytes)\n",
                fill.member, fill.used, fill.target
            ));
        }
    }
    match execution {
        None => out.push_str("dry run:    nothing was moved\n"),
        Some(execution) => {
            out.push_str(&format!(
                "result:     {} of {} move(s) done, {} moved\n",
                execution.moved,
                plan.moves.len(),
                bytes_of(Some(execution.moved_bytes))
            ));
            if execution.cancelled {
                out.push_str("stop:       cancelled; open piece intents stay for --resume\n");
            }
            if execution.budget_exhausted {
                out.push_str("stop:       operation budget exhausted\n");
            }
            if !execution.failures.is_empty() {
                out.push_str("failures:\n");
                for (request, reason) in &execution.failures {
                    out.push_str(&format!(
                        "  chunk {} piece {} {} -> {}: {reason}\n",
                        request.chunk_id,
                        request.piece_index,
                        request.from_member,
                        request.to_member
                    ));
                }
            }
        }
    }
    out
}
