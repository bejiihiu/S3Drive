//! `s3drive pool gc`: mark unreachable chunks and sweep them after the grace.
//!
//! `--dry-run` is a read-only assessment: it computes the reachable set, the
//! candidates mark would add and the ones past the grace deadline, and writes
//! nothing at all. A real run takes the pool's exclusive lock on the control
//! member (a mounted pool holds it, so GC refuses with exit 26), runs
//! `s3drive_gc::mark`, then `sweep` (bounded batches; `--max-bytes` stops
//! between batches once the freed logical bytes reach the budget), and writes a
//! fresh signed catalog snapshot when chunks were removed. The sweep defers
//! pieces whose member does not confirm conditional deletes; it never deletes
//! blindly.
//!
//! Exit codes: 0 the pass ran (the report carries deferred/error counts); 26 the
//! pool is mounted/locked or the sweep refused to run.

use s3drive_catalog::pool::gc::{chunk_sizes, gc_candidates};
use s3drive_catalog::pool::reach::gc_reachable;
use s3drive_gc::{GcCtx, GcLimits, GcReport};
use serde::Serialize;
use tokio_util::sync::CancellationToken;

use super::command::GcArgs;
use super::error::PoolError;
use super::{Context, Report, bytes_of, load_document, open_assembly, pool_of, runtime};
use crate::engine::pool::Adapters;
use crate::error::CliError;
use crate::exclusive;

const SCHEMA: u32 = 1;

/// The whole GC report, text and `--json` alike.
#[derive(Debug, Clone, Default, Serialize)]
struct GcOutcome {
    schema: u32,
    pool: String,
    dry_run: bool,
    grace_hours: u32,
    candidates: u64,
    candidate_bytes: u64,
    swept_chunks: u64,
    swept_pieces: u64,
    bytes_freed: u64,
    protected_again: u64,
    deferred: u64,
    errors: u64,
    orphan_manifests: u64,
    orphan_heads: u64,
    truncated: bool,
    snapshot_written: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    due_candidates: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    due_bytes: Option<u64>,
}

/// `pool gc <name> [--dry-run] [--grace HOURS] [--max-bytes BYTES] [--json]`.
pub(crate) fn run(
    context: &Context,
    args: &GcArgs,
    adapters: &dyn Adapters,
) -> Result<Report, CliError> {
    let config = load_document(context)?;
    let document = pool_of(&config, context, Some(&args.name))?;
    let assembly = open_assembly(context, &document, &config, adapters)?;
    let grace_hours = args.grace.unwrap_or(document.chunks.gc_grace_hours);
    let grace_ms = u64::from(grace_hours).saturating_mul(3_600_000);
    let mut out = GcOutcome {
        schema: SCHEMA,
        pool: document.name.clone(),
        dry_run: args.dry_run,
        grace_hours,
        ..GcOutcome::default()
    };
    if args.dry_run {
        let (would_mark, mark_bytes, due, due_bytes) =
            dry_run_scan(&assembly, context.now_ms, grace_ms)?;
        out.candidates = would_mark;
        out.candidate_bytes = mark_bytes;
        out.due_candidates = Some(due);
        out.due_bytes = Some(due_bytes);
        let text = if args.json {
            super::json(&out)?
        } else {
            render(&out, Some((due, due_bytes)))
        };
        return Ok(Report::done(text));
    }
    let runtime = runtime()?;
    let label = format!("pool gc {}", document.name);
    let taken = runtime
        .block_on(exclusive::take_at(&label, "", assembly.control_store()))
        .map_err(|error| {
            CliError::Pool(PoolError::ChunkRefusal(format!(
                "gc sweeps only with the pool to itself: {error}"
            )))
        })?;
    let cancel = CancellationToken::new();
    let run_id = format!("gc-{}", context.now_ms);
    let result = runtime.block_on(async {
        let ctx = GcCtx {
            catalog: assembly.catalog().as_ref(),
            pieces: assembly.store().gc_piece_deleter(),
            control: assembly.store().plane().as_ref(),
            control_store: assembly.control_store(),
        };
        let plan = s3drive_gc::mark(&ctx, context.now_ms, &run_id, &cancel)
            .await
            .map_err(|error| {
                CliError::Pool(PoolError::ChunkRefusal(format!(
                    "the mark pass refused: {error}"
                )))
            })?;
        let limits = GcLimits::default();
        let mut total = GcReport::default();
        let mut truncated = false;
        loop {
            let report = s3drive_gc::sweep(&ctx, context.now_ms, grace_ms, &limits, &cancel)
                .await
                .map_err(|error| {
                    CliError::Pool(PoolError::ChunkRefusal(format!(
                        "the sweep refused: {error}"
                    )))
                })?;
            total.swept_chunks += report.swept_chunks;
            total.swept_pieces += report.swept_pieces;
            total.bytes_freed += report.bytes_freed;
            total.protected_again += report.protected_again;
            total.deferred += report.deferred;
            total.errors += report.errors;
            total.orphan_manifests += report.orphan_manifests;
            total.orphan_heads += report.orphan_heads;
            let budget_spent = args.max_bytes.is_some_and(|max| total.bytes_freed >= max);
            if budget_spent && report.swept_chunks > 0 {
                truncated = true;
                break;
            }
            if report.swept_chunks == 0 {
                break;
            }
        }
        let mut snapshot_written = false;
        if total.swept_chunks > 0 {
            snapshot_written = assembly
                .store()
                .close(context.now_ms, cancel.clone())
                .await
                .is_ok();
        }
        Ok::<_, CliError>((plan, total, truncated, snapshot_written))
    });
    if let Some(taken) = taken {
        let key = taken.lock.key().clone();
        let released = runtime.block_on(taken.lock.release());
        if let Some(note) = exclusive::release_note(&key, released) {
            eprintln!("{note}");
        }
    }
    let (plan, total, truncated, snapshot_written) = result?;
    out.candidates = plan.candidates;
    out.candidate_bytes = plan.bytes;
    out.swept_chunks = total.swept_chunks;
    out.swept_pieces = total.swept_pieces;
    out.bytes_freed = total.bytes_freed;
    out.protected_again = total.protected_again;
    out.deferred = total.deferred;
    out.errors = total.errors;
    out.orphan_manifests = total.orphan_manifests;
    out.orphan_heads = total.orphan_heads;
    out.truncated = truncated;
    out.snapshot_written = snapshot_written;
    let text = if args.json {
        super::json(&out)?
    } else {
        render(&out, None)
    };
    Ok(Report::done(text))
}

/// The read-only assessment: what mark would add and what the sweep would find
/// due right now. Reads only, writes nothing.
fn dry_run_scan(
    assembly: &crate::engine::pool::Assembly,
    now_ms: u64,
    grace_ms: u64,
) -> Result<(u64, u64, u64, u64), CliError> {
    let guard = assembly
        .catalog()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    guard.read_with(|conn| -> Result<(u64, u64, u64, u64), CliError> {
        let reachable = gc_reachable(conn)
            .map_err(|error| CliError::message(format!("the reachability scan: {error}")))?;
        let sizes = chunk_sizes(conn)
            .map_err(|error| CliError::message(format!("the chunk table: {error}")))?;
        let marked = gc_candidates(conn)
            .map_err(|error| CliError::message(format!("the gc candidates: {error}")))?;
        let marked_ids: std::collections::BTreeSet<_> =
            marked.iter().map(|row| row.chunk_id.clone()).collect();
        let mut would_mark = 0u64;
        let mut mark_bytes = 0u64;
        for (id, size) in &sizes {
            if !reachable.contains(id) && !marked_ids.contains(id) {
                would_mark += 1;
                mark_bytes = mark_bytes.saturating_add(*size);
            }
        }
        let cutoff = i64::try_from(now_ms.saturating_sub(grace_ms)).unwrap_or(i64::MAX);
        let mut due = 0u64;
        let mut due_bytes = 0u64;
        for row in &marked {
            if i64::try_from(row.marked_at_ms).unwrap_or(i64::MAX) <= cutoff {
                due += 1;
                due_bytes = due_bytes.saturating_add(row.bytes_estimate);
            }
        }
        Ok((would_mark, mark_bytes, due, due_bytes))
    })
}

fn render(out: &GcOutcome, dry: Option<(u64, u64)>) -> String {
    let mut text = format!(
        "pool:      {}\nmode:      {}\ngrace:     {} hour(s)\n",
        out.pool,
        if out.dry_run {
            "dry run (nothing was written)"
        } else {
            "sweep"
        },
        out.grace_hours
    );
    if out.dry_run {
        text.push_str(&format!(
            "mark:      would mark {} chunk(s), {}\n",
            out.candidates,
            bytes_of(Some(out.candidate_bytes))
        ));
        if let Some((due, due_bytes)) = dry {
            text.push_str(&format!(
                "sweep:     {} candidate(s) past the grace, {} estimated\n",
                due,
                bytes_of(Some(due_bytes))
            ));
        }
        return text;
    }
    text.push_str(&format!(
        "marked:    {} candidate(s), {}\n",
        out.candidates,
        bytes_of(Some(out.candidate_bytes))
    ));
    text.push_str(&format!(
        "swept:     {} chunk(s), {} piece(s), {} freed{}\n",
        out.swept_chunks,
        out.swept_pieces,
        bytes_of(Some(out.bytes_freed)),
        if out.truncated {
            " (stopped at the byte budget)"
        } else {
            ""
        }
    ));
    text.push_str(&format!(
        "protected: {} candidate(s) reachable again, {} deferred, {} error(s)\n",
        out.protected_again, out.deferred, out.errors
    ));
    text.push_str(&format!(
        "orphans:   {} manifest(s), {} head(s) removed\n",
        out.orphan_manifests, out.orphan_heads
    ));
    if out.snapshot_written {
        text.push_str("snapshot:  a fresh signed catalog snapshot was written\n");
    }
    text
}
