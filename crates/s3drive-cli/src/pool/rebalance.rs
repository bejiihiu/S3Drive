//! `s3drive pool rebalance`: even the pool out, and say what it left alone.
//!
//! The plan is `s3drive_rebalancer::plan_balance` over two snapshots — the
//! capacity ledger and where every copy lives — so it is a pure function of what
//! the catalog says, and two runs against an unchanged catalog produce the same
//! plan byte for byte. `--dry-run` prints it and stops there; a real run executes
//! the moves, each one journalled, verified and resumable.
//!
//! ## `--resume`
//!
//! A plan is a view, not an object. What survives a crash is the journal: every
//! move writes its intent before a byte leaves the source. `--resume` therefore
//! reads the open `move` rows and continues *those*, rather than planning again —
//! so a streamed move keeps its upload and the parts the member already holds,
//! and an object the plan would no longer choose still gets finished instead of
//! being left half-moved.
//!
//! ## Drops
//!
//! The plan can also propose *drops*: a redundant copy on an over-full member whose
//! removal still leaves enough verified copies. This build prints them and does not
//! execute them — the rebalancer crate has no executor for a single-copy delete,
//! and doing it here would mean a second writer of the ledger's location rows. The
//! report says so on the line that counts them, so a run never claims a byte it did
//! not free.

use s3drive_catalog::federation::model::{JournalRow, LocationRow, ObjectRow};
use s3drive_rebalancer::{
    BalancePlan, BalancePolicy, MoveKind, MoveRequest, SkipReason, plan_balance,
};

use super::command::RebalanceArgs;
use super::store::{Adapters, Store};
use super::{Context, Report, load_document, pool_of, shown, transfer};
use crate::error::{CliError, Outcome};

/// `pool rebalance <name>`.
pub(crate) fn run(
    context: &Context,
    args: &RebalanceArgs,
    adapters: &dyn Adapters,
) -> Result<Report, CliError> {
    let config = load_document(context)?;
    pool_of(&config, context, Some(&args.name))?;
    let store = match Store::open(context, &config, adapters) {
        Ok(store) => store,
        Err(error) => return error.into_report(),
    };
    let facts = store.facts()?;
    let states = store.states(&facts)?;

    let policy = BalancePolicy {
        max_moves: args.max_moves.unwrap_or(BalancePolicy::default().max_moves),
        max_bytes: args.max_bytes.unwrap_or(BalancePolicy::default().max_bytes),
        dry_run: args.dry_run,
        ..BalancePolicy::default()
    };
    let budget = transfer::Budget {
        max_moves: policy.max_moves,
        max_bytes: policy.max_bytes,
    };

    let mut text = header(&store, &facts, args);
    let requests = if args.resume {
        let (requests, skipped) = resume_requests(&store)?;
        text.push_str(&resume_text(&requests, &skipped));
        requests
    } else {
        let view = store.capacity_view(&facts, &states)?;
        let scan = Store::scan(&facts)?;
        let plan = plan_balance(&view, &scan, &policy)
            .map_err(|error| CliError::message(format!("the pool cannot be planned: {error}")))?;
        text.push_str(&plan_text(&plan, &policy));
        plan.moves
    };

    if args.dry_run || (requests.is_empty() && !args.resume) {
        if requests.is_empty() && !args.resume {
            text.push_str(
                "note:     the plan is empty, so a real run would move nothing; that is the pool \
                 being even, not this build refusing\n",
            );
        }
        return Ok(Report::done(text));
    }

    let runtime = super::runtime()?;
    let report = runtime.block_on(transfer::run(
        &store,
        &requests,
        MoveKind::Move,
        budget,
        &crate::print_flushed,
    ))?;
    text.push_str(&report.summary(MoveKind::Move));
    text.push_str(&closing_note(&report));
    let outcome = if report.failed > 0 {
        Outcome::new(crate::EXIT_INCOMPLETE_STEPS)
    } else {
        Outcome::DONE
    };
    Ok(Report { text, outcome })
}

fn header(store: &Store, facts: &super::catalog::Facts, args: &RebalanceArgs) -> String {
    let mut out = format!(
        "pool:     {} ({} member(s), {} live object(s))\ncatalog:  {}\n",
        store.config().name,
        store.config().members.len(),
        facts.live_objects(),
        shown(store.path())
    );
    out.push_str(if args.dry_run {
        "plan:     dry run: the plan below is what a real run would execute, and nothing moved\n"
    } else if args.resume {
        "plan:     resuming the moves an earlier run left open; nothing is re-planned\n"
    } else {
        "plan:     a real run: every move below is executed under the byte throttle\n"
    });
    out
}

/// The plan, as a person reads it: the counts, then the objects, then the reasons.
fn plan_text(plan: &BalancePlan, policy: &BalancePolicy) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "balance:  spread {} -> {} ({} move(s), {} drop(s), {} skipped)\n",
        crate::cache::human_bytes(u64::try_from(plan.spread_before).unwrap_or(u64::MAX)),
        crate::cache::human_bytes(u64::try_from(plan.spread_after).unwrap_or(u64::MAX)),
        plan.moves.len(),
        plan.drops.len(),
        plan.skipped.len()
    ));
    out.push_str(&format!(
        "budget:   at most {} move(s) and {}\n",
        policy.max_moves,
        crate::cache::human_bytes(policy.max_bytes)
    ));
    if !plan.moves.is_empty() {
        out.push_str("moves:\n");
        for request in &plan.moves {
            out.push_str(&format!(
                "  {size:<10} {key:?} {from} -> {to}{crossing}\n",
                size = crate::cache::human_bytes(request.bytes),
                key = request.key,
                from = request.from,
                to = request.to,
                crossing = if request.crosses_domain {
                    " (crosses a failure domain)"
                } else {
                    ""
                }
            ));
        }
    }
    if !plan.drops.is_empty() {
        out.push_str(&format!(
            "drops:    {} redundant copy(ies) could go, freeing {} -- planned, not executed: this \
             build has no executor for a single-copy delete, and `pool verify` still counts the \
             copies as present\n",
            plan.drops.len(),
            crate::cache::human_bytes(plan.dropped_bytes)
        ));
        for drop in plan.drops.iter().take(10) {
            out.push_str(&format!(
                "  {:<10} {key:?} on {}\n",
                crate::cache::human_bytes(drop.bytes),
                drop.member,
                key = drop.key
            ));
        }
        if plan.drops.len() > 10 {
            out.push_str(&format!("  ... and {} more\n", plan.drops.len() - 10));
        }
    }
    if !plan.skipped.is_empty() {
        out.push_str("skipped:\n");
        for (label, count, example) in skip_groups(&plan.skipped) {
            let times = if count == 1 {
                String::new()
            } else {
                format!(" x{count}")
            };
            out.push_str(&format!("  {label}{times}: {example}\n"));
        }
    }
    if plan.truncated {
        out.push_str(
            "note:     a budget stopped the plan before the pool was even; run it again and the \
             remaining candidates are planned from the catalog as it stands\n",
        );
    }
    out
}

/// The skip reasons, grouped: ten objects left alone for one reason read as one
/// line with a count, and the first example keeps it concrete.
fn skip_groups(skipped: &[SkipReason]) -> Vec<(&'static str, u64, String)> {
    let mut groups: Vec<(&'static str, u64, String)> = Vec::new();
    for reason in skipped {
        let label = reason_label(reason);
        let text = reason.to_string();
        match groups.iter_mut().find(|(seen, _, _)| *seen == label) {
            Some((_, count, _)) => *count += 1,
            None => groups.push((label, 1, text)),
        }
    }
    groups
}

/// What each reason means, in the words the plan is explained in.
fn reason_label(reason: &SkipReason) -> &'static str {
    match reason {
        SkipReason::BelowCopyExpectation { .. } => {
            "fewer copies than promised: that object is a repair, not a balance"
        }
        SkipReason::IntentOpen { .. } => "a move or placement is already in flight",
        SkipReason::SourceOffline { .. } => "the source member cannot be read",
        SkipReason::DestinationNotWritable { .. } => {
            "the only members with room cannot take a new copy"
        }
        SkipReason::TooBigForDestination { .. } => "the object does not fit where there is room",
        SkipReason::CrossDomainBlocked { .. } => "moving it would cross a failure domain",
        SkipReason::WouldNotImprove { .. } => "moving it would not even the pool out",
        SkipReason::MemberBudgetExhausted { .. } => "that member spent its egress budget",
        SkipReason::BudgetExhausted { .. } => "the run's budget ran out",
    }
}

fn resume_text(requests: &[MoveRequest], skipped: &[String]) -> String {
    let mut out = format!(
        "resume:   {} open move(s) in the journal, {} byte(s) to carry\n",
        requests.len(),
        crate::cache::human_bytes(requests.iter().map(|request| request.bytes).sum())
    );
    for line in skipped {
        out.push_str(&format!("  {line}\n"));
    }
    out
}

/// The requests the journal already holds, filled in from the catalog.
///
/// A row whose object is no longer live is dropped with a line: the object was
/// deleted while the move was open, and recovery — not this command — owns the
/// leftover copy. The etag and the checksum are taken from the catalog *now*, so a
/// resumed move is as guarded as a planned one.
fn resume_requests(store: &Store) -> Result<(Vec<MoveRequest>, Vec<String>), CliError> {
    let Some(catalog) = super::catalog::Catalog::open(store.path())? else {
        return Ok((Vec::new(), Vec::new()));
    };
    let rows = catalog.open_moves()?;
    let facts = store.facts()?;
    let mut requests = Vec::new();
    let mut skipped = Vec::new();
    for row in rows {
        match request_of(store, &facts, &row) {
            Ok(Some(request)) => requests.push(request),
            Ok(None) => skipped.push(format!(
                "left alone: journal row {} names {:?}, which is not a live object",
                row.seq, row.object_key
            )),
            Err(reason) => skipped.push(format!(
                "left alone: journal row {} ({:?}): {reason}",
                row.seq, row.object_key
            )),
        }
    }
    Ok((requests, skipped))
}

/// One open journal row as a request, or the reason it cannot be one.
fn request_of(
    store: &Store,
    facts: &super::catalog::Facts,
    row: &JournalRow,
) -> Result<Option<MoveRequest>, String> {
    let (Some(from), Some(to), Some(bytes)) = (&row.src_member, &row.dst_member, row.bytes) else {
        return Err("the row does not name both ends or the size".to_owned());
    };
    let Some((object, locations)) = facts
        .objects
        .iter()
        .find(|(object, _)| object.key == row.object_key)
    else {
        return Ok(None);
    };
    let Some(location) = locations
        .iter()
        .find(|location| &location.member_id == from)
    else {
        // the source copy is gone: either recovery settled the move forward or the
        // object was deleted. Either way this command must not invent a copy.
        return Err(format!("the catalog no longer holds a copy on {from}"));
    };
    move_request(store, object, location, to, bytes)
        .map(Some)
        .map_err(|error| error.to_string())
}

/// A move request with the catalog's own facts attached.
///
/// # Errors
///
/// a member id the pool crate would not accept (a hand-edited catalog).
pub(super) fn move_request(
    store: &Store,
    object: &ObjectRow,
    location: &LocationRow,
    to: &str,
    bytes: u64,
) -> Result<MoveRequest, CliError> {
    let from = location.member_id.as_str();
    Ok(MoveRequest {
        key: object.key.clone(),
        from: member_id(from)?,
        to: member_id(to)?,
        bytes,
        expected_version: object.version,
        checksum: object.checksum.clone(),
        src_physical: location.physical_key.clone(),
        src_etag: location.member_etag.clone(),
        crosses_domain: store.crosses_domain(from, to),
    })
}

/// A member id from a catalog row, through the pool crate's own type.
///
/// The rows come from the catalog's doors, which validate the id, so a value this
/// build cannot use is a hand-edited file: it is refused by name rather than
/// dropped or guessed at.
///
/// # Errors
///
/// the id is not one the pool crate accepts.
pub(super) fn member_id(raw: &str) -> Result<s3drive_pool::MemberId, CliError> {
    s3drive_pool::MemberId::new(raw.to_owned()).map_err(|error| {
        CliError::message(format!(
            "the catalog names member id {raw:?}, which this build cannot use: {error}"
        ))
    })
}

/// What the run owes the reader after the counters.
fn closing_note(report: &transfer::TransferReport) -> String {
    let mut out = String::new();
    if report.replan > 0 {
        out.push_str(
            "note:     an object whose revision moved is not retried here: the next plan sees the \
             new revision and decides again\n",
        );
    }
    if report.failed > 0 {
        out.push_str(&format!(
            "note:     {} object(s) failed; their bytes are still on the source, and the catalog \
             still points there\n",
            report.failed
        ));
    }
    out
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use s3drive_pool::MemberId;

    use super::*;

    /// Ten objects left alone for one reason are one line with a count, and the
    /// first of them stays concrete.
    #[test]
    fn skip_reasons_are_grouped_by_what_they_mean() {
        let skipped = vec![
            SkipReason::WouldNotImprove {
                key: "a.bin".to_owned(),
            },
            SkipReason::WouldNotImprove {
                key: "b.bin".to_owned(),
            },
            SkipReason::IntentOpen {
                key: "c.bin".to_owned(),
            },
        ];
        let groups = skip_groups(&skipped);
        assert_eq!(groups.len(), 2);
        assert_eq!(groups[0].0, "moving it would not even the pool out");
        assert_eq!(groups[0].1, 2);
        assert!(groups[0].2.contains("a.bin"), "{}", groups[0].2);
        assert_eq!(groups[1].1, 1);
    }

    /// A member id from a catalog row goes through the pool crate's own type, so a
    /// row this build cannot address is refused rather than silently dropped.
    #[test]
    fn a_catalog_member_id_becomes_a_pool_member_id() {
        assert_eq!(member_id("r2").unwrap(), MemberId::new("r2").unwrap());
        assert!(member_id("Not A Member!").is_err());
    }
}
