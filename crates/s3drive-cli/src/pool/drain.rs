//! `s3drive pool member drain` and `detach`: taking a member out without losing a byte.
//!
//! Two axes, deliberately separate (design §6.1). **Health** moves any time from
//! evidence. **Lifecycle** moves only by an explicit command, and every step is a
//! promise about where the bytes are:
//!
//! ```text
//! attached  -> draining   new objects stop landing here; reads are unaffected
//! draining  -> migrating  a move plan exists and runs object by object
//! migrating -> verifying  no location row is left on it (a full verify that read the content came back clean)
//! verifying -> detached   the report is clean and nothing lives here any more
//! ```
//!
//! `drain` does the first three steps and stops at `verifying`; `detach` is the one
//! that lets the member go, and it refuses (exit 23) while the catalog still holds a
//! location there — a detach that stranded bytes would be exactly the failure a drain
//! exists to prevent.
//!
//! ## Why the plan is not stored
//!
//! A drain plan is a view of the catalog, not an object: the next run recomputes it.
//! That is what makes a drain resumable after a byte-budget stop or a crash — the
//! journal rows an interrupted move left are resumed by `execute_move` itself, and
//! the objects that are still here are planned again from where they actually are.

use std::collections::BTreeMap;

use s3drive_capacity::free_of;
use s3drive_catalog::federation::LocationState;
use s3drive_catalog::federation::model::{LocationRow, ObjectRow};
use s3drive_pool::{FailureDomain, MemberHealth, MemberLifecycle, MemberSpec};
use s3drive_rebalancer::{DrainNext, DrainState, MoveKind, MoveRequest, drain_step};

use super::command::{DetachArgs, DrainArgs};
use super::error::PoolError;
use super::store::{Adapters, MemberState, Store};
use super::{Context, Report, load_document, pool_of, shown, transfer};
use crate::error::{CliError, Outcome};

/// `pool member drain <pool> <id>`.
pub(crate) async fn drain(
    context: &Context,
    args: &DrainArgs,
    adapters: &dyn Adapters,
) -> Result<Report, CliError> {
    let config = load_document(context)?;
    pool_of(&config, context, Some(&args.pool))?;
    let store = match Store::open(context, &config, adapters) {
        Ok(store) => store,
        Err(error) => return error.into_report(),
    };
    store.spec(&args.id)?;
    let facts = store.facts()?;
    let life = store.state(&facts, &args.id)?.lifecycle;

    let mut text = format!(
        "pool:     {}\nmember:   {}\ncatalog:  {}\nlifecycle: {life}\n",
        store.config().name,
        args.id,
        shown(store.path())
    );
    if life == MemberLifecycle::Detached {
        text.push_str("drain:    nothing to do: the member is already detached\n");
        return Ok(Report::done(text));
    }
    if args.dry_run {
        text.push_str(&format!(
            "step:     would move {life} -> {} and empty the member; nothing was changed\n",
            match life {
                MemberLifecycle::Attached => MemberLifecycle::Draining,
                other => other,
            }
        ));
        let states = store.states(&facts)?;
        let plan = plan(&store, &facts, &states, &args.id, budget(args))?;
        let (lines, left) = render(&plan);
        text.push_str(&lines);
        text.push_str(&plan_text(
            &left,
            plan.requests.iter().map(|r| r.bytes).sum(),
            plan.requests.len(),
        ));
        return Ok(Report::done(text));
    }

    // 1. stop new objects landing here
    if life == MemberLifecycle::Attached {
        let next = store
            .set_lifecycle(&facts, &args.id, MemberLifecycle::Draining, context.now_ms)
            .await?;
        text.push_str(&format!(
            "step:     attached -> {next}: it takes no new objects now\n"
        ));
    }

    // 2. move what is here
    let facts = store.facts()?;
    let states = store.states(&facts)?;
    let plan = plan(&store, &facts, &states, &args.id, budget(args))?;
    let (lines, left) = render(&plan);
    text.push_str(&lines);
    let planned_bytes: u64 = plan.requests.iter().map(|request| request.bytes).sum();
    text.push_str(&plan_text(&left, planned_bytes, plan.requests.len()));
    if plan.requests.is_empty() {
        text.push_str("moves:    nothing was planned for this run; the reasons are above\n");
    } else {
        let report = transfer::run(
            &store,
            &plan.requests,
            MoveKind::Move,
            budget(args),
            &crate::print_flushed,
        )
        .await?;
        text.push_str(&report.summary(MoveKind::Move));
        if report.failed > 0 {
            // a failed move leaves its bytes on the member: the catalog still
            // points there, so the drain is incomplete and says so
            text.push_str(&format!(
                "note:     {} object(s) could not be moved; their bytes are still here\n",
                report.failed
            ));
            return Ok(Report {
                text: text + &leftovers(&store, &args.id)?,
                outcome: Outcome::new(crate::EXIT_INCOMPLETE_STEPS),
            });
        }
    }

    // 3. did it work? ask the catalog, never the plan
    finish(&store, &args.id, text, context.now_ms).await
}

/// What is left on the member after a run, and the state it leaves it in.
async fn finish(
    store: &Store,
    member: &str,
    mut text: String,
    now_ms: u64,
) -> Result<Report, CliError> {
    let facts = store.facts()?;
    let (copies, bytes) = facts.held_by(member);
    let intents = store.open_intents(member)?;
    let life = store.state(&facts, member)?.lifecycle;
    if copies > 0 || intents > 0 {
        // bytes left behind (a byte budget, or a destination that would not take
        // them): the member is migrating, not verifying, and it stays readable
        if life == MemberLifecycle::Draining {
            let next = store
                .set_lifecycle(&facts, member, MemberLifecycle::Migrating, now_ms)
                .await?;
            text.push_str(&format!("step:     draining -> {next}\n"));
        }
        text.push_str(&leftovers(store, member)?);
        text.push_str(&format!(
            "drain:    refused to call the member empty: it still holds {copies} {} ({}){}. Run the \
             same command again to continue\n",
            if copies == 1 { "copy" } else { "copies" },
            crate::cache::human_bytes(bytes),
            if intents > 0 {
                format!(" and {intents} operation(s) are in flight")
            } else {
                String::new()
            }
        ));
        return Ok(Report {
            text,
            outcome: Outcome::new(super::error::EXIT_MEMBER_HOLDS_LOCATIONS),
        });
    }

    // empty: verification runs *before* the member is called verifying (§6.4:
    // a destination nobody can check is not a destination)
    let verified = verify(store, member).await?;
    text.push_str(&verified.text);
    if !verified.clean {
        if life == MemberLifecycle::Verifying {
            let next = store
                .set_lifecycle(&facts, member, MemberLifecycle::Migrating, now_ms)
                .await?;
            text.push_str(&format!(
                "step:     verifying -> {next}: the verification was not clean\n"
            ));
        }
        text.push_str(
            "drain:    the member is empty but the verification found drift; it stays migrating \
             until the findings above are settled (`pool repair`, `pool import`)\n",
        );
        return Ok(Report {
            text,
            outcome: Outcome::new(crate::EXIT_INCOMPLETE_STEPS),
        });
    }
    if life != MemberLifecycle::Verifying {
        let next = store
            .set_lifecycle(&facts, member, MemberLifecycle::Verifying, now_ms)
            .await?;
        text.push_str(&format!(
            "step:     {life} -> {next}: nothing lives here and the verification was clean\n"
        ));
    }
    text.push_str(&format!(
        "drain:    done: {member} is verifying; `pool member detach {} {member}` lets it go\n",
        store.config().name
    ));
    Ok(Report::done(text))
}

/// `pool member detach <pool> <id>`.
pub(crate) async fn detach(
    context: &Context,
    args: &DetachArgs,
    adapters: &dyn Adapters,
) -> Result<Report, CliError> {
    let config = load_document(context)?;
    pool_of(&config, context, Some(&args.pool))?;
    let store = match Store::open(context, &config, adapters) {
        Ok(store) => store,
        Err(error) => return error.into_report(),
    };
    store.spec(&args.id)?;
    let facts = store.facts()?;
    let life = store.state(&facts, &args.id)?.lifecycle;
    let mut text = format!(
        "pool:     {}\nmember:   {}\ncatalog:  {}\nlifecycle: {life}\n",
        store.config().name,
        args.id,
        shown(store.path())
    );
    if life == MemberLifecycle::Detached {
        text.push_str("detach:   nothing to do: the member is already detached\n");
        return Ok(Report::done(text));
    }
    if life != MemberLifecycle::Verifying {
        text.push_str(&format!(
            "detach:   refused: a member leaves only from `verifying`, and this one is {life}. \
             `pool member drain {} {}` empties it and runs the verification\n",
            store.config().name,
            args.id
        ));
        return Err(CliError::message(text));
    }

    // the hard gate: a location row means bytes the pool still reads here
    let (copies, bytes) = facts.held_by(&args.id);
    let intents = store.open_intents(&args.id)?;
    if copies > 0 {
        return Err(CliError::Pool(PoolError::MemberHoldsLocations(format!(
            "member {:?} still holds {copies} {} ({}) in the pool catalog at {}; detaching it would \
             leave those bytes unreachable. `pool member drain {} {}` moves them",
            args.id,
            if copies == 1 { "copy" } else { "copies" },
            crate::cache::human_bytes(bytes),
            shown(store.path()),
            store.config().name,
            args.id
        ))));
    }

    // and a *full* pass: a sample cannot answer "the whole bucket is ours and it is
    // clean" (§10.3)
    let verified = verify(&store, &args.id).await?;
    text.push_str(&verified.text);
    let state = DrainState::new(super::rebalance::member_id(&args.id)?, life)
        .with_objects(copies, bytes)
        .with_open_intents(intents)
        .with_verification(verified.clean);
    let progress = drain_step(&state);
    if progress.next != DrainNext::Detach {
        text.push_str(&format!(
            "detach:   refused: the drain step says {:?}. A clean full pass and an empty member are \
             both required, and one of them is missing (see above)\n",
            progress.next
        ));
        let outcome = if copies > 0 || intents > 0 {
            Outcome::new(super::error::EXIT_MEMBER_HOLDS_LOCATIONS)
        } else {
            Outcome::new(crate::EXIT_FAILURE)
        };
        return Ok(Report { text, outcome });
    }
    let next = store
        .set_lifecycle(&facts, &args.id, MemberLifecycle::Detached, context.now_ms)
        .await?;
    text.push_str(&format!(
        "detach:   done: {life} -> {next}; the member holds nothing and the full pass was clean. \
         Remove it from the document with `pool member remove {} {}`\n",
        store.config().name,
        args.id
    ));
    Ok(Report::done(text))
}

/// What a drain plan holds, and what it could not place.
struct Planned {
    requests: Vec<MoveRequest>,
    left: Vec<String>,
}

fn budget(args: &DrainArgs) -> transfer::Budget {
    transfer::Budget {
        max_moves: args
            .max_moves
            .unwrap_or(transfer::Budget::default().max_moves),
        max_bytes: args
            .max_bytes
            .unwrap_or(transfer::Budget::default().max_bytes),
    }
}

/// Everything that lives on `member`, as moves to somewhere with room.
///
/// The objective is not "even the pool out" — it is "empty this member", so the
/// choice is the destination with the most room that can take the object at all,
/// preferring one in the same failure domain (a drain does not have to pay
/// inter-provider egress). Objects are handled smallest first, so a byte budget
/// leaves the member as empty as it can.
fn plan(
    store: &Store,
    facts: &super::catalog::Facts,
    states: &BTreeMap<String, MemberState>,
    member: &str,
    budget: transfer::Budget,
) -> Result<Planned, CliError> {
    let limits = store.limits();
    let domain = store.spec(member)?.failure_domain();
    let mut destinations: Vec<(&MemberSpec, u64)> = Vec::new();
    for spec in store.pool().members.iter() {
        let id = spec.id.as_str();
        if id == member {
            continue;
        }
        // a member on its way out takes no new copy, whatever health says; a
        // catalog that never recorded it is no destination either
        let takes_writes = states
            .get(id)
            .is_some_and(|state| takes_writes(state.health, state.lifecycle));
        if !takes_writes {
            continue;
        }
        let capacity = store.member_capacity(facts, spec)?;
        destinations.push((spec, free_of(&capacity, limits)));
    }
    // the most room first; ties by id, so two runs plan the same moves
    destinations.sort_by(|left, right| {
        right
            .1
            .cmp(&left.1)
            .then_with(|| left.0.id.as_str().cmp(right.0.id.as_str()))
    });

    let mut candidates: Vec<(&ObjectRow, &LocationRow)> = Vec::new();
    for (object, locations) in &facts.objects {
        for location in locations {
            // a `missing` row means the bytes are not there: nothing to move
            if location.member_id != member || location.state == LocationState::Missing {
                continue;
            }
            candidates.push((object, location));
        }
    }
    candidates.sort_by(|left, right| {
        left.0
            .size
            .cmp(&right.0.size)
            .then_with(|| left.0.key.cmp(&right.0.key))
    });

    let mut requests = Vec::with_capacity(candidates.len());
    let mut left = Vec::new();
    let mut spent = 0u64;
    for (object, location) in candidates {
        if requests.len() >= budget.max_moves {
            left.push(format!(
                "{:?}: the run's operation budget is spent",
                object.key
            ));
            continue;
        }
        if spent.saturating_add(object.size) > budget.max_bytes {
            left.push(format!("{:?}: the run's byte budget is spent", object.key));
            continue;
        }
        if facts.open_keys.contains(&object.key) {
            left.push(format!(
                "{:?}: an operation is already in flight for it",
                object.key
            ));
            continue;
        }
        let Some(target) = choose(&destinations, &domain, object.size) else {
            left.push(format!(
                "{:?}: no other member has room for {}",
                object.key,
                crate::cache::human_bytes(object.size)
            ));
            continue;
        };
        requests.push(super::rebalance::move_request(
            store,
            object,
            location,
            target,
            object.size,
        )?);
        spent = spent.saturating_add(object.size);
    }
    Ok(Planned { requests, left })
}

/// The destination for one object: somewhere with room, same domain if possible.
fn choose<'a>(
    destinations: &'a [(&'a MemberSpec, u64)],
    domain: &FailureDomain,
    bytes: u64,
) -> Option<&'a str> {
    let fits = |spec: &MemberSpec, free: u64| {
        free >= bytes && spec.max_object_bytes.is_none_or(|max| max >= bytes)
    };
    destinations
        .iter()
        .find(|(spec, free)| fits(spec, *free) && &spec.failure_domain() == domain)
        .or_else(|| destinations.iter().find(|(spec, free)| fits(spec, *free)))
        .map(|(spec, _)| spec.id.as_str())
}

/// A member's health and lifecycle as the catalog records it, for the print.
fn state_of(states: &BTreeMap<String, MemberState>, id: &str) -> Option<MemberState> {
    states.get(id).cloned()
}

/// The plan's per-object lines.
fn render(plan: &Planned) -> (String, Vec<String>) {
    let mut out = String::from("moves:\n");
    if plan.requests.is_empty() {
        out.push_str("  (none)\n");
    }
    for request in &plan.requests {
        out.push_str(&format!(
            "  {:<10} {:?} {} -> {}{}\n",
            crate::cache::human_bytes(request.bytes),
            request.key,
            request.from,
            request.to,
            if request.crosses_domain {
                " (crosses a failure domain)"
            } else {
                ""
            }
        ));
    }
    (out, plan.left.clone())
}

fn plan_text(left: &[String], bytes: u64, planned: usize) -> String {
    let mut out = if planned == 0 {
        String::new()
    } else {
        format!("  carrying {}\n", crate::cache::human_bytes(bytes))
    };
    if !left.is_empty() {
        out.push_str(&format!("left:     {} object(s) stay:\n", left.len()));
        for line in left.iter().take(20) {
            out.push_str(&format!("  {line}\n"));
        }
        if left.len() > 20 {
            out.push_str(&format!("  ... and {} more\n", left.len() - 20));
        }
    }
    out
}

/// What still sits on the member, and where its state says it is.
fn leftovers(store: &Store, member: &str) -> Result<String, CliError> {
    let facts = store.facts()?;
    let mut out = String::new();
    for (object, locations) in &facts.objects {
        for location in locations.iter().filter(|row| row.member_id == member) {
            out.push_str(&format!(
                "  {:?} {} ({})\n",
                object.key,
                crate::cache::human_bytes(object.size),
                location.state.as_str()
            ));
        }
    }
    if out.is_empty() {
        return Ok(out);
    }
    let state = state_of(&store.states(&facts)?, member);
    Ok(format!(
        "still here:\n{out}health:   {}\n",
        state.map_or_else(
            || "not recorded".to_owned(),
            |state| format!("{}/{}", state.health, state.lifecycle)
        )
    ))
}

/// A full verification pass over one member, and whether it came back clean.
struct Verified {
    text: String,
    clean: bool,
}

async fn verify(store: &Store, member: &str) -> Result<Verified, CliError> {
    use s3drive_federation::import::{VerifyDepth, VerifyScope, verify_member};

    let id = super::rebalance::member_id(member)?;
    let report = verify_member(
        store.federation(),
        &id,
        VerifyScope::Full,
        // the member is empty by the time this runs, so reading its bytes costs
        // nothing — and a metadata-only pass cannot back a detach
        VerifyDepth::Bytes,
        tokio_util::sync::CancellationToken::new(),
    )
    .await
    .map_err(|error| {
        // a member that does not answer is exit 21: the verification is the one
        // thing a detach rests on, and silence is not a clean report
        if matches!(
            error,
            s3drive_federation::import::ImportError::Storage(
                s3drive_storage::StorageError::Unavailable { .. }
                    | s3drive_storage::StorageError::Provider { .. }
            )
        ) {
            CliError::Pool(PoolError::MemberUnreachable(format!(
                "the verification of {member} could not be finished: {error}"
            )))
        } else {
            CliError::message(error.to_string())
        }
    })?;
    let mut text = format!(
        "verify:   full pass with content: {} copy(ies) checked, ok {}, compared {}, missing \
         {}, differs {}, unreachable {}, foreign {}\n",
        report.checked,
        report.ok,
        report.compared,
        report.missing,
        report.differs,
        report.unreachable,
        report.foreign
    );
    if report.unverifiable > 0 {
        text.push_str(&format!(
            "verify:   {} copy(ies) have no recorded digest (a multipart object or an import); \
             their bytes were not compared\n",
            report.unverifiable
        ));
    }
    Ok(Verified {
        text,
        clean: report.detach_ready(),
    })
}

/// The health a destination must have to take a moved copy.
fn takes_writes(health: MemberHealth, lifecycle: MemberLifecycle) -> bool {
    health.accepts_placement() && lifecycle.accepts_placements()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    /// A drain plan says what it will carry and what it leaves, and never mixes
    /// the two counts.
    #[test]
    fn a_plan_prints_what_it_carries_and_what_it_leaves() {
        let (lines, left) = render(&Planned {
            requests: Vec::new(),
            left: vec!["\"b.bin\": no other member has room for 8.0 KiB".to_owned()],
        });
        assert!(lines.contains("moves:\n  (none)"), "{lines}");
        let text = plan_text(&left, 0, 0);
        assert!(
            !text.contains("carrying"),
            "a plan with no move carries nothing: {text}"
        );
        assert!(text.contains("1 object(s) stay"), "{text}");
        assert!(text.contains("b.bin"), "{text}");
        assert!(plan_text(&left, 8 << 10, 1).contains("carrying 8.0 KiB"));
    }

    /// A destination takes a copy only when it can accept writes at all: health and
    /// lifecycle both have to agree.
    #[test]
    fn a_member_on_its_way_out_takes_no_copy() {
        assert!(takes_writes(
            MemberHealth::Healthy,
            MemberLifecycle::Attached
        ));
        assert!(!takes_writes(
            MemberHealth::Healthy,
            MemberLifecycle::Draining
        ));
        assert!(!takes_writes(MemberHealth::Full, MemberLifecycle::Attached));
    }
}
