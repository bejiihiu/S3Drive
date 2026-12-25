//! `s3drive pool repair`: put the promised copies back.
//!
//! The decision is `s3drive_replication::repair_tasks`, which is the only place
//! that knows what "enough copies" means: copies that are *missing* (the provider
//! answered 404) are repaired, a copy on a member that is merely offline is not —
//! it still exists, and re-replicating it would leave two copies behind when the
//! member returns. It also keeps failure domains apart, so "two copies in two
//! buckets of one provider" is still one repair task.
//!
//! The execution is the rebalancer's `execute_move` with `op = replicate`: one code
//! path copies bytes across members, whether a rebalance moved them or a repair
//! added them. The source is only deleted for a move, so a repaired object keeps
//! both copies and the catalog records the new one.
//!
//! ## What this build cannot see
//!
//! Replication rules match on the logical path, and there is no mount here, so a
//! path rule cannot match an object: the pool's default policy applies to every
//! object in a `pool repair` run. The report says so rather than pretending a rule
//! was consulted.

use s3drive_catalog::federation::model::{LocationRow, ObjectRow};
use s3drive_rebalancer::MoveKind;
use s3drive_replication::{CopyStatus, RepairTask, status_of};

use super::command::RepairArgs;
use super::store::{Adapters, Store};
use super::{Context, Report, load_document, pool_of, shown, transfer};
use crate::error::{CliError, Outcome};

/// `pool repair <name>`.
pub(crate) fn run(
    context: &Context,
    args: &RepairArgs,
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
    let health = Store::health_map(&states);
    let candidates = store.candidates(&facts, &states)?;

    let selection: Vec<(&ObjectRow, &Vec<LocationRow>)> = match &args.object {
        Some(key) => facts
            .objects
            .iter()
            .filter(|(object, _)| &object.key == key)
            .map(|(object, locations)| (object, locations))
            .collect(),
        None => facts
            .objects
            .iter()
            .map(|(object, locations)| (object, locations))
            .collect(),
    };
    if let Some(key) = &args.object
        && selection.is_empty()
    {
        return Err(CliError::message(format!(
            "the pool catalog at {} holds no live object {key:?}",
            shown(store.path())
        )));
    }

    let mut text = format!(
        "pool:     {} ({} live object(s) checked)\ncatalog:  {}\n",
        store.config().name,
        selection.len(),
        shown(store.path())
    );
    text.push_str(
        "policy:   the pool's default replication policy: a command without a mount cannot match \
         a path rule\n",
    );

    let mut planned: Vec<RepairTask> = Vec::new();
    let mut broken = 0u64;
    for (object, locations) in &selection {
        let status = match status_of(object, locations, &health) {
            Ok(status) => status,
            Err(error) => {
                broken += 1;
                text.push_str(&format!(
                    "unreadable: {:?}: {error}; nothing was planned for it\n",
                    object.key
                ));
                continue;
            }
        };
        text.push_str(&describe(object, &status));
        match s3drive_replication::repair_tasks(
            object,
            locations,
            store.pool(),
            // no namespace index without a mount: no path rule can match
            None,
            &health,
            &candidates,
        ) {
            Ok(tasks) => planned.extend(tasks),
            Err(error) => {
                // a policy the pool cannot satisfy is not a failed move: it is an
                // object whose promise the current member set cannot keep
                broken += 1;
                text.push_str(&format!("cannot repair: {:?}: {error}\n", object.key));
            }
        }
    }

    if planned.is_empty() {
        text.push_str(if broken == 0 {
            "repairs:  none: every object holds the copies the policy promises\n"
        } else {
            "repairs:  no repair could be planned; the lines above say why\n"
        });
        let outcome = if broken == 0 {
            Outcome::DONE
        } else {
            Outcome::new(crate::EXIT_INCOMPLETE_STEPS)
        };
        return Ok(Report { text, outcome });
    }

    text.push_str(&format!("repairs:  {}\n", planned.len()));
    for task in &planned {
        text.push_str(&format!(
            "  {:?} {} from {} to {}{}\n",
            task.key,
            crate::cache::human_bytes(task.bytes),
            task.source,
            task.target,
            match &task.missing_member {
                Some(member) => format!(" (restores the copy lost on {member})"),
                None => String::new(),
            }
        ));
    }
    if args.dry_run {
        text.push_str(
            "note:     dry run: nothing was copied, and the members were not asked for a byte\n",
        );
        let outcome = if broken == 0 {
            Outcome::DONE
        } else {
            Outcome::new(crate::EXIT_INCOMPLETE_STEPS)
        };
        return Ok(Report { text, outcome });
    }

    let runtime = super::runtime()?;
    let requests = requests(&store, &facts, &planned)?;
    let report = runtime.block_on(transfer::run(
        &store,
        &requests,
        MoveKind::Replicate,
        transfer::Budget {
            max_moves: args
                .max_moves
                .unwrap_or(transfer::Budget::default().max_moves),
            max_bytes: args
                .max_bytes
                .unwrap_or(transfer::Budget::default().max_bytes),
        },
        &crate::print_flushed,
    ))?;
    text.push_str(&report.summary(MoveKind::Replicate));
    let outcome = if report.failed > 0 || broken > 0 {
        Outcome::new(crate::EXIT_INCOMPLETE_STEPS)
    } else {
        Outcome::DONE
    };
    Ok(Report { text, outcome })
}

/// One object's copy count, as a line.
fn describe(object: &ObjectRow, status: &CopyStatus) -> String {
    format!(
        "  {:<28} {} {}/{} cop{} present, {} verified\n",
        format!("{:?}", object.key),
        crate::cache::human_bytes(object.size),
        status.copies_present,
        status.copies_expected,
        if status.copies_expected == 1 {
            "y"
        } else {
            "ies"
        },
        status.copies_verified
    )
}

/// Each task as a move of one copy, with the source's own etag for the read.
///
/// # Errors
///
/// a task naming a member or a source copy the catalog does not hold.
fn requests(
    store: &Store,
    facts: &super::catalog::Facts,
    tasks: &[RepairTask],
) -> Result<Vec<s3drive_rebalancer::MoveRequest>, CliError> {
    let mut requests = Vec::with_capacity(tasks.len());
    for task in tasks {
        let Some((object, locations)) = facts
            .objects
            .iter()
            .find(|(object, _)| object.key == task.key)
        else {
            return Err(CliError::message(format!(
                "the repair plan names {:?}, which is no longer a live object",
                task.key
            )));
        };
        let source = locations
            .iter()
            .find(|location| location.member_id == task.source.as_str())
            .ok_or_else(|| {
                CliError::message(format!(
                    "the repair plan wants to copy {:?} from {}, and the catalog holds no copy \
                     there",
                    task.key, task.source
                ))
            })?;
        requests.push(super::rebalance::move_request(
            store,
            object,
            source,
            task.target.as_str(),
            task.bytes,
        )?);
    }
    Ok(requests)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    /// The line a person reads counts copies the way the promise reads: one copy is
    /// "1/1 copy", two are "1/2 copies".
    #[test]
    fn a_copy_count_reads_as_english() {
        let object = super::super::fixtures::object("a.bin", 1024, 2);
        let status = CopyStatus {
            copies_expected: 2,
            copies_present: 1,
            copies_verified: 0,
            copies_unreachable: 0,
            degraded: true,
        };
        let line = describe(&object, &status);
        assert!(line.contains("1/2 copies present"), "{line}");
        assert!(line.contains("\"a.bin\""), "{line}");

        let single = CopyStatus {
            copies_expected: 1,
            ..status
        };
        assert!(describe(&object, &single).contains("1/1 copy present"));
    }
}
