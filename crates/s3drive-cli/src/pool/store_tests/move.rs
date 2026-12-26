//! The verbs that carry bytes: `rebalance` evens the pool out, `repair` puts a lost
//! copy back. Both run over the fake fleet the harness builds.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use s3drive_catalog::federation::JournalOp;
use s3drive_catalog::federation::journal::{NewIntent, begin_intent};

use super::World;
use crate::pool::command::{PoolCommand, RebalanceArgs, RepairArgs};

fn rebalance(dry_run: bool) -> PoolCommand {
    PoolCommand::Rebalance(RebalanceArgs {
        name: "prod".to_owned(),
        dry_run,
        resume: false,
        max_bytes: None,
        max_moves: None,
    })
}

// ---------------------------------------------------------------------------
// rebalance
// ---------------------------------------------------------------------------

/// A dry run reads, plans and writes nothing: not a byte on a member, not a row in
/// the catalog.
#[test]
fn a_dry_run_plans_and_writes_nothing() {
    let world = World::new("rebalance-dry");
    world.seed("a.bin", b"aaaaa", &["aws"], 1);
    world.seed("b.bin", b"bbbbb", &["aws"], 1);
    let before = world.snapshot();
    let requests = world.fleet.total_requests();
    let writes = world.fleet.total_bytes_in();

    let report = world.run(rebalance(true)).unwrap();

    assert_eq!(report.outcome.code(), 0);
    assert!(report.text.contains("dry run"), "{}", report.text);
    assert!(report.text.contains("moves:"), "{}", report.text);
    assert_eq!(world.snapshot(), before, "the catalog did not move");
    assert_eq!(world.fleet.total_bytes_in(), writes, "no byte was written");
    assert_eq!(
        world.fleet.total_requests(),
        requests,
        "a dry run does not even call a member"
    );
}

/// A plan's drops are executed, not only printed: a redundant copy on an over-full
/// member goes under the same throttle as a move and costs a request, not a byte.
#[test]
fn a_rebalance_drop_executes_and_frees_the_copy() {
    let world = World::new("rebalance-drop");
    // a.bin has two copies, one promised; aws is over-full, so its copy is the
    // redundant one the plan prefers to delete instead of moving x.bin or y.bin
    world.seed("a.bin", b"aaaaa", &["aws", "r2"], 1);
    world.seed("x.bin", b"xxxxx", &["aws"], 1);
    world.seed("y.bin", b"yyyyy", &["aws"], 1);
    let requests = world.fleet.total_requests();

    let report = world.run(rebalance(false)).unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    assert!(
        report.text.contains("1 drop(s) attempted: 1 done"),
        "{}",
        report.text
    );
    assert!(
        report.text.contains("bytes freed 5 B, 1 request(s)"),
        "{}",
        report.text
    );
    assert!(
        !report.text.contains("not executed"),
        "the drop is no longer only planned: {}",
        report.text
    );

    assert_eq!(
        world.snapshot(),
        vec![
            ("a.bin".to_owned(), vec!["r2".to_owned()]),
            ("x.bin".to_owned(), vec!["aws".to_owned()]),
            ("y.bin".to_owned(), vec!["aws".to_owned()]),
        ],
        "the redundant copy is gone and the promised one stays"
    );
    assert!(
        world.fleet.member("aws").object("a.bin").is_none(),
        "the member deleted the copy"
    );
    assert!(
        world.fleet.member("r2").object("a.bin").is_some(),
        "the remaining copy is untouched"
    );
    assert_eq!(
        world.fleet.total_requests() - requests,
        1,
        "a drop is one delete request, no read and no write"
    );
}

/// A dry run still plans drops and deletes nothing.
#[test]
fn a_dry_run_plans_drops_and_deletes_nothing() {
    let world = World::new("rebalance-drop-dry");
    world.seed("a.bin", b"aaaaa", &["aws", "r2"], 1);
    world.seed("x.bin", b"xxxxx", &["aws"], 1);
    world.seed("y.bin", b"yyyyy", &["aws"], 1);
    let before = world.snapshot();
    let requests = world.fleet.total_requests();

    let report = world.run(rebalance(true)).unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    assert!(report.text.contains("would go"), "{}", report.text);
    assert!(report.text.contains("dry run"), "{}", report.text);
    assert_eq!(world.snapshot(), before, "the catalog did not move");
    assert_eq!(
        world.fleet.total_requests(),
        requests,
        "a dry run does not call a member"
    );
}

/// Drops cost requests, not bytes: a zero byte budget still lets the drop run.
#[test]
fn a_drop_runs_even_when_the_byte_budget_is_zero() {
    let world = World::new("rebalance-drop-budget");
    world.seed("a.bin", b"aaaaa", &["aws", "r2"], 1);
    world.seed("x.bin", b"xxxxx", &["aws"], 1);
    world.seed("y.bin", b"yyyyy", &["aws"], 1);

    let report = world
        .run(PoolCommand::Rebalance(RebalanceArgs {
            name: "prod".to_owned(),
            dry_run: false,
            resume: false,
            max_bytes: Some(0),
            max_moves: None,
        }))
        .unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    assert!(
        report.text.contains("1 drop(s) attempted: 1 done"),
        "{}",
        report.text
    );
    assert_eq!(
        world.snapshot(),
        vec![
            ("a.bin".to_owned(), vec!["r2".to_owned()]),
            ("x.bin".to_owned(), vec!["aws".to_owned()]),
            ("y.bin".to_owned(), vec!["aws".to_owned()]),
        ]
    );
}

/// The plan runs against the fleet and the catalog ends balanced: two equal objects
/// on one member become one each, through a move the mover journalled and verified.
#[test]
fn a_plan_executes_against_the_fleet_and_the_catalog_ends_balanced() {
    let world = World::new("rebalance-run");
    world.seed("a.bin", b"aaaaa", &["aws"], 1);
    world.seed("b.bin", b"bbbbb", &["aws"], 1);

    let report = world.run(rebalance(false)).unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    assert!(
        report.text.contains("1 move(s) attempted: 1 done"),
        "{}",
        report.text
    );
    assert!(report.text.contains("summary:"), "{}", report.text);
    assert!(
        report.text.contains("no member degraded"),
        "{}",
        report.text
    );

    let held = world.snapshot();
    assert_eq!(
        held,
        vec![
            ("a.bin".to_owned(), vec!["r2".to_owned()]),
            ("b.bin".to_owned(), vec!["aws".to_owned()]),
        ],
        "one object crossed, the other stayed: the pool is even"
    );
    assert!(
        world.fleet.member("r2").object("a.bin").is_some(),
        "the bytes are on the destination"
    );
    assert!(
        world.fleet.member("aws").object("a.bin").is_none(),
        "and gone from the source"
    );
}

/// `--resume` continues the journal instead of planning: a move an earlier run left
/// open is picked up with its own ends, size and version.
#[test]
fn a_resumed_run_takes_the_journals_open_moves() {
    let world = World::new("rebalance-resume");
    world.seed("a.bin", b"aaaaa", &["aws"], 1);
    // the row an interrupted run would have left: intent first, bytes second
    {
        let intent = NewIntent {
            op: JournalOp::Move,
            object_key: "a.bin".to_owned(),
            src_member: Some("aws".to_owned()),
            dst_member: Some("r2".to_owned()),
            src_physical: Some("a.bin".to_owned()),
            dst_physical: Some("a.bin".to_owned()),
            expected_version: Some(1),
            bytes: Some(5),
            checksum: None,
            detail: None,
        };
        let mut catalog = world.catalog();
        catalog
            .write(|tx| begin_intent(tx, intent, super::NOW))
            .unwrap();
    }

    let report = world
        .run(PoolCommand::Rebalance(RebalanceArgs {
            name: "prod".to_owned(),
            dry_run: true,
            resume: true,
            max_bytes: None,
            max_moves: None,
        }))
        .unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    assert!(
        report.text.contains("1 open move(s) in the journal"),
        "{}",
        report.text
    );
    assert!(report.text.contains("5 B"), "{}", report.text);
}

/// A resume whose object is no longer live says so instead of inventing a copy.
#[test]
fn a_resume_skips_a_row_whose_object_is_gone() {
    let world = World::new("rebalance-resume-gone");
    {
        let intent = NewIntent::new(JournalOp::Move, "vanished.bin")
            .source("aws")
            .source_physical("vanished.bin")
            .destination("r2")
            .destination_physical("vanished.bin");
        let mut catalog = world.catalog();
        catalog
            .write(|tx| begin_intent(tx, intent, super::NOW))
            .unwrap();
    }

    let report = world
        .run(PoolCommand::Rebalance(RebalanceArgs {
            name: "prod".to_owned(),
            dry_run: true,
            resume: true,
            max_bytes: None,
            max_moves: None,
        }))
        .unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    assert!(report.text.contains("0 open move(s)"), "{}", report.text);
}

// ---------------------------------------------------------------------------
// repair
// ---------------------------------------------------------------------------

/// An object that lost a copy gets it back in another failure domain, and the
/// source copy stays: a repair adds a copy, it does not move one.
#[test]
fn repair_creates_a_second_copy_in_a_different_domain() {
    let world = World::new("repair");
    world.seed("a.bin", b"aaaaa", &["aws"], 2);

    let report = world
        .run(PoolCommand::Repair(RepairArgs {
            name: "prod".to_owned(),
            dry_run: false,
            object: None,
            max_bytes: None,
            max_moves: None,
        }))
        .unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    assert!(
        report.text.contains("\"a.bin\" 5 B from aws to r2"),
        "{}",
        report.text
    );
    assert!(
        report.text.contains("1 copy(s) attempted: 1 done"),
        "{}",
        report.text
    );

    assert_eq!(
        world.snapshot(),
        vec![("a.bin".to_owned(), vec!["aws".to_owned(), "r2".to_owned()])],
        "both copies are in the catalog"
    );
    assert!(
        world.fleet.member("r2").object("a.bin").is_some(),
        "the second copy is a real object on the other domain"
    );
    assert!(
        world.fleet.member("aws").object("a.bin").is_some(),
        "a repair never deletes the source"
    );
}

/// A repair that is only inspected writes nothing and says what it would do.
#[test]
fn a_repair_dry_run_writes_nothing() {
    let world = World::new("repair-dry");
    world.seed("a.bin", b"aaaaa", &["aws"], 2);
    let before = world.snapshot();

    let report = world
        .run(PoolCommand::Repair(RepairArgs {
            name: "prod".to_owned(),
            dry_run: true,
            object: Some("a.bin".to_owned()),
            max_bytes: None,
            max_moves: None,
        }))
        .unwrap();
    assert_eq!(report.outcome.code(), 0, "{}", report.text);
    assert!(report.text.contains("dry run"), "{}", report.text);
    assert_eq!(world.snapshot(), before);
    assert!(world.fleet.member("r2").object("a.bin").is_none());
}
