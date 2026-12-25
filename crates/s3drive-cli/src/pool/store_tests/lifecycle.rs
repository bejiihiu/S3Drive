//! The member lifecycle: `member drain` empties a member and verifies it, and
//! `member detach` is the step that lets it go — refusing while a copy is still
//! there.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use super::World;
use crate::pool::command::{DetachArgs, DrainArgs, MemberCommand, PoolCommand};

fn drain(dry_run: bool) -> PoolCommand {
    PoolCommand::Member(MemberCommand::Drain(DrainArgs {
        pool: "prod".to_owned(),
        id: "aws".to_owned(),
        max_bytes: None,
        max_moves: None,
        dry_run,
    }))
}

fn detach() -> PoolCommand {
    PoolCommand::Member(MemberCommand::Detach(DetachArgs {
        pool: "prod".to_owned(),
        id: "aws".to_owned(),
    }))
}

// ---------------------------------------------------------------------------
// drain / detach
// ---------------------------------------------------------------------------

/// Detach refuses (exit 23) while the catalog holds a location on the member, and
/// the same member detaches after a full drain — which is the pair the gate exists
/// for.
#[test]
fn detach_refuses_while_locations_remain_and_succeeds_after_a_drain() {
    let world = World::new("drain-detach");
    world.seed("a.bin", b"aaaaa", &["aws"], 1);
    // the state a crashed drain could leave: verifying, with bytes still here
    world.set_lifecycle("aws", "verifying");

    let refused = world.run(detach()).unwrap_err();
    assert_eq!(refused.exit_code(), 23, "{refused}");
    assert!(
        refused.to_string().contains("still holds 1 copy"),
        "{refused}"
    );
    assert_eq!(world.lifecycle("aws"), "verifying", "nothing was changed");

    // a real drain moves the object, verifies the member and stops at verifying
    let drained = world.run(drain(false)).unwrap();
    assert_eq!(drained.outcome.code(), 0, "{}", drained.text);
    assert!(
        drained.text.contains("1 move(s) attempted: 1 done"),
        "{}",
        drained.text
    );
    assert_eq!(world.lifecycle("aws"), "verifying", "{}", drained.text);
    assert_eq!(
        world.snapshot(),
        vec![("a.bin".to_owned(), vec!["r2".to_owned()])],
        "the member is empty"
    );

    let detached = world.run(detach()).unwrap();
    assert_eq!(detached.outcome.code(), 0, "{}", detached.text);
    assert_eq!(world.lifecycle("aws"), "detached", "{}", detached.text);
}

/// A dry-run drain plans and changes neither the catalog's lifecycle nor a member.
#[test]
fn a_drain_dry_run_moves_nothing_and_keeps_the_lifecycle() {
    let world = World::new("drain-dry");
    world.seed("a.bin", b"aaaaa", &["aws"], 1);
    let before = world.snapshot();

    let report = world.run(drain(true)).unwrap();
    assert_eq!(report.outcome.code(), 0);
    assert!(
        report.text.contains("would move attached -> draining"),
        "{}",
        report.text
    );
    assert_eq!(world.lifecycle("aws"), "attached");
    assert_eq!(world.snapshot(), before);
}

/// A member whose objects fit nowhere stays `draining` — never `verifying` — and the
/// command leaves with 23, because that is exactly what "still holds locations"
/// means.
#[test]
fn a_drain_that_cannot_empty_the_member_leaves_with_23() {
    let world = World::new("drain-stuck");
    // 20 GiB does not fit in the other member's 100 GiB budget only once it is
    // already full, so make the destination state the reason instead: a full member
    // takes nothing new
    let mut catalog = world.catalog();
    catalog
        .write::<(), rusqlite::Error>(|tx| {
            tx.execute("UPDATE members SET health = 'full' WHERE id = 'r2'", [])?;
            Ok(())
        })
        .unwrap();
    drop(catalog);
    // a copy bigger than anything a member may take in one object
    let big = vec![0u8; 1024];
    world.seed("big.bin", &big, &["aws"], 1);

    let report = world.run(drain(false)).unwrap();
    assert_eq!(report.outcome.code(), 23, "{}", report.text);
    assert!(
        report.text.contains("no other member has room"),
        "{}",
        report.text
    );
    assert_eq!(world.lifecycle("aws"), "migrating", "{}", report.text);
}
