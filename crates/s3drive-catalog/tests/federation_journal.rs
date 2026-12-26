//! The intent journal through its public surface: an intent is written before the
//! bytes move, settled by exactly the edges the journal's transition table has, and read back
//! by a scan that must hand recovery everything that is still open — including a
//! row whose stamp is in the future.
//!
//! Everything here goes through [`s3drive_catalog::federation::journal`]: no
//! private helper is poked, so the tests describe the contract the store and the
//! recovery pass will actually use.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::{Path, PathBuf};

use rusqlite::{Connection, params};
use s3drive_catalog::federation::journal::{
    IntentDetail, IntentOutcome, JournalError, NewIntent, begin_intent, bump_attempts,
    finish_intent, open_intents, open_intents_for_key, set_intent_detail,
};
use s3drive_catalog::federation::{
    Checksum, JournalOp, JournalRow, JournalState, PoolCatalog, PoolMeta,
};
use s3drive_testkit::TestDir;

// ---------------------------------------------------------------------------
// fixtures: a catalog file, and the few calls every test repeats
// ---------------------------------------------------------------------------

/// A catalog file with the pool schema in it. The handle is dropped before the
/// test's own connection opens, so one connection owns the file at a time.
fn catalog(tag: &str) -> (TestDir, PathBuf) {
    let dir = TestDir::new(tag);
    let path = dir.join("catalog.db");
    drop(PoolCatalog::open(&path, PoolMeta::new("test-pool"), 1_000).unwrap());
    (dir, path)
}

fn open(path: &Path) -> Connection {
    let conn = Connection::open(path).unwrap();
    conn.busy_timeout(std::time::Duration::from_secs(5))
        .unwrap();
    conn
}

/// The shape a placement writes: a destination member and one exact key on it.
fn place_intent(key: &str) -> NewIntent {
    NewIntent::new(JournalOp::Place, key)
        .destination("aws")
        .destination_physical(format!("aws-phys/{key}"))
}

fn begin(conn: &mut Connection, intent: NewIntent, now_ms: u64) -> u64 {
    let tx = conn.transaction().unwrap();
    let seq = begin_intent(&tx, intent, now_ms).unwrap();
    tx.commit().unwrap();
    seq
}

fn finish(conn: &mut Connection, seq: u64, outcome: IntentOutcome, now_ms: u64) {
    let tx = conn.transaction().unwrap();
    finish_intent(&tx, seq, outcome, now_ms).unwrap();
    tx.commit().unwrap();
}

/// Put a row in `state` by walking edges the table does have, so a test about one
/// edge never depends on the edges it used to get there.
fn drive(conn: &mut Connection, seq: u64, state: JournalState) {
    match state {
        JournalState::Pending => {}
        JournalState::Applied => finish(conn, seq, IntentOutcome::Applied, 2_000),
        JournalState::Committed => {
            finish(conn, seq, IntentOutcome::Applied, 2_000);
            finish(conn, seq, IntentOutcome::Committed, 2_001);
        }
        JournalState::Failed => finish(conn, seq, IntentOutcome::Failed, 2_000),
        JournalState::Abandoned => finish(conn, seq, IntentOutcome::Abandoned, 2_000),
    }
}

fn stored_state(conn: &Connection, seq: u64) -> String {
    conn.query_row(
        "SELECT state FROM journal WHERE seq = ?1",
        params![i64::try_from(seq).unwrap()],
        |row| row.get(0),
    )
    .unwrap()
}

fn seqs(rows: &[JournalRow]) -> Vec<u64> {
    rows.iter().map(|row| row.seq).collect()
}

// ---------------------------------------------------------------------------
// the transition table
// ---------------------------------------------------------------------------

/// Every edge the transition table has, and every edge it does not have, asked
/// through `finish_intent` — the table *is* the behaviour, not a private helper.
#[test]
fn the_transition_table_is_exactly_the_table() {
    // (the state the row is in before the call, the outcome asked for, is it legal)
    let cases = [
        (JournalState::Pending, IntentOutcome::Applied, true),
        (JournalState::Pending, IntentOutcome::Committed, false),
        (JournalState::Pending, IntentOutcome::Failed, true),
        (JournalState::Pending, IntentOutcome::Abandoned, true),
        (JournalState::Applied, IntentOutcome::Applied, false),
        (JournalState::Applied, IntentOutcome::Committed, true),
        (JournalState::Applied, IntentOutcome::Failed, true),
        (JournalState::Applied, IntentOutcome::Abandoned, true),
        (JournalState::Committed, IntentOutcome::Applied, false),
        (JournalState::Committed, IntentOutcome::Committed, false),
        (JournalState::Committed, IntentOutcome::Failed, false),
        (JournalState::Committed, IntentOutcome::Abandoned, false),
        (JournalState::Failed, IntentOutcome::Applied, true),
        (JournalState::Failed, IntentOutcome::Committed, false),
        (JournalState::Failed, IntentOutcome::Failed, false),
        (JournalState::Failed, IntentOutcome::Abandoned, true),
        (JournalState::Abandoned, IntentOutcome::Applied, false),
        (JournalState::Abandoned, IntentOutcome::Committed, false),
        (JournalState::Abandoned, IntentOutcome::Failed, false),
        (JournalState::Abandoned, IntentOutcome::Abandoned, false),
    ];

    for (index, (from, outcome, legal)) in cases.iter().enumerate() {
        let (_dir, path) = catalog(&format!("journal-table-{index}"));
        let mut conn = open(&path);
        let seq = begin(&mut conn, place_intent("projects/a"), 1_000);
        drive(&mut conn, seq, *from);

        let tx = conn.transaction().unwrap();
        let answer = finish_intent(&tx, seq, *outcome, 5_000);
        if *legal {
            answer.unwrap();
            tx.commit().unwrap();
            assert_eq!(
                stored_state(&conn, seq),
                outcome.state().as_str(),
                "{from:?} -> {outcome:?} should have moved the row"
            );
        } else {
            match answer.unwrap_err() {
                JournalError::InvalidTransition {
                    seq: named,
                    from: seen,
                    to,
                } => {
                    assert_eq!(named, seq);
                    assert_eq!(
                        seen, *from,
                        "the refusal must name the state the row was in"
                    );
                    assert_eq!(
                        to,
                        outcome.state(),
                        "the refusal must name the state asked for"
                    );
                }
                other => panic!("{from:?} -> {outcome:?} must be refused, got {other}"),
            }
            tx.rollback().unwrap();
            // a refused edge leaves the row exactly where it was
            assert_eq!(stored_state(&conn, seq), from.as_str());
        }
    }
}

/// `detail` is written *after* the intent, because a streamed operation learns its
/// upload id only once the destination answered. The row has to take it while it is
/// open, and refuse it once it is settled: a detail behind a terminal row is a claim
/// nobody can act on.
#[test]
fn detail_is_written_after_the_intent_and_only_while_the_row_is_open() {
    let (_dir, path) = catalog("journal-detail");
    let mut conn = open(&path);
    let seq = begin(&mut conn, place_intent("projects/big.bin"), 1_000);

    let upload = IntentDetail {
        upload_id: Some("aws-u7".to_owned()),
        ..IntentDetail::default()
    };
    let tx = conn.transaction().unwrap();
    set_intent_detail(&tx, seq, &upload, 1_100).unwrap();
    tx.commit().unwrap();

    let row = open_intents_for_key(&conn, "projects/big.bin")
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(
        IntentDetail::of_row(&row)
            .unwrap()
            .unwrap()
            .upload_id
            .as_deref(),
        Some("aws-u7"),
        "a resume reads the upload it should adopt from here"
    );
    assert_eq!(
        row.touched_at_ms, 1_100,
        "writing detail is the writer saying it is still working on the row"
    );

    // a second write replaces the column: the newest upload is the one to adopt
    let replacement = IntentDetail {
        upload_id: Some("aws-u9".to_owned()),
        ..IntentDetail::default()
    };
    let tx = conn.transaction().unwrap();
    set_intent_detail(&tx, seq, &replacement, 1_200).unwrap();
    tx.commit().unwrap();
    let row = open_intents_for_key(&conn, "projects/big.bin")
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(
        IntentDetail::of_row(&row)
            .unwrap()
            .unwrap()
            .upload_id
            .as_deref(),
        Some("aws-u9")
    );

    // and a settled row takes no detail at all
    finish(&mut conn, seq, IntentOutcome::Abandoned, 1_300);
    let tx = conn.transaction().unwrap();
    let refused = set_intent_detail(&tx, seq, &upload, 1_400);
    assert!(
        matches!(
            refused,
            Err(JournalError::Settled {
                state: JournalState::Abandoned,
                ..
            })
        ),
        "a terminal row must not take detail, got {refused:?}"
    );
    // a row that is not there is named, not created
    let refused = set_intent_detail(&tx, seq + 1, &upload, 1_400);
    assert!(
        matches!(refused, Err(JournalError::UnknownIntent { .. })),
        "got {refused:?}"
    );
    tx.rollback().unwrap();
}

/// A terminal row is not work: the scan never gets one, and neither call will
/// touch it.
#[test]
fn a_settled_intent_is_never_handed_to_the_scan() {
    let (_dir, path) = catalog("journal-settled");
    let mut conn = open(&path);
    let open_one = begin(&mut conn, place_intent("projects/open"), 1_000);
    let applied_one = begin(&mut conn, place_intent("projects/applied"), 1_000);
    let committed_one = begin(&mut conn, place_intent("projects/committed"), 1_000);
    let failed_one = begin(&mut conn, place_intent("projects/failed"), 1_000);
    let abandoned_one = begin(&mut conn, place_intent("projects/abandoned"), 1_000);

    drive(&mut conn, applied_one, JournalState::Applied);
    drive(&mut conn, committed_one, JournalState::Committed);
    drive(&mut conn, failed_one, JournalState::Failed);
    drive(&mut conn, abandoned_one, JournalState::Abandoned);

    // a cutoff past every stamp: everything not terminal is stale now
    let found = open_intents(&conn, 10_000, 10_000).unwrap();
    assert_eq!(
        seqs(&found),
        vec![open_one, applied_one, failed_one],
        "committed and abandoned rows belong to nobody's to-do list"
    );
    assert!(found.iter().all(|row| !row.state.is_terminal()));
}

// ---------------------------------------------------------------------------
// what the scan considers stale
// ---------------------------------------------------------------------------

/// A clock that ran ahead and came back leaves rows stamped in the future. The
/// old rule ("older than the cutoff") never sees them, for as long as the skew
/// lasts — the fs journal in `s3drive-metadata` had exactly this hole.
#[test]
fn a_row_stamped_in_the_future_is_stale_too() {
    let (_dir, path) = catalog("journal-future");
    let mut conn = open(&path);
    let skewed = begin(&mut conn, place_intent("projects/skewed"), 900_000);
    let live = begin(&mut conn, place_intent("projects/live"), 9_000);

    let found = open_intents(&conn, 0, 10_000).unwrap();
    assert_eq!(
        seqs(&found),
        vec![skewed],
        "a stamp later than now is nobody's live work on this clock"
    );
    assert!(
        !found.iter().any(|row| row.seq == live),
        "a row touched inside the window is a live writer's, not a recovery case"
    );
}

/// The cutoff is a lower bound, `now` an upper one, and both are strict.
#[test]
fn the_window_has_two_bounds_and_the_scan_is_ordered() {
    let (_dir, path) = catalog("journal-window");
    let mut conn = open(&path);
    let old = begin(&mut conn, place_intent("projects/old"), 1_000);
    let at_cutoff = begin(&mut conn, place_intent("projects/at-cutoff"), 5_000);
    let inside = begin(&mut conn, place_intent("projects/inside"), 9_000);

    // now 10_000, cutoff 5_000: 9_000 is in flight, 5_000 is exactly at the edge
    let found = open_intents(&conn, 5_000, 10_000).unwrap();
    assert_eq!(seqs(&found), vec![old]);
    assert!(
        !found
            .iter()
            .any(|row| row.seq == at_cutoff || row.seq == inside),
        "the comparison is strict and the upper bound is real"
    );

    // widen the window and what is left comes back oldest first
    let found = open_intents(&conn, 10_000, 10_000).unwrap();
    assert_eq!(seqs(&found), vec![old, at_cutoff, inside]);
}

// ---------------------------------------------------------------------------
// what an intent must carry
// ---------------------------------------------------------------------------

/// `dst_physical` at intent time is what stops recovery from recomputing a
/// physical key from an object key that changed under it. `delete` has nowhere to
/// place anything, so it does not need one.
#[test]
fn a_destination_physical_key_is_required_where_recovery_asks_for_it() {
    for op in [JournalOp::Place, JournalOp::Move, JournalOp::Replicate] {
        let (_dir, path) = catalog(&format!("journal-needs-physical-{}", op.as_str()));
        let mut conn = open(&path);
        // every other field the op could want is filled in; only the one recovery
        // queries the member with is missing
        let intent = NewIntent::new(op, "projects/a")
            .source("aws")
            .source_physical("aws-phys/a")
            .destination("r2")
            .expecting(7)
            .sized(4_096);
        let refused = {
            let tx = conn.transaction().unwrap();
            let refused = begin_intent(&tx, intent, 1_000).unwrap_err();
            tx.rollback().unwrap();
            refused
        };
        match refused {
            JournalError::MissingField {
                op: named,
                field,
                key,
            } => {
                assert_eq!(named, op.as_str());
                assert_eq!(field, "destination physical key");
                assert_eq!(key, "\"projects/a\"");
            }
            other => panic!("{op:?} without a destination physical key must be refused: {other}"),
        }
        assert!(
            open_intents_for_key(&conn, "projects/a")
                .unwrap()
                .is_empty(),
            "a refused intent must leave no row behind"
        );
    }

    // a delete names no destination and is accepted
    let (_dir, path) = catalog("journal-delete-no-physical");
    let mut conn = open(&path);
    let seq = begin(
        &mut conn,
        NewIntent::new(JournalOp::Delete, "projects/a").source("aws"),
        1_000,
    );
    let rows = open_intents_for_key(&conn, "projects/a").unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].seq, seq);
    assert_eq!(rows[0].dst_physical, None);
    assert_eq!(rows[0].src_member.as_deref(), Some("aws"));
}

/// Everything recovery queries a member with, in one row, read back field by
/// field: a dropped column here is a crash window nobody can close.
#[test]
fn a_move_intent_keeps_every_field_recovery_queries_with() {
    let (_dir, path) = catalog("journal-move");
    let mut conn = open(&path);
    let intent = NewIntent::new(JournalOp::Move, "projects/a")
        .source("aws")
        .source_physical("aws-phys/a")
        .destination("r2")
        .destination_physical("r2-phys/a")
        .expecting(7)
        .sized(4_096)
        .with_checksum(Checksum::parse("sha256:deadbeef").unwrap());
    let seq = begin(&mut conn, intent, 1_000);

    let row = open_intents_for_key(&conn, "projects/a").unwrap().remove(0);
    assert_eq!(row.seq, seq);
    assert_eq!(row.op, JournalOp::Move);
    assert_eq!(row.object_key, "projects/a");
    assert_eq!(row.src_member.as_deref(), Some("aws"));
    assert_eq!(row.dst_member.as_deref(), Some("r2"));
    assert_eq!(row.src_physical.as_deref(), Some("aws-phys/a"));
    assert_eq!(row.dst_physical.as_deref(), Some("r2-phys/a"));
    assert_eq!(row.expected_version, Some(7));
    assert_eq!(row.bytes, Some(4_096));
    assert_eq!(
        row.checksum.map(|checksum| checksum.to_string()).as_deref(),
        Some("sha256:deadbeef")
    );
    assert_eq!(row.state, JournalState::Pending);
    assert_eq!(row.attempts, 0);
    assert_eq!(row.created_at_ms, 1_000);
    assert_eq!(row.touched_at_ms, 1_000);
    assert_eq!(row.detail, None);
}

// ---------------------------------------------------------------------------
// two intents, one key
// ---------------------------------------------------------------------------

/// The journal records, it does not police: a second intent for a key that
/// already has one in flight lands too, and both are visible so the *store* can
/// refuse the second placement.
#[test]
fn two_intents_for_one_key_both_land_and_both_are_visible() {
    let (_dir, path) = catalog("journal-duplicate");
    let mut conn = open(&path);
    let first = begin(&mut conn, place_intent("projects/a"), 1_000);
    let second = begin(&mut conn, place_intent("projects/a"), 1_001);

    assert_eq!(
        seqs(&open_intents_for_key(&conn, "projects/a").unwrap()),
        vec![first, second],
        "the journal's job is to make the collision visible, not to decide it"
    );

    // once one settles it leaves the list and the other still shows
    finish(&mut conn, first, IntentOutcome::Abandoned, 2_000);
    assert_eq!(
        seqs(&open_intents_for_key(&conn, "projects/a").unwrap()),
        vec![second]
    );
    // a key nobody is working on answers nothing
    assert!(
        open_intents_for_key(&conn, "projects/b")
            .unwrap()
            .is_empty()
    );
}

/// A seq is never reused, not even across a restart: it is what "a record past
/// this watermark" means.
#[test]
fn the_seq_keeps_counting_across_a_reopen() {
    let (_dir, path) = catalog("journal-seq");
    let first = {
        let mut conn = open(&path);
        let seq = begin(&mut conn, place_intent("projects/a"), 1_000);
        drive(&mut conn, seq, JournalState::Committed);
        seq
    };
    let second = {
        let mut conn = open(&path);
        begin(&mut conn, place_intent("projects/b"), 2_000)
    };
    assert!(
        second > first,
        "a restart must not hand out a seq that is already written down: {second} <= {first}"
    );
}

// ---------------------------------------------------------------------------
// the detail column
// ---------------------------------------------------------------------------

/// The decision travels with the row, and a detail this build cannot read is a
/// typed refusal — never a panic, and never a reason to stop reading the row.
#[test]
fn the_detail_column_carries_the_decision_and_refuses_what_it_cannot_read() {
    let (_dir, path) = catalog("journal-detail");
    let mut conn = open(&path);
    let detail = IntentDetail {
        rule: Some("rule:0".to_owned()),
        strategy: Some("affinity".to_owned()),
        candidates: Some(4),
        considered: Some(9),
        copies: Some(2),
        failure_domain: Some("provider:aws".to_owned()),
        checksum: Some("sha256:abc123".to_owned()),
        upload_id: Some("fed1:aws:raw".to_owned()),
        error: None,
        epoch: Some(3),
    };
    let seq = begin(
        &mut conn,
        place_intent("projects/a").with_detail(detail.clone()),
        1_000,
    );

    let row = open_intents_for_key(&conn, "projects/a").unwrap().remove(0);
    assert_eq!(IntentDetail::of_row(&row).unwrap(), Some(detail));
    assert!(
        row.detail.as_deref().unwrap().contains("affinity"),
        "the column must be readable by a human too: {:?}",
        row.detail
    );

    // somebody corrupted the column: the row still decodes, the detail does not,
    // so recovery can report the intent and refuse to trust its story
    conn.execute(
        "UPDATE journal SET detail = '{ not json' WHERE seq = ?1",
        params![i64::try_from(seq).unwrap()],
    )
    .unwrap();
    let row = open_intents_for_key(&conn, "projects/a").unwrap().remove(0);
    assert_eq!(row.seq, seq);
    match IntentDetail::of_row(&row).unwrap_err() {
        JournalError::MalformedDetail { seq: named, .. } => assert_eq!(named, seq),
        other => panic!("a corrupt detail must be named, got {other}"),
    }

    // and an empty column is not a malformed one
    conn.execute(
        "UPDATE journal SET detail = NULL WHERE seq = ?1",
        params![i64::try_from(seq).unwrap()],
    )
    .unwrap();
    let row = open_intents_for_key(&conn, "projects/a").unwrap().remove(0);
    assert_eq!(IntentDetail::of_row(&row).unwrap(), None);
}

// ---------------------------------------------------------------------------
// the scan's own bookkeeping
// ---------------------------------------------------------------------------

/// `attempts` is the only signal of "recovery looked and it is still open", so it
/// has to survive the connection it was written on.
#[test]
fn an_attempt_bump_is_durable_across_a_reopen() {
    let (_dir, path) = catalog("journal-attempts");
    {
        let mut conn = open(&path);
        let seq = begin(&mut conn, place_intent("projects/a"), 1_000);
        for bump_at in [2_000, 3_000] {
            let tx = conn.transaction().unwrap();
            bump_attempts(&tx, seq, bump_at).unwrap();
            tx.commit().unwrap();
        }
    }

    // WAL: what the closed connection committed is what the next one reads
    let conn = open(&path);
    let rows = open_intents_for_key(&conn, "projects/a").unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].attempts, 2);
    assert_eq!(rows[0].touched_at_ms, 3_000);
}

/// Bumping a settled row is refused with both halves named, not silently applied.
#[test]
fn the_scan_does_not_bump_a_settled_intent() {
    let (_dir, path) = catalog("journal-bump-settled");
    let mut conn = open(&path);
    let seq = begin(&mut conn, place_intent("projects/a"), 1_000);
    drive(&mut conn, seq, JournalState::Committed);

    let tx = conn.transaction().unwrap();
    match bump_attempts(&tx, seq, 9_000).unwrap_err() {
        JournalError::Settled { seq: named, state } => {
            assert_eq!(named, seq);
            assert_eq!(state, JournalState::Committed);
        }
        other => panic!("bumping a committed row must be refused, got {other}"),
    }
    tx.rollback().unwrap();
}

/// A seq that is not there is named as such, by both calls.
#[test]
fn a_row_that_is_not_there_is_named() {
    let (_dir, path) = catalog("journal-unknown");
    let mut conn = open(&path);
    let tx = conn.transaction().unwrap();
    match finish_intent(&tx, 42, IntentOutcome::Applied, 1_000).unwrap_err() {
        JournalError::UnknownIntent { seq } => assert_eq!(seq, 42),
        other => panic!("finishing a missing row: {other}"),
    }
    match bump_attempts(&tx, 42, 1_000).unwrap_err() {
        JournalError::UnknownIntent { seq } => assert_eq!(seq, 42),
        other => panic!("bumping a missing row: {other}"),
    }
    tx.rollback().unwrap();
}
