//! Piece journal through its public surface: `begin_piece_intent`,
//! `finish_piece_intent`, `open_piece_intents`, the transition table, the
//! future-stamp rule, attempts/detail, and the rule that a piece commit never
//! moves the control-journal watermark (`pool_state.seq`).

#![allow(clippy::unwrap_used, clippy::expect_used)]

use rusqlite::{Connection, params};
use s3drive_catalog::pool::journal::{
    IntentOutcome, JournalError, NewPieceIntent, PieceIntentDetail, begin_piece_intent,
    bump_piece_intent_attempts, bump_seq, finish_piece_intent, open_piece_intents,
    open_piece_intents_for_chunk, piece_intent_at, set_piece_intent_detail,
};
use s3drive_catalog::pool::model::{Checksum, ChunkId, PieceIntentState, PieceOp};
use s3drive_catalog::pool::{PoolCatalog, PoolMeta};
use s3drive_testkit::TestDir;

const NOW: u64 = 1_700_000_000_000;
const CHUNK_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const CHUNK_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

struct Fixture {
    catalog: PoolCatalog,
    _dir: TestDir,
}

impl Fixture {
    fn new(tag: &str) -> Self {
        let dir = TestDir::new(tag);
        let path = dir.join("catalog.db");
        let catalog = PoolCatalog::open(&path, PoolMeta::new("pool"), NOW).unwrap();
        let db = Connection::open(&path).unwrap();
        db.execute(
            "INSERT INTO members(id, provider, endpoint, region, bucket, prefix, mode, weight,
                 capacity_limit, failure_domain, health, lifecycle, health_at_ms, added_at_ms,
                 detached_at_ms)
             VALUES ('aws', 's3', 'https://s3.example', 'eu-west-1', 'pool', 'data', 'managed',
                 1, NULL, 'provider:aws', 'healthy', 'attached', NULL, 10, NULL)",
            [],
        )
        .unwrap();
        Self { catalog, _dir: dir }
    }
}

fn chunk(text: &str) -> ChunkId {
    ChunkId::parse(text).unwrap()
}

fn checksum() -> Checksum {
    Checksum::parse("sha256:AAAA").unwrap()
}

fn write_piece(chunk_id: &str) -> NewPieceIntent {
    NewPieceIntent::new(PieceOp::WritePiece, chunk(chunk_id), 0, 512, checksum())
        .destination("aws")
        .destination_physical("s3drive/chunks/r/aa/x")
}

fn move_piece(chunk_id: &str) -> NewPieceIntent {
    NewPieceIntent::new(PieceOp::MovePiece, chunk(chunk_id), 2, 256, checksum())
        .source("aws")
        .source_physical("s3drive/chunks/e/aa/x/2")
        .source_etag("\"e1\"")
        .destination("r2")
        .destination_physical("s3drive/chunks/e/aa/y/2")
}

fn delete_piece(chunk_id: &str) -> NewPieceIntent {
    NewPieceIntent::new(PieceOp::DeletePiece, chunk(chunk_id), 0, 512, checksum())
        .source("aws")
        .source_physical("s3drive/chunks/r/aa/x")
        .source_etag("\"e1\"")
}

fn begin(catalog: &mut PoolCatalog, intent: NewPieceIntent, now_ms: u64) -> u64 {
    catalog
        .write_immediate(|tx| begin_piece_intent(tx, intent.clone(), now_ms))
        .unwrap()
}

fn seq_of(catalog: &PoolCatalog) -> u64 {
    catalog.seq().unwrap()
}

#[test]
fn piece_intents_leave_the_journal_watermark_alone() {
    let mut f = Fixture::new("pool-journal-seq");
    assert_eq!(seq_of(&f.catalog), 0);

    let seq = begin(&mut f.catalog, write_piece(CHUNK_A), NOW);
    assert_eq!(seq_of(&f.catalog), 0, "writing the intent is not a commit");

    f.catalog
        .write_immediate(|tx| finish_piece_intent(tx, seq, IntentOutcome::Applied, NOW + 5))
        .unwrap();
    assert_eq!(
        seq_of(&f.catalog),
        0,
        "the member accepting bytes is not the catalog commit"
    );

    f.catalog
        .write_immediate(|tx| finish_piece_intent(tx, seq, IntentOutcome::Committed, NOW + 10))
        .unwrap();
    assert_eq!(
        seq_of(&f.catalog),
        0,
        "the watermark is the control-journal seq: one bump per file commit, never per piece"
    );

    let second = begin(&mut f.catalog, write_piece(CHUNK_B), NOW);
    f.catalog
        .write_immediate(|tx| {
            finish_piece_intent(tx, second, IntentOutcome::Applied, NOW + 1)?;
            finish_piece_intent(tx, second, IntentOutcome::Committed, NOW + 2)
        })
        .unwrap();
    assert_eq!(seq_of(&f.catalog), 0);

    // and the explicit bump used by a caller writing a control-journal record
    f.catalog
        .write_immediate(|tx| bump_seq(tx, NOW + 20))
        .unwrap();
    assert_eq!(seq_of(&f.catalog), 1);
}

#[test]
fn begin_round_trips_every_field_and_defaults_attempts_to_zero() {
    let mut f = Fixture::new("pool-journal-begin");
    let detail = PieceIntentDetail {
        rule: Some("default".to_owned()),
        strategy: Some("balanced".to_owned()),
        candidates: Some(3),
        considered: Some(5),
        failure_domain: Some("provider:aws".to_owned()),
        checksum: Some("sha256:AAAA".to_owned()),
        error: None,
        epoch: Some(7),
        note: Some("first try".to_owned()),
    };
    let intent = move_piece(CHUNK_A).with_detail(detail.clone());
    let seq = begin(&mut f.catalog, intent, NOW);

    let row = f
        .catalog
        .read(|conn| piece_intent_at(conn, seq))
        .unwrap()
        .expect("the row exists");
    assert_eq!(row.seq, seq);
    assert_eq!(row.op, PieceOp::MovePiece);
    assert_eq!(row.chunk_id.as_str(), CHUNK_A);
    assert_eq!(row.piece_index, 2);
    assert_eq!(row.src_member.as_deref(), Some("aws"));
    assert_eq!(row.src_physical.as_deref(), Some("s3drive/chunks/e/aa/x/2"));
    assert_eq!(row.src_etag.as_deref(), Some("\"e1\""));
    assert_eq!(row.dst_member.as_deref(), Some("r2"));
    assert_eq!(row.dst_physical.as_deref(), Some("s3drive/chunks/e/aa/y/2"));
    assert_eq!(row.bytes, 256);
    assert_eq!(row.checksum.to_string(), "sha256:AAAA");
    assert_eq!(row.state, PieceIntentState::Pending);
    assert_eq!(row.attempts, 0);
    assert_eq!(row.created_at_ms, NOW);
    assert_eq!(row.touched_at_ms, NOW);
    assert_eq!(PieceIntentDetail::of_row(&row).unwrap(), Some(detail));

    // a delete intent carries only the source side
    let deletion = begin(&mut f.catalog, delete_piece(CHUNK_B), NOW);
    let row = f
        .catalog
        .read(|conn| piece_intent_at(conn, deletion))
        .unwrap()
        .unwrap();
    assert_eq!(row.op, PieceOp::DeletePiece);
    assert_eq!(row.dst_member, None);
    assert_eq!(row.dst_physical, None);
    assert_eq!(row.detail, None);
    assert_eq!(row.src_etag.as_deref(), Some("\"e1\""));
}

#[test]
fn the_transition_table_allows_only_its_edges() {
    let mut f = Fixture::new("pool-journal-transitions");
    let seq = begin(&mut f.catalog, write_piece(CHUNK_A), NOW);

    // pending -> committed is deliberately absent: applied is what the member
    // write records, and committing skips the intermediate state silently
    let refused = f
        .catalog
        .write_immediate(|tx| finish_piece_intent(tx, seq, IntentOutcome::Committed, NOW + 1))
        .unwrap_err();
    match refused {
        JournalError::InvalidTransition { seq: got, from, to } => {
            assert_eq!(got, seq);
            assert_eq!(from, PieceIntentState::Pending);
            assert_eq!(to, PieceIntentState::Committed);
        }
        other => panic!("expected InvalidTransition, got {other:?}"),
    }

    f.catalog
        .write_immediate(|tx| finish_piece_intent(tx, seq, IntentOutcome::Applied, NOW + 2))
        .unwrap();
    // failed -> applied is the edge that keeps an error from being a trap
    f.catalog
        .write_immediate(|tx| finish_piece_intent(tx, seq, IntentOutcome::Failed, NOW + 3))
        .unwrap();
    assert_eq!(
        f.catalog
            .read(|conn| piece_intent_at(conn, seq))
            .unwrap()
            .unwrap()
            .state,
        PieceIntentState::Failed
    );
    f.catalog
        .write_immediate(|tx| finish_piece_intent(tx, seq, IntentOutcome::Applied, NOW + 4))
        .unwrap();
    f.catalog
        .write_immediate(|tx| finish_piece_intent(tx, seq, IntentOutcome::Failed, NOW + 5))
        .unwrap();
    f.catalog
        .write_immediate(|tx| finish_piece_intent(tx, seq, IntentOutcome::Abandoned, NOW + 6))
        .unwrap();

    // abandoned is terminal: touching it again is a typed refusal naming both
    let refused = f
        .catalog
        .write_immediate(|tx| finish_piece_intent(tx, seq, IntentOutcome::Applied, NOW + 7))
        .unwrap_err();
    assert!(matches!(refused, JournalError::InvalidTransition { .. }));

    // committed is terminal too, and a pending row can be abandoned directly
    let other = begin(&mut f.catalog, write_piece(CHUNK_B), NOW);
    f.catalog
        .write_immediate(|tx| finish_piece_intent(tx, other, IntentOutcome::Abandoned, NOW + 8))
        .unwrap();
    let refused = f
        .catalog
        .write_immediate(|tx| finish_piece_intent(tx, other, IntentOutcome::Committed, NOW + 9))
        .unwrap_err();
    assert!(matches!(refused, JournalError::InvalidTransition { .. }));
}

#[test]
fn unknown_seq_and_attempts_detail_rules() {
    let mut f = Fixture::new("pool-journal-rules");
    let refused = f
        .catalog
        .write_immediate(|tx| finish_piece_intent(tx, 999, IntentOutcome::Applied, NOW))
        .unwrap_err();
    assert!(matches!(refused, JournalError::UnknownIntent { seq: 999 }));

    let seq = begin(&mut f.catalog, write_piece(CHUNK_A), NOW);
    let detail = PieceIntentDetail {
        error: Some("member said no".to_owned()),
        ..PieceIntentDetail::default()
    };
    f.catalog
        .write_immediate(|tx| set_piece_intent_detail(tx, seq, &detail, NOW + 1))
        .unwrap();
    f.catalog
        .write_immediate(|tx| bump_piece_intent_attempts(tx, seq, NOW + 2))
        .unwrap();
    f.catalog
        .write_immediate(|tx| bump_piece_intent_attempts(tx, seq, NOW + 3))
        .unwrap();
    let row = f
        .catalog
        .read(|conn| piece_intent_at(conn, seq))
        .unwrap()
        .unwrap();
    assert_eq!(row.attempts, 2);
    assert_eq!(row.touched_at_ms, NOW + 3);
    assert_eq!(
        PieceIntentDetail::of_row(&row).unwrap(),
        Some(detail.clone())
    );

    // a malformed detail column is a typed refusal, not a silent None
    let mut f = Fixture::new("pool-journal-malformed-detail");
    let seq = begin(&mut f.catalog, write_piece(CHUNK_A), NOW);
    let db = Connection::open(f.catalog.path().unwrap()).unwrap();
    db.execute(
        "UPDATE piece_journal SET detail = '{not json' WHERE seq = ?1",
        params![seq as i64],
    )
    .unwrap();
    let row = f
        .catalog
        .read(|conn| piece_intent_at(conn, seq))
        .unwrap()
        .unwrap();
    let error = PieceIntentDetail::of_row(&row).unwrap_err();
    assert!(matches!(error, JournalError::MalformedDetail { seq: got, .. } if got == seq));

    f.catalog
        .write_immediate(|tx| finish_piece_intent(tx, seq, IntentOutcome::Abandoned, NOW + 5))
        .unwrap();
    let settled = f
        .catalog
        .write_immediate(|tx| bump_piece_intent_attempts(tx, seq, NOW + 6))
        .unwrap_err();
    assert!(matches!(settled, JournalError::Settled { .. }));
    let settled = f
        .catalog
        .write_immediate(|tx| set_piece_intent_detail(tx, seq, &detail, NOW + 7))
        .unwrap_err();
    assert!(matches!(settled, JournalError::Settled { .. }));
}

#[test]
fn open_piece_intents_returns_stale_and_future_stamped_rows_only() {
    let mut f = Fixture::new("pool-journal-open");
    let stale = begin(&mut f.catalog, write_piece(CHUNK_A), NOW);
    let future = begin(&mut f.catalog, write_piece(CHUNK_B), NOW + 10_000);
    let live = begin(&mut f.catalog, write_piece(CHUNK_A), NOW + 1_000);
    let closed = begin(&mut f.catalog, write_piece(CHUNK_B), NOW);
    f.catalog
        .write_immediate(|tx| {
            finish_piece_intent(tx, closed, IntentOutcome::Applied, NOW)?;
            finish_piece_intent(tx, closed, IntentOutcome::Committed, NOW)
        })
        .unwrap();

    let open = f
        .catalog
        .read(|conn| open_piece_intents(conn, NOW + 1, NOW + 5_000))
        .unwrap();
    let seqs: Vec<u64> = open.iter().map(|row| row.seq).collect();
    assert_eq!(
        seqs,
        vec![stale, future],
        "oldest first, live and closed skipped"
    );
    assert!(open.iter().all(|row| !row.state.is_terminal()));

    // a live row is skipped when touched is inside [stale_before, now]
    let open = f
        .catalog
        .read(|conn| open_piece_intents(conn, NOW + 500, NOW + 2_000))
        .unwrap();
    let seqs: Vec<u64> = open.iter().map(|row| row.seq).collect();
    assert_eq!(
        seqs,
        vec![stale, future],
        "the row touched at NOW+1000 is live"
    );

    // per-chunk query: only open rows of CHUNK_A, oldest first
    let open = f
        .catalog
        .read(|conn| open_piece_intents_for_chunk(conn, &chunk(CHUNK_A)))
        .unwrap();
    let seqs: Vec<u64> = open.iter().map(|row| row.seq).collect();
    assert_eq!(seqs, vec![stale, live]);
}

#[test]
fn a_failed_intent_stays_open_for_recovery() {
    let mut f = Fixture::new("pool-journal-failed-open");
    let seq = begin(&mut f.catalog, write_piece(CHUNK_A), NOW);
    f.catalog
        .write_immediate(|tx| finish_piece_intent(tx, seq, IntentOutcome::Failed, NOW + 1))
        .unwrap();
    // failed is not terminal: the recovery scan still sees it, and the bytes
    // proving present can promote it to committed
    let open = f
        .catalog
        .read(|conn| open_piece_intents(conn, NOW + 10, NOW))
        .unwrap();
    let seqs: Vec<u64> = open.iter().map(|row| row.seq).collect();
    assert_eq!(seqs, vec![seq]);
    assert_eq!(open[0].state, PieceIntentState::Failed);
    assert!(!open[0].state.is_terminal());
    f.catalog
        .write_immediate(|tx| {
            finish_piece_intent(tx, seq, IntentOutcome::Applied, NOW + 11)?;
            finish_piece_intent(tx, seq, IntentOutcome::Committed, NOW + 12)
        })
        .unwrap();
    assert!(
        f.catalog
            .read(|conn| open_piece_intents(conn, NOW + 100, NOW))
            .unwrap()
            .is_empty(),
        "no open rows after commit"
    );
}

#[test]
fn an_intent_recovery_cannot_act_on_is_refused_before_the_insert() {
    let mut f = Fixture::new("pool-journal-validate");

    // write_piece needs a destination member and a physical key
    let missing = NewPieceIntent::new(PieceOp::WritePiece, chunk(CHUNK_A), 0, 10, checksum());
    let refused = f
        .catalog
        .write_immediate(|tx| begin_piece_intent(tx, missing, NOW))
        .unwrap_err();
    assert!(matches!(
        refused,
        JournalError::MissingField {
            op: "write_piece",
            field: "destination member",
            ..
        }
    ));

    let missing = NewPieceIntent::new(PieceOp::WritePiece, chunk(CHUNK_A), 0, 10, checksum())
        .destination("aws");
    let refused = f
        .catalog
        .write_immediate(|tx| begin_piece_intent(tx, missing, NOW))
        .unwrap_err();
    assert!(matches!(
        refused,
        JournalError::MissingField {
            field: "destination physical key",
            ..
        }
    ));

    // repair_piece needs the same two
    let missing = NewPieceIntent::new(PieceOp::RepairPiece, chunk(CHUNK_A), 3, 10, checksum());
    assert!(matches!(
        missing.validate().unwrap_err(),
        JournalError::MissingField {
            op: "repair_piece",
            ..
        }
    ));

    // move_piece names every side
    let missing = NewPieceIntent::new(PieceOp::MovePiece, chunk(CHUNK_A), 0, 10, checksum())
        .source("aws")
        .destination("r2")
        .destination_physical("k");
    assert!(matches!(
        missing.validate().unwrap_err(),
        JournalError::MissingField {
            field: "source physical key",
            ..
        }
    ));

    // a delete without an etag would be an unconditional delete: refused
    let unconditional =
        NewPieceIntent::new(PieceOp::DeletePiece, chunk(CHUNK_A), 0, 10, checksum())
            .source("aws")
            .source_physical("k");
    let refused = unconditional.validate().unwrap_err();
    assert!(
        matches!(
            refused,
            JournalError::MissingField {
                op: "delete_piece",
                field: "source etag",
                ..
            }
        ),
        "{refused}"
    );

    // piece index past six shards and zero bytes are refused by name
    let index = NewPieceIntent::new(PieceOp::WritePiece, chunk(CHUNK_A), 6, 10, checksum())
        .destination("aws")
        .destination_physical("k");
    assert!(matches!(
        index.validate().unwrap_err(),
        JournalError::InvalidPieceIndex {
            piece_index: 6,
            max: 5
        }
    ));
    let zero = NewPieceIntent::new(PieceOp::WritePiece, chunk(CHUNK_A), 0, 0, checksum())
        .destination("aws")
        .destination_physical("k");
    assert!(matches!(
        zero.validate().unwrap_err(),
        JournalError::ZeroBytes { .. }
    ));

    // bad member id / bad key / bad etag come from the catalog's own rules
    let bad_member = NewPieceIntent::new(PieceOp::WritePiece, chunk(CHUNK_A), 0, 10, checksum())
        .destination("BAD MEMBER")
        .destination_physical("k");
    assert!(matches!(
        bad_member.validate().unwrap_err(),
        JournalError::Catalog(s3drive_catalog::pool::FederationError::InvalidMemberId { .. })
    ));
    let bad_key = NewPieceIntent::new(PieceOp::WritePiece, chunk(CHUNK_A), 0, 10, checksum())
        .destination("aws")
        .destination_physical("bad\nkey");
    assert!(matches!(
        bad_key.validate().unwrap_err(),
        JournalError::Catalog(s3drive_catalog::pool::FederationError::InvalidKey { .. })
    ));

    // none of the refusals wrote a row
    let count: i64 = f
        .catalog
        .read(|conn| Ok(conn.query_row("SELECT COUNT(*) FROM piece_journal", [], |r| r.get(0))?))
        .unwrap();
    assert_eq!(count, 0);
}

#[test]
fn a_refused_transaction_rolls_the_intent_back() {
    let mut f = Fixture::new("pool-journal-rollback");
    let refused = f.catalog.write_immediate(|tx| {
        begin_piece_intent(tx, write_piece(CHUNK_A), NOW)?;
        Err::<u64, JournalError>(JournalError::UnknownIntent { seq: 1 })
    });
    assert!(matches!(refused, Err(JournalError::UnknownIntent { .. })));
    let count: i64 = f
        .catalog
        .read(|conn| Ok(conn.query_row("SELECT COUNT(*) FROM piece_journal", [], |r| r.get(0))?))
        .unwrap();
    assert_eq!(count, 0, "no half-written intent survived the rollback");
    assert_eq!(seq_of(&f.catalog), 0);
}
