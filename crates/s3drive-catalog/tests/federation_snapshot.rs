//! Snapshots and the control area, through their public surface.
//!
//! The snapshot half writes a real catalog file out and restores it into a second
//! real file, so every assertion about "the catalog came back" is a query against a
//! file that `PoolCatalog::open` accepts. The control half talks to the in-memory
//! bucket from `support`, including its hostile lister.
//!
//! Nothing here reaches into `pub(crate)`: the writer, the reader, the restore
//! checks and the record chain are all exercised the way the CLI will use them.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod support;

use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::{Connection, params};
use s3drive_catalog::federation::control::{ControlArea, ControlError, ControlRecord, MacKey};
use s3drive_catalog::federation::objects::{CommittedLocation, CommittedPut, commit_put};
use s3drive_catalog::federation::snapshot::{
    JOURNAL_TAIL, RestoreCheck, SnapshotDoc, SnapshotError, snapshot_read, snapshot_restore,
    snapshot_write,
};
use s3drive_catalog::federation::{
    JournalOp, JournalRow, JournalState, LocationRole, LocationState, ObjectOrigin, PoolCatalog,
    PoolMeta,
};
use s3drive_core::WriteCondition;
use s3drive_pool::{Endpoint, HostPolicy, MemberId, MemberSet, MemberSpec, ProviderKind};
use s3drive_testkit::TestDir;
use support::FakeBucket;
use tokio_util::sync::CancellationToken;

// ---------------------------------------------------------------------------
// fixtures
// ---------------------------------------------------------------------------

/// A catalog file plus the connection the tests write through, the way a CLI and a
/// mount share one WAL file.
///
/// `_dir` is the last field on purpose: fields drop in declaration order, so the
/// tree goes away only after both connections are closed.
struct Fixture {
    catalog: PoolCatalog,
    db: Connection,
    path: PathBuf,
    _dir: TestDir,
}

impl Fixture {
    fn new(tag: &str) -> Self {
        let dir = TestDir::new(tag);
        let path = dir.join("catalog.db");
        let catalog = PoolCatalog::open(&path, PoolMeta::new("test-pool"), 1_000).unwrap();
        let db = Connection::open(&path).unwrap();
        db.pragma_update(None, "foreign_keys", "ON").unwrap();
        db.busy_timeout(Duration::from_secs(5)).unwrap();
        let fixture = Self {
            catalog,
            db,
            path,
            _dir: dir,
        };
        fixture.member("aws");
        fixture.member("r2");
        fixture
    }

    fn member(&self, id: &str) {
        register_member(&self.path, "test-pool", id);
        self.db
            .execute(
                "INSERT INTO capacity(member_id, indexed_used) VALUES (?1, 0)",
                params![id],
            )
            .unwrap();
    }

    /// One object, one copy per member named, through the public commit path.
    fn put(&mut self, key: &str, size: u64, members: &[&str]) {
        let mut put = CommittedPut::new(key, size, ObjectOrigin::Created, 2_000);
        put.condition = WriteCondition::Unconditional;
        put.copies_expected = members.len() as u8;
        for (index, member) in members.iter().enumerate() {
            let mut location = CommittedLocation::new(
                *member,
                format!("data/{member}/{key}"),
                if index == 0 {
                    LocationRole::Primary
                } else {
                    LocationRole::Replica
                },
            );
            location.state = LocationState::Present;
            location.member_size = Some(size);
            put.locations.push(location);
        }
        let mut tx = self
            .db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        commit_put(&mut tx, put).unwrap();
        tx.commit().unwrap();
    }

    /// One committed journal row, written straight into the table: the journal's own
    /// API is `journal.rs`'s test surface, and a snapshot only reads the rows.
    fn journal(&self, seq: u64, key: &str, state: JournalState) {
        self.db
            .execute(
                "INSERT INTO journal(seq, op, object_key, dst_member, dst_physical, bytes,
                     state, attempts, created_at_ms, touched_at_ms)
                 VALUES (?1, 'place', ?2, 'aws', ?3, 10, ?4, 0, 1, 1)",
                params![
                    i64::try_from(seq).unwrap(),
                    key,
                    format!("data/aws/{key}"),
                    state.as_str()
                ],
            )
            .unwrap();
    }

    fn set_seq(&self, seq: u64) {
        self.db
            .execute(
                "UPDATE pool_state SET seq = ?1 WHERE id = 1",
                params![i64::try_from(seq).unwrap()],
            )
            .unwrap();
    }

    fn snapshot(&self) -> Vec<u8> {
        let mut out = Vec::new();
        snapshot_write(&self.db, &mut out).unwrap();
        out
    }

    fn fresh_path(&self, name: &str) -> PathBuf {
        let path = self.path.parent().unwrap().join(name);
        assert!(!path.exists(), "{name} must not exist yet");
        path
    }
}

fn open(path: &Path) -> Connection {
    let conn = Connection::open(path).unwrap();
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    conn
}

fn pool_state(conn: &Connection) -> (String, u64, u64, u32) {
    conn.query_row(
        "SELECT epoch, seq, membership_epoch, format_version FROM pool_state WHERE id = 1",
        [],
        |row| {
            Ok((
                row.get::<_, String>(0)?,
                u64::try_from(row.get::<_, i64>(1)?).unwrap(),
                u64::try_from(row.get::<_, i64>(2)?).unwrap(),
                u32::try_from(row.get::<_, i64>(3)?).unwrap(),
            ))
        },
    )
    .unwrap()
}

fn journal_rows(conn: &Connection) -> Vec<JournalRow> {
    let mut statement = conn.prepare("SELECT * FROM journal ORDER BY seq").unwrap();
    let mut rows = statement.query([]).unwrap();
    let mut out = Vec::new();
    while let Some(row) = rows.next().unwrap() {
        out.push(JournalRow::from_row(row).unwrap());
    }
    out
}

// ---------------------------------------------------------------------------
// the snapshot document
// ---------------------------------------------------------------------------

#[test]
fn a_snapshot_round_trips_into_a_fresh_file() {
    let mut fixture = Fixture::new("snapshot-round-trip");
    fixture.put("docs/a.txt", 11, &["aws"]);
    fixture.put("docs/b.txt", 22, &["aws", "r2"]);
    fixture.put("docs/gone.txt", 33, &["aws"]);
    let mut tx = fixture
        .db
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
        .unwrap();
    s3drive_catalog::federation::objects::commit_delete(
        &mut tx,
        "docs/gone.txt",
        &WriteCondition::Unconditional,
        3_000,
    )
    .unwrap();
    tx.commit().unwrap();
    fixture.journal(1, "docs/a.txt", JournalState::Committed);
    fixture.journal(2, "docs/b.txt", JournalState::Committed);
    fixture.set_seq(2);

    let bytes = fixture.snapshot();
    let target = fixture.fresh_path("restored.db");
    let report = snapshot_restore(&target, &bytes[..], &RestoreCheck::bare(), 5_000).unwrap();

    // the tombstones are pruned and the live rows survive
    assert_eq!(
        report.objects, 2,
        "the deleted object is not in the document"
    );
    assert_eq!(report.locations, 3);
    assert_eq!(report.members, 2);
    assert_eq!(report.journal, 2);
    assert_eq!(report.epoch, fixture.catalog.epoch());
    assert_eq!(report.seq, 2);

    // the file is a catalog `PoolCatalog` will open, with the same identity
    let restored = open(&target);
    let (epoch, seq, membership, format) = pool_state(&restored);
    assert_eq!(epoch, fixture.catalog.epoch());
    assert_eq!(seq, 2);
    assert_eq!(membership, 1);
    assert_eq!(format, 1);

    // every object and every copy came back, byte for byte
    for key in ["docs/a.txt", "docs/b.txt"] {
        let mine = s3drive_catalog::federation::objects::object_get(&fixture.db, key)
            .unwrap()
            .unwrap();
        let theirs = s3drive_catalog::federation::objects::object_get(&restored, key).unwrap();
        assert_eq!(theirs.as_ref(), Some(&mine), "{key}");
        let copies = s3drive_catalog::federation::objects::locations_of(&fixture.db, key).unwrap();
        assert_eq!(
            s3drive_catalog::federation::objects::locations_of(&restored, key).unwrap(),
            copies,
            "{key}"
        );
    }
    assert!(
        s3drive_catalog::federation::objects::object_get(&restored, "docs/gone.txt")
            .unwrap()
            .is_none(),
        "a pruned row does not come back as a tombstone"
    );

    // the journal tail came back whole
    assert_eq!(journal_rows(&restored), journal_rows(&fixture.db));

    // and the ledger is derived from the copies, so `reconcile` is clean on a
    // catalog nobody has written to yet
    let ledger: i64 = restored
        .query_row(
            "SELECT indexed_used FROM capacity WHERE member_id = 'aws'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(ledger, 33, "11 + 22 on aws");
    let catalog = PoolCatalog::open(&target, PoolMeta::new("test-pool"), 6_000).unwrap();
    assert!(catalog.reconcile().unwrap().is_clean());
}

#[test]
fn the_written_document_parses_back_into_the_same_document() {
    let mut fixture = Fixture::new("snapshot-pin-format");
    fixture.put("a.txt", 5, &["aws"]);
    fixture.journal(1, "a.txt", JournalState::Committed);
    fixture.set_seq(1);

    let bytes = fixture.snapshot();
    let doc = snapshot_read(&bytes[..]).unwrap();

    // the streamed writer and the derived one spell the document the same way
    let again = serde_json::to_vec(&doc).unwrap();
    assert_eq!(snapshot_read(&again[..]).unwrap(), doc);
    assert_eq!(doc.format_version, 1);
    assert_eq!(doc.pool, "test-pool");
    assert_eq!(doc.seq, 1);
    assert_eq!(doc.objects.len(), 1);
    assert_eq!(doc.objects[0].object.key, "a.txt");
    assert_eq!(doc.objects[0].locations.len(), 1);
    assert_eq!(doc.journal.len(), 1);
}

#[test]
fn a_snapshot_from_another_epoch_is_refused() {
    let mut fixture = Fixture::new("snapshot-foreign-epoch");
    fixture.put("a.txt", 5, &["aws"]);
    let bytes = fixture.snapshot();
    let target = fixture.fresh_path("foreign.db");

    let check = RestoreCheck {
        epoch: Some("00000000-0000-4000-8000-000000000000"),
        records: &[],
    };
    let error = snapshot_restore(&target, &bytes[..], &check, 5_000).unwrap_err();
    assert!(
        matches!(error, SnapshotError::ForeignEpoch { .. }),
        "{error:?}"
    );
    assert!(!target.exists(), "a refused restore leaves no file");
}

#[test]
fn a_newer_format_is_refused() {
    let mut fixture = Fixture::new("snapshot-new-format");
    fixture.put("a.txt", 5, &["aws"]);
    let text = String::from_utf8(fixture.snapshot()).unwrap();
    let newer = text.replace("\"format_version\":1", "\"format_version\":2");
    assert_ne!(newer, text, "the document names its format");

    let target = fixture.fresh_path("newer.db");
    let error =
        snapshot_restore(&target, newer.as_bytes(), &RestoreCheck::bare(), 5_000).unwrap_err();
    assert!(
        matches!(
            error,
            SnapshotError::FormatTooNew {
                found: 2,
                supported: 1
            }
        ),
        "{error:?}"
    );
    assert!(!target.exists());
}

#[test]
fn an_existing_path_is_never_overwritten() {
    let mut fixture = Fixture::new("snapshot-existing");
    fixture.put("a.txt", 5, &["aws"]);
    let bytes = fixture.snapshot();
    let target = fixture.path.clone();

    let error = snapshot_restore(&target, &bytes[..], &RestoreCheck::bare(), 5_000).unwrap_err();
    assert!(
        matches!(error, SnapshotError::TargetExists { .. }),
        "{error:?}"
    );
    // and the catalog it refused to touch still holds its object
    let conn = open(&target);
    assert!(
        s3drive_catalog::federation::objects::object_get(&conn, "a.txt")
            .unwrap()
            .is_some()
    );
}

#[test]
fn a_duplicate_key_is_refused() {
    let mut fixture = Fixture::new("snapshot-duplicate-key");
    fixture.put("a.txt", 5, &["aws"]);
    let mut doc = snapshot_read(&fixture.snapshot()[..]).unwrap();
    let first = doc.objects[0].clone();
    doc.objects.push(first);

    let target = fixture.fresh_path("duplicate.db");
    let bytes = serde_json::to_vec(&doc).unwrap();
    let error = snapshot_restore(&target, &bytes[..], &RestoreCheck::bare(), 5_000).unwrap_err();
    assert!(
        matches!(error, SnapshotError::DuplicateKey { .. }),
        "{error:?}"
    );
    assert!(!target.exists());
}

#[test]
fn a_copy_on_an_undeclared_member_is_refused() {
    let mut fixture = Fixture::new("snapshot-unknown-member");
    fixture.put("a.txt", 5, &["aws"]);
    let mut doc = snapshot_read(&fixture.snapshot()[..]).unwrap();
    doc.objects[0].locations[0].member_id = "ghost".to_owned();

    let target = fixture.fresh_path("unknown-member.db");
    let bytes = serde_json::to_vec(&doc).unwrap();
    let error = snapshot_restore(&target, &bytes[..], &RestoreCheck::bare(), 5_000).unwrap_err();
    assert!(
        matches!(error, SnapshotError::UnknownMember { .. }),
        "{error:?}"
    );
}

#[test]
fn a_tombstone_in_the_document_is_refused() {
    let mut fixture = Fixture::new("snapshot-tombstone");
    fixture.put("a.txt", 5, &["aws"]);
    let mut doc = snapshot_read(&fixture.snapshot()[..]).unwrap();
    doc.objects[0].object.state = s3drive_catalog::federation::ObjectState::Deleted;

    let target = fixture.fresh_path("tombstone.db");
    let bytes = serde_json::to_vec(&doc).unwrap();
    let error = snapshot_restore(&target, &bytes[..], &RestoreCheck::bare(), 5_000).unwrap_err();
    assert!(
        matches!(error, SnapshotError::TombstoneInSnapshot { .. }),
        "{error:?}"
    );
}

#[test]
fn a_journal_tail_longer_than_the_bound_is_refused() {
    let mut fixture = Fixture::new("snapshot-tail");
    fixture.put("a.txt", 5, &["aws"]);
    let mut doc = snapshot_read(&fixture.snapshot()[..]).unwrap();
    let template = row(1, "a.txt", JournalOp::Place, JournalState::Committed);
    doc.journal = (1..=JOURNAL_TAIL as u64 + 1)
        .map(|seq| {
            let mut row = template.clone();
            row.seq = seq;
            row
        })
        .collect();

    let target = fixture.fresh_path("tail.db");
    let bytes = serde_json::to_vec(&doc).unwrap();
    let error = snapshot_restore(&target, &bytes[..], &RestoreCheck::bare(), 5_000).unwrap_err();
    assert!(
        matches!(error, SnapshotError::JournalTailTooLong { .. }),
        "{error:?}"
    );
}

#[test]
fn a_snapshot_the_control_records_contradict_is_refused() {
    let mut fixture = Fixture::new("snapshot-disagrees");
    fixture.put("a.txt", 5, &["aws"]);
    fixture.journal(1, "a.txt", JournalState::Committed);
    fixture.set_seq(1);

    // the bucket says the same row was given up on; the snapshot says it committed
    let committed = journal_rows(&fixture.db).pop().unwrap();
    let disputed = JournalRow {
        state: JournalState::Abandoned,
        ..committed.clone()
    };
    let record = ControlRecord {
        epoch: fixture.catalog.epoch().to_owned(),
        seq: 1,
        rows: vec![disputed],
        prev_mac: String::new(),
        mac: String::new(),
    };
    let records = [record];

    let target = fixture.fresh_path("disagree.db");
    let check = RestoreCheck {
        epoch: None,
        records: &records,
    };
    let error = snapshot_restore(&target, &fixture.snapshot()[..], &check, 5_000).unwrap_err();
    assert!(
        matches!(
            error,
            SnapshotError::SnapshotDisagrees {
                snapshot: 1,
                journal: 1
            }
        ),
        "{error:?}"
    );
    assert!(!target.exists());

    // the same record echoing what the snapshot already holds is not a conflict:
    // it is the record the snapshot was taken *after*
    let agreed = ControlRecord {
        epoch: fixture.catalog.epoch().to_owned(),
        seq: 1,
        rows: vec![committed],
        prev_mac: String::new(),
        mac: String::new(),
    };
    let records = [agreed];
    let check = RestoreCheck {
        epoch: None,
        records: &records,
    };
    snapshot_restore(&target, &fixture.snapshot()[..], &check, 5_000).unwrap();
}

#[test]
fn a_record_of_another_epoch_blocks_the_restore() {
    let mut fixture = Fixture::new("snapshot-record-epoch");
    fixture.put("a.txt", 5, &["aws"]);
    let record = ControlRecord {
        epoch: "some-other-catalog".to_owned(),
        seq: 40,
        rows: vec![row(40, "b.txt", JournalOp::Place, JournalState::Committed)],
        prev_mac: String::new(),
        mac: String::new(),
    };
    let records = [record];
    let check = RestoreCheck {
        epoch: None,
        records: &records,
    };
    let target = fixture.fresh_path("record-epoch.db");
    let error = snapshot_restore(&target, &fixture.snapshot()[..], &check, 5_000).unwrap_err();
    assert!(
        matches!(error, SnapshotError::ForeignEpoch { .. }),
        "{error:?}"
    );
}

// ---------------------------------------------------------------------------
// the writer's memory
// ---------------------------------------------------------------------------

/// Counts what the writer hands over. A writer that built one big buffer would show
/// up as one giant `write`; a writer that streams shows many small ones.
#[derive(Default)]
struct CountingWriter {
    total: u64,
    largest: usize,
}

impl Write for CountingWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.total += buf.len() as u64;
        self.largest = self.largest.max(buf.len());
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn fifty_thousand_objects_stream_through_a_bounded_writer() {
    let fixture = Fixture::new("snapshot-50k");
    let count = 50_000u64;
    let tx = fixture.db.unchecked_transaction().unwrap();
    for index in 0..count {
        let key = format!("bulk/{index:06}.txt");
        tx.execute(
            "INSERT INTO objects(key, size, version, checksum, content_type, created_at_ms,
                 modified_at_ms, state, deleted_at_ms, copies_expected, origin)
             VALUES (?1, 100, 1, 'sha256:aa', NULL, 1, 1, 'live', NULL, 1, 'created')",
            params![key],
        )
        .unwrap();
        tx.execute(
            "INSERT INTO locations(object_key, member_id, physical_key, key_digest,
                 endpoint_fingerprint, member_etag, member_size, role, state,
                 verified_at_ms, written_at_ms)
             VALUES (?1, 'aws', ?2, NULL, NULL, NULL, 100, 'primary', 'present', NULL, 1)",
            params![key, format!("data/aws/{key}")],
        )
        .unwrap();
    }
    tx.commit().unwrap();

    let mut sink = CountingWriter::default();
    let report = snapshot_write(&fixture.db, &mut sink).unwrap();

    assert_eq!(report.objects as u64, count);
    assert_eq!(report.locations as u64, count);
    assert!(
        sink.total > 5_000_000,
        "the document is {} bytes",
        sink.total
    );
    assert!(
        sink.largest < 64 * 1024,
        "the largest single write was {} bytes: the writer buffered the catalog",
        sink.largest
    );
}

// ---------------------------------------------------------------------------
// the control area
// ---------------------------------------------------------------------------

fn row(seq: u64, key: &str, op: JournalOp, state: JournalState) -> JournalRow {
    let moved = op == JournalOp::Move;
    JournalRow {
        seq,
        op,
        object_key: key.to_owned(),
        src_member: if moved { Some("aws".to_owned()) } else { None },
        dst_member: Some("r2".to_owned()),
        src_physical: if moved {
            Some(format!("data/aws/{key}"))
        } else {
            None
        },
        dst_physical: Some(format!("data/r2/{key}")),
        expected_version: Some(1),
        bytes: Some(10),
        checksum: None,
        state,
        attempts: 0,
        created_at_ms: 1,
        touched_at_ms: 1,
        detail: None,
    }
}

fn area(bucket: &std::sync::Arc<FakeBucket>, epoch: &str) -> ControlArea {
    ControlArea::new(
        bucket.clone(),
        "pool/.s3drive",
        epoch,
        MacKey::new([7u8; 32]),
    )
    .unwrap()
}

#[tokio::test]
async fn the_chain_verifies_and_a_tampered_record_is_broken() {
    let bucket = FakeBucket::new();
    let area = area(&bucket, "epoch-1");
    for seq in 1..=3u64 {
        let record = ControlRecord::new(
            seq,
            vec![row(seq, "a.txt", JournalOp::Place, JournalState::Committed)],
        );
        area.write_record(seq, &record, CancellationToken::new())
            .await
            .unwrap();
    }

    let records = area
        .records_since(0, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(records.len(), 3);
    assert_eq!(records[0].prev_mac, "", "the first record starts the chain");
    assert_eq!(records[1].prev_mac, records[0].mac);
    assert_eq!(records[2].prev_mac, records[1].mac);
    assert_eq!(records[2].epoch, "epoch-1");
    assert_eq!(records[2].rows.len(), 1);

    // past the watermark is a filter, not a second chain
    let tail = area
        .records_since(2, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(tail.len(), 1);
    assert_eq!(tail[0].seq, 3);

    // somebody with write access but without the key edits record 2
    let key = area.record_key(2);
    let stored = bucket.object(&key).unwrap();
    let mut body: serde_json::Value = serde_json::from_slice(&stored).unwrap();
    body["rows"][0]["state"] = serde_json::Value::String("abandoned".to_owned());
    bucket.put_external(&key, &serde_json::to_vec(&body).unwrap());

    let error = area
        .records_since(0, CancellationToken::new())
        .await
        .unwrap_err();
    assert!(
        matches!(error, ControlError::ChainBroken { seq: 2 }),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_record_of_another_epoch_is_stale() {
    let bucket = FakeBucket::new();
    let mine = area(&bucket, "epoch-1");
    let mut record = ControlRecord::new(
        1,
        vec![row(1, "a.txt", JournalOp::Place, JournalState::Committed)],
    );
    record.epoch = "epoch-2".to_owned();
    let error = mine
        .write_record(1, &record, CancellationToken::new())
        .await
        .unwrap_err();
    assert!(
        matches!(error, ControlError::StaleEpoch { seq: 1, .. }),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_repeated_write_is_idempotent_and_a_fork_is_refused() {
    let bucket = FakeBucket::new();
    let area = area(&bucket, "epoch-1");
    let record = ControlRecord::new(
        1,
        vec![row(1, "a.txt", JournalOp::Place, JournalState::Committed)],
    );
    area.write_record(1, &record, CancellationToken::new())
        .await
        .unwrap();
    // the same bytes again: a retry whose answer was lost, not a fork
    area.write_record(1, &record, CancellationToken::new())
        .await
        .unwrap();

    let forked = ControlRecord::new(
        1,
        vec![row(1, "b.txt", JournalOp::Place, JournalState::Committed)],
    );
    let error = area
        .write_record(1, &forked, CancellationToken::new())
        .await
        .unwrap_err();
    assert!(
        matches!(error, ControlError::RecordExists { seq: 1 }),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_completed_move_without_a_digest_is_refused() {
    let bucket = FakeBucket::new();
    let area = area(&bucket, "epoch-1");

    let blind = ControlRecord::new(
        1,
        vec![row(1, "a.txt", JournalOp::Move, JournalState::Committed)],
    );
    let error = area
        .write_record(1, &blind, CancellationToken::new())
        .await
        .unwrap_err();
    assert!(
        matches!(error, ControlError::MoveWithoutDigest { seq: 1, .. }),
        "{error:?}"
    );
    assert!(
        bucket.object(&area.record_key(1)).is_none(),
        "the record that would authorise deleting the source was not stored"
    );

    // the same move, with the digest the destination produced, is a record
    let mut named = row(1, "a.txt", JournalOp::Move, JournalState::Committed);
    named.checksum = Some(s3drive_catalog::federation::Checksum::parse("sha256:9d1e77").unwrap());
    let good = ControlRecord::new(1, vec![named]);
    area.write_record(1, &good, CancellationToken::new())
        .await
        .unwrap();
    let records = area
        .records_since(0, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(records.len(), 1);
    assert!(records[0].rows[0].checksum.is_some());
}

#[tokio::test]
async fn a_lister_that_repeats_its_token_is_stopped_by_the_page_bound() {
    let bucket = FakeBucket::new();
    let area = area(&bucket, "epoch-1");
    bucket.repeat_tokens();

    let error = area
        .records_since(0, CancellationToken::new())
        .await
        .unwrap_err();
    assert!(
        matches!(error, ControlError::ListingUnbounded { .. }),
        "{error:?}"
    );
    // and it gave up after a page, not after sixty-four
    assert!(
        bucket.list_calls() <= 2,
        "{} listings: the token was followed instead of refused",
        bucket.list_calls()
    );
}

#[tokio::test]
async fn compaction_deletes_only_below_the_watermark() {
    let bucket = FakeBucket::new();
    let area = area(&bucket, "epoch-1");
    for seq in 1..=5u64 {
        let record = ControlRecord::new(
            seq,
            vec![row(seq, "a.txt", JournalOp::Place, JournalState::Committed)],
        );
        area.write_record(seq, &record, CancellationToken::new())
            .await
            .unwrap();
    }

    let removed = area
        .compact_before(4, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(removed, 3, "records 1, 2 and 3 go");

    let left = bucket.under(&area.journal_prefix());
    assert_eq!(
        left,
        vec![area.record_key(4), area.record_key(5)],
        "the watermark and everything above it stay"
    );

    // what is left still verifies: the record that lost its predecessor is exempt
    // from the link check, never from its own MAC
    let records = area
        .records_since(0, CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].seq, 4);
    assert_eq!(records[1].prev_mac, records[0].mac);
}

#[tokio::test]
async fn a_snapshot_round_trips_through_the_control_area() {
    let bucket = FakeBucket::new();
    let area = area(&bucket, "epoch-1");
    assert!(
        area.latest_snapshot(CancellationToken::new())
            .await
            .unwrap()
            .is_none()
    );

    let doc = SnapshotDoc {
        format_version: 1,
        epoch: "epoch-1".to_owned(),
        pool: "test-pool".to_owned(),
        membership_epoch: 3,
        seq: 9,
        members: Vec::new(),
        objects: Vec::new(),
        journal: vec![row(9, "a.txt", JournalOp::Place, JournalState::Committed)],
    };
    area.write_snapshot(&doc, CancellationToken::new())
        .await
        .unwrap();

    let stored = area
        .latest_snapshot(CancellationToken::new())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored, doc);

    // another catalog cannot park its snapshot here
    let mut foreign = doc.clone();
    foreign.epoch = "epoch-2".to_owned();
    let error = area
        .write_snapshot(&foreign, CancellationToken::new())
        .await
        .unwrap_err();
    assert!(
        matches!(error, ControlError::StaleEpoch { .. }),
        "{error:?}"
    );
}

/// The reader a restore uses: the newest snapshot plus the verified records past its
/// watermark, and the two ways a bucket can make it refuse.
#[tokio::test]
async fn read_for_restore_returns_the_snapshot_and_the_records_above_it() {
    let bucket = FakeBucket::new();
    let area = area(&bucket, "epoch-1");
    let doc = SnapshotDoc {
        format_version: 1,
        epoch: "epoch-1".to_owned(),
        pool: "test-pool".to_owned(),
        membership_epoch: 1,
        seq: 2,
        members: Vec::new(),
        objects: Vec::new(),
        journal: vec![row(2, "a.txt", JournalOp::Place, JournalState::Committed)],
    };
    area.write_snapshot(&doc, CancellationToken::new())
        .await
        .unwrap();
    for seq in 3..=4u64 {
        let record = ControlRecord::new(
            seq,
            vec![row(seq, "a.txt", JournalOp::Place, JournalState::Committed)],
        );
        area.write_record(seq, &record, CancellationToken::new())
            .await
            .unwrap();
    }

    let reading = ControlArea::read_for_restore(
        bucket.clone(),
        "pool/.s3drive",
        MacKey::new([7u8; 32]),
        CancellationToken::new(),
    )
    .await
    .unwrap()
    .expect("the bucket holds a snapshot");
    assert_eq!(reading.snapshot, doc);
    assert_eq!(
        reading
            .records
            .iter()
            .map(|record| record.seq)
            .collect::<Vec<_>>(),
        vec![3, 4],
        "only the records past the snapshot's watermark are read"
    );

    // the wrong key fails at the first record, not at the end of a partial restore
    let error = ControlArea::read_for_restore(
        bucket.clone(),
        "pool/.s3drive",
        MacKey::new([8u8; 32]),
        CancellationToken::new(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, ControlError::ChainBroken { seq: 3 }),
        "{error:?}"
    );

    // somebody without the key edits the last record: the reader names that seq
    let key = area.record_key(4);
    let stored = bucket.object(&key).unwrap();
    let mut body: serde_json::Value = serde_json::from_slice(&stored).unwrap();
    body["rows"][0]["state"] = serde_json::Value::String("abandoned".to_owned());
    bucket.put_external(&key, &serde_json::to_vec(&body).unwrap());
    let error = ControlArea::read_for_restore(
        bucket.clone(),
        "pool/.s3drive",
        MacKey::new([7u8; 32]),
        CancellationToken::new(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, ControlError::ChainBroken { seq: 4 }),
        "{error:?}"
    );
}

/// No snapshot is an answer, not an empty restore: records carry journal rows, not
/// the objects and copies a catalog is made of. A snapshot with nothing above it is
/// the other half: the reader returns it with no records.
#[tokio::test]
async fn read_for_restore_needs_a_snapshot_and_tolerates_no_newer_records() {
    let bucket = FakeBucket::new();
    let area = area(&bucket, "epoch-1");
    let record = ControlRecord::new(
        1,
        vec![row(1, "a.txt", JournalOp::Place, JournalState::Committed)],
    );
    area.write_record(1, &record, CancellationToken::new())
        .await
        .unwrap();
    assert!(
        ControlArea::read_for_restore(
            bucket.clone(),
            "pool/.s3drive",
            MacKey::new([7u8; 32]),
            CancellationToken::new(),
        )
        .await
        .unwrap()
        .is_none(),
        "records without a snapshot cannot rebuild a catalog"
    );

    let doc = SnapshotDoc {
        format_version: 1,
        epoch: "epoch-1".to_owned(),
        pool: "test-pool".to_owned(),
        membership_epoch: 1,
        seq: 5,
        members: Vec::new(),
        objects: Vec::new(),
        journal: Vec::new(),
    };
    area.write_snapshot(&doc, CancellationToken::new())
        .await
        .unwrap();
    let reading = ControlArea::read_for_restore(
        bucket.clone(),
        "pool/.s3drive",
        MacKey::new([7u8; 32]),
        CancellationToken::new(),
    )
    .await
    .unwrap()
    .expect("the snapshot is there");
    assert_eq!(reading.snapshot.seq, 5);
    assert!(
        reading.records.is_empty(),
        "record 1 is below the watermark"
    );
}

#[tokio::test]
async fn a_cancelled_area_does_not_reach_the_member() {
    let bucket = FakeBucket::new();
    let area = area(&bucket, "epoch-1");
    let cancel = CancellationToken::new();
    cancel.cancel();

    let error = area.records_since(0, cancel.clone()).await.unwrap_err();
    assert!(matches!(error, ControlError::Storage(_)), "{error:?}");
    assert_eq!(bucket.list_calls(), 0);
}

/// Register one more member in the catalog at `path`, on top of the ones already there.
///
/// A connection of its own, the way `pool add` opens one next to a running mount: the file
/// is WAL, and [`PoolCatalog::sync_members`] is the product's door to this table.
fn register_member(path: &Path, pool: &str, id: &str) {
    let mut catalog = PoolCatalog::open(path, PoolMeta::new(pool), 1_000).unwrap();
    let mut ids: Vec<String> = catalog
        .members()
        .unwrap()
        .into_iter()
        .map(|row| row.id)
        .collect();
    ids.push(id.to_owned());
    let members = MemberSet::new(ids.iter().map(|id| member_spec(id))).unwrap();
    catalog.sync_members(&members, 1_000).unwrap();
}

/// The pool's own description of one of these members.
fn member_spec(id: &str) -> MemberSpec {
    let endpoint = Endpoint::parse_strict(&format!("https://{id}.example")).unwrap();
    let mut builder = MemberSpec::builder(
        MemberId::new(id).unwrap(),
        ProviderKind::S3,
        endpoint,
        HostPolicy::strict(),
        "eu-west-1",
        format!("pool-{id}"),
    );
    builder.spec_mut().prefix = format!("data/{id}/");
    builder.spec_mut().capacity_limit = Some(100_000);
    builder.build().unwrap()
}
