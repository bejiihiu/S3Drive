//! Object and location rows with pool conditions, through the public surface.
//!
//! Every test writes through a second connection on the same file the catalog has
//! open, exactly the way a CLI or a mount would: `commit_put` and friends take a
//! `&mut Transaction`, and WAL is what lets this connection write while the
//! `PoolCatalog` holds the file.
//!
//! The ledger is checked on every path by [`assert_ledger_matches_locations`],
//! which recomputes `capacity.indexed_used` from the `locations` rows. The one test
//! that writes a location row behind the commit's back proves the assertion bites.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::{Connection, Transaction, TransactionBehavior, params};
use s3drive_catalog::federation::ledger::LedgerError;
use s3drive_catalog::federation::objects::{
    CommittedLocation, CommittedPut, LocationSwap, ObjectError, commit_delete, commit_put,
    locations_of, mark_location, object_get, swap_location,
};
use s3drive_catalog::federation::{
    Checksum, LocationRole, LocationRow, LocationState, ObjectOrigin, ObjectRow, ObjectState,
    PoolCatalog, PoolMeta,
};
use s3drive_core::{Etag, WriteCondition};
use s3drive_pool::{Endpoint, HostPolicy, MemberId, MemberSet, MemberSpec, ProviderKind};
use s3drive_testkit::TestDir;

/// Every table the dump walks, in a fixed order.
const TABLES: &[&str] = &[
    "pool_state",
    "members",
    "objects",
    "locations",
    "journal",
    "capacity",
    "reservations",
    "multipart",
    "placement_counters",
    "counters_daily",
];

/// One catalog on a file, plus the connection the tests write through.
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
        // the second connection needs the same invariants the catalog relies on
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

    /// A member with a ledger row at zero, the way adding a member leaves it.
    ///
    /// The member itself arrives through [`PoolCatalog::sync_members`]: `members` has one
    /// writer in the product, and a fixture inserting rows by hand is how the table stayed
    /// empty while every test passed. The `capacity` row below is the ledger's own.
    fn member(&self, id: &str) {
        register_member(&self.path, "test-pool", id);
        self.db
            .execute(
                "INSERT INTO capacity(member_id, indexed_used) VALUES (?1, 0)",
                params![id],
            )
            .unwrap();
    }

    fn write(&mut self) -> Transaction<'_> {
        self.db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap()
    }

    fn object(&self, key: &str) -> Option<ObjectRow> {
        object_get(&self.db, key).unwrap()
    }

    fn locations(&self, key: &str) -> Vec<LocationRow> {
        locations_of(&self.db, key).unwrap()
    }

    fn indexed_used(&self, member: &str) -> u64 {
        self.db
            .query_row(
                "SELECT indexed_used FROM capacity WHERE member_id = ?1",
                params![member],
                |row| row.get::<_, i64>(0),
            )
            .map(|value| u64::try_from(value).unwrap())
            .unwrap()
    }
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

/// A primary put of `size` bytes with checksum `sha256:<tag>` on `member`.
fn primary(key: &str, size: u64, tag: &str, member: &str, physical: &str) -> CommittedPut {
    let mut put = CommittedPut::new(key, size, ObjectOrigin::Created, 5_000);
    put.checksum = Some(Checksum::parse(&format!("sha256:{tag}")).unwrap());
    put.locations = vec![CommittedLocation::new(
        member,
        physical,
        LocationRole::Primary,
    )];
    put
}

/// A replica that landed on `member` next to the primary.
fn replica_of(base: &CommittedPut, member: &str, physical: &str) -> CommittedPut {
    let mut put = base.clone();
    let primary = put.locations.first().cloned().unwrap();
    let mut replica = CommittedLocation::new(member, physical, LocationRole::Replica);
    replica.member_etag = Some("\"e9\"".to_owned());
    put.locations = vec![primary, replica];
    put
}

/// The pool revision as the layer above sends it back: quoted, verbatim.
fn pool(version: u64) -> WriteCondition {
    WriteCondition::MatchEtag(Etag::new(format!("\"p{version}\"")).unwrap())
}

/// Everything the catalog stores, in a stable text form, plus the file bytes.
fn snapshot(f: &Fixture) -> (String, Vec<u8>, Vec<u8>) {
    let mut dump = String::new();
    for table in TABLES {
        dump.push_str(&format!("== {table}\n"));
        let mut statement = f.db.prepare(&format!("SELECT * FROM {table}")).unwrap();
        let columns = statement.column_count();
        let mut rows = statement.query([]).unwrap();
        while let Some(row) = rows.next().unwrap() {
            for index in 0..columns {
                match row.get_ref(index).unwrap() {
                    rusqlite::types::ValueRef::Null => dump.push_str("NULL"),
                    rusqlite::types::ValueRef::Integer(value) => {
                        dump.push_str(&value.to_string());
                    }
                    rusqlite::types::ValueRef::Real(value) => dump.push_str(&value.to_string()),
                    rusqlite::types::ValueRef::Text(value) => {
                        dump.push_str(&String::from_utf8_lossy(value));
                    }
                    rusqlite::types::ValueRef::Blob(value) => {
                        dump.push_str(&format!("<{}b>", value.len()));
                    }
                }
                dump.push('|');
            }
            dump.push('\n');
        }
    }
    let main = std::fs::read(&f.path).unwrap_or_default();
    let wal = std::fs::read(wal_path(&f.path)).unwrap_or_default();
    (dump, main, wal)
}

fn wal_path(path: &std::path::Path) -> PathBuf {
    let mut wal = path.as_os_str().to_owned();
    wal.push("-wal");
    PathBuf::from(wal)
}

/// `capacity.indexed_used` is derived from the locations: this is the assertion
/// that proves it, and the reason the invariant lives in the write path at all.
fn assert_ledger_matches_locations(conn: &Connection) {
    let mut statement = conn
        .prepare(
            "SELECT c.member_id, c.indexed_used,
                    COALESCE((SELECT SUM(COALESCE(l.member_size, o.size))
                                FROM locations l
                                JOIN objects o ON o.key = l.object_key
                               WHERE l.member_id = c.member_id), 0)
               FROM capacity c
              ORDER BY c.member_id",
        )
        .unwrap();
    let mut rows = statement.query([]).unwrap();
    while let Some(row) = rows.next().unwrap() {
        let member: String = row.get(0).unwrap();
        let stored: i64 = row.get(1).unwrap();
        let expected: i64 = row.get(2).unwrap();
        assert_eq!(
            stored, expected,
            "indexed_used of {member} does not match the locations it holds"
        );
    }
}

// ---------------------------------------------------------------------------
// conditions
// ---------------------------------------------------------------------------

#[test]
fn a_create_new_put_lands_on_a_missing_key() {
    let mut f = Fixture::new("obj-create-new-ok");
    let mut put = primary("docs/a", 3, "a", "aws", "data/docs/a");
    put.condition = WriteCondition::CreateNew;

    let mut tx = f.write();
    let outcome = commit_put(&mut tx, put).unwrap();
    tx.commit().unwrap();

    assert_eq!(outcome.version, 1);
    assert!(outcome.bumped);
    assert!(outcome.created);
    assert_eq!(outcome.locations, 1);
    assert_eq!(f.object("docs/a").unwrap().state, ObjectState::Live);
    assert_eq!(f.locations("docs/a").len(), 1);
    assert_eq!(f.indexed_used("aws"), 3);
    assert_ledger_matches_locations(&f.db);
}

#[test]
fn a_create_new_put_on_a_live_key_is_condition_not_met() {
    let mut f = Fixture::new("obj-create-new-refused");
    let mut first = primary("docs/a", 3, "a", "aws", "data/docs/a");
    first.condition = WriteCondition::CreateNew;
    let mut tx = f.write();
    commit_put(&mut tx, first).unwrap();
    tx.commit().unwrap();

    let mut second = primary("docs/a", 3, "a", "aws", "data/docs/a");
    second.condition = WriteCondition::CreateNew;
    let mut tx = f.write();
    let refused = commit_put(&mut tx, second).unwrap_err();
    tx.rollback().unwrap();

    assert!(matches!(refused, ObjectError::ConditionNotMet { .. }));
    assert!(refused.is_conflict());
    assert_eq!(f.object("docs/a").unwrap().version, 1);
}

#[test]
fn a_matching_pool_etag_passes_and_a_stale_one_is_a_version_conflict() {
    let mut f = Fixture::new("obj-match-etag");
    let mut first = primary("docs/a", 3, "a", "aws", "data/docs/a");
    first.condition = WriteCondition::CreateNew;
    let mut tx = f.write();
    commit_put(&mut tx, first).unwrap();
    tx.commit().unwrap();

    // "p1" is what the object carries: the write goes through and, because the
    // bytes and the primary are the same, does not move the revision
    let mut matching = primary("docs/a", 3, "a", "aws", "data/docs/a");
    matching.condition = pool(1);
    let mut tx = f.write();
    let outcome = commit_put(&mut tx, matching).unwrap();
    tx.commit().unwrap();
    assert_eq!(outcome.version, 1);
    assert!(!outcome.bumped);

    // "p2" is a revision the object never reached
    let mut stale = primary("docs/a", 3, "b", "aws", "data/docs/a");
    stale.condition = pool(2);
    let mut tx = f.write();
    let refused = commit_put(&mut tx, stale).unwrap_err();
    tx.rollback().unwrap();
    assert!(matches!(
        refused,
        ObjectError::VersionConflict {
            expected: 2,
            found: 1,
            ..
        }
    ));
}

#[test]
fn an_unconditional_put_overwrites_whatever_is_there() {
    let mut f = Fixture::new("obj-unconditional");
    let mut tx = f.write();
    commit_put(&mut tx, primary("docs/a", 3, "a", "aws", "data/docs/a")).unwrap();
    tx.commit().unwrap();

    let mut tx = f.write();
    let outcome = commit_put(&mut tx, primary("docs/a", 4, "b", "aws", "data/docs/a")).unwrap();
    tx.commit().unwrap();

    assert_eq!(outcome.version, 2);
    assert!(!outcome.created);
    let row = f.object("docs/a").unwrap();
    assert_eq!(row.size, 4);
    assert_eq!(row.checksum, Some(Checksum::parse("sha256:b").unwrap()));
}

#[test]
fn an_etag_that_is_not_a_pool_revision_is_refused() {
    let mut f = Fixture::new("obj-foreign-etag");
    let mut tx = f.write();
    commit_put(&mut tx, primary("docs/a", 3, "a", "aws", "data/docs/a")).unwrap();
    tx.commit().unwrap();

    let mut put = primary("docs/a", 3, "a", "aws", "data/docs/a");
    // a member's own etag, the shape the pool must never let upward or accept
    put.condition = WriteCondition::MatchEtag(Etag::new("\"e5\"").unwrap());
    let mut tx = f.write();
    let refused = commit_put(&mut tx, put).unwrap_err();
    tx.rollback().unwrap();

    assert!(matches!(refused, ObjectError::ConditionNotMet { .. }));
}

#[test]
fn a_failed_condition_leaves_the_database_byte_for_byte() {
    let mut f = Fixture::new("obj-rollback");
    let mut set_up = primary("docs/a", 3, "a", "aws", "data/docs/a");
    set_up.condition = WriteCondition::CreateNew;
    let mut tx = f.write();
    commit_put(&mut tx, set_up).unwrap();
    tx.commit().unwrap();

    let before = snapshot(&f);

    // a put that would otherwise land a second location, bump the version and move
    // the ledger: every part of it has to vanish with the refusal
    let mut refused = replica_of(
        &primary("docs/a", 3, "a", "aws", "data/docs/a"),
        "r2",
        "data/docs/a",
    );
    refused.condition = pool(9);
    let mut tx = f.write();
    let error = commit_put(&mut tx, refused).unwrap_err();
    assert!(error.is_conflict());
    tx.rollback().unwrap();

    let after = snapshot(&f);
    assert_eq!(
        before.0, after.0,
        "the rows changed under a refused condition"
    );
    assert_eq!(before.1, after.1, "the database file changed");
    assert_eq!(before.2, after.2, "the write-ahead log changed");
    assert_eq!(f.locations("docs/a").len(), 1);
    assert_eq!(f.indexed_used("r2"), 0);
}

// ---------------------------------------------------------------------------
// the generation rule
// ---------------------------------------------------------------------------

#[test]
fn the_same_bytes_on_the_same_primary_do_not_bump() {
    let mut f = Fixture::new("obj-same-bytes");
    let base = primary("docs/a", 3, "a", "aws", "data/docs/a");
    let mut tx = f.write();
    let first = commit_put(&mut tx, base.clone()).unwrap();
    tx.commit().unwrap();
    assert_eq!(first.version, 1);

    let mut tx = f.write();
    let second = commit_put(&mut tx, base.clone()).unwrap();
    tx.commit().unwrap();
    assert_eq!(second.version, 1);
    assert!(!second.bumped);

    let mut tx = f.write();
    let third = commit_put(&mut tx, base).unwrap();
    tx.commit().unwrap();
    assert_eq!(third.version, 1);
    assert_eq!(f.object("docs/a").unwrap().modified_at_ms, 5_000);
}

#[test]
fn different_bytes_bump_the_version() {
    let mut f = Fixture::new("obj-new-bytes");
    let mut tx = f.write();
    commit_put(&mut tx, primary("docs/a", 3, "a", "aws", "data/docs/a")).unwrap();
    tx.commit().unwrap();

    // same size, different checksum: a rewrite, so the revision must move
    let mut tx = f.write();
    let outcome = commit_put(&mut tx, primary("docs/a", 3, "b", "aws", "data/docs/a")).unwrap();
    tx.commit().unwrap();
    assert_eq!(outcome.version, 2);
    assert!(outcome.bumped);

    // different size with the checksum left unknown also moves it
    let mut tx = f.write();
    let mut grown = primary("docs/a", 30, "b", "aws", "data/docs/a");
    grown.checksum = None;
    let outcome = commit_put(&mut tx, grown).unwrap();
    tx.commit().unwrap();
    assert_eq!(outcome.version, 3);
}

#[test]
fn a_replica_commit_does_not_bump_the_version() {
    let mut f = Fixture::new("obj-replica-no-bump");
    let base = primary("docs/a", 3, "a", "aws", "data/docs/a");
    let mut tx = f.write();
    commit_put(&mut tx, base.clone()).unwrap();
    tx.commit().unwrap();

    let mut tx = f.write();
    let outcome = commit_put(&mut tx, replica_of(&base, "r2", "data/docs/a")).unwrap();
    tx.commit().unwrap();

    assert_eq!(outcome.version, 1);
    assert!(!outcome.bumped);
    assert_eq!(outcome.locations, 2);
    assert_eq!(f.locations("docs/a").len(), 2);
    assert_eq!(f.indexed_used("aws"), 3);
    assert_eq!(f.indexed_used("r2"), 3);
    assert_ledger_matches_locations(&f.db);
}

#[test]
fn a_recreate_after_delete_bumps_the_version() {
    let mut f = Fixture::new("obj-recreate");
    let base = primary("docs/a", 3, "a", "aws", "data/docs/a");
    let mut tx = f.write();
    commit_put(&mut tx, base.clone()).unwrap();
    tx.commit().unwrap();

    let mut tx = f.write();
    commit_delete(&mut tx, "docs/a", &pool(1), 6_000).unwrap();
    tx.commit().unwrap();
    assert_eq!(f.object("docs/a").unwrap().version, 1);

    let mut tx = f.write();
    let outcome = commit_put(&mut tx, base).unwrap();
    tx.commit().unwrap();
    assert_eq!(
        outcome.version, 2,
        "a key must not come back at an old revision"
    );
    assert!(outcome.bumped);
    assert!(outcome.created);
    assert_eq!(f.object("docs/a").unwrap().state, ObjectState::Live);
}

#[test]
fn a_primary_that_moves_bumps_the_version() {
    let mut f = Fixture::new("obj-primary-moves");
    let base = primary("docs/a", 3, "a", "aws", "data/docs/a");
    let mut tx = f.write();
    commit_put(&mut tx, base).unwrap();
    tx.commit().unwrap();

    // the same bytes, but the primary now lands on another member: a fork of the
    // same key, which is a content change as far as any reader is concerned
    let mut tx = f.write();
    let outcome = commit_put(&mut tx, primary("docs/a", 3, "a", "r2", "data/docs/a")).unwrap();
    tx.commit().unwrap();
    assert_eq!(outcome.version, 2);
    assert!(outcome.bumped);
}

// ---------------------------------------------------------------------------
// delete
// ---------------------------------------------------------------------------

#[test]
fn a_delete_tombstones_drops_locations_and_lowers_the_ledger() {
    let mut f = Fixture::new("obj-delete");
    let base = primary("docs/a", 8, "a", "aws", "data/docs/a");
    let mut tx = f.write();
    commit_put(&mut tx, replica_of(&base, "r2", "data/docs/a")).unwrap();
    tx.commit().unwrap();
    assert_eq!(f.indexed_used("aws"), 8);
    assert_eq!(f.indexed_used("r2"), 8);

    let mut tx = f.write();
    let outcome = commit_delete(&mut tx, "docs/a", &pool(1), 6_000).unwrap();
    tx.commit().unwrap();

    assert!(outcome.tombstoned);
    assert_eq!(outcome.locations_removed, 2);
    let row = f.object("docs/a").unwrap();
    assert_eq!(row.state, ObjectState::Deleted);
    assert!(row.is_deleted());
    assert_eq!(row.deleted_at_ms, Some(6_000));
    assert_eq!(row.version, 1, "a delete is not a write of new content");
    assert_eq!(row.size, 8);
    assert!(f.locations("docs/a").is_empty());
    assert_eq!(f.indexed_used("aws"), 0);
    assert_eq!(f.indexed_used("r2"), 0);
    assert_ledger_matches_locations(&f.db);
}

#[test]
fn a_second_delete_does_not_resurrect_the_object() {
    let mut f = Fixture::new("obj-delete-twice");
    let mut tx = f.write();
    commit_put(&mut tx, primary("docs/a", 3, "a", "aws", "data/docs/a")).unwrap();
    tx.commit().unwrap();
    let mut tx = f.write();
    commit_delete(&mut tx, "docs/a", &pool(1), 6_000).unwrap();
    tx.commit().unwrap();
    let tombstone = f.object("docs/a").unwrap();

    // the strict form says "the revision I know is live": it is not, so a refusal
    // and nothing else
    let mut tx = f.write();
    let refused = commit_delete(&mut tx, "docs/a", &pool(1), 7_000).unwrap_err();
    tx.rollback().unwrap();
    assert!(matches!(refused, ObjectError::ConditionNotMet { .. }));

    // the lenient form is already the desired end state
    let mut tx = f.write();
    let outcome = commit_delete(&mut tx, "docs/a", &WriteCondition::Unconditional, 7_000).unwrap();
    tx.commit().unwrap();
    assert!(!outcome.tombstoned);
    assert_eq!(outcome.locations_removed, 0);

    assert_eq!(f.object("docs/a").unwrap(), tombstone);
}

#[test]
fn deleting_a_key_that_never_existed_is_a_quiet_no_op() {
    let mut f = Fixture::new("obj-delete-missing");
    let mut tx = f.write();
    let outcome = commit_delete(&mut tx, "docs/ghost", &WriteCondition::Unconditional, 1).unwrap();
    tx.commit().unwrap();
    assert!(!outcome.tombstoned);
    assert!(f.object("docs/ghost").is_none());
}

// ---------------------------------------------------------------------------
// moves
// ---------------------------------------------------------------------------

#[test]
fn a_move_keeps_the_version_and_only_moves_the_location() {
    let mut f = Fixture::new("obj-move");
    let mut tx = f.write();
    commit_put(&mut tx, primary("docs/a", 8, "a", "aws", "data/docs/a")).unwrap();
    tx.commit().unwrap();

    let mut tx = f.write();
    swap_location(
        &mut tx,
        LocationSwap {
            key: "docs/a".to_owned(),
            from: "aws".to_owned(),
            to: "r2".to_owned(),
            physical_key: "r2/docs/a".to_owned(),
            key_digest: Some("blake3:deadbeef".to_owned()),
            endpoint_fingerprint: Some("sha256:cafe".to_owned()),
            member_etag: Some("\"e7\"".to_owned()),
            member_size: Some(8),
            expected_version: 1,
            now_ms: 9_000,
        },
    )
    .unwrap();
    tx.commit().unwrap();

    let row = f.object("docs/a").unwrap();
    assert_eq!(row.version, 1, "a move does not change the revision");
    assert_eq!(row.modified_at_ms, 5_000, "a move is not a write");

    let locations = f.locations("docs/a");
    assert_eq!(locations.len(), 1);
    assert_eq!(locations[0].member_id, "r2");
    assert_eq!(locations[0].physical_key, "r2/docs/a");
    assert_eq!(locations[0].role, LocationRole::Primary);
    assert_eq!(locations[0].state, LocationState::Present);
    assert_eq!(locations[0].verified_at_ms, Some(9_000));
    assert_eq!(locations[0].key_digest.as_deref(), Some("blake3:deadbeef"));
    assert_eq!(f.indexed_used("aws"), 0);
    assert_eq!(f.indexed_used("r2"), 8);
    assert_ledger_matches_locations(&f.db);
}

#[test]
fn a_move_refuses_a_version_the_object_is_not_at() {
    let mut f = Fixture::new("obj-move-conflict");
    let mut tx = f.write();
    commit_put(&mut tx, primary("docs/a", 8, "a", "aws", "data/docs/a")).unwrap();
    tx.commit().unwrap();
    let before = snapshot(&f);

    let mut tx = f.write();
    let refused = swap_location(
        &mut tx,
        LocationSwap {
            key: "docs/a".to_owned(),
            from: "aws".to_owned(),
            to: "r2".to_owned(),
            physical_key: "r2/docs/a".to_owned(),
            key_digest: None,
            endpoint_fingerprint: None,
            member_etag: None,
            member_size: None,
            expected_version: 2,
            now_ms: 9_000,
        },
    )
    .unwrap_err();
    tx.rollback().unwrap();

    assert!(matches!(
        refused,
        ObjectError::VersionConflict {
            expected: 2,
            found: 1,
            ..
        }
    ));
    let after = snapshot(&f);
    assert_eq!(before, after);
}

#[test]
fn a_move_of_a_copy_that_is_not_there_is_refused() {
    let mut f = Fixture::new("obj-move-missing");
    let mut tx = f.write();
    commit_put(&mut tx, primary("docs/a", 8, "a", "aws", "data/docs/a")).unwrap();
    tx.commit().unwrap();

    let mut tx = f.write();
    let refused = swap_location(
        &mut tx,
        LocationSwap {
            key: "docs/a".to_owned(),
            from: "r2".to_owned(),
            to: "aws".to_owned(),
            physical_key: "data/docs/a".to_owned(),
            key_digest: None,
            endpoint_fingerprint: None,
            member_etag: None,
            member_size: None,
            expected_version: 1,
            now_ms: 9_000,
        },
    )
    .unwrap_err();
    tx.rollback().unwrap();
    assert!(matches!(refused, ObjectError::LocationNotFound { .. }));
}

// ---------------------------------------------------------------------------
// copies
// ---------------------------------------------------------------------------

#[test]
fn a_primary_and_a_replica_on_different_members_coexist() {
    let mut f = Fixture::new("obj-two-members");
    let base = primary("docs/a", 8, "a", "aws", "data/docs/a");
    let mut tx = f.write();
    commit_put(&mut tx, replica_of(&base, "r2", "data/docs/a")).unwrap();
    tx.commit().unwrap();

    let mut locations = f.locations("docs/a");
    locations.sort_by(|left, right| left.member_id.cmp(&right.member_id));
    assert_eq!(locations.len(), 2);
    assert_eq!(locations[0].member_id, "aws");
    assert_eq!(locations[0].role, LocationRole::Primary);
    assert_eq!(locations[1].member_id, "r2");
    assert_eq!(locations[1].role, LocationRole::Replica);
    assert_eq!(locations[1].member_etag.as_deref(), Some("\"e9\""));
    assert_eq!(f.object("docs/a").unwrap().copies_expected, 1);
    assert_ledger_matches_locations(&f.db);
}

#[test]
fn a_second_copy_on_the_same_member_replaces_the_first() {
    let mut f = Fixture::new("obj-upsert");
    let mut tx = f.write();
    commit_put(&mut tx, primary("docs/a", 8, "a", "aws", "data/docs/a")).unwrap();
    tx.commit().unwrap();

    // the same member, a new physical key, the same bytes: the primary key on
    // (object_key, member_id) must replace the row instead of stacking a second one
    let mut tx = f.write();
    let outcome = commit_put(&mut tx, primary("docs/a", 8, "a", "aws", "data/other/a")).unwrap();
    tx.commit().unwrap();
    assert_eq!(outcome.locations, 1);

    let locations = f.locations("docs/a");
    assert_eq!(locations.len(), 1, "one copy per member, by construction");
    assert_eq!(locations[0].physical_key, "data/other/a");
    assert_eq!(
        f.indexed_used("aws"),
        8,
        "the ledger counts one copy, not two"
    );
    assert_ledger_matches_locations(&f.db);
}

#[test]
fn a_missing_copy_leaves_the_object_and_copies_expected_alone() {
    let mut f = Fixture::new("obj-mark-missing");
    let mut base = primary("docs/a", 8, "a", "aws", "data/docs/a");
    base.copies_expected = 2;
    let mut tx = f.write();
    commit_put(&mut tx, replica_of(&base, "r2", "data/docs/a")).unwrap();
    tx.commit().unwrap();
    let before = f.object("docs/a").unwrap();

    let mut tx = f.write();
    mark_location(&mut tx, "docs/a", "r2", LocationState::Missing, 9_000).unwrap();
    tx.commit().unwrap();

    // a lost copy is not a lost file
    let after = f.object("docs/a").unwrap();
    assert_eq!(after, before);
    assert_eq!(after.copies_expected, 2);
    assert_eq!(after.state, ObjectState::Live);

    let replica = f
        .locations("docs/a")
        .into_iter()
        .find(|location| location.member_id == "r2")
        .unwrap();
    assert_eq!(replica.state, LocationState::Missing);
    assert_eq!(replica.verified_at_ms, Some(9_000));
    assert_eq!(f.indexed_used("r2"), 8, "a missing copy is still a bill");
    assert_ledger_matches_locations(&f.db);
}

#[test]
fn marking_a_copy_that_is_not_there_is_refused() {
    let mut f = Fixture::new("obj-mark-missing-copy");
    let mut tx = f.write();
    commit_put(&mut tx, primary("docs/a", 8, "a", "aws", "data/docs/a")).unwrap();
    tx.commit().unwrap();

    let mut tx = f.write();
    let refused =
        mark_location(&mut tx, "docs/a", "r2", LocationState::Present, 9_000).unwrap_err();
    tx.rollback().unwrap();
    assert!(matches!(refused, ObjectError::LocationNotFound { .. }));

    let mut tx = f.write();
    mark_location(&mut tx, "docs/a", "aws", LocationState::Present, 9_000).unwrap();
    tx.commit().unwrap();
    let location = f.locations("docs/a").remove(0);
    assert_eq!(location.state, LocationState::Present);
    assert_eq!(location.verified_at_ms, Some(9_000));
}

#[test]
fn an_object_that_grows_moves_every_copy_without_a_size_of_its_own() {
    let mut f = Fixture::new("obj-grow");
    let base = primary("docs/a", 10, "a", "aws", "data/docs/a");
    let mut tx = f.write();
    commit_put(&mut tx, replica_of(&base, "r2", "data/docs/a")).unwrap();
    tx.commit().unwrap();
    assert_eq!(f.indexed_used("aws"), 10);
    assert_eq!(f.indexed_used("r2"), 10);

    // neither copy reports a size of its own, so both follow the object's size
    let mut grown = primary("docs/a", 30, "b", "aws", "data/docs/a");
    grown.locations = replica_of(&base, "r2", "data/docs/a").locations;
    let mut tx = f.write();
    commit_put(&mut tx, grown).unwrap();
    tx.commit().unwrap();

    assert_eq!(f.indexed_used("aws"), 30);
    assert_eq!(f.indexed_used("r2"), 30);
    assert_ledger_matches_locations(&f.db);
}

// ---------------------------------------------------------------------------
// the ledger invariant, and the write paths that must not break it
// ---------------------------------------------------------------------------

#[test]
fn the_ledger_invariant_catches_a_location_written_outside_the_commit() {
    let mut f = Fixture::new("obj-ledger-invariant");
    let mut tx = f.write();
    commit_put(&mut tx, primary("docs/a", 8, "a", "aws", "data/docs/a")).unwrap();
    tx.commit().unwrap();
    // the honest path keeps the number in step
    assert_ledger_matches_locations(&f.db);

    // the bug this invariant exists to stop: a location row added behind the
    // commit's back, with no adjustment to the member it lands on
    f.db.execute(
        "INSERT INTO locations(object_key, member_id, physical_key, role, state, written_at_ms)
         VALUES ('docs/a', 'r2', 'data/docs/a', 'replica', 'present', 1)",
        [],
    )
    .unwrap();

    let caught = std::panic::catch_unwind(AssertUnwindSafe(|| {
        assert_ledger_matches_locations(&f.db);
    }));
    assert!(
        caught.is_err(),
        "a location without its ledger adjustment must not pass the invariant"
    );
}

#[test]
fn a_delete_that_would_drive_the_ledger_negative_is_refused_not_clamped() {
    let mut f = Fixture::new("obj-ledger-negative");
    let mut tx = f.write();
    commit_put(&mut tx, primary("docs/a", 8, "a", "aws", "data/docs/a")).unwrap();
    tx.commit().unwrap();

    // somebody else's hand moved the number under the copy: the delete that takes
    // the copy away must refuse, because a clamp would hide the drift
    f.db.execute(
        "UPDATE capacity SET indexed_used = 0 WHERE member_id = 'aws'",
        [],
    )
    .unwrap();
    let mut tx = f.write();
    let refused =
        commit_delete(&mut tx, "docs/a", &WriteCondition::Unconditional, 6_000).unwrap_err();
    tx.rollback().unwrap();
    assert!(
        matches!(
            refused,
            ObjectError::Ledger(LedgerError::IndexedBelowZero { .. })
        ),
        "expected the ledger's refusal, got {refused:?}"
    );

    // the rollback left the object and its copy exactly where they were
    assert_eq!(f.locations("docs/a").len(), 1);
    assert!(!f.object("docs/a").unwrap().is_deleted());
}

#[test]
fn a_member_without_a_ledger_row_gets_one_on_its_first_copy() {
    let mut f = Fixture::new("obj-ledger-row");
    // a member added before the ledger caught up: no capacity row yet
    f.db.execute("DELETE FROM capacity WHERE member_id = 'r2'", [])
        .unwrap();

    let base = primary("docs/a", 5, "a", "aws", "data/docs/a");
    let mut tx = f.write();
    commit_put(&mut tx, replica_of(&base, "r2", "data/docs/a")).unwrap();
    tx.commit().unwrap();

    assert_eq!(
        f.indexed_used("r2"),
        5,
        "the first copy brings the ledger row"
    );
    assert_ledger_matches_locations(&f.db);
}

#[test]
fn a_put_that_names_no_location_is_refused() {
    let mut f = Fixture::new("obj-no-location");
    let put = CommittedPut::new("docs/a", 8, ObjectOrigin::Created, 5_000);
    let mut tx = f.write();
    let refused = commit_put(&mut tx, put).unwrap_err();
    tx.rollback().unwrap();
    assert!(matches!(refused, ObjectError::NoLocation { .. }));
    assert!(f.object("docs/a").is_none());
}

// ---------------------------------------------------------------------------
// the readers work on both a transaction and a connection
// ---------------------------------------------------------------------------

#[test]
fn the_readers_work_on_a_transaction_and_on_a_connection() {
    let mut f = Fixture::new("obj-readers");
    let mut tx = f.write();
    commit_put(&mut tx, primary("docs/a", 3, "a", "aws", "data/docs/a")).unwrap();
    tx.commit().unwrap();

    // a &Transaction derefs to a &Connection, so the same mapper serves both the
    // write path (mid-transaction) and a caller reading without one
    let tx = f.write();
    let inside = object_get(&tx, "docs/a").unwrap().unwrap();
    let inside_locations = locations_of(&tx, "docs/a").unwrap();
    tx.rollback().unwrap();

    let outside = object_get(&f.db, "docs/a").unwrap().unwrap();
    let outside_locations = locations_of(&f.db, "docs/a").unwrap();

    assert_eq!(inside, outside);
    assert_eq!(inside_locations, outside_locations);
    assert_eq!(object_get(&f.db, "docs/ghost").unwrap(), None);
    assert!(locations_of(&f.db, "docs/ghost").unwrap().is_empty());
}

#[test]
fn the_catalog_still_reports_its_own_schema_after_all_of_this() {
    let f = Fixture::new("obj-schema");
    assert_eq!(f.catalog.schema_version(), 2);
    assert!(!f.catalog.epoch().is_empty());
}
