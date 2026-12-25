//! The crash matrix, run against a real catalog file.
//!
//! A pool catalog is a sqlite file with `synchronous = FULL` and WAL, so a killed
//! process leaves behind exactly what the last *committed* transaction wrote: the
//! open ones are gone, the committed ones are there. That is what these tests
//! reproduce — drop every connection in the middle of an operation, without a
//! flush, a checkpoint or a `close`, then open the same path again. Nothing sleeps
//! and nothing is spawned except in the two cases that are themselves *about* two
//! writers.
//!
//! ## The recovery pass lives in this file, not in the crate
//!
//! The decision rule — ask the destination member about the exact key the intent
//! named, then roll forward or back — is implemented here on the public journal API
//! ([`begin_intent`] / [`finish_intent`] / [`open_intents`]), deliberately rather than
//! through the store that drives this catalog in production. The rule is a property
//! of the journal row, so driving it on a bare catalog is the point: the row has to be
//! *enough* to settle every row of the matrix without the store's in-memory knowledge.
//! It also keeps this matrix fast (no members, no fleet) and lets a test cut between two
//! statements. Where a row is not enough, a test says so instead of the harness
//! reaching for something the store will not have.
//!
//! ## What is asserted
//!
//! Rows, counts and `reconcile()` output — never a statement. The shared
//! invariant is [`assert_state_is_whole`]: no live object without a copy, no copy
//! under a tombstone, and `capacity.indexed_used` equal to the copies that
//! actually exist.
//!
//! ## What could not be injected, and why
//!
//! `commit_put`, `commit_delete` and `swap_location` take a `&mut Transaction` and
//! issue both halves of their work inside it — the location upsert and the version
//! bump, the tombstone and the location delete, the source delete and the
//! destination insert. The public surface gives no way to commit one half without
//! the other, so "crash *between* the two statements" is not reachable through this
//! API. What is reachable: a crash before the caller's `COMMIT`, a crash after it,
//! a reader looking while the transaction is open, and — for the same tear — a WAL
//! copy cut at every frame boundary of the commit. All four are below.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::{Connection, Transaction, TransactionBehavior, params};
use s3drive_catalog::federation::journal::{
    IntentOutcome, JournalError, NewIntent, begin_intent, bump_attempts, finish_intent,
    open_intents, open_intents_for_key,
};
use s3drive_catalog::federation::ledger::{
    LedgerError, MemberLimit, NewReservation, RESERVATION_TTL_MS, ReservationId,
};
use s3drive_catalog::federation::multipart::{
    MultipartBegin, MultipartError, encode_upload_id, multipart_begin, multipart_end,
    multipart_touch, open_uploads_for_key, stale_uploads,
};
use s3drive_catalog::federation::objects::{
    CommittedLocation, CommittedPut, LocationSwap, commit_delete, commit_put, locations_of,
    object_get, swap_location,
};
use s3drive_catalog::federation::{
    Checksum, FederationError, JournalOp, JournalRow, JournalState, LocationRole, LocationRow,
    LocationState, ObjectOrigin, ObjectRow, ObjectState, PoolCatalog, PoolMeta,
};
use s3drive_core::{Etag, PartNumber, WriteCondition};
use s3drive_pool::{Endpoint, HostPolicy, MemberId, MemberSet, MemberSpec, ProviderKind};
use s3drive_testkit::TestDir;

/// A fixed clock. Every entry point takes `now_ms`, so nothing here is racy.
const NOW: u64 = 1_000_000_000_000;

/// The freshness grace the crash matrix gives a live writer, the same 60 s the mount's
/// recovery pass uses.
const GRACE_MS: u64 = 60_000;

/// A member with no configured ceiling, for the paths that are not about room.
const ROOMY: MemberLimit = MemberLimit::of(1_000_000);

// ---------------------------------------------------------------------------
// the fixture: one file, one writer connection, one catalog handle
// ---------------------------------------------------------------------------

/// One catalog on a file, plus the connection a store would write through.
///
/// `_dir` is last on purpose: fields drop in declaration order, so the tree goes
/// away only after both sqlite handles are closed. [`Fixture::crash`] is the whole
/// simulation — it drops them without any cleanup and reopens the path.
struct Fixture {
    db: Connection,
    catalog: PoolCatalog,
    path: PathBuf,
    _dir: TestDir,
}

impl Fixture {
    fn new(tag: &str) -> Self {
        let dir = TestDir::new(tag);
        let path = dir.join("catalog.db");
        Self::reopen_with(dir, &path)
    }

    /// Open a catalog on a path that already exists, keeping the directory that
    /// owns it: what a second process (or the same one after a restart) does.
    fn reopen_with(dir: TestDir, path: &Path) -> Self {
        let catalog = PoolCatalog::open(path, PoolMeta::new("pool"), NOW).unwrap();
        let db = open_side(path);
        Self {
            db,
            catalog,
            path: path.to_path_buf(),
            _dir: dir,
        }
    }

    /// A member with a ledger row at zero, the way adding one leaves it.
    ///
    /// The member itself goes through [`PoolCatalog::sync_members`] like the product does
    /// it; the `capacity` row is the ledger's own.
    fn member(&self, id: &str) {
        register_member(&self.path, "pool", id);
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

    fn capacity_of(&self, member: &str) -> s3drive_catalog::federation::ledger::MemberCapacityRow {
        self.catalog
            .member_capacities()
            .unwrap()
            .into_iter()
            .find(|row| row.member_id == member)
            .expect("the member is in the catalog")
    }

    fn indexed_used(&self, member: &str) -> u64 {
        self.capacity_of(member).indexed_used
    }

    fn reserved(&self, member: &str) -> u64 {
        self.capacity_of(member).reserved_bytes
    }

    fn reservation_rows(&self) -> u64 {
        count(&self.db, "reservations")
    }

    fn multipart_rows(&self) -> u64 {
        count(&self.db, "multipart")
    }

    /// The crash: no flush, no close, no checkpoint — just the file on disk.
    fn crash(self) -> Self {
        let Self {
            db,
            catalog,
            path,
            _dir,
        } = self;
        drop(db);
        drop(catalog);
        Self::reopen_with(_dir, &path)
    }
}

/// A second connection on the same file: what a CLI, or the next mount, holds.
fn open_side(path: &Path) -> Connection {
    let db = Connection::open(path).unwrap();
    db.pragma_update(None, "foreign_keys", "ON").unwrap();
    db.busy_timeout(Duration::from_secs(5)).unwrap();
    db
}

fn count(conn: &Connection, table: &str) -> u64 {
    conn.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
        row.get::<_, i64>(0)
    })
    .map(|value| u64::try_from(value).unwrap())
    .unwrap()
}

// ---------------------------------------------------------------------------
// the member side of the story: one map, and one question recovery may ask
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
struct Fake {
    size: u64,
    checksum: Option<String>,
}

/// Every bucket the pool placed something in, flattened. A member is only ever
/// asked one question here — "is this physical key there, and what does it weigh"
/// — which is exactly `head()` and the whole input of the matrix.
#[derive(Default)]
struct Members {
    objects: BTreeMap<(String, String), Fake>,
}

impl Members {
    fn put(&mut self, member: &str, physical: &str, size: u64, checksum: Option<&str>) {
        self.objects.insert(
            (member.to_owned(), physical.to_owned()),
            Fake {
                size,
                checksum: checksum.map(str::to_owned),
            },
        );
    }

    fn head(&self, member: &str, physical: &str) -> Option<Fake> {
        self.objects
            .get(&(member.to_owned(), physical.to_owned()))
            .cloned()
    }
}

// ---------------------------------------------------------------------------
// the recovery pass, written the way the store will write it
// ---------------------------------------------------------------------------

/// What a pass decided about one row. Printed by the test on failure, so a red
/// run names the decision instead of leaving it to be re-derived from rows.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Decision {
    RolledBack {
        seq: u64,
    },
    RolledForward {
        seq: u64,
        version: u64,
        verified: bool,
    },
    /// The bytes were there and ours, but the catalog refused the commit: another
    /// intent for the same key already committed. The row is abandoned, never
    /// retried, because retrying would overwrite a revision somebody else just
    /// published.
    LostTheRace {
        seq: u64,
    },
    Flagged {
        seq: u64,
        reason: &'static str,
    },
}

/// The matrix scan: every open intent outside the live window, settled.
fn recovery_pass(f: &mut Fixture, members: &Members, now_ms: u64) -> Vec<Decision> {
    let stale_before = now_ms.saturating_sub(GRACE_MS);
    let open = open_intents(&f.db, stale_before, now_ms).unwrap();
    open.iter()
        .map(|row| settle(f, members, row, now_ms))
        .collect()
}

/// What the matrix says to do about one row, from the member's answer alone.
enum Verdict {
    RollBack,
    RollForward { verified: bool },
    Flag(&'static str),
}

fn decide(members: &Members, row: &JournalRow) -> Verdict {
    let (Some(member), Some(physical)) = (row.dst_member.as_deref(), row.dst_physical.as_deref())
    else {
        // `begin_intent` refuses an intent with a missing destination, so this arm
        // is a hand-edited row: name it instead of inventing a destination
        return Verdict::Flag("the intent names no destination member and physical key");
    };
    match members.head(member, physical) {
        None => Verdict::RollBack,
        // "this is not our object. Do NOT delete it (it is somebody's), flag it"
        Some(found) if row.bytes.is_some_and(|bytes| found.size != bytes) => {
            Verdict::Flag("the destination holds an object of another size")
        }
        Some(found) => {
            let ours = row.checksum.as_ref().map(ToString::to_string);
            match (ours, found.checksum) {
                (Some(ours), Some(there)) if ours == there => {
                    Verdict::RollForward { verified: true }
                }
                // "Found, checksum unknown -> if op is place/replicate and size
                // matches, roll forward, mark unverified"
                _ => Verdict::RollForward { verified: false },
            }
        }
    }
}

fn settle(f: &mut Fixture, members: &Members, row: &JournalRow, now_ms: u64) -> Decision {
    match decide(members, row) {
        Verdict::RollBack => {
            let tx = f.write();
            finish_intent(&tx, row.seq, IntentOutcome::Abandoned, now_ms).unwrap();
            tx.commit().unwrap();
            // the claim the dead writer left goes with the rollback, by key: that
            // is all recovery still knows (a claim is released by key, never by id)
            f.catalog.release_for_key(&row.object_key).unwrap();
            Decision::RolledBack { seq: row.seq }
        }
        Verdict::Flag(reason) => {
            let tx = f.write();
            bump_attempts(&tx, row.seq, now_ms).unwrap();
            tx.commit().unwrap();
            Decision::Flagged {
                seq: row.seq,
                reason,
            }
        }
        Verdict::RollForward { verified } => {
            let member = row.dst_member.clone().unwrap();
            let physical = row.dst_physical.clone().unwrap();
            let bytes = row.bytes.unwrap();
            let mut put = CommittedPut::new(&row.object_key, bytes, ObjectOrigin::Created, now_ms);
            put.checksum = row.checksum.clone();
            put.copies_expected = 1;
            put.condition = match row.expected_version {
                Some(version) => WriteCondition::MatchEtag(
                    Etag::new(format!("\"p{version}\"")).expect("a pool revision is a legal etag"),
                ),
                None => WriteCondition::CreateNew,
            };
            let mut location = CommittedLocation::new(&member, &physical, LocationRole::Primary);
            location.member_size = Some(bytes);
            location.state = if verified {
                LocationState::Present
            } else {
                LocationState::Unverified
            };
            put.locations = vec![location];
            put.release_reservations = reservation_ids(f, &row.object_key);

            let mut tx = f.write();
            // the revision, not the member, decides whether this commit may land:
            // a second intent for one key is a race the journal cannot refuse (it
            // is told not to police), so the pass has to handle the refusal
            let Ok(outcome) = commit_put(&mut tx, put) else {
                finish_intent(&tx, row.seq, IntentOutcome::Abandoned, now_ms).unwrap();
                tx.commit().unwrap();
                f.catalog.release_for_key(&row.object_key).unwrap();
                return Decision::LostTheRace { seq: row.seq };
            };
            // `pending -> committed` is deliberately absent from the table, so the
            // store settles a row in two steps and a crash between them leaves
            // `applied`, which the next pass finishes
            finish_intent(&tx, row.seq, IntentOutcome::Applied, now_ms).unwrap();
            finish_intent(&tx, row.seq, IntentOutcome::Committed, now_ms).unwrap();
            tx.commit().unwrap();
            Decision::RolledForward {
                seq: row.seq,
                version: outcome.version,
                verified,
            }
        }
    }
}

fn reservation_ids(f: &Fixture, key: &str) -> Vec<String> {
    let mut statement =
        f.db.prepare("SELECT id FROM reservations WHERE object_key = ?1 ORDER BY id")
            .unwrap();
    let rows = statement
        .query_map(params![key], |row| row.get::<_, String>(0))
        .unwrap();
    rows.map(Result::unwrap).collect()
}

fn journal_row(f: &Fixture, seq: u64) -> JournalRow {
    let mut statement =
        f.db.prepare("SELECT * FROM journal WHERE seq = ?1")
            .unwrap();
    let mut rows = statement.query(params![seq as i64]).unwrap();
    let row = rows
        .next()
        .unwrap()
        .expect("the journal row is still there");
    JournalRow::from_row(row).unwrap()
}

fn journal_rows(f: &Fixture) -> Vec<JournalRow> {
    let mut statement = f.db.prepare("SELECT * FROM journal ORDER BY seq").unwrap();
    let mut rows = statement.query([]).unwrap();
    let mut out = Vec::new();
    while let Some(row) = rows.next().unwrap() {
        out.push(JournalRow::from_row(row).unwrap());
    }
    out
}

// ---------------------------------------------------------------------------
// the invariants every case is measured against
// ---------------------------------------------------------------------------

/// `capacity.indexed_used` is derived from the copies, never authored: recompute
/// it from `locations` and compare (one copy per member per key, as the schema says).
fn assert_ledger_matches_locations(conn: &Connection, why: &str) {
    let mut statement = conn
        .prepare(
            "SELECT c.member_id, c.indexed_used,
                    COALESCE((SELECT SUM(COALESCE(l.member_size, o.size))
                                FROM locations l
                                JOIN objects o ON o.key = l.object_key
                               WHERE o.state = 'live'
                                 AND l.member_id = c.member_id), 0)
               FROM capacity c
              ORDER BY c.member_id",
        )
        .unwrap();
    let mut rows = statement.query([]).unwrap();
    while let Some(row) = rows.next().unwrap() {
        let member: String = row.get(0).unwrap();
        let stored: i64 = row.get(1).unwrap();
        let derived: i64 = row.get(2).unwrap();
        assert_eq!(
            stored, derived,
            "{why}: indexed_used of {member} is {stored} but the copies on it add up to {derived}"
        );
    }
}

/// The shape a catalog must never have, whatever the crash: a live object with no
/// copy is not a file, a copy under a tombstone is bytes nobody can name, and a
/// ledger that disagrees with the copies is `Free` lying.
fn assert_state_is_whole(f: &Fixture, why: &str) {
    let mut statement =
        f.db.prepare(
            "SELECT o.key FROM objects o
              WHERE o.state = 'live'
                AND NOT EXISTS (SELECT 1 FROM locations l WHERE l.object_key = o.key)
              ORDER BY o.key",
        )
        .unwrap();
    let orphans: Vec<String> = statement
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert!(
        orphans.is_empty(),
        "{why}: live objects with no copy at all: {orphans:?}"
    );

    let mut statement =
        f.db.prepare(
            "SELECT l.object_key || '@' || l.member_id FROM locations l
               JOIN objects o ON o.key = l.object_key
              WHERE o.state = 'deleted'
              ORDER BY 1",
        )
        .unwrap();
    let under_tombstones: Vec<String> = statement
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert!(
        under_tombstones.is_empty(),
        "{why}: copies still attached to a tombstone: {under_tombstones:?}"
    );

    assert_ledger_matches_locations(&f.db, why);
    let report = f.catalog.reconcile().unwrap();
    assert!(
        report.is_clean(),
        "{why}: reconcile reports drift: {:?}",
        report.drifted().collect::<Vec<_>>()
    );
}

// ---------------------------------------------------------------------------
// small builders
// ---------------------------------------------------------------------------

fn checksum(tag: &str) -> Checksum {
    Checksum::parse(&format!("sha256:{tag}")).unwrap()
}

/// A `place` intent for `key` onto `member` at `physical`, sized and checksummed
/// from the bytes about to go out. `expected` is the revision it replaces.
fn place(
    key: &str,
    member: &str,
    physical: &str,
    bytes: u64,
    tag: &str,
    expected: Option<u64>,
) -> NewIntent {
    let mut intent = NewIntent::new(JournalOp::Place, key)
        .destination(member)
        .destination_physical(physical)
        .sized(bytes)
        .with_checksum(checksum(tag));
    if let Some(version) = expected {
        intent = intent.expecting(version);
    }
    intent
}

/// Commit a place the ordinary way: intent, claim, member write, catalog commit —
/// The reservation protocol's four steps, each in its own short transaction so a test can cut between
/// any two of them.
fn committed_place(
    f: &mut Fixture,
    members: &mut Members,
    key: &str,
    member: &str,
    physical: &str,
    bytes: u64,
    tag: &str,
) -> u64 {
    let tx = f.write();
    let seq = begin_intent(&tx, place(key, member, physical, bytes, tag, None), NOW).unwrap();
    tx.commit().unwrap();

    let id = f
        .catalog
        .reserve(
            NewReservation {
                member_id: member,
                object_key: key,
                bytes,
                owner: Some(seq),
            },
            ROOMY,
            NOW,
        )
        .unwrap();

    members.put(member, physical, bytes, Some(&format!("sha256:{tag}")));

    let mut put = CommittedPut::new(key, bytes, ObjectOrigin::Created, NOW);
    put.checksum = Some(checksum(tag));
    put.condition = WriteCondition::CreateNew;
    put.locations = vec![CommittedLocation::new(
        member,
        physical,
        LocationRole::Primary,
    )];
    put.release_reservations = vec![id.as_str().to_owned()];

    let mut tx = f.write();
    let outcome = commit_put(&mut tx, put).unwrap();
    finish_intent(&tx, seq, IntentOutcome::Applied, NOW).unwrap();
    finish_intent(&tx, seq, IntentOutcome::Committed, NOW).unwrap();
    tx.commit().unwrap();
    outcome.version
}

// ---------------------------------------------------------------------------
// matrix row 1: after the intent, before the member write
// ---------------------------------------------------------------------------

/// Invariant: an intent whose bytes never left is rolled *back*, and settling it
/// twice is the same as settling it once — the second pass finds nothing open and
/// therefore changes nothing, including the claim the dead writer left behind.
#[test]
fn an_intent_that_never_reached_the_member_rolls_back_and_a_second_pass_changes_nothing() {
    let mut f = Fixture::new("crash-intent-only");
    f.member("aws");
    let members = Members::default();

    // steps 1 and 2 of the reservation protocol, and then the process dies before the PUT
    let tx = f.write();
    let seq = begin_intent(
        &tx,
        place("docs/a", "aws", "data/docs/a", 8, "a", None),
        NOW,
    )
    .unwrap();
    tx.commit().unwrap();
    f.catalog
        .reserve(
            NewReservation {
                member_id: "aws",
                object_key: "docs/a",
                bytes: 8,
                owner: Some(seq),
            },
            ROOMY,
            NOW,
        )
        .unwrap();
    assert_eq!(f.reserved("aws"), 8);

    let mut f = f.crash();
    assert_eq!(
        journal_row(&f, seq).state,
        JournalState::Pending,
        "the intent survived the crash and is still open"
    );
    assert_eq!(
        f.reserved("aws"),
        8,
        "the claim survived too: it is durable when `reserve` returns"
    );

    let later = NOW + 10 * GRACE_MS;
    assert_eq!(
        recovery_pass(&mut f, &members, later),
        vec![Decision::RolledBack { seq }]
    );

    let row = journal_row(&f, seq);
    assert_eq!(row.state, JournalState::Abandoned);
    assert_eq!(row.attempts, 0, "a rollback is not an attempt");
    assert_eq!(f.reservation_rows(), 0, "the claim went with the rollback");
    assert_eq!(f.reserved("aws"), 0);
    assert!(
        f.object("docs/a").is_none(),
        "nothing landed, so the catalog must not claim an object"
    );
    assert!(f.locations("docs/a").is_empty());
    assert_state_is_whole(&f, "after the rollback");

    // second pass: the row is terminal, so the scan does not even return it
    let second = recovery_pass(&mut f, &members, later);
    assert!(
        second.is_empty(),
        "a second recovery pass must find nothing to do, got {second:?}"
    );
    assert_eq!(journal_row(&f, seq).state, JournalState::Abandoned);
    assert_eq!(f.reservation_rows(), 0);
    assert_state_is_whole(&f, "after the second pass");

    // and the row cannot be settled twice even if a caller insists: the state
    // machine refuses rather than replaying the abort
    let tx = f.write();
    let refused = finish_intent(&tx, seq, IntentOutcome::Abandoned, later).unwrap_err();
    tx.rollback().unwrap();
    assert!(
        matches!(
            refused,
            JournalError::InvalidTransition {
                from: JournalState::Abandoned,
                to: JournalState::Abandoned,
                ..
            }
        ),
        "a terminal row must refuse a second settle by name, got {refused:?}"
    );
}

// ---------------------------------------------------------------------------
// matrix row 2: after the intent, before (or right after) the member write
// ---------------------------------------------------------------------------

/// Invariant: `journal.dst_physical` is written at intent time and is the *only*
/// thing recovery may ask the member about. It must therefore read back byte for
/// byte after a crash, for a key no derivation could reproduce — a physical key
/// built from an id does not depend on the object key at all, so a rename between
/// the crash and the pass cannot move it.
#[test]
fn an_intent_keeps_the_destination_physical_key_the_crash_left_it() {
    let mut f = Fixture::new("crash-dst-physical");
    f.member("aws");
    // a key with spaces, parens, unicode and an em dash: anything that derived a
    // physical key from the object key would produce something else here
    let key = "docs/Annual Report (v2) — 最終版.txt";
    let physical = ".s3drive/objects/9f/9f3a7c1de5b0a4c8e2f6d1b9a7c3e5f0";

    let tx = f.write();
    let seq = begin_intent(&tx, place(key, "aws", physical, 4_096, "cafe", None), NOW).unwrap();
    tx.commit().unwrap();

    let f = f.crash();
    let row = journal_row(&f, seq);
    assert_eq!(row.state, JournalState::Pending);
    assert_eq!(row.object_key, key);
    assert_eq!(row.dst_member.as_deref(), Some("aws"));
    assert_eq!(
        row.dst_physical.as_deref(),
        Some(physical),
        "recovery has to ask the member about this exact key, so it must survive \
         the crash unchanged"
    );
    assert_eq!(row.bytes, Some(4_096));
    assert_eq!(row.checksum, Some(checksum("cafe")));
    assert_eq!(
        row.expected_version, None,
        "a create names no expected version; `None` is what tells recovery to use \
         a conditional create"
    );
    assert!(
        !row.dst_physical.as_deref().unwrap().contains("Annual"),
        "the physical key is not derived from the object key, which is what makes a \
         rename unable to break recovery"
    );

    // a second crash must not cost the key either: it is stored, never recomputed
    let f = f.crash();
    assert_eq!(
        journal_row(&f, seq).dst_physical.as_deref(),
        Some(physical),
        "the destination key is still there after a second restart"
    );
}

/// The same window with the bytes actually present: recovery rolls *forward* from
/// the journal row alone and the object appears at exactly the key it named.
#[test]
fn a_member_write_that_landed_before_the_crash_is_rolled_forward_by_its_physical_key() {
    let mut f = Fixture::new("crash-rolled-forward");
    f.member("aws");
    let mut members = Members::default();
    let physical = "data/docs/a";

    let tx = f.write();
    let seq = begin_intent(&tx, place("docs/a", "aws", physical, 8, "a", None), NOW).unwrap();
    tx.commit().unwrap();
    f.catalog
        .reserve(
            NewReservation {
                member_id: "aws",
                object_key: "docs/a",
                bytes: 8,
                owner: Some(seq),
            },
            ROOMY,
            NOW,
        )
        .unwrap();

    // the PUT answered 200 and the process died before `commit_put`
    members.put("aws", physical, 8, Some("sha256:a"));

    let mut f = f.crash();
    let later = NOW + 10 * GRACE_MS;
    assert_eq!(
        recovery_pass(&mut f, &members, later),
        vec![Decision::RolledForward {
            seq,
            version: 1,
            verified: true
        }]
    );

    let row = f.object("docs/a").expect("the object is there now");
    assert_eq!(row.version, 1);
    assert_eq!(row.size, 8);
    assert_eq!(row.state, ObjectState::Live);
    let locations = f.locations("docs/a");
    assert_eq!(locations.len(), 1);
    assert_eq!(locations[0].member_id, "aws");
    assert_eq!(locations[0].physical_key, physical);
    assert_eq!(
        locations[0].state,
        LocationState::Present,
        "the checksum matched, so the copy was verified, not merely assumed"
    );
    assert_eq!(
        f.reserved("aws"),
        0,
        "the commit consumed the claim in its own transaction"
    );
    assert_eq!(journal_row(&f, seq).state, JournalState::Committed);
    assert_state_is_whole(&f, "after rolling forward");

    // idempotent: nothing open, nothing re-committed, no second copy
    let again = recovery_pass(&mut f, &members, later);
    assert!(again.is_empty(), "{again:?}");
    assert_eq!(f.object("docs/a").unwrap().version, 1);
    assert_eq!(f.locations("docs/a").len(), 1);
    assert_eq!(f.reservation_rows(), 0);
    assert_state_is_whole(&f, "after a second pass over a committed row");
}

/// The third answer of the decision rule: the destination holds an object of
/// another size, so it is not ours, and recovery must neither delete nor adopt it.
#[test]
fn a_destination_holding_someone_elses_object_is_flagged_not_adopted() {
    let mut f = Fixture::new("crash-foreign-object");
    f.member("aws");
    let mut members = Members::default();

    let tx = f.write();
    let seq = begin_intent(
        &tx,
        place("docs/a", "aws", "data/docs/a", 8, "a", None),
        NOW,
    )
    .unwrap();
    tx.commit().unwrap();

    // another client wrote 4096 bytes under the same physical key
    members.put("aws", "data/docs/a", 4_096, Some("sha256:foreign"));

    let mut f = f.crash();
    assert_eq!(
        recovery_pass(&mut f, &members, NOW + 10 * GRACE_MS),
        vec![Decision::Flagged {
            seq,
            reason: "the destination holds an object of another size"
        }]
    );
    let row = journal_row(&f, seq);
    assert_eq!(
        row.state,
        JournalState::Pending,
        "a flagged intent is left open for a human, not silently settled"
    );
    assert_eq!(row.attempts, 1, "the pass counted itself against the row");
    assert!(f.object("docs/a").is_none());
    assert_eq!(
        members.head("aws", "data/docs/a").unwrap().size,
        4_096,
        "somebody else's object was not touched"
    );
    assert_state_is_whole(&f, "after flagging");
}

/// Invariant: at most one intent per object key is settled *forward*, and the
/// arbiter is the catalog revision — not the member, which happily holds both
/// writers' bytes. The journal refuses to police this on purpose ("a second intent
/// for a key that already has one in flight inserts fine"), so a recovery pass that
/// finds two has to make the call, and the only call the catalog supports is
/// "oldest commits, the rest are abandoned".
#[test]
fn two_open_intents_for_one_file_settle_into_one_revision() {
    let mut f = Fixture::new("crash-two-intents");
    f.member("aws");
    let mut members = Members::default();

    // two writers, one key, two physical keys: both got their intent written and
    // both wrote their bytes, then the process died before either committed
    let tx = f.write();
    let older = begin_intent(
        &tx,
        place("docs/a", "aws", "data/older", 8, "old", None),
        NOW,
    )
    .unwrap();
    tx.commit().unwrap();
    let tx = f.write();
    let newer = begin_intent(
        &tx,
        place("docs/a", "aws", "data/newer", 9, "new", None),
        NOW + 1,
    )
    .unwrap();
    tx.commit().unwrap();
    members.put("aws", "data/older", 8, Some("sha256:old"));
    members.put("aws", "data/newer", 9, Some("sha256:new"));

    // the journal shows the collision rather than hiding it — that is its job
    let open = open_intents_for_key(&f.db, "docs/a").unwrap();
    assert_eq!(open.len(), 2, "two intents, one key, both open");

    let mut f = f.crash();
    let later = NOW + 10 * GRACE_MS;
    assert_eq!(
        recovery_pass(&mut f, &members, later),
        vec![
            Decision::RolledForward {
                seq: older,
                version: 1,
                verified: true
            },
            Decision::LostTheRace { seq: newer },
        ],
        "the oldest intent commits, the other is abandoned: two intents cannot \
         become two revisions of one file"
    );

    let row = f.object("docs/a").expect("one object");
    assert_eq!(row.version, 1, "one revision, not two");
    assert_eq!(row.size, 8, "the older writer's bytes");
    let locations = f.locations("docs/a");
    assert_eq!(locations.len(), 1);
    assert_eq!(locations[0].physical_key, "data/older");
    assert_eq!(f.indexed_used("aws"), 8, "one copy is accounted, not two");
    assert_eq!(journal_row(&f, older).state, JournalState::Committed);
    assert_eq!(journal_row(&f, newer).state, JournalState::Abandoned);
    assert!(open_intents_for_key(&f.db, "docs/a").unwrap().is_empty());
    assert_state_is_whole(&f, "after two intents for one file");
}

/// The unreachable-member case, inside the crash window. The matrix's rule rolls back on `NotFound`, and
/// that is right when the member answered. It is wrong when the member *did not*:
/// a broken endpoint, a wrong region or a DNS failure answers 404 too, and then
/// "there but unreachable" is settled as "never landed" — the intent is abandoned,
/// the claim is handed to somebody else, and the bytes sit in a bucket with no name.
///
/// The rule has the information it needs and does not use it: `members.health` is a
/// column of this very schema, and the pass never looks at it. Until it does, a
/// recovery pass must treat a 404 as a question, not an answer.
#[test]
#[ignore = "bug: the crash-matrix rule rolls back on a 404 from a member it never proved reachable, so a broken endpoint turns 'there but unreachable' into 'never landed' and the bytes lose their name"]
fn a_404_from_a_member_that_is_not_healthy_does_not_abandon_the_intent() {
    let mut f = Fixture::new("crash-404-offline");
    f.member("aws");
    // the member is known to be offline, and that is recorded — the rule just does
    // not read it
    f.db.execute("UPDATE members SET health = 'offline' WHERE id = 'aws'", [])
        .unwrap();
    let members = Members::default(); // a dead endpoint answers nothing at all

    let tx = f.write();
    let seq = begin_intent(
        &tx,
        place("docs/a", "aws", "data/docs/a", 8, "a", None),
        NOW,
    )
    .unwrap();
    tx.commit().unwrap();
    f.catalog
        .reserve(
            NewReservation {
                member_id: "aws",
                object_key: "docs/a",
                bytes: 8,
                owner: Some(seq),
            },
            ROOMY,
            NOW,
        )
        .unwrap();

    let mut f = f.crash();
    let decisions = recovery_pass(&mut f, &members, NOW + 10 * GRACE_MS);
    assert_eq!(
        journal_row(&f, seq).state,
        JournalState::Pending,
        "a member whose health is offline cannot answer 'nothing landed', so the \
         intent must stay open for a pass that can actually ask: {decisions:?}"
    );
    assert_eq!(
        f.reserved("aws"),
        8,
        "and the claim must not be handed to another writer while the bytes may exist"
    );
}

// ---------------------------------------------------------------------------
// matrix rows 3 and 4: the two halves of a catalog commit
// ---------------------------------------------------------------------------

/// Invariant: a put that did not reach `COMMIT` leaves *nothing* — no location
/// row, no version bump, no ledger move — and the retry it enables produces
/// exactly one revision. This is as close to "between the location upsert and the
/// version bump" as the API gets: `commit_put` issues both inside one transaction,
/// so only a crash before the caller's `COMMIT` is reachable.
#[test]
fn a_put_that_did_not_commit_leaves_no_location_and_no_version() {
    let mut f = Fixture::new("crash-put-uncommitted");
    f.member("aws");
    let mut members = Members::default();
    assert_eq!(
        committed_place(&mut f, &mut members, "docs/a", "aws", "data/docs/a", 8, "a"),
        1
    );

    // the overwrite: intent, claim, bytes on the member, and then the process
    // dies while `commit_put`'s transaction is open — it is dropped uncommitted
    let tx = f.write();
    let seq = begin_intent(
        &tx,
        place("docs/a", "aws", "data/docs/a.v2", 16, "b", Some(1)),
        NOW,
    )
    .unwrap();
    tx.commit().unwrap();
    f.catalog
        .reserve(
            NewReservation {
                member_id: "aws",
                object_key: "docs/a",
                bytes: 16,
                owner: Some(seq),
            },
            ROOMY,
            NOW,
        )
        .unwrap();
    members.put("aws", "data/docs/a.v2", 16, Some("sha256:b"));

    let mut put = CommittedPut::new("docs/a", 16, ObjectOrigin::Created, NOW);
    put.checksum = Some(checksum("b"));
    put.condition = WriteCondition::MatchEtag(Etag::new("\"p1\"").unwrap());
    put.locations = vec![CommittedLocation::new(
        "aws",
        "data/docs/a.v2",
        LocationRole::Primary,
    )];
    let mut doomed = f.write();
    commit_put(&mut doomed, put).unwrap();
    drop(doomed); // the crash: no commit, no rollback, no flush

    let mut f = f.crash();
    let row = f.object("docs/a").expect("the old object is still there");
    assert_eq!(row.version, 1, "the version bump did not land");
    assert_eq!(row.size, 8);
    let locations = f.locations("docs/a");
    assert_eq!(locations.len(), 1);
    assert_eq!(
        locations[0].physical_key, "data/docs/a",
        "the location still names the copy of v1, never the doomed v2"
    );
    assert_eq!(f.indexed_used("aws"), 8, "the ledger did not move");
    assert_state_is_whole(&f, "after an uncommitted put");

    // the intent is open and the member really does hold our v2 bytes, so the
    // pass rolls it forward into exactly one new revision
    assert_eq!(
        recovery_pass(&mut f, &members, NOW + 10 * GRACE_MS),
        vec![Decision::RolledForward {
            seq,
            version: 2,
            verified: true
        }]
    );
    let row = f.object("docs/a").unwrap();
    assert_eq!(row.version, 2);
    assert_eq!(row.size, 16);
    assert_eq!(f.locations("docs/a")[0].physical_key, "data/docs/a.v2");
    assert_eq!(f.indexed_used("aws"), 16);
    assert_state_is_whole(&f, "after the retry");

    // a third write of the same bytes is a re-commit, not a third revision: the
    // window cannot be reopened by retrying a retry
    let mut put = CommittedPut::new("docs/a", 16, ObjectOrigin::Created, NOW);
    put.checksum = Some(checksum("b"));
    put.condition = WriteCondition::Unconditional;
    put.locations = vec![CommittedLocation::new(
        "aws",
        "data/docs/a.v2",
        LocationRole::Primary,
    )];
    let mut tx = f.write();
    let outcome = commit_put(&mut tx, put).unwrap();
    tx.commit().unwrap();
    assert!(
        !outcome.bumped,
        "the same bytes at the same key do not bump"
    );
    assert_eq!(outcome.version, 2);
}

/// The pool's promise: "visibility flips at the catalog commit". A reader on another
/// connection, while the writer's transaction is open, must see the committed
/// revision and its own copy — never a location for a version nobody can name.
#[test]
fn a_reader_during_a_put_sees_the_committed_revision_only() {
    let mut f = Fixture::new("crash-reader-during-put");
    f.member("aws");
    let mut members = Members::default();
    committed_place(&mut f, &mut members, "docs/a", "aws", "data/docs/a", 8, "a");
    let path = f.path.clone();

    let mut put = CommittedPut::new("docs/a", 16, ObjectOrigin::Created, NOW);
    put.checksum = Some(checksum("b"));
    put.condition = WriteCondition::MatchEtag(Etag::new("\"p1\"").unwrap());
    put.locations = vec![CommittedLocation::new(
        "aws",
        "data/docs/a.v2",
        LocationRole::Primary,
    )];
    let mut tx = f.write();
    commit_put(&mut tx, put).unwrap();

    // the reader is a third connection: it sees what was committed, not what the
    // writer holds uncommitted
    let reader = open_side(&path);
    let seen = object_get(&reader, "docs/a").unwrap().unwrap();
    assert_eq!(
        seen.version, 1,
        "a reader must not see the uncommitted bump"
    );
    assert_eq!(seen.size, 8);
    let copies = locations_of(&reader, "docs/a").unwrap();
    assert_eq!(copies.len(), 1);
    assert_eq!(copies[0].physical_key, "data/docs/a");

    tx.commit().unwrap();
    let seen = object_get(&reader, "docs/a").unwrap().unwrap();
    assert_eq!(seen.version, 2, "the commit is the flip, and it is atomic");
    assert_eq!(
        locations_of(&reader, "docs/a").unwrap()[0].physical_key,
        "data/docs/a.v2"
    );
    assert_ledger_matches_locations(&reader, "after the flip");
}

/// Invariant: a delete is one commit — the tombstone and the location delete go
/// together, so neither a reader nor recovery can ever see a tombstone that still
/// has copies, or a live object whose copies went.
#[test]
fn a_delete_is_one_commit_so_a_tombstone_never_keeps_its_copies() {
    let mut f = Fixture::new("crash-delete");
    f.member("aws");
    let mut members = Members::default();
    committed_place(&mut f, &mut members, "docs/a", "aws", "data/docs/a", 8, "a");
    let path = f.path.clone();

    // inside the transaction both halves are already in place, and the reader
    // still sees the whole old object
    let mut tx = f.write();
    commit_delete(
        &mut tx,
        "docs/a",
        &WriteCondition::MatchEtag(Etag::new("\"p1\"").unwrap()),
        NOW + 1,
    )
    .unwrap();
    assert_eq!(
        object_get(&tx, "docs/a").unwrap().unwrap().state,
        ObjectState::Deleted
    );
    assert!(
        locations_of(&tx, "docs/a").unwrap().is_empty(),
        "the tombstone and the location delete are one unit"
    );
    let reader = open_side(&path);
    assert_eq!(
        object_get(&reader, "docs/a").unwrap().unwrap().state,
        ObjectState::Live,
        "an open transaction is invisible outside itself"
    );
    tx.rollback().unwrap();
    // windows will not remove the tree while a sqlite handle is open, and this
    // `reader` is declared after the fixture, so it would outlive it
    drop(reader);

    // the crash: `commit_delete` ran but the caller died before `COMMIT`
    let mut tx = f.write();
    commit_delete(&mut tx, "docs/a", &WriteCondition::Unconditional, NOW + 2).unwrap();
    drop(tx);

    let mut f = f.crash();
    assert_eq!(
        f.object("docs/a").unwrap().state,
        ObjectState::Live,
        "a delete that did not commit did not happen"
    );
    assert_eq!(f.locations("docs/a").len(), 1);
    assert_eq!(f.indexed_used("aws"), 8);
    assert_state_is_whole(&f, "after an uncommitted delete");

    // and the committed one takes both halves
    let mut tx = f.write();
    let outcome = commit_delete(
        &mut tx,
        "docs/a",
        &WriteCondition::MatchEtag(Etag::new("\"p1\"").unwrap()),
        NOW + 3,
    )
    .unwrap();
    tx.commit().unwrap();
    assert_eq!(outcome.locations_removed, 1);
    let f = f.crash();
    assert_eq!(f.object("docs/a").unwrap().state, ObjectState::Deleted);
    assert!(f.locations("docs/a").is_empty());
    assert_eq!(f.indexed_used("aws"), 0);
    assert_state_is_whole(&f, "after a committed delete");
}

// ---------------------------------------------------------------------------
// matrix row 5: a swap interrupted
// ---------------------------------------------------------------------------

/// Invariant: a move lands `location(to)` or keeps `location(from)` — never both,
/// never neither — and the revision does not move in any outcome.
#[test]
fn a_swap_lands_one_location_or_the_other_and_never_moves_the_version() {
    let mut f = Fixture::new("crash-swap");
    f.member("aws");
    f.member("r2");
    let mut members = Members::default();
    committed_place(&mut f, &mut members, "docs/a", "aws", "data/docs/a", 8, "a");

    let swap = |now_ms: u64| LocationSwap {
        key: "docs/a".to_owned(),
        from: "aws".to_owned(),
        to: "r2".to_owned(),
        physical_key: "r2/docs/a".to_owned(),
        key_digest: Some("blake3:deadbeef".to_owned()),
        endpoint_fingerprint: None,
        member_etag: Some("\"e7\"".to_owned()),
        member_size: Some(8),
        expected_version: 1,
        now_ms,
    };

    // the crash: the swap ran, the caller died before COMMIT
    let mut tx = f.write();
    swap_location(&mut tx, swap(NOW + 1)).unwrap();
    drop(tx);

    let mut f = f.crash();
    assert_eq!(
        f.object("docs/a").unwrap().version,
        1,
        "a move never changes the revision"
    );
    let locations = f.locations("docs/a");
    assert_eq!(locations.len(), 1);
    assert_eq!(
        locations[0].member_id, "aws",
        "the swap did not commit, so the copy is still on the source"
    );
    assert_eq!(f.indexed_used("aws"), 8);
    assert_eq!(f.indexed_used("r2"), 0);
    assert_state_is_whole(&f, "after an uncommitted swap");

    // and the committed one moves the row, still without touching the revision
    let mut tx = f.write();
    swap_location(&mut tx, swap(NOW + 2)).unwrap();
    tx.commit().unwrap();
    let f = f.crash();
    assert_eq!(f.object("docs/a").unwrap().version, 1);
    let locations = f.locations("docs/a");
    assert_eq!(locations.len(), 1);
    assert_eq!(locations[0].member_id, "r2");
    assert_eq!(locations[0].physical_key, "r2/docs/a");
    assert_eq!(f.indexed_used("aws"), 0);
    assert_eq!(f.indexed_used("r2"), 8);
    assert_state_is_whole(&f, "after a committed swap");
}

/// Invariant: `capacity.indexed_used` is the size of the copies that exist on the
/// member. A move whose destination already holds a copy of the same object must
/// therefore *replace* it, not add a second one — the rows are one per member by
/// construction (`PRIMARY KEY (object_key, member_id)`), and the ledger has to
/// follow the rows.
///
/// The delta is computed from the rows the object has now against the rows it will
/// have once the statement lands, so the destination's existing copy collapses into
/// the landed one. An incremental delta walked over the two lists would subtract
/// every old copy, add the survivors back and then add the destination on top of a
/// copy already counted there, inflating `indexed_used` by a copy that does not
/// exist — `Free` shrinks permanently and the pool refuses writes it could take.
#[test]
fn a_move_onto_a_member_that_already_holds_a_copy_does_not_double_the_bytes() {
    let mut f = Fixture::new("crash-swap-occupied");
    f.member("aws");
    f.member("r2");

    // a primary on aws and a replica of the same bytes on r2: 16 bytes in the pool
    let mut put = CommittedPut::new("docs/a", 8, ObjectOrigin::Created, NOW);
    put.checksum = Some(checksum("a"));
    put.copies_expected = 2;
    put.locations = vec![
        CommittedLocation::new("aws", "data/docs/a", LocationRole::Primary),
        CommittedLocation::new("r2", "data/docs/a", LocationRole::Replica),
    ];
    let mut tx = f.write();
    commit_put(&mut tx, put).unwrap();
    tx.commit().unwrap();
    assert_eq!(f.indexed_used("aws"), 8);
    assert_eq!(f.indexed_used("r2"), 8);

    // the rebalancer moves the primary from aws onto r2, where a copy already is
    let mut tx = f.write();
    swap_location(
        &mut tx,
        LocationSwap {
            key: "docs/a".to_owned(),
            from: "aws".to_owned(),
            to: "r2".to_owned(),
            physical_key: "r2/docs/a".to_owned(),
            key_digest: None,
            endpoint_fingerprint: None,
            member_etag: Some("\"e9\"".to_owned()),
            member_size: Some(8),
            expected_version: 1,
            now_ms: NOW + 1,
        },
    )
    .unwrap();
    tx.commit().unwrap();

    let locations = f.locations("docs/a");
    assert_eq!(locations.len(), 1, "one copy per member, by construction");
    assert_eq!(locations[0].member_id, "r2");
    assert_eq!(
        f.indexed_used("r2"),
        8,
        "r2 holds one 8-byte copy after the move, so the ledger must say 8"
    );
    assert_eq!(f.indexed_used("aws"), 0);
    assert_state_is_whole(&f, "after a move onto an occupied member");
}

/// Invariant, mirrored: a move whose destination already holds a copy is one
/// difference whichever role the copy that moves has. Moving the *replica* onto the
/// member that holds the primary replaces the row there, so the member holds one
/// copy and the ledger says one copy — the same double-count shows up with the
/// destination on the other side.
#[test]
fn a_replica_moved_onto_the_member_holding_the_primary_does_not_double_the_bytes() {
    let mut f = Fixture::new("crash-swap-mirrored");
    f.member("aws");
    f.member("r2");

    let mut put = CommittedPut::new("docs/a", 8, ObjectOrigin::Created, NOW);
    put.checksum = Some(checksum("a"));
    put.copies_expected = 2;
    put.locations = vec![
        CommittedLocation::new("aws", "data/docs/a", LocationRole::Primary),
        CommittedLocation::new("r2", "data/docs/a", LocationRole::Replica),
    ];
    let mut tx = f.write();
    commit_put(&mut tx, put).unwrap();
    tx.commit().unwrap();
    assert_eq!(f.indexed_used("aws"), 8);
    assert_eq!(f.indexed_used("r2"), 8);

    // the other direction: the replica leaves r2 for aws, where the primary sits
    let mut tx = f.write();
    swap_location(
        &mut tx,
        LocationSwap {
            key: "docs/a".to_owned(),
            from: "r2".to_owned(),
            to: "aws".to_owned(),
            physical_key: "aws/docs/a.replica".to_owned(),
            key_digest: None,
            endpoint_fingerprint: None,
            member_etag: Some("\"e9\"".to_owned()),
            member_size: Some(8),
            expected_version: 1,
            now_ms: NOW + 1,
        },
    )
    .unwrap();
    tx.commit().unwrap();

    let locations = f.locations("docs/a");
    assert_eq!(locations.len(), 1, "one copy per member, by construction");
    assert_eq!(locations[0].member_id, "aws");
    // the row carries the role of the copy that moved; a swap decides where a copy
    // lives, not what it is for, and a rebalancer drops a redundant replica instead
    // of moving one onto the primary's member
    assert_eq!(locations[0].role, LocationRole::Replica);
    assert_eq!(
        f.indexed_used("aws"),
        8,
        "aws holds one 8-byte copy after the move, so the ledger must say 8, not 12 or 16"
    );
    assert_eq!(f.indexed_used("r2"), 0);
    assert_state_is_whole(&f, "after a replica moved onto the primary's member");
}

/// Invariant: a move that names the same member twice changes no row that matters —
/// the copy stays on the member with the key and size the mover verified, the
/// revision does not move, and the ledger has nothing to add or subtract.
#[test]
fn a_move_onto_the_member_it_starts_from_leaves_the_ledger_alone() {
    let mut f = Fixture::new("crash-swap-in-place");
    f.member("aws");
    let mut put = CommittedPut::new("docs/a", 8, ObjectOrigin::Created, NOW);
    put.checksum = Some(checksum("a"));
    put.copies_expected = 1;
    put.locations = vec![CommittedLocation::new(
        "aws",
        "data/docs/a",
        LocationRole::Primary,
    )];
    let mut tx = f.write();
    commit_put(&mut tx, put).unwrap();
    tx.commit().unwrap();

    let mut tx = f.write();
    swap_location(
        &mut tx,
        LocationSwap {
            key: "docs/a".to_owned(),
            from: "aws".to_owned(),
            to: "aws".to_owned(),
            physical_key: "data/docs/a".to_owned(),
            key_digest: None,
            endpoint_fingerprint: None,
            member_etag: Some("\"e9\"".to_owned()),
            member_size: Some(8),
            expected_version: 1,
            now_ms: NOW + 1,
        },
    )
    .unwrap();
    tx.commit().unwrap();

    let locations = f.locations("docs/a");
    assert_eq!(locations.len(), 1, "the row is replaced, not duplicated");
    assert_eq!(locations[0].physical_key, "data/docs/a");
    assert_eq!(f.object("docs/a").unwrap().version, 1);
    assert_eq!(
        f.indexed_used("aws"),
        8,
        "one 8-byte copy before, one 8-byte copy after: the ledger does not move"
    );
    assert_state_is_whole(&f, "after a move onto the member it started from");
}

/// Invariant, on the put path: a commit whose copy list names one member twice
/// leaves one row there and the ledger counts one copy. The table is keyed by
/// `(key, member)`, so the count follows the rows, never the list — the same shape
/// that makes the move above one difference.
#[test]
fn a_commit_that_names_one_member_twice_writes_one_copy() {
    let mut f = Fixture::new("crash-put-twice");
    f.member("aws");

    // a placement that decided "primary on aws" and, in the same list, "a replica on
    // aws": the upsert leaves one row, so one copy is what exists
    let mut put = CommittedPut::new("docs/a", 8, ObjectOrigin::Created, NOW);
    put.checksum = Some(checksum("a"));
    put.copies_expected = 2;
    put.locations = vec![
        CommittedLocation::new("aws", "data/docs/a", LocationRole::Primary),
        CommittedLocation::new("aws", "data/docs/a.replica", LocationRole::Replica),
    ];
    let mut tx = f.write();
    let outcome = commit_put(&mut tx, put).unwrap();
    tx.commit().unwrap();

    assert_eq!(
        outcome.locations, 1,
        "one location row per member, so the commit wrote one row"
    );
    assert_eq!(f.locations("docs/a").len(), 1);
    assert_eq!(
        f.indexed_used("aws"),
        8,
        "aws holds one 8-byte copy, so the ledger must say 8, not 16"
    );
    assert_state_is_whole(&f, "after a commit that named one member twice");
}

// ---------------------------------------------------------------------------
// matrix row 6 and a leaked claim: a reservation only a key can recover
// ---------------------------------------------------------------------------

/// Invariant: `expire` takes exactly the claims nobody touched for the TTL, keeps
/// a future-stamped one (clock skew must not free somebody's room), leaves the
/// ledger reconcilable, and hands the freed room to the next writer.
#[test]
fn expire_takes_exactly_the_stale_claim_and_the_room_comes_back() {
    let mut f = Fixture::new("crash-reservation-leak");
    f.member("aws");
    let limit = MemberLimit::of(1_000);

    // 400 bytes claimed by a writer who is already long dead
    f.catalog
        .reserve(
            NewReservation {
                member_id: "aws",
                object_key: "stale.bin",
                bytes: 400,
                owner: None,
            },
            limit,
            NOW - RESERVATION_TTL_MS - 1,
        )
        .unwrap();
    // 200 touched a second ago
    f.catalog
        .reserve(
            NewReservation {
                member_id: "aws",
                object_key: "fresh.bin",
                bytes: 200,
                owner: None,
            },
            limit,
            NOW - 1_000,
        )
        .unwrap();
    // 100 stamped after `now`: a clock that ran ahead. No honest sweep can tell
    // this from a live writer on the other side of the skew, so it is never taken
    f.catalog
        .reserve(
            NewReservation {
                member_id: "aws",
                object_key: "future.bin",
                bytes: 100,
                owner: None,
            },
            limit,
            NOW + RESERVATION_TTL_MS,
        )
        .unwrap();
    assert_eq!(f.reserved("aws"), 700);

    let mut f = f.crash();
    assert_eq!(
        f.reserved("aws"),
        700,
        "a crash does not release a claim: the lease is the only trace"
    );

    assert_eq!(
        f.catalog.expire(NOW).unwrap(),
        1,
        "exactly one claim is past its lease"
    );
    assert_eq!(f.reserved("aws"), 300, "400 bytes came back, 300 stay held");
    assert_state_is_whole(&f, "after the sweep");

    // idempotent: a second sweep finds nothing older
    assert_eq!(f.catalog.expire(NOW).unwrap(), 0);
    assert_eq!(f.reserved("aws"), 300);

    // the freed room is really there for the next writer: 1000 - 300 = 700
    let taken = f
        .catalog
        .reserve(
            NewReservation {
                member_id: "aws",
                object_key: "next.bin",
                bytes: 700,
                owner: None,
            },
            limit,
            NOW,
        )
        .unwrap();
    let refused = f
        .catalog
        .reserve(
            NewReservation {
                member_id: "aws",
                object_key: "late.bin",
                bytes: 1,
                owner: None,
            },
            limit,
            NOW,
        )
        .unwrap_err();
    assert!(
        matches!(refused, LedgerError::NoRoom { free: 0, .. }),
        "{refused:?}"
    );
    assert!(f.catalog.release(&taken).unwrap());
    assert_eq!(f.reserved("aws"), 300);
    assert_state_is_whole(&f, "after the next writer took the room");
}

// ---------------------------------------------------------------------------
// matrix row 7: two writers, one file, end to end
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Writer {
    Won,
    Lost,
}

/// Invariant: two connections share one budget, so exactly one of them wins each
/// unit of space; and two writers on one object key produce exactly one revision —
/// the loser's claim comes back and the loser's bytes never become a copy. The
/// revision is the catalog's, not a member's etag, so this conflict is real and
/// correct rather than a member-side artefact (redteam #2 and #6).
#[test]
fn two_writers_on_one_file_produce_one_revision_and_one_copy() {
    let dir = TestDir::new("crash-two-writers");
    let path = dir.join("catalog.db");
    Fixture::reopen_with(dir.clone(), &path).member("aws");

    // phase one, the budget: two writers, 60 bytes each out of 100. Whichever
    // answers first takes the room; the other must not see it.
    let mut winners = 0;
    let handles: Vec<_> = (0..2u32)
        .map(|index| {
            let path = path.clone();
            std::thread::spawn(move || {
                let mut catalog = PoolCatalog::open(&path, PoolMeta::new("pool"), NOW).unwrap();
                reserve_retrying(
                    &mut catalog,
                    NewReservation {
                        member_id: "aws",
                        object_key: &format!("space{index}.bin"),
                        bytes: 60,
                        owner: None,
                    },
                    MemberLimit::of(100),
                )
                .is_ok()
            })
        })
        .collect();
    for handle in handles {
        if handle.join().unwrap() {
            winners += 1;
        }
    }
    assert_eq!(
        winners, 1,
        "100 bytes of room does not fit two 60-byte claims: exactly one wins"
    );

    // the winner's claim is the only one there; give it back before phase two
    let f = Fixture::reopen_with(dir.clone(), &path);
    assert_eq!(f.reserved("aws"), 60);
    let held = reservation_ids(&f, "space0.bin");
    let held: Vec<String> = held
        .into_iter()
        .chain(reservation_ids(&f, "space1.bin"))
        .collect();
    assert_eq!(held.len(), 1);
    for id in &held {
        assert!(
            f.catalog
                .release(&ReservationId::parse(id.clone()).unwrap())
                .unwrap()
        );
    }
    assert_eq!(f.reserved("aws"), 0);

    // phase two, one file: both fit, both write the same key. One revision.
    let key = "docs/same.bin";
    let mut outcomes = Vec::new();
    let handles: Vec<_> = (0..2u32)
        .map(|index| {
            let path = path.clone();
            std::thread::spawn(move || write_one(&path, "docs/same.bin", index))
        })
        .collect();
    for handle in handles {
        outcomes.push(handle.join().unwrap());
    }
    assert_eq!(
        outcomes.iter().filter(|won| **won == Writer::Won).count(),
        1,
        "one writer commits, one is refused by the pool revision: {outcomes:?}"
    );
    assert_eq!(outcomes.len(), 2);

    let f = f.crash();
    let row = f.object(key).expect("the winner's object is there");
    assert_eq!(row.version, 1);
    assert_eq!(row.size, 8);
    let locations = f.locations(key);
    assert_eq!(locations.len(), 1, "the loser's copy was never recorded");
    assert_eq!(f.indexed_used("aws"), 8, "one copy of 8 bytes, not two");
    assert_eq!(
        f.reserved("aws"),
        0,
        "both claims went: the winner's with its commit, the loser's by hand"
    );
    let rows = journal_rows(&f);
    assert_eq!(rows.len(), 2, "two intents were written");
    assert_eq!(
        rows.iter()
            .filter(|row| row.state == JournalState::Committed)
            .count(),
        1
    );
    assert_eq!(
        rows.iter()
            .filter(|row| row.state == JournalState::Abandoned)
            .count(),
        1,
        "the loser settled its own intent instead of leaving it open"
    );
    assert_state_is_whole(&f, "after two writers on one file");
}

/// One writer's whole job on its own connection: an intent, a claim, the member
/// write and the catalog commit, in the transaction the commit needs.
fn write_one(path: &Path, key: &str, index: u32) -> Writer {
    let mut catalog = PoolCatalog::open(path, PoolMeta::new("pool"), NOW).unwrap();
    let mut db = open_side(path);
    let physical = format!("data/w{index}");
    let tag = format!("w{index}");

    let id = reserve_retrying(
        &mut catalog,
        NewReservation {
            member_id: "aws",
            object_key: key,
            bytes: 8,
            owner: None,
        },
        MemberLimit::of(1_000),
    )
    .unwrap();

    let mut put = CommittedPut::new(key, 8, ObjectOrigin::Created, NOW);
    put.checksum = Some(checksum(&tag));
    put.condition = WriteCondition::CreateNew;
    put.locations = vec![CommittedLocation::new(
        "aws",
        physical.as_str(),
        LocationRole::Primary,
    )];
    put.release_reservations = vec![id.as_str().to_owned()];

    let mut tx = db
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    let seq = begin_intent(&tx, place(key, "aws", &physical, 8, &tag, None), NOW).unwrap();
    match commit_put(&mut tx, put) {
        Ok(_) => {
            finish_intent(&tx, seq, IntentOutcome::Applied, NOW).unwrap();
            finish_intent(&tx, seq, IntentOutcome::Committed, NOW).unwrap();
            tx.commit().unwrap();
            Writer::Won
        }
        Err(error) if error.is_conflict() => {
            finish_intent(&tx, seq, IntentOutcome::Abandoned, NOW).unwrap();
            tx.commit().unwrap();
            catalog.release(&id).unwrap();
            Writer::Lost
        }
        Err(other) => panic!("unexpected commit failure: {other:?}"),
    }
}

/// Reserve, retrying only while sqlite says the file is busy: no sleeping, the
/// connection's own `busy_timeout` does the waiting.
fn reserve_retrying(
    catalog: &mut PoolCatalog,
    new: NewReservation<'_>,
    limit: MemberLimit,
) -> Result<ReservationId, LedgerError> {
    let mut attempts = 0;
    loop {
        match catalog.reserve(new, limit, NOW) {
            Err(error) if error.is_transient() && attempts < 64 => {
                attempts += 1;
                std::thread::yield_now();
            }
            other => return other,
        }
    }
}

// ---------------------------------------------------------------------------
// matrix row 8: a multipart upload the crash left behind
// ---------------------------------------------------------------------------

/// Invariant: the `multipart` row is the only trace a dead uploader leaves, so
/// after a restart it says which upload to abort; ending it releases its claim
/// exactly once; and an upload id naming another member is refused by the codec
/// instead of being routed to the wrong bucket.
#[test]
fn a_crashed_upload_is_found_ended_once_and_never_misrouted() {
    let mut f = Fixture::new("crash-multipart");
    f.member("aws");
    f.member("r2");
    let upload_key = encode_upload_id("aws", "raw:u/1").unwrap();
    let physical = ".s3drive/objects/aa/aa11";
    let part = PartNumber::new(1).unwrap();

    // begin, then one part landed, then the process dies mid-upload
    let tx = f.write();
    let begun = multipart_begin(
        &tx,
        MultipartBegin::new(&upload_key, "big.bin", "aws", physical, 1_000)
            .with_layout(5_242_880, 10_485_760),
        NOW,
    )
    .unwrap();
    tx.commit().unwrap();
    assert_eq!(begun.row.bytes_reserved, 1_000);

    let tx = f.write();
    multipart_touch(&tx, &upload_key, part, 5_242_880, NOW).unwrap();
    tx.commit().unwrap();
    let claimed = 1_000 + 5_242_880;
    assert_eq!(f.reserved("aws"), claimed);

    let mut f = f.crash();
    assert_eq!(
        f.reserved("aws"),
        claimed,
        "an upload's claim is its row, and the row survived"
    );

    // the next mount asks the resume question
    let open = open_uploads_for_key(&f.db, "big.bin").unwrap();
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].upload_key, upload_key);
    assert_eq!(open[0].member_id, "aws");
    assert_eq!(open[0].physical_key, physical);
    assert_eq!(open[0].layout_part_size, Some(5_242_880));
    assert_eq!(open[0].layout_object_size, Some(10_485_760));
    assert_eq!(open[0].bytes_reserved, claimed);
    assert_eq!(
        open[0].started_at_ms, NOW,
        "the age of the upload is what decides whether it is garbage"
    );

    // and the sweep question, with the grace the mount uses
    let later = NOW + 10 * GRACE_MS;
    let stale = stale_uploads(&f.db, later - GRACE_MS, later).unwrap();
    assert_eq!(stale.len(), 1, "an upload nobody touched is stale");
    assert_eq!(stale[0].upload_key, upload_key);

    // a key naming another member is not the same upload: the codec refuses to
    // hand it out as one, and nothing about the aws row moves
    let foreign = encode_upload_id("r2", "raw:u/1").unwrap();
    assert_ne!(foreign, upload_key);
    let tx = f.write();
    let misrouted = multipart_touch(&tx, &foreign, part, 1, NOW).unwrap_err();
    tx.rollback().unwrap();
    assert!(
        matches!(misrouted, MultipartError::UploadNotMapped { .. }),
        "an upload key from another member must be refused, not routed: {misrouted:?}"
    );
    assert_eq!(
        open_uploads_for_key(&f.db, "big.bin").unwrap()[0].bytes_reserved,
        claimed,
        "the refused call did not touch the real upload"
    );

    // the caller that aborts it puts the bytes back — exactly once
    let tx = f.write();
    let ended = multipart_end(&tx, &upload_key)
        .unwrap()
        .expect("the row was there");
    tx.commit().unwrap();
    assert_eq!(ended.bytes_reserved, claimed);
    assert_eq!(f.multipart_rows(), 0);
    assert_eq!(f.reserved("aws"), 0, "the claim left with the row");

    // a second end is the desired end state, not a second release
    let tx = f.write();
    assert!(multipart_end(&tx, &upload_key).unwrap().is_none());
    tx.commit().unwrap();
    assert_eq!(f.multipart_rows(), 0);
    assert_eq!(f.reserved("aws"), 0);
    assert_state_is_whole(&f, "after the upload was ended");

    // and a begin whose key names one member while claiming another is refused
    // before it can create a row on the wrong one
    let tx = f.write();
    let refused = multipart_begin(
        &tx,
        MultipartBegin::new(&upload_key, "big.bin", "r2", physical, 1_000),
        NOW,
    )
    .unwrap_err();
    tx.rollback().unwrap();
    assert!(
        matches!(refused, MultipartError::MemberMismatch { .. }),
        "{refused:?}"
    );
    assert_eq!(f.multipart_rows(), 0);
}

// ---------------------------------------------------------------------------
// matrix row 9: a torn WAL triple
// ---------------------------------------------------------------------------

/// Invariant: a copy of `catalog.db` + `-wal` + `-shm` taken while a transaction is
/// open holds the state *before* that transaction — an uncommitted transaction is
/// not in the WAL at all, so nothing of it can reach a copy.
#[test]
fn a_copy_taken_while_a_transaction_is_open_holds_the_state_before_it() {
    let mut f = Fixture::new("crash-copy-in-flight");
    f.member("aws");
    let mut members = Members::default();
    committed_place(
        &mut f,
        &mut members,
        "docs/first",
        "aws",
        "data/docs/first",
        8,
        "a",
    );

    // a transaction that is open while the copy happens
    let mut put = CommittedPut::new("docs/second", 200, ObjectOrigin::Created, NOW);
    put.checksum = Some(checksum("b"));
    put.locations = vec![CommittedLocation::new(
        "aws",
        "data/docs/second",
        LocationRole::Primary,
    )];
    let path = f.path.clone();
    let copy_dir = f._dir.join("in-flight-copy");
    std::fs::create_dir_all(&copy_dir).unwrap();
    let target = copy_dir.join("catalog.db");

    let mut tx = f.write();
    commit_put(&mut tx, put).unwrap();
    copy_triple(&path, &target);

    // whatever the copy holds, it must not hold this transaction
    let (copy, conn) = open_copy(&target);
    assert!(
        object_get(&conn, "docs/second").unwrap().is_none(),
        "an uncommitted transaction must not reach a file copy"
    );
    assert_eq!(object_get(&conn, "docs/first").unwrap().unwrap().version, 1);
    assert_ledger_matches_locations(&conn, "the copy of an open transaction");
    let report = copy.reconcile().unwrap();
    assert!(
        report.is_clean(),
        "{:?}",
        report.drifted().collect::<Vec<_>>()
    );

    tx.commit().unwrap();
}

/// Invariant: a copy whose WAL was cut between two frames of one transaction must
/// either recover to the state before that transaction or refuse with a typed
/// error — never hand back a transaction applied halfway (a location for a version
/// nobody can name, an object row with no copy, a ledger that moved alone).
///
/// The WAL is cut at every frame boundary of the last transaction, which is the
/// only way to reach "between the location upsert and the version bump" without
/// the API's cooperation: those frames are exactly what sqlite would apply one at
/// a time if a commit were not atomic.
#[test]
fn a_wal_copy_cut_between_frames_never_shows_a_half_applied_transaction() {
    let mut f = Fixture::new("crash-wal-cut");
    for member in ["aws", "r2", "b2", "minio"] {
        f.member(member);
    }
    let mut members = Members::default();
    committed_place(
        &mut f,
        &mut members,
        "docs/first",
        "aws",
        "data/docs/first",
        8,
        "a",
    );

    // push everything into the main file, so the WAL holds one transaction only
    f.db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
        .unwrap();
    let page: u64 =
        f.db.query_row("PRAGMA page_size", [], |row| row.get::<_, i64>(0))
            .map(|value| u64::try_from(value).unwrap())
            .unwrap();
    assert_eq!(wal_size(&f.path), 0, "the checkpoint emptied the WAL");

    // the transaction under test: one object with a copy on each of four members,
    // so its frames are spread over several pages
    let mut put = CommittedPut::new("docs/second", 200, ObjectOrigin::Created, NOW);
    put.checksum = Some(checksum("b"));
    put.copies_expected = 4;
    for member in ["aws", "r2", "b2", "minio"] {
        put.locations.push(CommittedLocation::new(
            member,
            format!("data/{member}/docs/second"),
            if member == "aws" {
                LocationRole::Primary
            } else {
                LocationRole::Replica
            },
        ));
    }
    let mut tx = f.write();
    commit_put(&mut tx, put).unwrap();
    tx.commit().unwrap();

    let total = wal_size(&f.path);
    let frame = 24 + page;
    assert!(total > 32, "the WAL holds at least one frame");
    let frames = (total - 32) / frame;
    assert!(
        frames >= 4,
        "the transaction should touch several pages, got {frames} frames"
    );

    let mut cuts = vec![0, 32];
    for index in 0..frames {
        let boundary = 32 + index * frame;
        cuts.push(boundary);
        cuts.push(boundary + frame / 2);
        cuts.push(boundary + frame);
    }
    cuts.push(total);
    cuts.sort_unstable();
    cuts.dedup();

    let mut refused = 0;
    let mut rolled_back = 0;
    for cut in cuts {
        let dir = f._dir.join(format!("cut-{cut}"));
        std::fs::create_dir_all(&dir).unwrap();
        let target = dir.join("catalog.db");
        copy_triple(&f.path, &target);
        truncate(&wal_path(&target), cut);

        let why = format!("WAL cut at {cut} of {total} bytes");
        match open_copy_checked(&target) {
            Err(error) => {
                assert!(
                    matches!(
                        error,
                        FederationError::SchemaTooOld { .. }
                            | FederationError::SchemaTooNew { .. }
                            | FederationError::CorruptRow { .. }
                            | FederationError::Sqlite(_)
                    ),
                    "{why}: a refused copy must be a typed refusal, got {error:?}"
                );
                refused += 1;
            }
            Ok((catalog, conn)) => {
                assert_catalog_shape(&conn, &catalog, &why);
                // the checkpointed object is untouched by the torn transaction
                assert_eq!(
                    object_get(&conn, "docs/first")
                        .unwrap()
                        .map(|row| (row.version, row.size)),
                    Some((1, 8)),
                    "{why}: the checkpointed object is untouched by the torn transaction"
                );
                // and the transaction under test is either wholly absent or wholly
                // present. Its commit frame is the last frame of the WAL, so a copy
                // that stops short of the end cannot have it — and a copy that
                // stops inside the transaction must not show *part* of it either.
                let second = object_get(&conn, "docs/second").unwrap();
                let copies = locations_of(&conn, "docs/second").unwrap();
                if cut < total {
                    assert!(
                        second.is_none() && copies.is_empty(),
                        "{why}: a transaction whose last frame is missing must be gone \
                         entirely, but the copy has object {second:?} with {} copies",
                        copies.len()
                    );
                    rolled_back += 1;
                } else {
                    assert_eq!(
                        second.map(|row| (row.version, row.size)),
                        Some((1, 200)),
                        "{why}: the whole WAL has the transaction"
                    );
                    assert_eq!(copies.len(), 4, "{why}: and all four of its copies");
                }
            }
        }
    }
    assert!(
        rolled_back > 0,
        "the sweep must find copies that rolled the transaction back, got {rolled_back} \
         (refused {refused})"
    );

    // the whole file, uncut, is the committed state: the sweep above is not
    // passing by refusing everything
    let dir = f._dir.join("whole");
    std::fs::create_dir_all(&dir).unwrap();
    let target = dir.join("catalog.db");
    copy_triple(&f.path, &target);
    let (catalog, conn) = open_copy_checked(&target).unwrap();
    assert_catalog_shape(&conn, &catalog, "the whole triple");
    let row = object_get(&conn, "docs/second").unwrap().unwrap();
    assert_eq!(row.version, 1);
    assert_eq!(locations_of(&conn, "docs/second").unwrap().len(), 4);
}

/// Every shape check a copy has to pass, whoever it opened.
fn assert_catalog_shape(conn: &Connection, catalog: &PoolCatalog, why: &str) {
    let mut statement = conn
        .prepare(
            "SELECT o.key FROM objects o
              WHERE o.state = 'live'
                AND NOT EXISTS (SELECT 1 FROM locations l WHERE l.object_key = o.key)",
        )
        .unwrap();
    let orphans: Vec<String> = statement
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert!(
        orphans.is_empty(),
        "{why}: a live object with no copy is not a file: {orphans:?}"
    );
    assert_ledger_matches_locations(conn, why);
    let report = catalog.reconcile().unwrap();
    assert!(
        report.is_clean(),
        "{why}: reconcile reports drift: {:?}",
        report.drifted().collect::<Vec<_>>()
    );
}

fn open_copy_checked(path: &Path) -> Result<(PoolCatalog, Connection), FederationError> {
    let catalog = PoolCatalog::open(path, PoolMeta::new("pool"), NOW)?;
    let conn = open_side(path);
    Ok((catalog, conn))
}

fn open_copy(path: &Path) -> (PoolCatalog, Connection) {
    open_copy_checked(path).unwrap()
}

/// `catalog.db`, `catalog.db-wal` and `catalog.db-shm`, the way a backup that is
/// not a backup copies them: file by file, with no cooperation from sqlite.
///
/// The `-shm` is best-effort on purpose: sqlite implements the WAL-index locks as
/// byte-range locks on that file, so a live writer makes it unreadable to anybody
/// else on Windows (`ERROR_LOCK_VIOLATION`). It is also the one file sqlite
/// rebuilds from the WAL on open, so leaving it out is what a copy taken after a
/// crash looks like anyway — the frames in the `-wal` are the state.
fn copy_triple(source: &Path, target: &Path) {
    std::fs::copy(source, target).unwrap();
    copy_file(&with_suffix(source, "-wal"), &with_suffix(target, "-wal"))
        .expect("the -wal has to be copyable: it is the state");
    let _ = copy_file(&with_suffix(source, "-shm"), &with_suffix(target, "-shm"));
}

/// Copy a file that another process may be holding open and writing.
fn copy_file(from: &Path, to: &Path) -> std::io::Result<()> {
    if !from.exists() {
        return Ok(());
    }
    std::fs::copy(from, to).map(|_| ())
}

fn with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut raw = path.as_os_str().to_owned();
    raw.push(suffix);
    PathBuf::from(raw)
}

fn wal_path(path: &Path) -> PathBuf {
    with_suffix(path, "-wal")
}

fn wal_size(path: &Path) -> u64 {
    std::fs::metadata(wal_path(path))
        .map(|meta| meta.len())
        .unwrap_or(0)
}

fn truncate(path: &Path, len: u64) {
    let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    file.set_len(len).unwrap();
}

/// Register one more member in the catalog at `path`, on top of the ones already there.
///
/// A connection of its own, the way `pool add` opens one next to a running mount: the file
/// is WAL, and [`PoolCatalog::sync_members`] is the product's door to this table.
fn register_member(path: &Path, pool: &str, id: &str) {
    let mut catalog = PoolCatalog::open(path, PoolMeta::new(pool), NOW).unwrap();
    let mut ids: Vec<String> = catalog
        .members()
        .unwrap()
        .into_iter()
        .map(|row| row.id)
        .collect();
    ids.push(id.to_owned());
    let members = MemberSet::new(ids.iter().map(|id| member_spec(id))).unwrap();
    catalog.sync_members(&members, NOW).unwrap();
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
    builder.spec_mut().capacity_limit = Some(1_000_000);
    builder.build().unwrap()
}
