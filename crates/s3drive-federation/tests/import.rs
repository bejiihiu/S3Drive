//! What importing, attaching and verifying a member really does, against the fake fleet.
//!
//! Every test builds the same four things: a catalog in memory (shared, so a test can ask
//! it what it holds at any moment), a pool over two fleet members with the modes the test
//! is about, a capacity source that states nothing (import does not admit anything), and a
//! placement engine that is never asked (import does not place anything). The members are
//! `s3drive-fault-tests`' fakes because a member has to be able to lie — repeat a listing
//! token, serve fewer bytes than it listed, change an object under us — and the fake
//! already knows how.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::{Arc, Mutex};

use rusqlite::Connection;
use s3drive_capacity::{CapacityError, CapacityPolicy, PoolLimits, PoolMember};
use s3drive_catalog::federation::objects::{self, CommittedLocation, CommittedPut};
use s3drive_catalog::federation::{LocationRole, ObjectOrigin, PoolCatalog, PoolMeta};
use s3drive_core::{ObjectKey, ReadCondition};
use s3drive_fault_tests::fleet::{FakeMember, Fleet, MemberProfile};
use s3drive_federation::import::{
    ConflictDeposit, ConflictPolicy, ImportError, ImportOptions, ImportReport, ImportSink,
    ImportVia, ImportedEntry, VerifyKind, VerifyScope, import_member, verify_member,
};
use s3drive_federation::{
    CapacitySource, CatalogHandle, FederatedStore, FederatedStoreBuilder, StoreError,
};
use s3drive_pool::{
    ConditionalWriteSupport, Endpoint, HostPolicy, MemberId, MemberMode, MemberSet, MemberSpec,
    MetadataPolicy, Placement, PlacementCandidate, PlacementDecision, PlacementError,
    PlacementRequest, Pool, PoolId, ProviderKind,
};
use s3drive_storage::{DeleteRequest, ObjectStore};
use tokio_util::sync::CancellationToken;

const CONTROL: &str = "aws";
const OTHER: &str = "b2";
/// The instant every fixture opens its catalog and starts its pass at.
const NOW: u64 = 5_000;

fn mid(id: &str) -> MemberId {
    MemberId::new(id).unwrap()
}

// ---------------------------------------------------------------------------
// the fixture
// ---------------------------------------------------------------------------

/// One row the sink was told about: pool key, member, physical key, size,
/// revision, modified time, how it arrived.
type Announced = (String, String, String, u64, u64, u64, ImportVia);

/// One copy handed to the conflict area: key, member, holder, bytes.
type Deposited = (String, String, Option<String>, Vec<u8>);

/// What the sink heard, in the order it heard it.
#[derive(Default)]
struct RecordingSink {
    imports: Mutex<Vec<Announced>>,
    deposits: Mutex<Vec<Deposited>>,
}

impl ImportSink for RecordingSink {
    fn imported(&self, entry: &ImportedEntry<'_>) -> Result<(), String> {
        self.imports.lock().unwrap().push((
            entry.key.to_owned(),
            entry.member.as_str().to_owned(),
            entry.physical_key.to_owned(),
            entry.size,
            entry.version,
            entry.modified_at_ms,
            entry.via,
        ));
        Ok(())
    }

    fn conflicted(&self, deposit: &ConflictDeposit<'_>) -> Result<(), String> {
        self.deposits.lock().unwrap().push((
            deposit.key.to_owned(),
            deposit.member.as_str().to_owned(),
            deposit.held_by.map(str::to_owned),
            deposit.bytes.to_vec(),
        ));
        Ok(())
    }
}

impl RecordingSink {
    fn imports(&self) -> Vec<(String, String, ImportVia)> {
        self.imports
            .lock()
            .unwrap()
            .iter()
            .map(|(key, _, physical, _, _, _, via)| (key.clone(), physical.clone(), *via))
            .collect()
    }

    fn revisions(&self) -> Vec<(String, u64, u64)> {
        self.imports
            .lock()
            .unwrap()
            .iter()
            .map(|(key, _, _, _, version, modified, _)| (key.clone(), *version, *modified))
            .collect()
    }

    fn deposits(&self) -> Vec<Deposited> {
        self.deposits.lock().unwrap().clone()
    }
}

struct Harness {
    fleet: Fleet,
    store: FederatedStore,
    shared: Arc<Mutex<PoolCatalog>>,
    sink: Arc<RecordingSink>,
}

impl Harness {
    /// A pool over two members, each in the mode the test names.
    async fn new(modes: &[(&str, MemberMode)]) -> Self {
        let fleet = Fleet::builder(11)
            .extend(modes.iter().map(|(id, _)| MemberProfile::new(*id)))
            .build();
        let specs: Vec<MemberSpec> = modes.iter().map(|(id, mode)| spec(id, *mode)).collect();
        let shared = Arc::new(Mutex::new(
            PoolCatalog::open_in_memory(PoolMeta::new("test-pool"), 1_000).unwrap(),
        ));
        let catalog = CatalogHandle::from_shared(Arc::clone(&shared));
        let mut builder = FederatedStoreBuilder::new(
            pool(specs.clone()),
            catalog,
            Arc::new(NoCapacity),
            Arc::new(FirstCandidate),
        );
        for (id, handle) in fleet.stores() {
            let spec = specs
                .iter()
                .find(|spec| spec.id.as_str() == id)
                .cloned()
                .unwrap();
            builder = builder.member(spec, handle);
        }
        // opening the store registers the pool's members in the catalog
        let store = builder.build(1_000).unwrap();
        Self {
            fleet,
            store,
            shared,
            sink: Arc::new(RecordingSink::default()),
        }
    }

    fn member(&self, id: &str) -> &FakeMember {
        self.fleet.member(id)
    }

    /// Bytes on a member, the way a bucket somebody else filled looks: no pool involved.
    fn seed(&self, member: &str, key: &str, bytes: &[u8]) -> String {
        self.member(member).put_external(key, bytes)
    }

    async fn run(&self, options: ImportOptions) -> Result<ImportReport, ImportError> {
        import_member(&self.store, &options, &*self.sink, CancellationToken::new()).await
    }

    async fn verify(
        &self,
        member: &str,
        scope: VerifyScope,
        depth: s3drive_federation::import::VerifyDepth,
    ) -> s3drive_federation::import::VerifyReport {
        verify_member(
            &self.store,
            &mid(member),
            scope,
            depth,
            CancellationToken::new(),
        )
        .await
        .unwrap()
    }

    /// A row the pool itself created at `key`, so a test can occupy a name.
    async fn occupy(&self, key: &str, member: &str) {
        let mut put = CommittedPut::new(key, 4, ObjectOrigin::Created, NOW);
        put.copies_expected = 1;
        put.locations.push(CommittedLocation::new(
            member,
            format!("seeded/{key}"),
            LocationRole::Primary,
        ));
        self.store
            .catalog()
            .write(move |tx| objects::commit_put(tx, put).map_err(StoreError::from))
            .await
            .unwrap();
    }

    async fn remove(&self, member: &str, key: &str) {
        let store: Arc<dyn ObjectStore> = self.fleet.handle(member);
        store
            .delete(
                DeleteRequest {
                    key: ObjectKey::new(key).unwrap(),
                    condition: ReadCondition::unconditional(),
                },
                CancellationToken::new(),
            )
            .await
            .unwrap();
    }

    fn query<T>(&self, f: impl FnOnce(&Connection) -> rusqlite::Result<T>) -> T {
        let catalog = self.shared.lock().unwrap();
        catalog.read(|conn| f(conn).map_err(Into::into)).unwrap()
    }

    /// `(objects, locations, journal rows, pool_state.seq)` — the shape a write moves and
    /// a dry run or a re-run must not.
    fn counts(&self) -> (i64, i64, i64, i64) {
        self.query(|conn| {
            let objects = conn.query_row("SELECT COUNT(*) FROM objects", [], |row| row.get(0))?;
            let locations =
                conn.query_row("SELECT COUNT(*) FROM locations", [], |row| row.get(0))?;
            let journal = conn.query_row("SELECT COUNT(*) FROM journal", [], |row| row.get(0))?;
            let seq = conn.query_row("SELECT seq FROM pool_state WHERE id = 1", [], |row| {
                row.get(0)
            })?;
            Ok((objects, locations, journal, seq))
        })
    }

    /// `(size, origin, checksum)` of a live row.
    fn object(&self, key: &str) -> Option<(u64, String, Option<String>)> {
        let key = key.to_owned();
        self.query(move |conn| {
            use rusqlite::OptionalExtension as _;
            conn.query_row(
                "SELECT size, origin, checksum FROM objects WHERE key = ?1 AND state = 'live'",
                [key],
                |row| {
                    let size: i64 = row.get(0)?;
                    Ok((size as u64, row.get(1)?, row.get(2)?))
                },
            )
            .optional()
        })
    }

    fn keys(&self) -> Vec<String> {
        self.query(|conn| {
            let mut statement = conn.prepare("SELECT key FROM objects ORDER BY key")?;
            let rows = statement.query_map([], |row| row.get::<_, String>(0))?;
            rows.collect()
        })
    }

    /// `(member, physical key, member etag)` per copy, ordered by member.
    fn locations(&self, key: &str) -> Vec<(String, String, Option<String>)> {
        let key = key.to_owned();
        self.query(move |conn| {
            let mut statement = conn.prepare(
                "SELECT member_id, physical_key, member_etag FROM locations \
                  WHERE object_key = ?1 ORDER BY member_id",
            )?;
            let rows =
                statement.query_map([key], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
            rows.collect()
        })
    }
}

fn spec(id: &str, mode: MemberMode) -> MemberSpec {
    let endpoint = Endpoint::parse_strict(&format!("https://{id}.example.com")).unwrap();
    let mut spec = MemberSpec::builder(
        mid(id),
        ProviderKind::S3,
        endpoint,
        HostPolicy::strict(),
        "us-east-1",
        format!("s3drive-{id}"),
    )
    .build()
    .unwrap();
    spec.mode = mode;
    // a pool write always carries a condition, and the metadata policy needs a control
    // member that can coordinate; both members here honour conditional writes
    spec.conditional_writes = ConditionalWriteSupport::Confirmed;
    spec
}

fn pool(specs: Vec<MemberSpec>) -> Pool {
    Pool::new(
        PoolId::new("test-pool").unwrap(),
        MemberSet::new(specs).unwrap(),
        MetadataPolicy::new(mid(CONTROL)),
    )
    .unwrap()
}

/// Import admits nothing (it moves no bytes into the pool), so the numbers are empty.
struct NoCapacity;

impl CapacitySource for NoCapacity {
    fn limits(&self) -> PoolLimits {
        PoolLimits::new(CapacityPolicy::quota())
    }

    fn members(&self, _now_ms: u64) -> Result<Vec<PoolMember>, CapacityError> {
        Ok(Vec::new())
    }
}

/// Import places nothing; the store refuses to be built without a chooser.
struct FirstCandidate;

impl Placement for FirstCandidate {
    fn choose(
        &self,
        _request: &PlacementRequest<'_>,
        candidates: &[PlacementCandidate],
    ) -> Result<PlacementDecision, PlacementError> {
        candidates
            .first()
            .map(|candidate| PlacementDecision::in_place(candidate.id.clone()))
            .ok_or(PlacementError::NoCandidate {
                reason: s3drive_pool::FilterMask::EMPTY,
                considered: 0,
            })
    }
}

// ---------------------------------------------------------------------------
// managed: a foreign prefix is refused, unless the caller says adopt
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_managed_member_with_foreign_keys_is_refused_before_anything_is_written() {
    let harness =
        Harness::new(&[(CONTROL, MemberMode::Import), (OTHER, MemberMode::Managed)]).await;
    harness.seed(OTHER, "projects/notes.txt", b"one");

    let error = harness
        .run(ImportOptions::new(mid(OTHER), NOW))
        .await
        .unwrap_err();

    match &error {
        ImportError::ForeignPrefix {
            member,
            count,
            examples,
        } => {
            assert_eq!(member, OTHER);
            assert_eq!(*count, 1);
            assert_eq!(examples, &vec!["projects/notes.txt".to_owned()]);
        }
        other => panic!("expected a foreign-prefix refusal, got {other}"),
    }
    assert_eq!(
        harness.counts(),
        (0, 0, 0, 0),
        "the refusal happened before a single row was written"
    );
}

#[tokio::test]
async fn managed_plus_adopt_imports_the_prefix_it_would_have_refused() {
    let harness =
        Harness::new(&[(CONTROL, MemberMode::Import), (OTHER, MemberMode::Managed)]).await;
    harness.seed(OTHER, "projects/notes.txt", b"one");

    let refused = harness
        .run(ImportOptions::new(mid(OTHER), NOW))
        .await
        .unwrap_err();
    assert!(matches!(refused, ImportError::ForeignPrefix { .. }));

    let report = harness
        .run(ImportOptions::new(mid(OTHER), NOW).adopting_foreign())
        .await
        .unwrap();
    assert_eq!(report.mode, MemberMode::Import);
    assert_eq!(report.created, 1);
    assert_eq!(report.mode, MemberMode::Import);
}

#[tokio::test]
async fn a_managed_member_holding_only_the_pools_own_keys_imports_nothing() {
    let harness =
        Harness::new(&[(CONTROL, MemberMode::Import), (OTHER, MemberMode::Managed)]).await;
    harness.seed(OTHER, ".s3drive/locks/exclusive.json", b"{}");

    let report = harness
        .run(ImportOptions::new(mid(OTHER), NOW))
        .await
        .unwrap();

    assert_eq!(report.mode, MemberMode::Managed);
    assert_eq!(report.scanned, 1);
    assert_eq!(report.own, 1, "the reserved prefix is the pool's own area");
    assert_eq!(report.created, 0);
    assert!(report.is_clean());
    assert_eq!(harness.counts(), (0, 0, 0, 0));
}

// ---------------------------------------------------------------------------
// attach: a member's tree under `foreign/<member>/…`, nothing moved
// ---------------------------------------------------------------------------

#[tokio::test]
async fn attach_publishes_each_key_under_the_members_namespace() {
    let harness = Harness::new(&[(CONTROL, MemberMode::Import), (OTHER, MemberMode::Attach)]).await;
    let notes = harness.seed(OTHER, "projects/notes.txt", b"one");
    harness.seed(OTHER, "photos/a.jpg", b"two!");

    let report = harness
        .run(ImportOptions::new(mid(OTHER), NOW))
        .await
        .unwrap();

    assert_eq!(report.mode, MemberMode::Attach);
    assert_eq!(report.created, 2);
    let key = "foreign/b2/projects/notes.txt";
    assert_eq!(
        harness.object(key),
        Some((3, "attached".to_owned(), None)),
        "the row says where it came from"
    );
    assert_eq!(
        harness.locations(key),
        vec![(
            OTHER.to_owned(),
            "projects/notes.txt".to_owned(),
            Some(notes)
        )],
        "the member keeps its own key: attach moves nothing"
    );
    assert_eq!(
        harness.object("projects/notes.txt"),
        None,
        "and the bare path is not the pool's"
    );
    assert_eq!(
        harness.sink.imports(),
        vec![
            (
                "foreign/b2/photos/a.jpg".to_owned(),
                "photos/a.jpg".to_owned(),
                ImportVia::Attached
            ),
            (
                key.to_owned(),
                "projects/notes.txt".to_owned(),
                ImportVia::Attached
            ),
        ]
    );

    let again = harness
        .run(ImportOptions::new(mid(OTHER), NOW))
        .await
        .unwrap();
    assert_eq!(again.created, 0, "a second pass is a delta of zero");
    assert_eq!(again.skipped, 2);
    assert_eq!(harness.counts(), (2, 2, 0, 0));
}

// ---------------------------------------------------------------------------
// import: adopt in place, idempotent
// ---------------------------------------------------------------------------

#[tokio::test]
async fn an_adopted_import_is_idempotent_and_moves_no_byte() {
    let harness = Harness::new(&[(CONTROL, MemberMode::Import), (OTHER, MemberMode::Import)]).await;
    let etag = harness.seed(OTHER, "projects/notes.txt", b"one");

    let first = harness
        .run(ImportOptions::new(mid(OTHER), NOW))
        .await
        .unwrap();

    assert_eq!(first.created, 1);
    assert_eq!(first.mode, MemberMode::Import);
    assert_eq!(
        harness.object("projects/notes.txt"),
        Some((3, "imported".to_owned(), None))
    );
    assert_eq!(
        harness.locations("projects/notes.txt"),
        vec![(
            OTHER.to_owned(),
            "projects/notes.txt".to_owned(),
            Some(etag)
        )],
        "adopted where it lies"
    );
    assert_eq!(harness.counts(), (1, 1, 0, 0));

    let second = harness
        .run(ImportOptions::new(mid(OTHER), NOW))
        .await
        .unwrap();

    assert_eq!(second.changed(), 0, "the second pass creates nothing");
    assert_eq!(second.skipped, 1);
    assert_eq!(
        harness.counts(),
        (1, 1, 0, 0),
        "and opens no transaction: no row, no journal entry, no watermark move"
    );
    assert_eq!(
        harness.fleet.total_requests(),
        2,
        "one listing page per pass"
    );
}

/// The sink is told the revision and the time the row now carries, because a
/// namespace entry built from it needs a base the next write can name.
#[tokio::test]
async fn an_import_announces_the_revision_and_time_it_committed() {
    let harness = Harness::new(&[(CONTROL, MemberMode::Import), (OTHER, MemberMode::Import)]).await;
    harness.seed(OTHER, "projects/notes.txt", b"one");

    let report = harness
        .run(ImportOptions::new(mid(OTHER), NOW))
        .await
        .unwrap();
    assert_eq!(report.created, 1);
    let revisions = harness.sink.revisions();
    assert_eq!(
        revisions,
        vec![("projects/notes.txt".to_owned(), 1, 1_700_000_000_000)],
        "a fresh row is at pool version 1 and carries the member's own last-modified time"
    );
    let stored: (i64, i64) = harness.query(|conn| {
        conn.query_row(
            "SELECT version, created_at_ms FROM objects WHERE key = ?1",
            ["projects/notes.txt"],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
    });
    assert_eq!(
        stored,
        (1, 1_700_000_000_000),
        "the announced numbers are the row's"
    );
}

// ---------------------------------------------------------------------------
// conflicts: three policies, and no policy overwrites
// ---------------------------------------------------------------------------

async fn two_members_holding_one_path() -> Harness {
    let harness = Harness::new(&[(CONTROL, MemberMode::Import), (OTHER, MemberMode::Import)]).await;
    harness.seed(CONTROL, "projects/notes.txt", b"one");
    harness.seed(OTHER, "projects/notes.txt", b"two");
    let first = harness
        .run(ImportOptions::new(mid(CONTROL), NOW))
        .await
        .unwrap();
    assert_eq!(first.created, 1);
    harness
}

#[tokio::test]
async fn a_conflict_is_namespaced_under_the_later_members_tree() {
    let harness = two_members_holding_one_path().await;
    let aws_etag = harness
        .member(CONTROL)
        .object_etag("projects/notes.txt")
        .unwrap();

    let report = harness
        .run(ImportOptions::new(mid(OTHER), NOW))
        .await
        .unwrap();

    assert_eq!(report.created, 1);
    assert_eq!(report.conflicts_total, 1);
    let conflict = &report.conflicts[0];
    assert_eq!(conflict.policy, ConflictPolicy::Namespace);
    assert_eq!(conflict.held_by.as_deref(), Some(CONTROL));
    assert_eq!(
        conflict.resolved.as_deref(),
        Some("foreign/b2/projects/notes.txt"),
        "the later member's tree lands under its own namespace"
    );
    assert_eq!(
        harness.locations("projects/notes.txt"),
        vec![(
            CONTROL.to_owned(),
            "projects/notes.txt".to_owned(),
            Some(aws_etag)
        )],
        "the winner's row is untouched"
    );
    assert_eq!(
        harness.object("foreign/b2/projects/notes.txt"),
        Some((3, "imported".to_owned(), None))
    );

    let again = harness
        .run(ImportOptions::new(mid(OTHER), NOW))
        .await
        .unwrap();
    assert_eq!(again.created, 0, "the resolution is idempotent");
    assert_eq!(
        again.conflicts_total, 1,
        "and the collision is still reported"
    );
}

#[tokio::test]
async fn a_conflict_can_be_renamed_and_the_chain_is_walked() {
    let harness = two_members_holding_one_path().await;
    // the pool already holds the first free name, so the chain has to walk past it
    harness.occupy("projects/notes (2).txt", CONTROL).await;

    let report = harness
        .run(ImportOptions::new(mid(OTHER), NOW).with_policy(ConflictPolicy::Rename))
        .await
        .unwrap();

    assert_eq!(report.created, 1);
    assert_eq!(
        report.conflicts[0].resolved.as_deref(),
        Some("projects/notes (3).txt"),
        "the chain is resolved until a free name exists"
    );
    let b2_etag = harness
        .member(OTHER)
        .object_etag("projects/notes.txt")
        .unwrap();
    assert_eq!(
        harness.locations("projects/notes (3).txt"),
        vec![(
            OTHER.to_owned(),
            "projects/notes.txt".to_owned(),
            Some(b2_etag)
        )],
        "the renamed row still points at the member's own key"
    );
    assert_eq!(
        harness.object("projects/notes.txt").map(|row| row.0),
        Some(3)
    );
    assert_eq!(
        harness.locations("projects/notes.txt")[0].0,
        CONTROL,
        "the first member keeps the path"
    );
}

#[tokio::test]
async fn a_conflict_area_deposits_the_losers_bytes_and_keeps_the_path() {
    let harness = two_members_holding_one_path().await;

    let report = harness
        .run(ImportOptions::new(mid(OTHER), NOW).with_policy(ConflictPolicy::ConflictArea))
        .await
        .unwrap();

    assert_eq!(report.created, 1);
    let deposits = harness.sink.deposits();
    assert_eq!(
        deposits,
        vec![(
            "projects/notes.txt".to_owned(),
            OTHER.to_owned(),
            Some(CONTROL.to_owned()),
            b"two".to_vec(),
        )],
        "the loser's bytes, the member they came from and who holds the path"
    );
    assert_eq!(
        harness.locations("projects/notes.txt")[0].0,
        CONTROL,
        "the path shows the winner"
    );
    assert!(
        harness.object("foreign/b2/projects/notes.txt").is_some(),
        "and the loser is still addressable, which is what makes a re-run a no-op"
    );

    let again = harness
        .run(ImportOptions::new(mid(OTHER), NOW).with_policy(ConflictPolicy::ConflictArea))
        .await
        .unwrap();
    assert_eq!(again.created, 0);
    assert_eq!(
        harness.sink.deposits().len(),
        1,
        "the same bytes are not deposited twice"
    );
}

// ---------------------------------------------------------------------------
// hostile listings
// ---------------------------------------------------------------------------

#[tokio::test]
async fn an_unusable_key_is_reported_and_the_rest_of_the_page_is_imported() {
    let harness = Harness::new(&[(CONTROL, MemberMode::Import), (OTHER, MemberMode::Import)]).await;
    harness.seed(OTHER, "notes.", b"x");
    harness.seed(OTHER, "fine.txt", b"y");

    let report = harness
        .run(ImportOptions::new(mid(OTHER), NOW))
        .await
        .unwrap();

    assert_eq!(report.refused_total, 1);
    assert_eq!(report.refused[0].key, "notes.");
    assert!(
        report.refused[0].reason.contains("dot or a space"),
        "{}",
        report.refused[0].reason
    );
    assert_eq!(report.created, 1);
    assert_eq!(harness.keys(), vec!["fine.txt".to_owned()]);
}

#[tokio::test]
async fn a_listing_that_repeats_its_token_is_refused() {
    let harness = Harness::new(&[(CONTROL, MemberMode::Import), (OTHER, MemberMode::Import)]).await;
    harness.seed(OTHER, "a.txt", b"x");
    harness.member(OTHER).set_repeat_list_token(true);

    let error = harness
        .run(ImportOptions::new(mid(OTHER), NOW))
        .await
        .unwrap_err();

    match &error {
        ImportError::ListingRepeats { member, token } => {
            assert_eq!(member, OTHER);
            assert_eq!(token, "repeat-token");
        }
        other => panic!("expected a repeated-token refusal, got {other}"),
    }
    assert_eq!(
        harness.counts(),
        (0, 0, 0, 0),
        "a page chain that does not advance writes nothing"
    );
}

#[tokio::test]
async fn a_copy_whose_listing_disagrees_with_the_bytes_is_refused() {
    let harness = Harness::new(&[(CONTROL, MemberMode::Import), (OTHER, MemberMode::Import)]).await;
    harness.seed(OTHER, "projects/notes.txt", b"one");
    // the listing will keep saying three bytes; the object will hand back two
    harness.member(OTHER).set_short_reads(true);

    let report = harness
        .run(ImportOptions::new(mid(OTHER), NOW).with_copy())
        .await
        .unwrap();

    assert_eq!(report.created, 0);
    assert_eq!(report.refused_total, 1);
    assert!(
        report.refused[0].reason.contains("the member served"),
        "{}",
        report.refused[0].reason
    );
    assert_eq!(harness.counts(), (0, 0, 0, 0), "nothing was recorded");
    assert!(
        harness
            .member(OTHER)
            .object("foreign/b2/projects/notes.txt")
            .is_none(),
        "and no half-checked copy was written"
    );
}

// ---------------------------------------------------------------------------
// copy mode
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_copied_import_moves_the_bytes_once() {
    let harness = Harness::new(&[(CONTROL, MemberMode::Import), (OTHER, MemberMode::Import)]).await;
    harness.seed(OTHER, "projects/notes.txt", b"one");

    let report = harness
        .run(ImportOptions::new(mid(OTHER), NOW).with_copy())
        .await
        .unwrap();

    assert_eq!(report.created, 1);
    assert_eq!(report.copied_bytes, 3);
    assert_eq!(report.leftovers, 0);
    let copy = harness
        .member(OTHER)
        .object("foreign/b2/projects/notes.txt")
        .expect("the bytes are at the pool's own key");
    assert_eq!(&copy[..], b"one");
    assert!(
        harness.member(OTHER).object("projects/notes.txt").is_none(),
        "the source is gone: the bytes moved, once"
    );
    assert_eq!(
        harness.locations("projects/notes.txt")[0].1,
        "foreign/b2/projects/notes.txt"
    );
    assert_eq!(
        harness.object("projects/notes.txt").map(|row| row.0),
        Some(3),
        "the catalog row is the pool's key, the physical key is inside the member"
    );

    let again = harness
        .run(ImportOptions::new(mid(OTHER), NOW).with_copy())
        .await
        .unwrap();
    assert_eq!(
        again.created, 0,
        "the pool's own copy is not imported again"
    );
    assert_eq!(again.scanned, 1);
    assert_eq!(again.own, 1, "it is the pool's own area inside the member");
}

// ---------------------------------------------------------------------------
// verify: the other direction
// ---------------------------------------------------------------------------

#[tokio::test]
async fn verify_finds_a_missing_a_differing_and_a_foreign_copy() {
    let harness = Harness::new(&[(CONTROL, MemberMode::Import), (OTHER, MemberMode::Import)]).await;
    harness.seed(OTHER, "a.txt", b"one");
    harness.seed(OTHER, "b.txt", b"two");
    harness.seed(OTHER, "c.txt", b"six");
    let report = harness
        .run(ImportOptions::new(mid(OTHER), NOW))
        .await
        .unwrap();
    assert_eq!(report.created, 3);

    // the member's own life goes on: one object deleted, one rewritten, one added
    harness.remove(OTHER, "a.txt").await;
    harness.seed(OTHER, "b.txt", b"TWO");
    harness.seed(OTHER, "d.txt", b"new");

    let report = harness
        .verify(
            OTHER,
            VerifyScope::Full,
            s3drive_federation::import::VerifyDepth::Metadata,
        )
        .await;

    assert_eq!(report.copies, 3);
    assert_eq!(report.checked, 3);
    assert_eq!(report.ok, 1, "c.txt is exactly what the catalog recorded");
    assert_eq!(report.missing, 1);
    assert_eq!(report.differs, 1);
    assert_eq!(report.foreign, 1, "d.txt is a key the catalog never saw");
    assert!(!report.is_clean());
    assert!(
        !report.detach_ready(),
        "a member holding an unknown key cannot be detached"
    );
    let kinds: Vec<(VerifyKind, &str)> = report
        .findings
        .iter()
        .map(|finding| (finding.kind, finding.key.as_str()))
        .collect();
    assert!(kinds.contains(&(VerifyKind::Missing, "a.txt")), "{kinds:?}");
    assert!(kinds.contains(&(VerifyKind::Differs, "b.txt")), "{kinds:?}");
    assert!(kinds.contains(&(VerifyKind::Foreign, "d.txt")), "{kinds:?}");
    assert_eq!(
        harness.counts(),
        (3, 3, 0, 0),
        "verify writes nothing: no location state, no timestamp"
    );
}

#[tokio::test]
async fn verify_needs_the_full_pass_to_back_a_detach() {
    let harness = Harness::new(&[(CONTROL, MemberMode::Import), (OTHER, MemberMode::Import)]).await;
    harness.seed(OTHER, "a.txt", b"one");
    harness.seed(OTHER, "b.txt", b"two");
    harness
        .run(ImportOptions::new(mid(OTHER), NOW))
        .await
        .unwrap();

    let sampled = harness
        .verify(
            OTHER,
            VerifyScope::Sample(1),
            s3drive_federation::import::VerifyDepth::Bytes,
        )
        .await;
    assert!(sampled.is_clean());
    assert_eq!(sampled.checked, 1);
    assert!(
        !sampled.foreign_scanned,
        "a sample says nothing about keys the catalog does not know"
    );
    assert!(
        !sampled.detach_ready(),
        "a clean sample is not a clean bucket"
    );

    let full = harness
        .verify(
            OTHER,
            VerifyScope::Full,
            s3drive_federation::import::VerifyDepth::Bytes,
        )
        .await;
    assert_eq!(full.checked, 2);
    assert!(full.foreign_scanned);
    assert!(full.content, "the pass was asked for the bytes");
    assert!(
        full.detach_ready(),
        "a clean full content pass backs a detach"
    );
}

/// Size and etag are the catalog's numbers, not the bytes: a pass that compares
/// only them says so and cannot back a detach, however clean it looks.
#[tokio::test]
async fn a_metadata_only_pass_never_backs_a_detach() {
    let harness = Harness::new(&[(CONTROL, MemberMode::Import), (OTHER, MemberMode::Import)]).await;
    harness.seed(OTHER, "a.txt", b"one");
    harness
        .run(ImportOptions::new(mid(OTHER), NOW))
        .await
        .unwrap();

    let full = harness
        .verify(
            OTHER,
            VerifyScope::Full,
            s3drive_federation::import::VerifyDepth::Metadata,
        )
        .await;
    assert!(full.is_clean());
    assert!(!full.content, "the bytes were not read");
    assert!(
        !full.detach_ready(),
        "a clean metadata pass cannot answer \"the content is ours\""
    );
}

#[tokio::test]
async fn verify_reports_an_unreachable_member_once_instead_of_per_key() {
    let harness = Harness::new(&[(CONTROL, MemberMode::Import), (OTHER, MemberMode::Import)]).await;
    harness.seed(OTHER, "a.txt", b"one");
    harness.seed(OTHER, "b.txt", b"two");
    harness
        .run(ImportOptions::new(mid(OTHER), NOW))
        .await
        .unwrap();
    harness.member(OTHER).set_offline(true);

    let report = harness
        .verify(
            OTHER,
            VerifyScope::Full,
            s3drive_federation::import::VerifyDepth::Metadata,
        )
        .await;

    assert_eq!(report.unreachable, 1);
    assert!(report.stopped.is_some(), "the pass says why it stopped");
    assert_eq!(report.ok, 0);
    assert!(!report.detach_ready());
    assert_eq!(
        report
            .findings
            .iter()
            .filter(|finding| finding.kind == VerifyKind::Unreachable)
            .count(),
        1
    );
}

// ---------------------------------------------------------------------------
// the dry run
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_dry_run_reports_the_conflict_and_writes_nothing() {
    let harness = two_members_holding_one_path().await;
    harness.seed(OTHER, "other.txt", b"three");
    let before = harness.counts();
    let requests = harness.fleet.total_requests();
    let announced = harness.sink.imports().len();
    let deposited = harness.sink.deposits().len();

    let report = harness
        .run(ImportOptions::new(mid(OTHER), NOW).dry_run())
        .await
        .unwrap();

    assert!(report.dry_run);
    assert_eq!(report.scanned, 2);
    assert_eq!(
        report.conflicts_total, 1,
        "the count comes before any write"
    );
    assert_eq!(
        report.created, 2,
        "two rows it would write: the namespaced conflict and the new file"
    );
    assert_eq!(harness.counts(), before, "not one row, not one transaction");
    assert_eq!(
        harness.fleet.total_requests() - requests,
        1,
        "one listing page and no other member call"
    );
    assert_eq!(harness.sink.imports().len(), announced, "nothing announced");
    assert_eq!(
        harness.sink.deposits().len(),
        deposited,
        "nothing deposited"
    );
}
