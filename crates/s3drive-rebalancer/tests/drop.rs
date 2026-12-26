//! What one drop does across the seam: the promise it re-checks before the copy
//! goes, what a refusing or unreachable member leaves behind, and what a repeated
//! request costs.
//!
//! The fleet is the fake provider fleet and the catalog is a real sqlite file in a
//! `TestDir`, the same fixture the move's tests use, so "a member refused" and "a
//! member did not answer" are the harness' own deterministic faults and not a mock
//! that agrees with the code under test.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use sha2::{Digest, Sha256};

use s3drive_capacity::{CapacityError, CapacityPolicy, MemberCapacity, PoolLimits, PoolMember};
use s3drive_catalog::federation::journal::{NewIntent, begin_intent};
use s3drive_catalog::federation::objects::{self, CommittedLocation, CommittedPut};
use s3drive_catalog::federation::{
    JournalOp, LocationRole, LocationState, ObjectOrigin, PoolCatalog, PoolMeta,
};
use s3drive_core::{ChecksumAlgorithm, ObjectKey};
use s3drive_fault_tests::fleet::{Fault, Fleet, MemberProfile, Method};
use s3drive_federation::{
    CapacitySource, CatalogHandle, FederatedStore, FederatedStoreBuilder, recovery,
};
use s3drive_placement::PlacementEngine;
use s3drive_pool::{
    ConditionalWriteSupport, DomainScope, Endpoint, FailureDomain, HealthOutcome, HostPolicy,
    MemberHealth, MemberId, MemberLifecycle, MemberSet, MemberSpec, MetadataPolicy, Pool, PoolId,
    ProviderKind,
};
use s3drive_rebalancer::{
    CallObserver, CallOutcome, DropError, DropRequest, MoveCtx, MoveOptions, Throttle,
    ThrottleConfig, execute_drop,
};
use s3drive_replication::{CopyStatus, MemberHealthMap, status_of};
use s3drive_storage::{BoxFuture, DeleteRequest, ObjectStore, StorageError};
use s3drive_testkit::TestDir;
use tokio_util::sync::CancellationToken;

const AWS: &str = "aws";
const R2: &str = "r2";
const ARCHIVE: &str = "archive";
const GIB: u64 = 1024 * 1024 * 1024;
const OPENED: u64 = 1_000;
const KEY: &str = "docs/note.txt";
const PAYLOAD: &[u8] = b"sixteen bytes!!!";

// ---------------------------------------------------------------------------
// the fixture: a fleet, a pool, and a catalog file
// ---------------------------------------------------------------------------

struct World {
    fleet: Arc<Fleet>,
    specs: Vec<MemberSpec>,
    pool: Pool,
    dir: TestDir,
}

impl World {
    fn new() -> Self {
        Self::with_profiles(profiles())
    }

    fn with_profiles(profiles: Vec<MemberProfile>) -> Self {
        let fleet = Arc::new(Fleet::builder(7).extend(profiles).build());
        let specs: Vec<MemberSpec> = fleet
            .member_ids()
            .iter()
            .map(|id| spec(fleet.member(id).profile()))
            .collect();
        let pool = pool(specs.clone());
        Self {
            fleet,
            specs,
            pool,
            dir: TestDir::new("rebalancer-drop"),
        }
    }

    fn path(&self) -> std::path::PathBuf {
        self.dir.path().join("catalog.db")
    }

    fn session(&self) -> Session {
        let catalog = PoolCatalog::open(&self.path(), PoolMeta::new("test-pool"), OPENED).unwrap();
        let shared = Arc::new(Mutex::new(catalog));
        let handle = CatalogHandle::from_shared(Arc::clone(&shared));
        let capacity = Arc::new(TestCapacity::new(&self.specs));
        let placement = Arc::new(
            PlacementEngine::new(self.pool.placement.clone())
                .unwrap()
                .with_reserved_prefix(&self.pool.reserved_prefix)
                .unwrap()
                .with_control_member(MemberId::new(AWS).unwrap()),
        );
        let mut builder =
            FederatedStoreBuilder::new(self.pool.clone(), handle, capacity, placement);
        let mut wired = Vec::new();
        for (id, store) in self.fleet.stores() {
            let spec = self
                .specs
                .iter()
                .find(|spec| spec.id.as_str() == id)
                .cloned()
                .unwrap();
            wired.push((id, Arc::clone(&store)));
            builder = builder.member(spec, store);
        }
        let store = Arc::new(builder.build(OPENED).unwrap());
        let mut ctx = MoveCtx::new(Arc::clone(&shared), MoveOptions::default())
            .with_pool(self.pool.clone())
            .with_observer(Arc::new(StoreObserver {
                store: Arc::clone(&store),
            }));
        for (id, store) in wired {
            ctx = ctx.with_member(id, store);
        }
        Session {
            ctx,
            store,
            shared,
            fleet: Arc::clone(&self.fleet),
        }
    }
}

/// The bridge the CLI wires: every member call a drop makes goes through the store's
/// own `note_call` / `note_failure`, so the test checks the real tracker and row.
struct StoreObserver {
    store: Arc<FederatedStore>,
}

impl CallObserver for StoreObserver {
    fn observe<'a>(&'a self, member: &'a MemberId, outcome: CallOutcome<'a>) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let now = now_ms();
            match outcome {
                CallOutcome::Answered { latency } => {
                    self.store
                        .note_call(member, HealthOutcome::Ok { latency }, now)
                        .await;
                }
                CallOutcome::Failed(error) => {
                    self.store.note_failure(member, error, now).await;
                }
            }
        })
    }
}

struct Session {
    ctx: MoveCtx,
    store: Arc<FederatedStore>,
    shared: Arc<Mutex<PoolCatalog>>,
    fleet: Arc<Fleet>,
}

impl Session {
    /// Put `bytes` on each member in `members` and record every copy, the shape a
    /// completed replicated write leaves behind. Returns the member etags in order.
    fn seed_copies(&self, key: &str, bytes: &[u8], members: &[&str], expected: u8) -> Vec<String> {
        let mut locations = Vec::new();
        let mut etags = Vec::new();
        for (index, member) in members.iter().enumerate() {
            let etag = self.fleet.member(member).put_external(key, bytes);
            etags.push(etag.clone());
            locations.push(CommittedLocation {
                member: (*member).to_owned(),
                physical_key: key.to_owned(),
                key_digest: None,
                endpoint_fingerprint: None,
                member_etag: Some(etag),
                member_size: Some(bytes.len() as u64),
                role: if index == 0 {
                    LocationRole::Primary
                } else {
                    LocationRole::Replica
                },
                state: LocationState::Present,
            });
        }
        let mut put = CommittedPut::new(key, bytes.len() as u64, ObjectOrigin::Created, 2_000);
        put.copies_expected = expected;
        put.checksum = Some(stored_checksum(&digest(bytes)));
        put.locations = locations;
        self.shared
            .lock()
            .unwrap()
            .write(|tx| objects::commit_put(tx, put))
            .unwrap();
        etags
    }

    fn member(&self, id: &str) -> &s3drive_fault_tests::fleet::FakeMember {
        self.fleet.member(id)
    }

    fn query<T>(&self, f: impl FnOnce(&rusqlite::Connection) -> rusqlite::Result<T>) -> T {
        let catalog = self.shared.lock().unwrap();
        catalog.read(|conn| f(conn).map_err(Into::into)).unwrap()
    }

    fn locations(&self, key: &str) -> Vec<(String, String, String)> {
        let key = key.to_owned();
        self.query(move |conn| {
            let mut statement = conn.prepare(
                "SELECT member_id, state, physical_key FROM locations WHERE object_key = ?1 \
                 ORDER BY role, member_id",
            )?;
            let rows =
                statement.query_map([key], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
            rows.collect()
        })
    }

    fn journal(&self, key: &str) -> Vec<String> {
        let key = key.to_owned();
        self.query(move |conn| {
            let mut statement =
                conn.prepare("SELECT state FROM journal WHERE object_key = ?1 ORDER BY seq")?;
            let rows = statement.query_map([key], |row| row.get(0))?;
            rows.collect()
        })
    }

    fn ledger(&self, member: &str) -> i64 {
        let member = member.to_owned();
        self.query(move |conn| {
            use rusqlite::OptionalExtension as _;
            conn.query_row(
                "SELECT indexed_used FROM capacity WHERE member_id = ?1",
                [member],
                |row| row.get(0),
            )
            .optional()
            .map(Option::unwrap_or_default)
        })
    }

    /// A member's health as the catalog row spells it.
    fn health(&self, member: &str) -> String {
        let member = member.to_owned();
        self.query(move |conn| {
            use rusqlite::OptionalExtension as _;
            conn.query_row(
                "SELECT health FROM members WHERE id = ?1",
                [member],
                |row| row.get(0),
            )
            .optional()
            .map(Option::unwrap_or_default)
        })
    }

    fn is_reconciled(&self) -> bool {
        self.shared.lock().unwrap().reconcile().unwrap().is_clean()
    }

    fn calls(&self, id: &str, method: Method) -> usize {
        self.fleet
            .member(id)
            .calls()
            .iter()
            .filter(|call| call.method == method)
            .count()
    }

    /// The object's copy accounting against its promise, read the way `pool status`
    /// reads it.
    fn status(&self, key: &str) -> CopyStatus {
        let catalog = self.shared.lock().unwrap();
        let object = catalog
            .read(|conn| objects::object_get(conn, key))
            .unwrap()
            .unwrap();
        let locations = catalog
            .read(|conn| objects::locations_of(conn, key))
            .unwrap();
        let mut health = MemberHealthMap::new();
        for id in self.fleet.member_ids() {
            health.set(&MemberId::new(id).unwrap(), MemberHealth::Healthy);
        }
        status_of(&object, &locations, &health).unwrap()
    }

    /// Settle the journal the way the product does before a mount gets a letter.
    async fn recover(&self) -> recovery::RecoveryReport {
        let now = now_ms() + 120_000;
        recovery::recover(&self.store, now - 60_000, now, CancellationToken::new())
            .await
            .unwrap()
    }
}

fn profiles() -> Vec<MemberProfile> {
    vec![
        MemberProfile::new(AWS)
            .domain("aws-production")
            .conditional_writes(true)
            .multipart(true)
            .checksums(vec![ChecksumAlgorithm::Sha256]),
        MemberProfile::new(R2)
            .domain("cloudflare-account")
            .conditional_writes(true)
            .multipart(true),
        MemberProfile::new(ARCHIVE)
            .domain("cold-storage")
            .conditional_writes(true)
            .multipart(false)
            .checksums(vec![ChecksumAlgorithm::Sha256]),
    ]
}

/// Two members that share one failure domain and a third in its own: the shape a
/// drop can empty when the promise asks for copies in distinct domains.
fn shared_domains() -> Vec<MemberProfile> {
    vec![
        MemberProfile::new(AWS)
            .domain("one")
            .conditional_writes(true)
            .multipart(true)
            .checksums(vec![ChecksumAlgorithm::Sha256]),
        MemberProfile::new(R2)
            .domain("two")
            .conditional_writes(true)
            .multipart(true),
        MemberProfile::new(ARCHIVE)
            .domain("one")
            .conditional_writes(true)
            .multipart(false)
            .checksums(vec![ChecksumAlgorithm::Sha256]),
    ]
}

fn spec(profile: &MemberProfile) -> MemberSpec {
    let id = profile.id();
    let endpoint = Endpoint::parse_strict(&format!("https://{id}.example.com")).unwrap();
    let mut spec = MemberSpec::builder(
        MemberId::new(id).unwrap(),
        ProviderKind::S3,
        endpoint,
        HostPolicy::strict(),
        "us-east-1",
        format!("s3drive-{id}"),
    )
    .build()
    .unwrap();
    spec.capacity_limit = Some(GIB);
    spec.failure_domain = Some(FailureDomain::Named(profile.domain_name().to_owned()));
    spec.conditional_writes = if profile.honours_conditional_writes() {
        ConditionalWriteSupport::Confirmed
    } else {
        ConditionalWriteSupport::Unavailable
    };
    spec
}

fn pool(specs: Vec<MemberSpec>) -> Pool {
    let metadata = MetadataPolicy::new(MemberId::new(AWS).unwrap());
    Pool::new(
        PoolId::new("test-pool").unwrap(),
        MemberSet::new(specs).unwrap(),
        metadata,
    )
    .unwrap()
}

/// A capacity source that states one limit per member and nothing used.
struct TestCapacity {
    limits: PoolLimits,
    rows: Vec<PoolMember>,
}

impl TestCapacity {
    fn new(specs: &[MemberSpec]) -> Self {
        let rows = specs
            .iter()
            .map(|spec| {
                let mut capacity = MemberCapacity::new(spec.id.clone());
                capacity.limit = Some(GIB);
                PoolMember::new(capacity, MemberHealth::Healthy, MemberLifecycle::Attached)
            })
            .collect();
        Self {
            limits: PoolLimits::new(CapacityPolicy::quota()),
            rows,
        }
    }
}

impl CapacitySource for TestCapacity {
    fn limits(&self) -> PoolLimits {
        self.limits.clone()
    }

    fn members(&self, _now_ms: u64) -> Result<Vec<PoolMember>, CapacityError> {
        Ok(self.rows.clone())
    }
}

fn throttle() -> Throttle {
    Throttle::new(ThrottleConfig::new(2, 64 * 1024 * 1024)).unwrap()
}

fn drop_request(key: &str, bytes: &[u8], member: &str, etag: &str) -> DropRequest {
    DropRequest {
        key: key.to_owned(),
        member: MemberId::new(member).unwrap(),
        bytes: bytes.len() as u64,
        physical: key.to_owned(),
        etag: Some(etag.to_owned()),
        expected_version: 1,
    }
}

/// The object's digest in base64, the one spelling the catalog stores.
fn digest(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    s3drive_core::Checksum::from_digest(ChecksumAlgorithm::Sha256, &hasher.finalize())
        .unwrap()
        .value()
        .to_owned()
}

fn stored_checksum(value: &str) -> s3drive_catalog::federation::Checksum {
    s3drive_catalog::federation::Checksum {
        algorithm: "sha256".to_owned(),
        value: value.to_owned(),
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|since| u64::try_from(since.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

// ---------------------------------------------------------------------------
// the happy path, and the two promises a drop must not break
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_drop_takes_one_copy_and_keeps_the_promise() {
    let world = World::new();
    let session = world.session();
    let etags = session.seed_copies(KEY, PAYLOAD, &[AWS, R2], 1);
    assert_eq!(session.status(KEY).copies_present, 2);
    let request = drop_request(KEY, PAYLOAD, AWS, &etags[0]);

    let outcome = execute_drop(
        &session.ctx,
        &request,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();

    assert!(outcome.removed, "the copy is gone and its row was removed");
    assert_eq!(outcome.bytes_freed, PAYLOAD.len() as u64);
    assert_eq!(outcome.requests, 1, "one delete, nothing else");
    assert!(outcome.seq > 0, "the intent is in the journal");
    assert_eq!(
        session.status(KEY).copies_present,
        1,
        "one copy fewer, no more"
    );
    assert_eq!(
        session.locations(KEY),
        vec![(R2.to_owned(), "present".to_owned(), KEY.to_owned())],
        "the remaining copy is the other member's"
    );
    assert!(session.member(AWS).object(KEY).is_none(), "the bytes went");
    assert_eq!(session.member(R2).object(KEY).as_deref(), Some(PAYLOAD));
    assert_eq!(session.ledger(AWS), 0, "the ledger gave the bytes back");
    assert_eq!(session.ledger(R2), PAYLOAD.len() as i64);
    assert!(session.is_reconciled(), "the ledger agrees with the rows");
    assert_eq!(session.journal(KEY), vec!["committed".to_owned()]);

    // what the intent carried: the member, the physical key, the version, the digest
    let (op, member, physical, version, checksum): (
        String,
        String,
        Option<String>,
        i64,
        Option<String>,
    ) = session.query(move |conn| {
        conn.query_row(
            "SELECT op, src_member, src_physical, expected_version, checksum FROM journal \
             WHERE object_key = ?1 ORDER BY seq DESC LIMIT 1",
            [KEY],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )
    });
    assert_eq!(op, "delete");
    assert_eq!(member, AWS);
    assert_eq!(physical.as_deref(), Some(KEY));
    assert_eq!(version, 1);
    assert_eq!(
        checksum.as_deref(),
        Some(stored_checksum(&digest(PAYLOAD)).to_string().as_str()),
        "the digest the object's bytes carry"
    );
}

#[tokio::test]
async fn a_drop_that_would_break_the_copy_promise_is_refused() {
    let world = World::new();
    let session = world.session();
    // both copies are promised: dropping one leaves one verified copy where two
    // were asked for
    let etags = session.seed_copies(KEY, PAYLOAD, &[AWS, R2], 2);
    let request = drop_request(KEY, PAYLOAD, AWS, &etags[0]);

    let error = execute_drop(
        &session.ctx,
        &request,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap_err();

    match error {
        DropError::WouldBreakCopies {
            remaining_verified,
            expected,
            ..
        } => {
            assert_eq!(remaining_verified, 1);
            assert_eq!(expected, 2);
        }
        other => panic!("expected a copy-promise refusal, got {other:?}"),
    }
    assert_eq!(
        session.calls(AWS, Method::Delete),
        0,
        "the member was never asked to delete"
    );
    assert_eq!(session.locations(KEY).len(), 2, "both rows stay");
    assert!(
        session.member(AWS).object(KEY).is_some(),
        "the bytes stay on the member"
    );
    assert_eq!(session.journal(KEY), vec!["abandoned".to_owned()]);
    assert_eq!(session.status(KEY).copies_present, 2);
    assert!(session.is_reconciled());
}

#[tokio::test]
async fn a_drop_that_would_empty_a_failure_domain_is_refused() {
    let world = World::with_profiles(shared_domains());
    let session = world.session();
    // three copies, two promised, spread over two domains: r2 is the only copy in
    // its domain, so dropping it leaves the promised count short a domain
    let etags = session.seed_copies(KEY, PAYLOAD, &[AWS, R2, ARCHIVE], 2);
    let request = drop_request(KEY, PAYLOAD, R2, &etags[1]);

    let error = execute_drop(
        &session.ctx,
        &request,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap_err();

    match error {
        DropError::WouldEmptyDomain {
            domain,
            remaining,
            expected,
            ..
        } => {
            assert_eq!(domain, "named:two");
            assert_eq!(remaining, 1, "both remaining copies share the other domain");
            assert_eq!(expected, 2);
        }
        other => panic!("expected a domain-promise refusal, got {other:?}"),
    }
    assert_eq!(session.calls(R2, Method::Delete), 0);
    assert_eq!(session.locations(KEY).len(), 3, "every row stays");
    assert!(session.member(R2).object(KEY).is_some());
    assert_eq!(session.journal(KEY), vec!["abandoned".to_owned()]);
    assert!(session.is_reconciled());

    // the copy in the shared domain may go: two domains would still remain
    let allowed = drop_request(KEY, PAYLOAD, AWS, &etags[0]);
    let outcome = execute_drop(
        &session.ctx,
        &allowed,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    assert!(outcome.removed);
    assert_eq!(session.locations(KEY).len(), 2);
    assert_eq!(
        session.journal(KEY).last().map(String::as_str),
        Some("committed")
    );
    assert!(session.is_reconciled());
}

// ---------------------------------------------------------------------------
// the ways a member can say no, or say nothing
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_member_that_refuses_the_delete_keeps_the_copy_and_its_row() {
    let world = World::new();
    let session = world.session();
    let etags = session.seed_copies(KEY, PAYLOAD, &[AWS, R2], 1);
    session.member(AWS).expect_at_call(
        1,
        Fault::ServerError {
            code: "InternalError",
        },
    );
    let request = drop_request(KEY, PAYLOAD, AWS, &etags[0]);

    let error = execute_drop(
        &session.ctx,
        &request,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap_err();

    assert!(
        matches!(error, DropError::Storage(StorageError::Provider { .. })),
        "the member's refusal travels, got {error:?}"
    );
    assert_eq!(
        session.locations(KEY).len(),
        2,
        "a refused delete never drops the row"
    );
    assert!(
        session.member(AWS).object(KEY).is_some(),
        "the bytes are still there"
    );
    assert_eq!(
        session.journal(KEY),
        vec!["abandoned".to_owned()],
        "the attempt is over, not left for a pass that would get the same answer"
    );
    assert_eq!(session.ledger(AWS), PAYLOAD.len() as i64);
    assert!(session.is_reconciled());
}

#[tokio::test]
async fn a_copy_deleted_under_a_stale_etag_is_refused_by_the_member_and_kept() {
    let world = World::new();
    let session = world.session();
    let etags = session.seed_copies(KEY, PAYLOAD, &[AWS, R2], 1);
    // the member's copy was rewritten behind the catalog's back: the recorded etag
    // no longer matches, so an If-Match delete must not take the new bytes
    session.member(AWS).put_external(KEY, b"rewritten bytes!");
    let request = drop_request(KEY, PAYLOAD, AWS, &etags[0]);

    let error = execute_drop(
        &session.ctx,
        &request,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap_err();

    assert!(
        matches!(error, DropError::Storage(_)),
        "the member's conditional refusal travels, got {error:?}"
    );
    assert!(
        session.member(AWS).object(KEY).is_some(),
        "the rewritten bytes are not deleted under the old copy's etag"
    );
    assert_eq!(session.locations(KEY).len(), 2, "the row stays");
    assert_eq!(session.journal(KEY), vec!["abandoned".to_owned()]);
    assert!(session.is_reconciled());
}

#[tokio::test]
async fn an_unreachable_member_leaves_the_intent_open_and_recovery_settles_it() {
    let world = World::new();
    let first = world.session();
    let etags = first.seed_copies(KEY, PAYLOAD, &[AWS, R2], 1);
    first.member(AWS).set_offline(true);
    let request = drop_request(KEY, PAYLOAD, AWS, &etags[0]);

    let error = execute_drop(&first.ctx, &request, &throttle(), &CancellationToken::new())
        .await
        .unwrap_err();

    assert!(
        matches!(error, DropError::Storage(StorageError::Unavailable { .. })),
        "an unreachable member is not an answer, got {error:?}"
    );
    assert_eq!(
        first.journal(KEY),
        vec!["pending".to_owned()],
        "the intent stays open for recovery"
    );
    assert_eq!(first.locations(KEY).len(), 2, "the row stays counted");
    assert!(first.member(AWS).object(KEY).is_some());
    drop(first);

    // the member is back; recovery asks it what it holds and settles the row
    world.fleet.member(AWS).set_offline(false);
    let second = world.session();
    let report = second.recover().await;

    assert_eq!(
        report.abandoned, 1,
        "the copy is still there, so the drop did not happen"
    );
    assert_eq!(second.journal(KEY), vec!["abandoned".to_owned()]);
    assert_eq!(
        second.locations(KEY).len(),
        2,
        "the row stays: those bytes are still on the member"
    );
    assert!(second.member(AWS).object(KEY).is_some());
    assert_eq!(second.ledger(AWS), PAYLOAD.len() as i64);
    assert!(second.is_reconciled());
}

#[tokio::test]
async fn a_copy_deleted_before_the_catalog_commit_is_settled_by_recovery() {
    let world = World::new();
    let session = world.session();
    session.seed_copies(KEY, PAYLOAD, &[AWS, R2], 1);
    // a crash after the member deleted the copy and before the catalog transaction:
    // the intent is on disk, the bytes are gone, the row is still there
    let intent = NewIntent::new(JournalOp::Delete, KEY)
        .source(AWS)
        .source_physical(KEY)
        .expecting(1)
        .sized(PAYLOAD.len() as u64)
        .with_checksum(stored_checksum(&digest(PAYLOAD)));
    session
        .shared
        .lock()
        .unwrap()
        .write(|tx| begin_intent(tx, intent, 3_000))
        .unwrap();
    world
        .fleet
        .member(AWS)
        .delete(
            DeleteRequest::new(ObjectKey::new(KEY.to_owned()).unwrap()),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert!(session.member(AWS).object(KEY).is_none());
    assert_eq!(session.locations(KEY).len(), 2);
    drop(session);

    let second = world.session();
    let report = second.recover().await;

    assert_eq!(report.committed, 1, "the member's answer settles the drop");
    assert_eq!(second.journal(KEY), vec!["committed".to_owned()]);
    assert_eq!(
        second.locations(KEY),
        vec![(R2.to_owned(), "present".to_owned(), KEY.to_owned())],
        "the copy's row and the bytes it accounted for are released"
    );
    assert_eq!(second.ledger(AWS), 0);
    assert_eq!(second.ledger(R2), PAYLOAD.len() as i64);
    assert!(second.is_reconciled());
}

// ---------------------------------------------------------------------------
// repeated requests and the last copy
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_repeated_drop_sees_no_location_and_does_nothing() {
    let world = World::new();
    let session = world.session();
    let etags = session.seed_copies(KEY, PAYLOAD, &[AWS, R2], 1);
    let request = drop_request(KEY, PAYLOAD, AWS, &etags[0]);
    let first = execute_drop(
        &session.ctx,
        &request,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    assert!(first.removed);
    let delete_calls = session.calls(AWS, Method::Delete);
    let journal = session.journal(KEY);

    let again = execute_drop(
        &session.ctx,
        &request,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();

    assert!(!again.removed, "there is nothing left to do");
    assert_eq!(again.bytes_freed, 0);
    assert_eq!(again.requests, 0, "the member is not asked again");
    assert_eq!(again.seq, 0, "no second intent");
    assert_eq!(session.calls(AWS, Method::Delete), delete_calls);
    assert_eq!(session.journal(KEY), journal, "the journal did not move");
    assert_eq!(
        session.locations(KEY),
        vec![(R2.to_owned(), "present".to_owned(), KEY.to_owned())]
    );
    assert_eq!(session.ledger(AWS), 0);
    assert!(session.is_reconciled());
}

#[tokio::test]
async fn a_two_copy_single_promise_object_drops_one_and_stops_at_one() {
    let world = World::new();
    let session = world.session();
    let etags = session.seed_copies(KEY, PAYLOAD, &[AWS, R2], 1);
    let first = drop_request(KEY, PAYLOAD, AWS, &etags[0]);
    let outcome = execute_drop(&session.ctx, &first, &throttle(), &CancellationToken::new())
        .await
        .unwrap();
    assert!(outcome.removed);
    assert_eq!(
        session.status(KEY).copies_present,
        1,
        "one copy left, as promised"
    );

    // the last copy is not a redundant copy
    let last = drop_request(KEY, PAYLOAD, R2, &etags[1]);
    let error = execute_drop(&session.ctx, &last, &throttle(), &CancellationToken::new())
        .await
        .unwrap_err();
    assert!(
        matches!(
            error,
            DropError::WouldBreakCopies {
                remaining_verified: 0,
                expected: 1,
                ..
            }
        ),
        "the last copy is refused, got {error:?}"
    );
    assert_eq!(session.status(KEY).copies_present, 1);
    assert_eq!(session.locations(KEY).len(), 1);
    assert!(session.member(R2).object(KEY).is_some());
    assert!(session.is_reconciled());
}

/// A drop talks to the member too: when that call fails the member, the failure reaches
/// the same health tracker and row a failed read or put would.
#[tokio::test]
async fn a_drop_feeds_the_member_that_failed_its_delete() {
    let world = World::new();
    let session = world.session();
    let etags = session.seed_copies(KEY, PAYLOAD, &[AWS, R2], 1);
    let request = drop_request(KEY, PAYLOAD, AWS, &etags[0]);

    session.member(AWS).set_offline(true);
    assert_eq!(session.health(AWS), "healthy", "nobody measured it yet");

    for _ in 0..25 {
        let answer = execute_drop(
            &session.ctx,
            &request,
            &throttle(),
            &CancellationToken::new(),
        )
        .await;
        assert!(
            matches!(
                answer,
                Err(DropError::Storage(StorageError::Unavailable { .. }))
            ),
            "the member did not answer: {answer:?}"
        );
    }

    assert_eq!(
        session.health(AWS),
        "offline",
        "the failed delete took its row offline"
    );
    assert_eq!(
        session.health(R2),
        "healthy",
        "nobody asked the other member, so its row did not move"
    );
}

/// The domain the first member sits in is not hard-coded in the refusal: it is
/// what the pool's scope says, so a named domain reads as `named:<label>`.
#[test]
fn the_domain_scope_names_a_member_the_way_the_pool_does() {
    let world = World::new();
    let aws = MemberId::new(AWS).unwrap();
    let spec = world.pool.member(&aws).unwrap();
    assert_eq!(
        DomainScope::Provider.distinct_key(spec).as_deref(),
        Some("named:aws-production"),
        "a declared label wins whatever the scope says"
    );
}
