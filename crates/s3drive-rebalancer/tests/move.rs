//! What one move does across the seam: which order the bytes go in, what happens
//! when the world moves under it, and what it costs.
//!
//! The fleet is the fake provider fleet rather than a local mock: a member that
//! ignores conditions, loses a response or serves the wrong bytes is exactly what an
//! executor has to survive, and `s3drive-fault-tests` already knows how to be that
//! member deterministically. The catalog is a real sqlite file in a `TestDir`, so a
//! "crash" is what a crash leaves: whatever was committed, nothing else.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use sha2::{Digest, Sha256};

use s3drive_capacity::{CapacityError, CapacityPolicy, MemberCapacity, PoolLimits, PoolMember};
use s3drive_catalog::federation::objects::{self, CommittedLocation, CommittedPut};
use s3drive_catalog::federation::{
    LocationRole, LocationState, ObjectOrigin, PoolCatalog, PoolMeta,
};
use s3drive_core::{ChecksumAlgorithm, Etag, WriteCondition};
use s3drive_fault_tests::fleet::{Fault, Fleet, MemberProfile, Method};
use s3drive_federation::{
    CapacitySource, CatalogHandle, FederatedStore, FederatedStoreBuilder, recovery,
};
use s3drive_placement::PlacementEngine;
use s3drive_pool::{
    ConditionalWriteSupport, Endpoint, HealthOutcome, HostPolicy, MemberHealth, MemberId,
    MemberLifecycle, MemberSet, MemberSpec, MetadataPolicy, Pool, PoolId, ProviderKind,
};
use s3drive_rebalancer::{
    CallObserver, CallOutcome, MoveCtx, MoveError, MoveKind, MoveOptions, MoveRequest, Throttle,
    ThrottleConfig, Verification, VerifyMode, execute_move,
};
use s3drive_storage::{
    BoxFuture, Capabilities, CompleteMultipartOutcome, CompleteMultipartRequest, CopyOutcome,
    CopyRequest, CreateMultipartOutcome, CreateMultipartRequest, DeleteRequest, GetRangeOutcome,
    GetRangeRequest, HeadRequest, ListPageOutcome, ListPartsOutcome, ListPartsRequest, ListRequest,
    ListUploadsOutcome, ListUploadsRequest, ObjectStore, PutOutcome, PutRequest, StorageError,
    UploadPartOutcome, UploadPartRequest,
};
use s3drive_testkit::TestDir;
use tokio_util::sync::CancellationToken;

const AWS: &str = "aws";
const R2: &str = "r2";
/// A member that is a plain object bucket: it takes conditional writes and refuses
/// the multipart lifecycle, which is what a big object cannot be moved onto.
const ARCHIVE: &str = "archive";
const GIB: u64 = 1024 * 1024 * 1024;
/// The instant every fixture opens its catalog at, and stamps its member rows with.
const OPENED: u64 = 1_000;

// ---------------------------------------------------------------------------
// the fixture: a fleet, a pool, and a catalog file a crash can be re-opened from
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

    /// The same fixture over a different set of member profiles, for a test whose
    /// members have to advertise something the default ones do not.
    fn with_profiles(profiles: Vec<MemberProfile>) -> Self {
        let fleet = Arc::new(Fleet::builder(7).extend(profiles).build());
        let specs: Vec<MemberSpec> = fleet
            .member_ids()
            .iter()
            .map(|id| spec(id, fleet.member(id).profile().honours_conditional_writes()))
            .collect();
        let pool = pool(specs.clone());
        Self {
            fleet,
            specs,
            pool,
            dir: TestDir::new("rebalancer-move"),
        }
    }

    fn path(&self) -> std::path::PathBuf {
        self.dir.path().join("catalog.db")
    }

    /// A second connection to the same catalog file: another writer of the pool, the
    /// way a mount and a CLI process are two.
    fn rival(&self) -> PoolCatalog {
        PoolCatalog::open(&self.path(), PoolMeta::new("test-pool"), OPENED).unwrap()
    }

    /// A session over the catalog file: the store the pool describes, and the
    /// executor context beside it, sharing one connection.
    fn session(&self) -> Session {
        self.session_with(MoveOptions::default(), plain)
    }

    fn session_with(
        &self,
        options: MoveOptions,
        wrap: impl Fn(&str, Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore>,
    ) -> Session {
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
            let store = wrap(&id, store);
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
        let mut ctx =
            MoveCtx::new(Arc::clone(&shared), options).with_observer(Arc::new(StoreObserver {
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

/// The bridge the CLI wires: every call a move makes goes through the store's own
/// `note_call` / `note_failure`, so the test checks the real tracker and catalog row.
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

/// The store a session hands out when a test has nothing to inject.
fn plain(_id: &str, store: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
    store
}

/// One open connection to the pool, plus the executor context over it.
struct Session {
    ctx: MoveCtx,
    store: Arc<FederatedStore>,
    shared: Arc<Mutex<PoolCatalog>>,
    fleet: Arc<Fleet>,
}

impl Session {
    /// Put `bytes` at `key` on the source member and record the copy, which is what a
    /// completed write leaves behind. Returns the member's etag for the copy.
    fn seed(&self, key: &str, bytes: &[u8]) -> String {
        self.seed_with(key, bytes, Some(stored_checksum(&digest(bytes))))
    }

    /// The same, with the catalog's digest left to the caller — the way a row written by
    /// a build that spelled it differently looks.
    fn seed_with(
        &self,
        key: &str,
        bytes: &[u8],
        checksum: Option<s3drive_catalog::federation::Checksum>,
    ) -> String {
        let etag = self.member(AWS).put_external(key, bytes);
        let mut put = CommittedPut::new(key, bytes.len() as u64, ObjectOrigin::Created, 2_000);
        put.checksum = checksum;
        let mut location = CommittedLocation::new(AWS, key, LocationRole::Primary);
        location.member_etag = Some(etag.clone());
        location.member_size = Some(bytes.len() as u64);
        location.state = LocationState::Present;
        put.locations.push(location);
        self.shared
            .lock()
            .unwrap()
            .write(|tx| objects::commit_put(tx, put))
            .unwrap();
        etag
    }

    fn member(&self, id: &str) -> &s3drive_fault_tests::fleet::FakeMember {
        self.fleet.member(id)
    }

    fn query<T>(&self, f: impl FnOnce(&rusqlite::Connection) -> rusqlite::Result<T>) -> T {
        let catalog = self.shared.lock().unwrap();
        catalog.read(|conn| f(conn).map_err(Into::into)).unwrap()
    }

    fn version(&self, key: &str) -> u64 {
        let key = key.to_owned();
        self.query(move |conn| {
            conn.query_row("SELECT version FROM objects WHERE key = ?1", [key], |row| {
                Ok(row.get::<_, i64>(0)? as u64)
            })
        })
    }

    /// The digest the catalog stores for `key`, read the way a later run would.
    fn stored_checksum(&self, key: &str) -> Option<s3drive_catalog::federation::Checksum> {
        let key = key.to_owned();
        let text = self.query(move |conn| {
            use rusqlite::OptionalExtension as _;
            conn.query_row(
                "SELECT checksum FROM objects WHERE key = ?1",
                [key],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()
            .map(Option::flatten)
        });
        s3drive_catalog::federation::Checksum::parse_optional(text.as_deref()).unwrap()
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

    fn is_reconciled(&self) -> bool {
        self.shared.lock().unwrap().reconcile().unwrap().is_clean()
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

    /// Every write any member was asked to make for `key`, before and after a run.
    fn writes(&self) -> usize {
        self.fleet
            .member_ids()
            .iter()
            .map(|id| {
                self.fleet
                    .member(id)
                    .calls()
                    .iter()
                    .filter(|call| call.method.writes_object_bytes())
                    .count()
            })
            .sum()
    }

    /// How many calls of one kind one member has answered so far.
    fn calls(&self, id: &str, method: Method) -> usize {
        self.fleet
            .member(id)
            .calls()
            .iter()
            .filter(|call| call.method == method)
            .count()
    }

    /// Settle the journal the way the product does before a mount gets a letter.
    ///
    /// The intent was written a moment ago, and recovery only touches rows that are
    /// past the freshness window (a live writer's row is not stale) — so the clock is
    /// moved past it, exactly like a restart an hour later.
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
        // r2 honours conditions but reports no checksums, so `verify = "checksum"`
        // has nothing to compare against there — exactly the verify refusal
        MemberProfile::new(R2)
            .domain("cloudflare-account")
            .conditional_writes(true)
            .multipart(true),
        // and one that is an ordinary object bucket: no multipart lifecycle at all
        MemberProfile::new(ARCHIVE)
            .domain("cold-storage")
            .conditional_writes(true)
            .multipart(false)
            .checksums(vec![ChecksumAlgorithm::Sha256]),
    ]
}

fn spec(id: &str, honours_conditions: bool) -> MemberSpec {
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
    spec.conditional_writes = if honours_conditions {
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

// ---------------------------------------------------------------------------
// a member that can be told to stop the world at one exact call
// ---------------------------------------------------------------------------

/// Where a run is killed, or which call a real failure is injected into.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stop {
    /// Cancel before reading the source: nothing happened but the intent.
    BeforeRead,
    /// Cancel after the destination accepted the bytes, before the commit.
    AfterWrite,
    /// Cancel instead of deleting the source, so the swap is recorded and the bytes
    /// are not.
    BeforeSourceDelete,
    /// Delete the source, then cancel, so the row never reaches `committed`.
    AfterSourceDelete,
    /// The source delete is refused by the member (not a kill: the run continues).
    SourceDeleteFails,
    /// Cancel once the destination has accepted this many parts: an object that is
    /// half-uploaded, exactly what a process that died mid-upload leaves.
    AfterPart(u32),
}

/// One member, wrapped so a test can stop the process between two steps without a
/// hook in the product code.
struct Stopper {
    inner: Arc<dyn ObjectStore>,
    stop: Stop,
    cancel: CancellationToken,
    fired: AtomicBool,
    parts: AtomicU32,
    /// A one-shot side effect on the first part the member is asked to store: how a
    /// test puts another writer in the middle of a streamed copy.
    side: Option<(Arc<dyn Fn() + Send + Sync>, AtomicBool)>,
}

impl Stopper {
    fn new(inner: Arc<dyn ObjectStore>, stop: Stop, cancel: CancellationToken) -> Self {
        Self {
            inner,
            stop,
            cancel,
            fired: AtomicBool::new(false),
            parts: AtomicU32::new(0),
            side: None,
        }
    }

    /// The same member, with `side` run once, on the first part it is asked to
    /// store.
    #[must_use]
    fn with_side(mut self, side: Arc<dyn Fn() + Send + Sync>) -> Self {
        self.side = Some((side, AtomicBool::new(false)));
        self
    }

    /// Fire once: the first matching call stops the run, later calls (a recovery
    /// pass, a resume) behave normally.
    fn fires(&self, wanted: Stop) -> bool {
        self.stop == wanted && !self.fired.swap(true, Ordering::SeqCst)
    }

    fn run_side(&self) {
        if let Some((side, once)) = &self.side
            && !once.swap(true, Ordering::SeqCst)
        {
            side();
        }
    }
}

impl ObjectStore for Stopper {
    fn capabilities(&self) -> &Capabilities {
        self.inner.capabilities()
    }

    fn get_range<'a>(
        &'a self,
        request: GetRangeRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<GetRangeOutcome, StorageError>> {
        if self.fires(Stop::BeforeRead) {
            self.cancel.cancel();
            return Box::pin(async { Err(StorageError::Cancelled) });
        }
        self.inner.get_range(request, cancel)
    }

    fn put<'a>(
        &'a self,
        request: PutRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<PutOutcome, StorageError>> {
        let inner = Arc::clone(&self.inner);
        let fire = self.fires(Stop::AfterWrite);
        let token = self.cancel.clone();
        Box::pin(async move {
            let outcome = inner.put(request, cancel).await?;
            if fire {
                token.cancel();
            }
            Ok(outcome)
        })
    }

    fn head<'a>(
        &'a self,
        request: HeadRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<s3drive_core::ObjectMetadata, StorageError>> {
        self.inner.head(request, cancel)
    }

    fn list_page<'a>(
        &'a self,
        request: ListRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPageOutcome, StorageError>> {
        self.inner.list_page(request, cancel)
    }

    fn delete<'a>(
        &'a self,
        request: DeleteRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        let inner = Arc::clone(&self.inner);
        if self.fires(Stop::BeforeSourceDelete) {
            self.cancel.cancel();
            return Box::pin(async { Err(StorageError::Cancelled) });
        }
        if self.fires(Stop::SourceDeleteFails) {
            return Box::pin(async move {
                Err(StorageError::Provider {
                    code: Some("InternalError".to_owned()),
                    message: "the source member refused the delete".to_owned(),
                })
            });
        }
        let fire = self.fires(Stop::AfterSourceDelete);
        let token = self.cancel.clone();
        Box::pin(async move {
            inner.delete(request, cancel).await?;
            if fire {
                token.cancel();
            }
            Ok(())
        })
    }

    fn copy<'a>(
        &'a self,
        request: CopyRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CopyOutcome, StorageError>> {
        self.inner.copy(request, cancel)
    }

    fn create_multipart<'a>(
        &'a self,
        request: CreateMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CreateMultipartOutcome, StorageError>> {
        self.inner.create_multipart(request, cancel)
    }

    fn upload_part<'a>(
        &'a self,
        request: UploadPartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<UploadPartOutcome, StorageError>> {
        self.run_side();
        let inner = Arc::clone(&self.inner);
        let stop = self.stop;
        let token = self.cancel.clone();
        let seen = &self.parts;
        Box::pin(async move {
            let outcome = inner.upload_part(request, cancel).await?;
            if let Stop::AfterPart(after) = stop {
                let count = seen.fetch_add(1, Ordering::SeqCst) + 1;
                if count == after {
                    token.cancel();
                }
            }
            Ok(outcome)
        })
    }

    fn complete_multipart<'a>(
        &'a self,
        request: CompleteMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CompleteMultipartOutcome, StorageError>> {
        self.inner.complete_multipart(request, cancel)
    }

    fn abort_multipart<'a>(
        &'a self,
        request: s3drive_storage::AbortMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        self.inner.abort_multipart(request, cancel)
    }

    fn list_parts<'a>(
        &'a self,
        request: ListPartsRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPartsOutcome, StorageError>> {
        self.inner.list_parts(request, cancel)
    }

    fn list_uploads<'a>(
        &'a self,
        request: ListUploadsRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListUploadsOutcome, StorageError>> {
        self.inner.list_uploads(request, cancel)
    }
}

// ---------------------------------------------------------------------------
// small helpers
// ---------------------------------------------------------------------------

fn throttle() -> Throttle {
    Throttle::new(ThrottleConfig::new(2, 64 * 1024 * 1024)).unwrap()
}

/// A move of `key` from the source member to the other one, at revision 1.
fn request(key: &str, bytes: &[u8], etag: &str) -> MoveRequest {
    MoveRequest {
        key: key.to_owned(),
        from: MemberId::new(AWS).unwrap(),
        to: MemberId::new(R2).unwrap(),
        bytes: bytes.len() as u64,
        expected_version: 1,
        checksum: Some(stored_checksum(&digest(bytes))),
        src_physical: key.to_owned(),
        src_etag: Some(etag.to_owned()),
        crosses_domain: true,
    }
}

/// The object's digest in the one spelling this project uses: base64, which is what the
/// provider header carries and what the catalog stores.
fn digest(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    s3drive_core::Checksum::from_digest(ChecksumAlgorithm::Sha256, &hasher.finalize())
        .unwrap()
        .value()
        .to_owned()
}

/// The same digest in hex: a *display* form, and the shape a row written by an older
/// build carries. Nothing in the move is allowed to compare it with anything.
fn hex_digest(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    let mut out = String::new();
    for byte in hasher.finalize() {
        use std::fmt::Write as _;
        let _ = write!(out, "{byte:02x}");
    }
    out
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

fn reread() -> MoveOptions {
    MoveOptions {
        verify: VerifyMode::Reread,
        ..MoveOptions::default()
    }
}

const KEY: &str = "docs/note.txt";
const PAYLOAD: &[u8] = b"sixteen bytes!!!";

// ---------------------------------------------------------------------------
// the happy path, and the four ways a move is refused before it can hurt anybody
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_move_takes_the_bytes_and_leaves_one_location() {
    let world = World::new();
    let session = world.session_with(reread(), plain);
    let etag = session.seed(KEY, PAYLOAD);
    let file = request(KEY, PAYLOAD, &etag);

    let outcome = execute_move(
        &session.ctx,
        &file,
        MoveKind::Move,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();

    // where the bytes are is where the catalog now points, and only there
    assert_eq!(
        session.locations(KEY),
        vec![(R2.to_owned(), "present".to_owned(), KEY.to_owned())]
    );
    assert_eq!(
        session.version(KEY),
        1,
        "a move does not touch the revision"
    );
    assert!(
        session.member(AWS).object(KEY).is_none(),
        "the source copy is gone"
    );
    assert_eq!(
        session.member(R2).object(KEY).as_deref(),
        Some(PAYLOAD),
        "the destination holds the bytes"
    );
    // the ledger followed the copy, and nothing drifted
    assert_eq!(session.ledger(AWS), 0);
    assert_eq!(session.ledger(R2), PAYLOAD.len() as i64);
    assert!(
        session.is_reconciled(),
        "the ledger must still agree with the locations"
    );
    // the journal says the move finished
    assert_eq!(session.journal(KEY), vec!["committed".to_owned()]);

    // cost: one read, one write, one read-back, one delete
    assert_eq!(outcome.bytes, 16);
    assert_eq!(
        outcome.bytes_read, 32,
        "16 read off the source + 16 read back"
    );
    assert_eq!(outcome.bytes_written, 16);
    assert_eq!(outcome.requests, 4, "read, write, read-back, delete");
    assert_eq!(outcome.verified, Verification::Reread { bytes: 16 });
    assert!(outcome.source_removed);
    assert!(!outcome.resumed);
    assert_eq!(outcome.destination.member, R2);
}

#[tokio::test]
async fn a_source_that_changed_under_the_move_stops_it_before_a_write() {
    let world = World::new();
    let session = world.session_with(reread(), plain);
    let etag = session.seed(KEY, PAYLOAD);
    let file = request(KEY, PAYLOAD, &etag);
    // somebody else rewrote the source after the plan was taken
    session.member(AWS).put_external(KEY, b"different bytes!");
    let writes = session.writes();

    let error = execute_move(
        &session.ctx,
        &file,
        MoveKind::Move,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap_err();

    assert!(
        matches!(error, MoveError::SourceChanged { .. }),
        "a stale etag is a source change, got {error:?}"
    );
    assert_eq!(session.writes(), writes, "nothing reached the destination");
    assert_eq!(session.locations(KEY).len(), 1);
    assert_eq!(session.locations(KEY)[0].0, AWS);
    assert_eq!(
        session.journal(KEY),
        vec!["pending".to_owned()],
        "the intent is left open for recovery, not quietly abandoned"
    );
}

#[tokio::test]
async fn a_catalog_digest_in_another_spelling_is_refused_by_name() {
    let world = World::new();
    let session = world.session_with(reread(), plain);
    // a row written by a build that spelled the digest in hex: the shape `copy_source`
    // used to compute itself, which is why the two were compared as strings and a real
    // pool refused its own bytes
    let etag = session.seed_with(KEY, PAYLOAD, Some(stored_checksum(&hex_digest(PAYLOAD))));
    let mut file = request(KEY, PAYLOAD, &etag);
    file.checksum = Some(stored_checksum(&hex_digest(PAYLOAD)));
    let writes = session.writes();

    let error = execute_move(
        &session.ctx,
        &file,
        MoveKind::Move,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap_err();

    match &error {
        MoveError::ChecksumNotWire { key, reason } => {
            assert_eq!(key, KEY);
            assert!(
                reason.contains(&hex_digest(PAYLOAD)),
                "the refusal names the stored value: {reason}"
            );
            assert!(
                reason.contains("base64 of a 32-byte SHA256 digest"),
                "and the shape it had to have: {reason}"
            );
        }
        other => panic!(
            "a digest in another spelling is a typed refusal, never a silent \
             SourceChanged and never a comparison: {other:?}"
        ),
    }
    // refused in preflight: no bytes read, nothing written, no intent to settle
    assert_eq!(
        session.calls(AWS, Method::GetRange),
        0,
        "a plan this build cannot check costs no read"
    );
    assert_eq!(session.writes(), writes, "nothing reached the destination");
    assert!(
        session.journal(KEY).is_empty(),
        "and no intent was recorded"
    );
    assert_eq!(session.locations(KEY).len(), 1);
    assert_eq!(session.locations(KEY)[0].0, AWS, "the source is untouched");
    assert_eq!(
        session.member(R2).object(KEY),
        None,
        "and the destination holds nothing"
    );
}

#[tokio::test]
async fn a_move_proven_by_the_members_own_checksum_needs_no_read_back() {
    // the default (`verify = "checksum"`) over members that can answer one: the
    // value the put carried is verified by the member against the body it received, and
    // the head that follows reports the same string back
    let world = World::with_profiles(
        profiles()
            .into_iter()
            .map(|profile| profile.checksums(vec![ChecksumAlgorithm::Sha256]))
            .collect(),
    );
    let session = world.session();
    let etag = session.seed(KEY, PAYLOAD);
    let file = request(KEY, PAYLOAD, &etag);

    let outcome = execute_move(
        &session.ctx,
        &file,
        MoveKind::Move,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();

    assert_eq!(
        outcome.verified,
        Verification::ProviderChecksum,
        "the member's own answer proves the copy"
    );
    assert_eq!(
        outcome.bytes_read,
        PAYLOAD.len() as u64,
        "the source read, and no read-back: the checksum replaced it"
    );
    assert!(outcome.source_removed);
    let held = session
        .member(R2)
        .object_checksum(KEY)
        .expect("the copy's digest");
    assert_eq!(
        held.value(),
        digest(PAYLOAD),
        "the destination holds the very digest the move wrote"
    );
    let stored = session
        .stored_checksum(KEY)
        .expect("the catalog keeps a digest");
    assert_eq!(
        stored.value,
        digest(PAYLOAD),
        "and the catalog stores it in the same spelling, which is what makes a real \
         rebalance possible at all"
    );
}

#[tokio::test]
async fn a_destination_that_already_holds_the_key_is_refused() {
    let world = World::new();
    let session = world.session_with(reread(), plain);
    let etag = session.seed(KEY, PAYLOAD);
    // an object this move did not put there
    session.member(R2).put_external(KEY, b"not ours, not ours");
    let file = request(KEY, PAYLOAD, &etag);

    let error = execute_move(
        &session.ctx,
        &file,
        MoveKind::Move,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap_err();

    assert!(
        matches!(error, MoveError::DestinationExists { .. }),
        "a move never rebases onto an occupied key, got {error:?}"
    );
    assert_eq!(
        session.member(R2).object(KEY).as_deref(),
        Some(&b"not ours, not ours"[..]),
        "the stranger's bytes are untouched"
    );
    assert_eq!(
        session.locations(KEY)[0].0,
        AWS,
        "the catalog still points at the source"
    );
    assert_eq!(session.journal(KEY), vec!["abandoned".to_owned()]);
    assert!(session.is_reconciled());
}

#[tokio::test]
async fn a_target_that_cannot_report_a_checksum_refuses_to_start() {
    let world = World::new();
    // the default: verify = checksum
    let session = world.session();
    let etag = session.seed(KEY, PAYLOAD);
    let file = request(KEY, PAYLOAD, &etag);
    let writes = session.writes();

    let error = execute_move(
        &session.ctx,
        &file,
        MoveKind::Move,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap_err();

    match error {
        MoveError::VerifyUnavailable { mode, reason } => {
            assert_eq!(mode, VerifyMode::ProviderChecksum);
            assert!(
                reason.contains(R2),
                "the refusal names the member: {reason}"
            );
            assert!(reason.contains("reread"), "and says what to do: {reason}");
        }
        other => panic!("expected a verification refusal, got {other:?}"),
    }
    assert_eq!(
        session.writes(),
        writes,
        "an unverifiable move writes nothing"
    );
    assert!(session.journal(KEY).is_empty(), "and records no intent");
}

#[tokio::test]
async fn a_corrupt_destination_copy_is_caught_and_the_source_survives() {
    let world = World::new();
    let session = world.session_with(reread(), plain);
    let etag = session.seed(KEY, PAYLOAD);
    let file = request(KEY, PAYLOAD, &etag);
    // the destination's second call is the read-back; it serves the wrong bytes
    session.member(R2).expect_at_call(2, Fault::CorruptRange);

    let error = execute_move(
        &session.ctx,
        &file,
        MoveKind::Move,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap_err();

    assert!(
        matches!(error, MoveError::DestinationDiffers { .. }),
        "the re-read catches what the member stored, got {error:?}"
    );
    assert_eq!(
        session.member(AWS).object(KEY).as_deref(),
        Some(PAYLOAD),
        "the source is never deleted before the destination is confirmed"
    );
    assert!(
        session.member(R2).object(KEY).is_none(),
        "the copy this move wrote is taken back"
    );
    assert_eq!(session.locations(KEY)[0].0, AWS);
    assert_eq!(session.journal(KEY), vec!["abandoned".to_owned()]);
    assert!(
        session.is_reconciled(),
        "a copy that never landed costs the ledger nothing"
    );
}

#[tokio::test]
async fn a_replica_move_lands_a_second_copy_and_keeps_the_source() {
    let world = World::new();
    let session = world.session_with(reread(), plain);
    let etag = session.seed(KEY, PAYLOAD);
    let file = request(KEY, PAYLOAD, &etag);

    let outcome = execute_move(
        &session.ctx,
        &file,
        MoveKind::Replicate,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();

    let members: Vec<String> = session
        .locations(KEY)
        .into_iter()
        .map(|row| row.0)
        .collect();
    assert_eq!(
        members,
        vec![AWS.to_owned(), R2.to_owned()],
        "both copies, one row each"
    );
    assert_eq!(session.version(KEY), 1, "a replica is not a new revision");
    assert!(outcome.source_removed, "a replica never deletes its source");
    assert_eq!(session.ledger(AWS), 16);
    assert_eq!(session.ledger(R2), 16);
    assert!(session.is_reconciled());
    assert_eq!(session.journal(KEY), vec!["committed".to_owned()]);
}

#[tokio::test]
async fn a_repeated_request_for_a_finished_move_writes_nothing() {
    let world = World::new();
    let session = world.session_with(reread(), plain);
    let etag = session.seed(KEY, PAYLOAD);
    let file = request(KEY, PAYLOAD, &etag);
    execute_move(
        &session.ctx,
        &file,
        MoveKind::Move,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    let writes = session.writes();
    let journal = session.journal(KEY);

    let again = execute_move(
        &session.ctx,
        &file,
        MoveKind::Move,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();

    assert_eq!(
        session.writes(),
        writes,
        "a second run must not write a byte"
    );
    assert_eq!(session.journal(KEY), journal, "nor open a second intent");
    assert_eq!(again.bytes_written, 0);
    assert_eq!(again.bytes_read, 0);
    assert!(again.resumed);
    assert!(again.source_removed, "the source really is gone");
    assert_eq!(again.verified, Verification::Recorded);
}

#[tokio::test]
async fn a_pre_cancelled_move_does_nothing() {
    let world = World::new();
    let session = world.session_with(reread(), plain);
    let etag = session.seed(KEY, PAYLOAD);
    let file = request(KEY, PAYLOAD, &etag);
    let cancel = CancellationToken::new();
    cancel.cancel();

    let error = execute_move(&session.ctx, &file, MoveKind::Move, &throttle(), &cancel)
        .await
        .unwrap_err();

    assert!(matches!(error, MoveError::Cancelled), "got {error:?}");
    assert!(session.journal(KEY).is_empty(), "not even an intent");
    assert_eq!(session.locations(KEY)[0].0, AWS);
}

#[tokio::test]
async fn a_plan_against_a_stale_revision_is_refused_before_any_io() {
    let world = World::new();
    let session = world.session_with(reread(), plain);
    let etag = session.seed(KEY, PAYLOAD);
    let mut file = request(KEY, PAYLOAD, &etag);
    file.expected_version = 7;

    let error = execute_move(
        &session.ctx,
        &file,
        MoveKind::Move,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap_err();

    assert!(
        matches!(
            error,
            MoveError::VersionMoved {
                expected: 7,
                found: 1,
                ..
            }
        ),
        "got {error:?}"
    );
    assert!(session.journal(KEY).is_empty());
}

#[tokio::test]
async fn an_object_over_the_single_put_ceiling_goes_through_multipart() {
    let world = World::new();
    // 16 bytes, a put ceiling of 8: two parts and not one put
    let session = world.session_with(
        MoveOptions {
            single_put_max: 8,
            part_size: 8,
            ..reread()
        },
        plain,
    );
    let etag = session.seed(KEY, PAYLOAD);
    let file = request(KEY, PAYLOAD, &etag);

    let outcome = execute_move(
        &session.ctx,
        &file,
        MoveKind::Move,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();

    assert_eq!(
        session.calls(R2, Method::Put),
        0,
        "an object over the ceiling is never one put"
    );
    assert_eq!(session.calls(R2, Method::UploadPart), 2, "two parts of 8");
    assert_eq!(
        session.member(R2).object(KEY).as_deref(),
        Some(PAYLOAD),
        "the destination holds the object"
    );
    assert_eq!(outcome.bytes_written, 16);
    assert_eq!(session.journal(KEY), vec!["committed".to_owned()]);
}

#[tokio::test]
async fn a_source_delete_that_fails_is_reported_and_never_counted_as_done() {
    let world = World::new();
    let cancel = CancellationToken::new();
    let session = world.session_with(reread(), |id, store| {
        if id == AWS {
            Arc::new(Stopper::new(store, Stop::SourceDeleteFails, cancel.clone()))
        } else {
            store
        }
    });
    let etag = session.seed(KEY, PAYLOAD);
    let file = request(KEY, PAYLOAD, &etag);

    let outcome = execute_move(&session.ctx, &file, MoveKind::Move, &throttle(), &cancel)
        .await
        .unwrap();

    assert!(!outcome.source_removed, "the copy is still there");
    assert!(
        outcome
            .leftover
            .as_deref()
            .is_some_and(|why| why.contains("refused")),
        "the reason travels with the outcome: {:?}",
        outcome.leftover
    );
    assert_eq!(
        session.journal(KEY),
        vec!["applied".to_owned()],
        "the row stays open for the next pass instead of pretending it finished"
    );
    assert_eq!(
        session.locations(KEY)[0].0,
        R2,
        "the catalog points at the new copy"
    );
    assert!(
        session.member(AWS).object(KEY).is_some(),
        "the old copy is left alone, not retried in a loop"
    );
    assert!(session.is_reconciled());
}

// ---------------------------------------------------------------------------
// a crash at each of the five points, settled by the product's own recovery pass
// ---------------------------------------------------------------------------

/// The end state a move that finished leaves: one copy, on the destination, at the
/// revision the plan saw.
fn assert_moved(session: &Session) {
    assert_eq!(
        session.locations(KEY),
        vec![(R2.to_owned(), "present".to_owned(), KEY.to_owned())],
        "exactly one copy, on the destination"
    );
    assert_eq!(session.version(KEY), 1, "a move never bumps the revision");
    assert_eq!(session.ledger(AWS), 0);
    assert_eq!(session.ledger(R2), 16);
    assert!(
        session.is_reconciled(),
        "the ledger agrees with the locations"
    );
    assert_eq!(session.journal(KEY), vec!["committed".to_owned()]);
    assert_eq!(session.member(R2).object(KEY).as_deref(), Some(PAYLOAD));
}

/// The end state a move that did not happen leaves: nothing moved, one closed intent.
fn assert_not_moved(session: &Session) {
    assert_eq!(
        session.locations(KEY),
        vec![(AWS.to_owned(), "present".to_owned(), KEY.to_owned())],
        "the source copy is the only one the catalog names"
    );
    assert_eq!(session.version(KEY), 1);
    assert_eq!(session.ledger(AWS), 16);
    assert_eq!(session.ledger(R2), 0);
    assert!(session.is_reconciled());
    assert_eq!(session.member(AWS).object(KEY).as_deref(), Some(PAYLOAD));
    assert!(session.member(R2).object(KEY).is_none());
    let journal = session.journal(KEY);
    assert_eq!(journal.len(), 1, "one intent, not two");
    assert_eq!(journal[0], "abandoned");
}

/// A session with one member wrapped, and the token its wrapper fires.
fn stopped(world: &World, id: &str, stop: Stop) -> (Session, CancellationToken) {
    let cancel = CancellationToken::new();
    let mine = cancel.clone();
    let session = world.session_with(reread(), move |member, store| {
        if member == id {
            Arc::new(Stopper::new(store, stop, mine.clone()))
        } else {
            store
        }
    });
    (session, cancel)
}

#[tokio::test]
async fn a_crash_after_the_intent_rolls_back_and_leaves_the_source_alone() {
    let world = World::new();
    let (first, cancel) = stopped(&world, AWS, Stop::BeforeRead);
    let etag = first.seed(KEY, PAYLOAD);
    let file = request(KEY, PAYLOAD, &etag);
    let error = execute_move(&first.ctx, &file, MoveKind::Move, &throttle(), &cancel)
        .await
        .unwrap_err();
    assert!(matches!(error, MoveError::Cancelled), "got {error:?}");
    assert_eq!(
        first.journal(KEY),
        vec!["pending".to_owned()],
        "the intent is on disk"
    );
    drop(first);

    let second = world.session_with(reread(), plain);
    let report = second.recover().await;

    assert_eq!(
        report.abandoned, 1,
        "nothing landed, so the intent goes back"
    );
    assert_not_moved(&second);
}

#[tokio::test]
async fn a_lost_destination_response_is_rolled_forward_by_asking_the_member() {
    let world = World::new();
    let first = world.session_with(reread(), plain);
    let etag = first.seed(KEY, PAYLOAD);
    let file = request(KEY, PAYLOAD, &etag);
    // the bytes land and the answer never comes back: the run cannot know
    first
        .member(R2)
        .expect_at_call(1, Fault::PutLandsThenLosesResponse);

    let error = execute_move(
        &first.ctx,
        &file,
        MoveKind::Move,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, MoveError::Storage(_)), "got {error:?}");
    assert_eq!(
        first.journal(KEY),
        vec!["pending".to_owned()],
        "a write nobody saw the answer to leaves the intent open, never 'failed'"
    );
    drop(first);

    let second = world.session_with(reread(), plain);
    let report = second.recover().await;

    assert_eq!(
        report.committed, 1,
        "the member has our bytes, so the move goes on"
    );
    assert_moved(&second);
    assert!(
        report.orphans >= 1,
        "the source copy recovery did not delete is reported, not silently counted as done"
    );
}

#[tokio::test]
async fn a_crash_between_the_write_and_the_commit_is_rolled_forward() {
    let world = World::new();
    let (first, cancel) = stopped(&world, R2, Stop::AfterWrite);
    let etag = first.seed(KEY, PAYLOAD);
    let file = request(KEY, PAYLOAD, &etag);
    let error = execute_move(&first.ctx, &file, MoveKind::Move, &throttle(), &cancel)
        .await
        .unwrap_err();
    assert!(matches!(error, MoveError::Cancelled), "got {error:?}");
    // the bytes are at the destination, the catalog has not been told
    assert!(first.member(R2).object(KEY).is_some());
    assert_eq!(first.locations(KEY)[0].0, AWS);
    assert_eq!(first.journal(KEY), vec!["pending".to_owned()]);
    drop(first);

    let second = world.session_with(reread(), plain);
    let report = second.recover().await;

    assert_eq!(report.committed, 1);
    assert_moved(&second);

    // and a run of the same request after that settles the leftover source copy,
    // guarded by the etag the plan recorded
    let again = execute_move(
        &second.ctx,
        &file,
        MoveKind::Move,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    assert!(again.resumed);
    assert_eq!(
        again.bytes_written, 0,
        "the destination already held the bytes"
    );
    assert!(again.source_removed, "the outstanding delete is finished");
    assert!(second.member(AWS).object(KEY).is_none());
    assert_moved(&second);
}

#[tokio::test]
async fn a_crash_before_the_source_delete_is_finished_by_the_next_run() {
    let world = World::new();
    let (first, cancel) = stopped(&world, AWS, Stop::BeforeSourceDelete);
    let etag = first.seed(KEY, PAYLOAD);
    let file = request(KEY, PAYLOAD, &etag);
    let outcome = execute_move(&first.ctx, &file, MoveKind::Move, &throttle(), &cancel)
        .await
        .unwrap();
    assert!(!outcome.source_removed, "the delete never happened");
    assert_eq!(
        first.journal(KEY),
        vec!["applied".to_owned()],
        "the swap is recorded and the move is not finished"
    );
    drop(first);

    let second = world.session_with(reread(), plain);
    let report = second.recover().await;
    assert_eq!(
        report.committed, 1,
        "the swap is in the catalog; the record catches up"
    );
    assert_moved(&second);
    assert!(
        second.member(AWS).object(KEY).is_some(),
        "the bytes wait for a run to finish them"
    );

    let again = execute_move(
        &second.ctx,
        &file,
        MoveKind::Move,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    assert!(again.source_removed);
    assert_eq!(again.bytes_read, 0);
    assert!(second.member(AWS).object(KEY).is_none());
    assert_moved(&second);
    assert!(second.is_reconciled());
}

#[tokio::test]
async fn a_crash_after_the_source_delete_still_ends_moved() {
    let world = World::new();
    let (first, cancel) = stopped(&world, AWS, Stop::AfterSourceDelete);
    let etag = first.seed(KEY, PAYLOAD);
    let file = request(KEY, PAYLOAD, &etag);
    let outcome = execute_move(&first.ctx, &file, MoveKind::Move, &throttle(), &cancel)
        .await
        .unwrap();
    assert!(outcome.source_removed);
    assert!(
        first.member(AWS).object(KEY).is_none(),
        "the bytes are gone"
    );
    assert_eq!(
        first.journal(KEY),
        vec!["applied".to_owned()],
        "the delete is durable, the record is not"
    );
    drop(first);

    let second = world.session_with(reread(), plain);
    let report = second.recover().await;
    assert_eq!(report.committed, 1);
    assert_moved(&second);

    // nothing is left to do, and the run does not write to find that out
    let writes = second.writes();
    let again = execute_move(
        &second.ctx,
        &file,
        MoveKind::Move,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();
    assert!(again.source_removed);
    assert_eq!(second.writes(), writes);
    assert_moved(&second);
}

// ---------------------------------------------------------------------------
// the streamed move: an object too big for one put
// ---------------------------------------------------------------------------

/// One part per 4 MiB, and a put ceiling of 1 MiB, so a 20 MiB object is five
/// parts of a lifecycle the run has to walk.
fn streaming() -> MoveOptions {
    MoveOptions {
        single_put_max: 1024 * 1024,
        part_size: 4 * 1024 * 1024,
        ..reread()
    }
}

/// 20 MiB of deterministic bytes: not repetitive, so a missing or reordered part
/// changes the digest.
fn big_object() -> Vec<u8> {
    let size = 20 * 1024 * 1024;
    (0..size).map(|index| (index % 251) as u8).collect()
}

const BIG: &str = "media/big.bin";

#[tokio::test]
async fn a_twenty_mebibyte_move_streams_through_the_multipart_lifecycle() {
    let world = World::new();
    let session = world.session_with(streaming(), plain);
    let payload = big_object();
    let etag = session.seed(BIG, &payload);
    let file = request(BIG, &payload, &etag);

    let outcome = execute_move(
        &session.ctx,
        &file,
        MoveKind::Move,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();

    assert_eq!(
        session.calls(R2, Method::Put),
        0,
        "a 20 MiB object cannot be one put at a 1 MiB ceiling"
    );
    assert_eq!(
        session.calls(R2, Method::CreateMultipart),
        1,
        "one upload for one move"
    );
    assert_eq!(
        session.calls(R2, Method::UploadPart),
        5,
        "20 MiB cut at 4 MiB is five parts"
    );
    assert_eq!(session.calls(R2, Method::CompleteMultipart), 1);
    assert_eq!(session.calls(R2, Method::ListParts), 0, "nothing to adopt");
    assert_eq!(
        session.member(R2).upload_count(),
        0,
        "the upload is spent, not left behind"
    );
    assert_eq!(
        session.member(R2).object(BIG).as_deref(),
        Some(&payload[..]),
        "the destination holds exactly the object"
    );
    assert!(
        session.member(AWS).object(BIG).is_none(),
        "the source copy is gone"
    );
    assert_eq!(
        session.locations(BIG),
        vec![(R2.to_owned(), "present".to_owned(), BIG.to_owned())]
    );
    assert_eq!(session.version(BIG), 1, "a move never moves the revision");
    assert_eq!(session.ledger(AWS), 0);
    assert_eq!(session.ledger(R2), payload.len() as i64);
    assert!(session.is_reconciled(), "the ledger followed the copy");
    assert_eq!(session.journal(BIG), vec!["committed".to_owned()]);

    // what the run cost: every source byte once, every part once, plus the read-back
    // that `verify = reread` pays for
    assert_eq!(outcome.bytes, payload.len() as u64);
    assert_eq!(outcome.bytes_written, payload.len() as u64);
    assert_eq!(outcome.bytes_read, payload.len() as u64 * 2);
    assert_eq!(
        outcome.verified,
        Verification::Reread {
            bytes: payload.len() as u64
        }
    );
    assert!(outcome.source_removed);
}

#[tokio::test]
async fn a_crash_mid_upload_resumes_from_the_parts_the_member_has() {
    let world = World::new();
    let payload = big_object();
    let cancel = CancellationToken::new();
    let mine = cancel.clone();
    let first = world.session_with(streaming(), move |id, store| {
        if id == R2 {
            // the run dies with three of five parts at the destination
            Arc::new(Stopper::new(store, Stop::AfterPart(3), mine.clone()))
        } else {
            store
        }
    });
    let etag = first.seed(BIG, &payload);
    let file = request(BIG, &payload, &etag);

    let error = execute_move(&first.ctx, &file, MoveKind::Move, &throttle(), &cancel)
        .await
        .unwrap_err();
    assert!(error.is_cancelled(), "got {error:?}");
    assert_eq!(
        first.calls(R2, Method::UploadPart),
        3,
        "three parts made it before the run died"
    );
    assert_eq!(
        first.member(R2).upload_count(),
        1,
        "a cancelled run leaves its upload: it is what a resume adopts"
    );
    assert_eq!(
        first.journal(BIG),
        vec!["pending".to_owned()],
        "the row is open and names the upload"
    );
    assert_eq!(
        first.locations(BIG)[0].0,
        AWS,
        "the catalog still points at the source"
    );
    drop(first);

    let second = world.session_with(streaming(), plain);
    let outcome = execute_move(
        &second.ctx,
        &file,
        MoveKind::Move,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();

    assert!(outcome.resumed);
    assert_eq!(
        second.calls(R2, Method::CreateMultipart),
        1,
        "the resumed run adopts the upload instead of starting a second one"
    );
    assert_eq!(
        second.calls(R2, Method::ListParts),
        1,
        "the member is asked what it really holds"
    );
    assert_eq!(
        second.calls(R2, Method::UploadPart),
        5,
        "only the two missing parts were sent"
    );
    assert_eq!(
        outcome.bytes_written,
        2 * 4 * 1024 * 1024,
        "two parts, not five"
    );
    assert_eq!(
        second.member(R2).object(BIG).as_deref(),
        Some(&payload[..]),
        "the object is assembled from both runs"
    );
    assert!(second.member(AWS).object(BIG).is_none());
    assert_eq!(second.locations(BIG)[0].0, R2);
    assert!(second.is_reconciled());
    assert_eq!(second.journal(BIG), vec!["committed".to_owned()]);
}

#[tokio::test]
async fn a_resume_whose_upload_the_member_forgot_starts_a_fresh_one() {
    let world = World::new();
    let payload = big_object();
    let cancel = CancellationToken::new();
    let mine = cancel.clone();
    let first = world.session_with(streaming(), move |id, store| {
        if id == R2 {
            Arc::new(Stopper::new(store, Stop::AfterPart(2), mine.clone()))
        } else {
            store
        }
    });
    let etag = first.seed(BIG, &payload);
    let file = request(BIG, &payload, &etag);
    execute_move(&first.ctx, &file, MoveKind::Move, &throttle(), &cancel)
        .await
        .unwrap_err();
    // the provider expired the upload, the way a lifecycle rule does
    first.member(R2).expire_uploads();
    drop(first);

    let second = world.session_with(streaming(), plain);
    let before = second.calls(R2, Method::UploadPart);
    let outcome = execute_move(
        &second.ctx,
        &file,
        MoveKind::Move,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap();

    assert!(outcome.resumed, "the same request, the same intent");
    assert_eq!(
        second.calls(R2, Method::CreateMultipart),
        2,
        "a forgotten upload is started again, not guessed at"
    );
    assert_eq!(
        second.calls(R2, Method::UploadPart) - before,
        5,
        "nothing was adopted, so every part is sent"
    );
    assert_eq!(second.member(R2).object(BIG).as_deref(), Some(&payload[..]));
    assert_eq!(second.journal(BIG), vec!["committed".to_owned()]);
}

#[tokio::test]
async fn a_refused_part_aborts_the_upload_and_leaves_the_source_alone() {
    let world = World::new();
    let session = world.session_with(streaming(), plain);
    let payload = big_object();
    let etag = session.seed(BIG, &payload);
    let file = request(BIG, &payload, &etag);
    // destination call 1 is create_multipart, 2..=6 are parts 1..=5: the third part
    // is refused after two of them landed
    session.member(R2).expect_at_call(
        4,
        Fault::ServerError {
            code: "InternalError",
        },
    );

    let error = execute_move(
        &session.ctx,
        &file,
        MoveKind::Move,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap_err();

    assert!(matches!(error, MoveError::Storage(_)), "got {error:?}");
    assert_eq!(
        session.calls(R2, Method::AbortMultipart),
        1,
        "the parts this run created are aborted"
    );
    assert_eq!(
        session.member(R2).upload_count(),
        0,
        "nothing is left for a sweep to find"
    );
    assert!(
        session.member(R2).object(BIG).is_none(),
        "a multipart object does not exist before its complete"
    );
    assert_eq!(
        session.member(AWS).object(BIG).as_deref(),
        Some(&payload[..]),
        "the source is untouched at every stage"
    );
    assert_eq!(session.locations(BIG)[0].0, AWS);
    assert_eq!(session.ledger(R2), 0);
    assert!(session.is_reconciled());
    assert_eq!(
        session.journal(BIG),
        vec!["abandoned".to_owned()],
        "a move that gave up has nothing left to wait for"
    );
}

#[tokio::test]
async fn a_destination_without_multipart_is_refused_by_name() {
    let world = World::new();
    let session = world.session_with(streaming(), plain);
    let payload = big_object();
    let etag = session.seed(BIG, &payload);
    let mut file = request(BIG, &payload, &etag);
    // the same object onto the bucket that has no multipart lifecycle
    file.to = MemberId::new(ARCHIVE).unwrap();
    let writes = session.writes();

    let error = execute_move(
        &session.ctx,
        &file,
        MoveKind::Move,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap_err();

    match error {
        MoveError::DestinationLacksMultipart {
            member,
            bytes,
            ceiling,
        } => {
            assert_eq!(member, ARCHIVE, "the refusal names the member");
            assert_eq!(bytes, payload.len() as u64);
            assert_eq!(ceiling, 1024 * 1024, "and the ceiling it is stuck with");
        }
        other => panic!("expected a typed multipart refusal, got {other:?}"),
    }
    assert_eq!(session.writes(), writes, "nothing was written anywhere");
    assert!(session.journal(BIG).is_empty(), "and no intent was written");
    assert_eq!(
        session.member(AWS).object(BIG).as_deref(),
        Some(&payload[..])
    );
}

// ---------------------------------------------------------------------------
// the revision check is one lock window with the write
// ---------------------------------------------------------------------------

/// A writer that commits a new revision of the object while the move is streaming
/// it. The move's commit must answer `VersionMoved` and take its own copy back: the
/// version the plan saw is no longer the object's.
///
/// The interleaving is exact, not a race the test hopes for: the rival's commit runs
/// from inside the destination's first `upload_part`, which is after the move read
/// the catalog and before it commits.
#[tokio::test]
async fn a_writer_that_moves_the_revision_mid_copy_ends_the_move() {
    let world = World::new();
    let payload = big_object();
    let bytes = payload.len() as u64;
    let rival = Arc::new(Mutex::new(Some(world.rival())));
    let bump: Arc<dyn Fn() + Send + Sync> = {
        let rival = Arc::clone(&rival);
        Arc::new(move || {
            let Some(mut catalog) = rival.lock().unwrap().take() else {
                return;
            };
            // the object as the move found it, now at p2: somebody else wrote it
            let mut put = CommittedPut::new(BIG, bytes, ObjectOrigin::Created, 5_000);
            let mut location = CommittedLocation::new(AWS, BIG, LocationRole::Primary);
            location.member_size = Some(bytes);
            location.state = LocationState::Present;
            put.locations.push(location);
            put.condition = WriteCondition::MatchEtag(Etag::new("\"p1\"".to_owned()).unwrap());
            catalog.write(|tx| objects::commit_put(tx, put)).unwrap();
        })
    };

    let session = world.session_with(streaming(), {
        let bump = Arc::clone(&bump);
        move |id, store| {
            if id == R2 {
                Arc::new(
                    Stopper::new(store, Stop::AfterWrite, CancellationToken::new())
                        .with_side(Arc::clone(&bump)),
                )
            } else {
                store
            }
        }
    });
    let etag = session.seed(BIG, &payload);
    let file = request(BIG, &payload, &etag);

    let error = execute_move(
        &session.ctx,
        &file,
        MoveKind::Move,
        &throttle(),
        &CancellationToken::new(),
    )
    .await
    .unwrap_err();

    assert!(
        matches!(
            error,
            MoveError::VersionMoved {
                expected: 1,
                found: 2,
                ..
            }
        ),
        "the commit answers with the revision it found, got {error:?}"
    );
    assert_eq!(
        session.version(BIG),
        2,
        "the rival's revision is the object's"
    );
    assert_eq!(
        session.locations(BIG),
        vec![(AWS.to_owned(), "present".to_owned(), BIG.to_owned())],
        "the catalog still points at the source copy"
    );
    assert!(
        session.member(R2).object(BIG).is_none(),
        "the copy this move wrote is taken back"
    );
    assert_eq!(
        session.member(AWS).object(BIG).as_deref(),
        Some(&payload[..])
    );
    assert_eq!(session.journal(BIG), vec!["abandoned".to_owned()]);
    assert!(session.is_reconciled());
}

// ---------------------------------------------------------------------------
// what the recovery pass does with the upload a crash left
// ---------------------------------------------------------------------------

/// The matrix' mid-write row: a crash with parts at the destination and no object. The
/// pass asks the member, finds nothing completed, and ends the upload before it lets
/// the intent go — the parts are ours and nothing will ever complete them.
#[tokio::test]
async fn the_recovery_pass_ends_the_upload_a_crashed_move_left() {
    let world = World::new();
    let payload = big_object();
    let cancel = CancellationToken::new();
    let mine = cancel.clone();
    let first = world.session_with(streaming(), move |id, store| {
        if id == R2 {
            Arc::new(Stopper::new(store, Stop::AfterPart(2), mine.clone()))
        } else {
            store
        }
    });
    let etag = first.seed(BIG, &payload);
    let file = request(BIG, &payload, &etag);
    execute_move(&first.ctx, &file, MoveKind::Move, &throttle(), &cancel)
        .await
        .unwrap_err();
    assert_eq!(
        first.member(R2).upload_count(),
        1,
        "the crash left an upload with two parts"
    );
    drop(first);

    let second = world.session_with(streaming(), plain);
    let report = second.recover().await;

    assert_eq!(
        report.abandoned, 1,
        "nothing landed, so the intent goes back"
    );
    assert_eq!(
        second.member(R2).upload_count(),
        0,
        "the upload the intent named is ended, not left for a lifecycle rule"
    );
    assert_eq!(
        report.uploads_reported, 0,
        "an upload the pass ends is not also reported as one nobody knows"
    );
    assert_eq!(second.journal(BIG), vec!["abandoned".to_owned()]);
    assert_eq!(
        second.member(AWS).object(BIG).as_deref(),
        Some(&payload[..]),
        "the source was never touched"
    );
    assert_eq!(second.locations(BIG)[0].0, AWS);
    assert!(second.is_reconciled());
}

// ---------------------------------------------------------------------------
// the mover feeds the same health mechanism the store does
// ---------------------------------------------------------------------------

/// A member that fails a move step is reported by the mover: the destination's put (and
/// then its head on the retry) goes through the store's own tracker, and enough failed
/// runs take its catalog row `offline` while the source that answered every read stays
/// healthy.
#[tokio::test]
async fn the_mover_marks_a_member_that_failed_a_step() {
    let world = World::new();
    let session = world.session_with(reread(), plain);
    let etag = session.seed(KEY, PAYLOAD);
    let file = request(KEY, PAYLOAD, &etag);

    session.member(R2).set_offline(true);
    assert_eq!(session.health(R2), "healthy", "nobody measured it yet");

    for _ in 0..25 {
        let answer = execute_move(
            &session.ctx,
            &file,
            MoveKind::Move,
            &throttle(),
            &CancellationToken::new(),
        )
        .await;
        assert!(answer.is_err(), "the destination is down: {answer:?}");
    }

    assert_eq!(
        session.health(R2),
        "offline",
        "the failed destination steps took its row offline"
    );
    assert_eq!(
        session.health(AWS),
        "healthy",
        "the source answered every read, so its row did not move"
    );
}
