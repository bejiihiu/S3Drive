//! What a put and a delete do across the seam, against the fake provider fleet.
//!
//! The fleet is a dev-dependency rather than a local mock on purpose: a member that lies
//! (ignores conditions, goes offline, disappears) is exactly what a write path has to
//! survive, and `s3drive-fault-tests` already knows how to be that member
//! deterministically.
//!
//! Every test builds the same four things: a catalog in memory (shared, so a test can ask
//! it what it holds at any moment), a pool over two fleet members, a capacity source that
//! states a limit per member, and the **real** placement engine — the write path's job is
//! to obey those three, so faking them would test the fake.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use rusqlite::Connection;
use s3drive_capacity::{CapacityError, CapacityPolicy, MemberCapacity, PoolLimits, PoolMember};
use s3drive_catalog::federation::{
    LocationRole, ObjectOrigin, ObjectRow, PoolCatalog, PoolMeta,
    objects::{self, CommittedLocation, CommittedPut},
};
use s3drive_core::{ChecksumAlgorithm, Etag, ObjectKey, ReadCondition, WriteCondition};
use s3drive_fault_tests::fleet::{FakeMember, Fault, Fleet, MemberProfile};
use s3drive_federation::{
    CapacitySource, CatalogHandle, FederatedStore, FederatedStoreBuilder, StoreError, write,
};
use s3drive_placement::PlacementEngine;
use s3drive_pool::{
    ConditionalWriteSupport, Endpoint, ErrorKind, HealthOutcome, HostPolicy, MemberHealth,
    MemberId, MemberLifecycle, MemberSet, MemberSpec, MetadataPolicy, OnReplicaFailure, Pool,
    PoolId, ProviderKind,
};
use s3drive_replication::status_of;
use s3drive_storage::{
    BoxFuture, Capabilities, CompleteMultipartOutcome, CompleteMultipartRequest, CopyOutcome,
    CopyRequest, CreateMultipartOutcome, CreateMultipartRequest, DeleteRequest, GetRangeOutcome,
    GetRangeRequest, HeadRequest, ListPageOutcome, ListPartsOutcome, ListPartsRequest, ListRequest,
    ListUploadsOutcome, ListUploadsRequest, ObjectStore, PutOutcome, PutRequest, StorageError,
    UploadPartOutcome, UploadPartRequest,
};
use tokio_util::sync::CancellationToken;

const CONTROL: &str = "aws";
const REPLICA: &str = "b2";
const GIB: u64 = 1024 * 1024 * 1024;

// ---------------------------------------------------------------------------
// how a test wants the pool described
// ---------------------------------------------------------------------------

/// What a member saw the catalog holding at the moment it was asked to take bytes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Seen {
    /// journal rows for the key that are neither committed nor abandoned
    open_intents: i64,
    /// journal rows for the key, whatever their state
    intents: i64,
    /// claims the ledger is holding for the key
    reservations: i64,
}

/// A hook a test installs on the control member, called before every put that member
/// answers.
type Probe = Arc<dyn Fn(&str) + Send + Sync>;

/// The pool a test describes: how many copies, how much room per member, and what the
/// second member does with a condition.
struct Setup {
    /// copies the replication policy asks for
    copies: u8,
    /// room in bytes, per member
    limits: [(&'static str, u64); 2],
    /// the second member accepts `If-None-Match` and ignores it — the silent-rewrite
    /// shape the pool exists to refuse
    hostile_replica: bool,
    /// what a failed replica write does to the whole put
    on_replica_failure: OnReplicaFailure,
    /// an observation hook on the control member
    probe: Option<Probe>,
}

impl Default for Setup {
    fn default() -> Self {
        Self {
            copies: 1,
            limits: [(CONTROL, GIB), (REPLICA, GIB)],
            hostile_replica: false,
            on_replica_failure: OnReplicaFailure::Degrade,
            probe: None,
        }
    }
}

struct Harness {
    fleet: Fleet,
    store: FederatedStore,
    shared: Arc<Mutex<PoolCatalog>>,
}

impl Harness {
    async fn new(setup: Setup) -> Self {
        let fleet = Fleet::builder(7)
            .extend(profiles(setup.hostile_replica))
            .build();
        let specs: Vec<MemberSpec> = fleet
            .member_ids()
            .iter()
            .map(|id| spec(id, fleet.member(id).profile().honours_conditional_writes()))
            .collect();

        let mut pool = pool(specs.clone());
        pool.replication.default_copies = setup.copies;
        pool.replication.on_replica_failure = setup.on_replica_failure;

        let shared = Arc::new(Mutex::new(
            PoolCatalog::open_in_memory(PoolMeta::new("test-pool"), 1_000).unwrap(),
        ));
        let catalog = CatalogHandle::from_shared(Arc::clone(&shared));
        register(&catalog, specs.clone()).await;

        let capacity = Arc::new(FleetCapacity::new(&specs, &setup.limits));
        let placement = Arc::new(
            PlacementEngine::new(pool.placement.clone())
                .unwrap()
                .with_reserved_prefix(&pool.reserved_prefix)
                .unwrap()
                .with_control_member(MemberId::new(CONTROL).unwrap()),
        );

        let mut builder = FederatedStoreBuilder::new(pool, catalog, capacity, placement);
        for (id, store) in fleet.stores() {
            let store = match &setup.probe {
                Some(probe) if id == CONTROL => Arc::new(Watched {
                    inner: store,
                    probe: Arc::clone(probe),
                }) as Arc<dyn ObjectStore>,
                _ => store,
            };
            let spec = specs
                .iter()
                .find(|spec| spec.id.as_str() == id)
                .cloned()
                .unwrap();
            builder = builder.member(spec, store);
        }
        Self {
            fleet,
            store: finish(builder),
            shared,
        }
    }

    /// One copy, two members that both honour conditions.
    async fn simple() -> Self {
        Self::new(Setup::default()).await
    }

    fn member(&self, id: &str) -> &FakeMember {
        self.fleet.member(id)
    }

    /// Bytes on a member plus the catalog row that points at them, which is what a
    /// completed put leaves behind.
    async fn seed(&self, key: &str, bytes: &[u8], copies: &[(&str, LocationRole)]) {
        let mut put = CommittedPut::new(key, bytes.len() as u64, ObjectOrigin::Created, 2_000);
        put.copies_expected = copies.len() as u8;
        for (member, role) in copies {
            let etag = self.member(member).put_external(key, bytes);
            let mut location = CommittedLocation::new(*member, key, *role);
            location.member_etag = Some(etag);
            location.member_size = Some(bytes.len() as u64);
            put.locations.push(location);
        }
        self.store
            .catalog()
            .write(move |tx| objects::commit_put(tx, put).map_err(StoreError::from))
            .await
            .unwrap();
    }

    /// One read of the catalog, straight from the file the store is using.
    fn query<T>(&self, f: impl FnOnce(&Connection) -> rusqlite::Result<T>) -> T {
        let catalog = self.shared.lock().unwrap();
        catalog.read(|conn| f(conn).map_err(Into::into)).unwrap()
    }

    fn object_state(&self, key: &str) -> Option<(u64, String)> {
        let key = key.to_owned();
        self.query(move |conn| {
            use rusqlite::OptionalExtension as _;
            conn.query_row(
                "SELECT version, state FROM objects WHERE key = ?1",
                [key],
                |row| Ok((row.get::<_, i64>(0)? as u64, row.get(1)?)),
            )
            .optional()
        })
    }

    fn locations(&self, key: &str) -> Vec<(String, String, Option<String>)> {
        let key = key.to_owned();
        self.query(move |conn| {
            let mut statement = conn.prepare(
                "SELECT member_id, state, member_etag FROM locations WHERE object_key = ?1 \
                 ORDER BY role, member_id",
            )?;
            let rows =
                statement.query_map([key], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
            rows.collect()
        })
    }

    fn journal_states(&self, key: &str) -> Vec<String> {
        let key = key.to_owned();
        self.query(move |conn| {
            let mut statement =
                conn.prepare("SELECT state FROM journal WHERE object_key = ?1 ORDER BY seq")?;
            let rows = statement.query_map([key], |row| row.get(0))?;
            rows.collect()
        })
    }

    fn reservations(&self, key: &str) -> i64 {
        let key = key.to_owned();
        self.query(move |conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM reservations WHERE object_key = ?1",
                [key],
                |row| row.get(0),
            )
        })
    }

    /// What the ledger counts on a member.
    fn indexed_used(&self, member: &str) -> i64 {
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

    /// A member's health as the catalog records it.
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

    /// `pool_state.seq`, the snapshot watermark.
    fn seq(&self) -> u64 {
        self.query(|conn| {
            conn.query_row("SELECT seq FROM pool_state WHERE id = 1", [], |row| {
                Ok(row.get::<_, i64>(0)? as u64)
            })
        })
    }

    fn highest_journal_seq(&self) -> u64 {
        self.query(|conn| {
            conn.query_row("SELECT COALESCE(MAX(seq), 0) FROM journal", [], |row| {
                Ok(row.get::<_, i64>(0)? as u64)
            })
        })
    }

    async fn object_row(&self, key: &str) -> Option<ObjectRow> {
        let key = key.to_owned();
        self.store
            .catalog()
            .read(move |catalog| catalog.read(|conn| objects::object_get(conn, &key)))
            .await
            .unwrap()
    }

    async fn location_rows(&self, key: &str) -> Vec<s3drive_catalog::federation::LocationRow> {
        let key = key.to_owned();
        self.store
            .catalog()
            .read(move |catalog| catalog.read(|conn| objects::locations_of(conn, &key)))
            .await
            .unwrap()
    }
}

/// The first member honours conditional writes and states checksums; the second one either
/// does too, or accepts `If-None-Match` and ignores it.
fn profiles(hostile_replica: bool) -> Vec<MemberProfile> {
    vec![
        MemberProfile::new(CONTROL)
            .domain("aws-production")
            .conditional_writes(true)
            .multipart(true)
            .checksums(vec![ChecksumAlgorithm::Sha256]),
        MemberProfile::new(REPLICA)
            .domain("backblaze-account")
            .conditional_writes(!hostile_replica)
            .multipart(true),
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
    let metadata = MetadataPolicy::new(MemberId::new(CONTROL).unwrap());
    Pool::new(
        PoolId::new("test-pool").unwrap(),
        MemberSet::new(specs).unwrap(),
        metadata,
    )
    .unwrap()
}

/// The pool's member rows, which `locations.member_id` needs.
///
/// Nothing in the crates writes these yet — creating a pool is the CLI's job — so a test
/// that wants a routable catalog has to. `OR IGNORE` so the fixture keeps working once the
/// builder registers members itself.
async fn register(catalog: &CatalogHandle, specs: Vec<MemberSpec>) {
    catalog
        .write(move |tx| {
            for spec in &specs {
                tx.execute(
                    "INSERT OR IGNORE INTO members(id, provider, endpoint, region, bucket, prefix, \
                     mode, weight, capacity_limit, failure_domain, health, lifecycle, health_at_ms, \
                     added_at_ms) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
                    rusqlite::params![
                        spec.id.as_str(),
                        spec.provider.label(),
                        spec.endpoint.as_str(),
                        spec.region,
                        spec.bucket,
                        spec.prefix,
                        spec.mode.as_str(),
                        spec.weight,
                        spec.capacity_limit.map(|limit| limit as i64),
                        spec.failure_domain_key(),
                        MemberHealth::Healthy.as_str(),
                        MemberLifecycle::Attached.as_str(),
                        0_i64,
                        1_000_i64,
                    ],
                )?;
            }
            Ok::<(), StoreError>(())
        })
        .await
        .unwrap();
}

/// The store the pool describes, and the one place a signature change lands.
///
/// The builder takes whatever the catalog needs before it can route — today the instant it
/// opens, which stamps a member the catalog sees for the first time. Every fixture here
/// opens its catalog at 1_000 and stamps its member rows `added_at_ms = 1_000`, so the
/// store opens at that same instant; the seeded objects are 2_000, i.e. written after it.
fn finish(builder: FederatedStoreBuilder) -> FederatedStore {
    builder.build(1_000).unwrap()
}

/// The capacity the ledger would report: one limit per member, nothing used, nothing
/// reserved. Admission is the write path's question, so the numbers come from here.
struct FleetCapacity {
    limits: PoolLimits,
    rows: Vec<PoolMember>,
}

impl FleetCapacity {
    fn new(specs: &[MemberSpec], limits: &[(&str, u64)]) -> Self {
        let rows = specs
            .iter()
            .map(|spec| {
                let limit = limits
                    .iter()
                    .find(|(id, _)| *id == spec.id.as_str())
                    .map(|(_, limit)| *limit)
                    .unwrap_or(GIB);
                let mut capacity = MemberCapacity::new(spec.id.clone());
                capacity.limit = Some(limit);
                PoolMember::new(capacity, MemberHealth::Healthy, MemberLifecycle::Attached)
            })
            .collect();
        Self {
            limits: PoolLimits::new(CapacityPolicy::quota()),
            rows,
        }
    }
}

impl CapacitySource for FleetCapacity {
    fn limits(&self) -> PoolLimits {
        self.limits.clone()
    }

    fn members(&self, _now_ms: u64) -> Result<Vec<PoolMember>, CapacityError> {
        Ok(self.rows.clone())
    }
}

// ---------------------------------------------------------------------------
// a member that looks at the catalog at the moment of its put
// ---------------------------------------------------------------------------

/// The control member, wrapped so a test can see what the write path had written down
/// before a byte was offered to a bucket. Everything but `put` is a plain delegation: the
/// question is about the one call that moves bytes.
struct Watched {
    inner: Arc<dyn ObjectStore>,
    probe: Probe,
}

impl ObjectStore for Watched {
    fn capabilities(&self) -> &Capabilities {
        self.inner.capabilities()
    }

    fn get_range<'a>(
        &'a self,
        request: GetRangeRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<GetRangeOutcome, StorageError>> {
        self.inner.get_range(request, cancel)
    }

    fn put<'a>(
        &'a self,
        request: PutRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<PutOutcome, StorageError>> {
        Box::pin(async move {
            (self.probe)(request.key.as_str());
            self.inner.put(request, cancel).await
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
        self.inner.delete(request, cancel)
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
        self.inner.upload_part(request, cancel)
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

/// A probe that records what the catalog held for the key the member was asked about.
fn recorder(shared: &Arc<Mutex<PoolCatalog>>, seen: &Arc<Mutex<Vec<Seen>>>) -> Probe {
    let shared = Arc::clone(shared);
    let seen = Arc::clone(seen);
    Arc::new(move |key: &str| {
        let catalog = shared.lock().unwrap();
        let snapshot = catalog
            .read(|conn| {
                Ok(Seen {
                    open_intents: conn.query_row(
                        "SELECT COUNT(*) FROM journal WHERE object_key = ?1 \
                         AND state NOT IN ('committed', 'abandoned')",
                        [key],
                        |row| row.get(0),
                    )?,
                    intents: conn.query_row(
                        "SELECT COUNT(*) FROM journal WHERE object_key = ?1",
                        [key],
                        |row| row.get(0),
                    )?,
                    reservations: conn.query_row(
                        "SELECT COUNT(*) FROM reservations WHERE object_key = ?1",
                        [key],
                        |row| row.get(0),
                    )?,
                })
            })
            .unwrap();
        seen.lock().unwrap().push(snapshot);
    })
}

// ---------------------------------------------------------------------------
// small helpers
// ---------------------------------------------------------------------------

fn key(raw: &str) -> ObjectKey {
    ObjectKey::new(raw).unwrap()
}

/// A create-new put of `bytes` at `raw`.
fn creating(raw: &str, bytes: &[u8]) -> PutRequest {
    PutRequest {
        key: key(raw),
        data: Bytes::copy_from_slice(bytes),
        condition: WriteCondition::CreateNew,
        checksum: None,
        content_type: Some("application/octet-stream".to_owned()),
    }
}

fn cancel() -> CancellationToken {
    CancellationToken::new()
}

fn etag_of(revision: &s3drive_core::Revision) -> Option<String> {
    revision.etag.as_ref().map(|etag| etag.as_str().to_owned())
}

// ---------------------------------------------------------------------------
// put
// ---------------------------------------------------------------------------

/// A create-new put lands on a member that honours conditions, records the copy under the
/// pool revision, and moves the snapshot watermark.
#[tokio::test]
async fn a_create_new_put_lands_and_commits_under_the_pool_revision() {
    let harness = Harness::simple().await;

    let outcome = write::put(
        &harness.store,
        creating("photos/2024.jpg", b"hello pool"),
        cancel(),
    )
    .await
    .unwrap();

    assert_eq!(outcome.size, 10);
    assert_eq!(etag_of(&outcome.revision).as_deref(), Some("\"p1\""));
    assert!(outcome.checksum.is_some(), "the pool hashes what it sends");

    // the bytes are on the member that answered, and the call log says it was one put
    let calls = harness.member(CONTROL).calls();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert_eq!(calls[0].method, s3drive_fault_tests::fleet::Method::Put);
    assert_eq!(calls[0].key.as_deref(), Some("photos/2024.jpg"));
    assert_eq!(
        harness.member(CONTROL).object("photos/2024.jpg").as_deref(),
        Some(&b"hello pool"[..])
    );

    // the catalog: one live object, one copy, the member's own etag kept where it belongs
    assert_eq!(
        harness.object_state("photos/2024.jpg"),
        Some((1, "live".to_owned()))
    );
    let locations = harness.locations("photos/2024.jpg");
    assert_eq!(locations.len(), 1);
    assert_eq!(locations[0].0, CONTROL);
    assert_eq!(
        locations[0].2,
        harness.member(CONTROL).object_etag("photos/2024.jpg"),
        "the condition a later overwrite sends is the member's own etag"
    );
    assert_eq!(
        locations[0].1, "unverified",
        "a put is not a verification: nothing has looked at this copy yet"
    );
    assert_eq!(harness.journal_states("photos/2024.jpg"), vec!["committed"]);
    assert_eq!(
        harness.reservations("photos/2024.jpg"),
        0,
        "the claim is settled by the commit"
    );
    assert_eq!(harness.indexed_used(CONTROL), 10);
    assert!(
        harness.seq() > 0,
        "the snapshot watermark has to move on a commit, or restore compares against nothing"
    );
}

/// The caller's revision is checked against the catalog and then sent to the member as
/// *that copy's* etag: a copy that changed underneath fails instead of being overwritten.
#[tokio::test]
async fn a_conditional_put_needs_the_pool_revision_and_sends_the_member_etag() {
    let harness = Harness::simple().await;
    harness
        .seed(
            "photos/2024.jpg",
            b"old bytes",
            &[(CONTROL, LocationRole::Primary)],
        )
        .await;
    // the member's copy changes without the catalog, so the recorded etag is now stale
    harness
        .member(CONTROL)
        .put_external("photos/2024.jpg", b"tampered!");

    let mut drifted = creating("photos/2024.jpg", b"new bytes");
    drifted.condition = WriteCondition::MatchEtag(Etag::new("\"p1\"").unwrap());
    let refused = write::put(&harness.store, drifted, cancel()).await;
    assert!(
        matches!(refused, Err(StorageError::PreconditionFailed)),
        "the forwarded If-Match has to catch a drifted copy, got {refused:?}"
    );
    assert_eq!(
        harness.member(CONTROL).object("photos/2024.jpg").as_deref(),
        Some(&b"tampered!"[..]),
        "and nothing was written over it"
    );
    assert_eq!(
        harness.journal_states("photos/2024.jpg"),
        vec!["failed"],
        "the intent stays open for the sweep instead of vanishing"
    );
    assert_eq!(harness.reservations("photos/2024.jpg"), 0);

    // a revision the object is not at costs no round trip
    let mut stale = creating("photos/2024.jpg", b"new bytes");
    stale.condition = WriteCondition::MatchEtag(Etag::new("\"p9\"").unwrap());
    let asked = harness.fleet.total_requests();
    assert!(matches!(
        write::put(&harness.store, stale, cancel()).await,
        Err(StorageError::PreconditionFailed)
    ));
    assert_eq!(
        harness.fleet.total_requests(),
        asked,
        "a stale pool revision is answered by the catalog, not by a member"
    );
}

/// A matching revision writes, and the object moves to the next version.
#[tokio::test]
async fn a_matching_pool_revision_commits_the_next_version() {
    let harness = Harness::simple().await;
    harness
        .seed(
            "photos/2024.jpg",
            b"old bytes",
            &[(CONTROL, LocationRole::Primary)],
        )
        .await;

    let mut request = creating("photos/2024.jpg", b"new bytes");
    request.condition = WriteCondition::MatchEtag(Etag::new("\"p1\"").unwrap());
    let outcome = write::put(&harness.store, request, cancel()).await.unwrap();

    assert_eq!(etag_of(&outcome.revision).as_deref(), Some("\"p2\""));
    assert_eq!(
        harness.member(CONTROL).object("photos/2024.jpg").as_deref(),
        Some(&b"new bytes"[..])
    );
    assert_eq!(
        harness.object_state("photos/2024.jpg"),
        Some((2, "live".to_owned()))
    );
    assert_eq!(
        harness.locations("photos/2024.jpg")[0].2,
        harness.member(CONTROL).object_etag("photos/2024.jpg"),
        "the recorded etag moved with the bytes"
    );
}

/// A member that ignores `If-None-Match` never receives a conditional write: placement
/// drops it, and the write path refuses it if a copy somehow lives there.
#[tokio::test]
async fn a_member_that_ignores_conditions_never_receives_a_conditional_write() {
    // the condition-ignoring member has a hundred times the room, so a chooser that did
    // not apply the condition filter would pick it
    let harness = Harness::new(Setup {
        hostile_replica: true,
        limits: [(CONTROL, GIB), (REPLICA, 100 * GIB)],
        ..Setup::default()
    })
    .await;

    write::put(
        &harness.store,
        creating("photos/2024.jpg", b"hello pool"),
        cancel(),
    )
    .await
    .unwrap();
    assert_eq!(
        harness.member(CONTROL).calls().len(),
        1,
        "the member that honours the condition gets the write"
    );
    assert_eq!(
        harness.member(REPLICA).calls().len(),
        0,
        "the member that ignores conditions never sees a conditional write"
    );

    // and when the object's only copy is on that member already, the overwrite is refused
    // rather than sent bare
    let harness = Harness::new(Setup {
        hostile_replica: true,
        ..Setup::default()
    })
    .await;
    harness
        .seed(
            "photos/2024.jpg",
            b"old bytes",
            &[(REPLICA, LocationRole::Primary)],
        )
        .await;
    let mut request = creating("photos/2024.jpg", b"new bytes");
    request.condition = WriteCondition::MatchEtag(Etag::new("\"p1\"").unwrap());
    let refused = write::put(&harness.store, request, cancel()).await;
    match refused {
        Err(StorageError::Unavailable { member, reason }) => {
            assert_eq!(member, REPLICA);
            assert!(reason.contains("conditional"), "{reason}");
        }
        other => panic!("an unguardable overwrite must be refused, got {other:?}"),
    }
    assert_eq!(
        harness.member(REPLICA).calls().len(),
        0,
        "no bytes were offered to the member that cannot honour the guard"
    );
    assert_eq!(
        harness.member(REPLICA).object("photos/2024.jpg").as_deref(),
        Some(&b"old bytes"[..])
    );
}

/// Admission refuses with the numbers, before a byte moves.
#[tokio::test]
async fn an_admission_refusal_names_the_numbers() {
    // ten bytes of room, and an object already holding all ten
    let harness = Harness::new(Setup {
        limits: [(CONTROL, 10), (REPLICA, GIB)],
        ..Setup::default()
    })
    .await;
    harness
        .seed(
            "small.bin",
            b"0123456789",
            &[(CONTROL, LocationRole::Primary)],
        )
        .await;

    let error = write::put(&harness.store, creating("small.bin", &[7_u8; 50]), cancel())
        .await
        .unwrap_err();
    match error {
        StorageError::InsufficientCapacity {
            member,
            needed,
            free,
        } => {
            assert_eq!(member, CONTROL);
            assert_eq!(needed, 50);
            assert_eq!(free, 10, "the number the ledger computed, not a guess");
        }
        other => panic!("a write that does not fit must be refused with its numbers: {other:?}"),
    }
    assert_eq!(
        harness.member(CONTROL).calls().len(),
        0,
        "the seeded bytes were written outside the seam; the refused put asked no member"
    );
    assert_eq!(harness.journal_states("small.bin"), Vec::<String>::new());

    // and a pool with no room anywhere refuses before placement is even asked
    let harness = Harness::new(Setup {
        limits: [(CONTROL, 1), (REPLICA, 1)],
        ..Setup::default()
    })
    .await;
    let error = write::put(
        &harness.store,
        creating("photos/2024.jpg", b"ten bytes!"),
        cancel(),
    )
    .await
    .unwrap_err();
    match error {
        StorageError::InsufficientCapacity { needed, free, .. } => {
            assert_eq!(needed, 10);
            assert_eq!(free, 0, "a pool with no room says so");
        }
        other => panic!("a full pool must refuse with the size it was asked for: {other:?}"),
    }
    assert_eq!(harness.fleet.total_requests(), 0);
}

/// The intent and the claim are already in the catalog when the member is asked for the
/// bytes — which is what makes a crash between the two settleable.
#[tokio::test]
async fn the_intent_and_the_claim_are_written_before_the_member_sees_bytes() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    // the probe needs the catalog the store will use, so the harness is built around it
    let probe_holder: Arc<Mutex<Option<Probe>>> = Arc::new(Mutex::new(None));
    let harness = {
        let seed = Setup::default();
        let fleet = Fleet::builder(7).extend(profiles(false)).build();
        let specs: Vec<MemberSpec> = fleet
            .member_ids()
            .iter()
            .map(|id| spec(id, fleet.member(id).profile().honours_conditional_writes()))
            .collect();
        let pool = pool(specs.clone());
        let shared = Arc::new(Mutex::new(
            PoolCatalog::open_in_memory(PoolMeta::new("test-pool"), 1_000).unwrap(),
        ));
        let probe = recorder(&shared, &seen);
        probe_holder.lock().unwrap().replace(Arc::clone(&probe));
        let catalog = CatalogHandle::from_shared(Arc::clone(&shared));
        register(&catalog, specs.clone()).await;
        let capacity = Arc::new(FleetCapacity::new(&specs, &seed.limits));
        let placement = Arc::new(
            PlacementEngine::new(pool.placement.clone())
                .unwrap()
                .with_reserved_prefix(&pool.reserved_prefix)
                .unwrap()
                .with_control_member(MemberId::new(CONTROL).unwrap()),
        );
        let mut builder = FederatedStoreBuilder::new(pool, catalog, capacity, placement);
        for (id, store) in fleet.stores() {
            let store = if id == CONTROL {
                Arc::new(Watched {
                    inner: store,
                    probe: Arc::clone(&probe),
                }) as Arc<dyn ObjectStore>
            } else {
                store
            };
            let spec = specs
                .iter()
                .find(|spec| spec.id.as_str() == id)
                .cloned()
                .unwrap();
            builder = builder.member(spec, store);
        }
        Harness {
            fleet,
            store: finish(builder),
            shared,
        }
    };

    write::put(
        &harness.store,
        creating("photos/2024.jpg", b"hello pool"),
        cancel(),
    )
    .await
    .unwrap();

    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1, "the member answered exactly one put");
    assert_eq!(
        seen[0].open_intents, 1,
        "the intent was pending when the member was asked: {:?}",
        seen[0]
    );
    assert_eq!(
        seen[0].reservations, 1,
        "and the claim was taken, so a crash cannot overcommit the member: {:?}",
        seen[0]
    );
    assert_eq!(harness.journal_states("photos/2024.jpg"), vec!["committed"]);
}

/// A member write that fails gives the claim back and leaves no location: the pool never
/// names bytes that are not there.
#[tokio::test]
async fn a_failed_member_write_gives_the_claim_back_and_leaves_no_location() {
    let harness = Harness::simple().await;
    harness.member(CONTROL).expect_at_call(1, Fault::Offline);

    let error = write::put(
        &harness.store,
        creating("photos/2024.jpg", b"hello pool"),
        cancel(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, StorageError::Unavailable { .. }),
        "{error:?}"
    );
    assert!(
        harness.member(CONTROL).pending_faults().is_empty(),
        "the offline fault has to have fired, or this test proves nothing"
    );

    assert_eq!(
        harness.reservations("photos/2024.jpg"),
        0,
        "the claim is given back (the ledger's release is idempotent, so once is enough)"
    );
    assert_eq!(harness.indexed_used(CONTROL), 0, "no bytes were accounted");
    assert_eq!(harness.locations("photos/2024.jpg"), Vec::new());
    assert_eq!(harness.object_state("photos/2024.jpg"), None);
    assert_eq!(
        harness.journal_states("photos/2024.jpg"),
        vec!["failed"],
        "the intent stays open: the sweep has something to settle"
    );
    assert!(
        harness.member(CONTROL).object("photos/2024.jpg").is_none(),
        "the member holds nothing, and the catalog says nothing"
    );
}

/// Every commit moves `pool_state.seq`; a watermark stuck at zero makes a snapshot's seq
/// meaningless.
#[tokio::test]
async fn the_snapshot_watermark_moves_on_every_commit() {
    let harness = Harness::new(Setup {
        copies: 2,
        ..Setup::default()
    })
    .await;
    assert_eq!(harness.seq(), 0);

    write::put(&harness.store, creating("a.bin", b"aaa"), cancel())
        .await
        .unwrap();
    let after_first = harness.seq();
    assert_eq!(
        after_first, 2,
        "two copies, two journal rows, and the watermark names the last one"
    );
    assert_eq!(after_first, harness.highest_journal_seq());

    write::put(&harness.store, creating("b.bin", b"bbb"), cancel())
        .await
        .unwrap();
    let after_second = harness.seq();
    assert!(
        after_second > after_first,
        "{after_second} must be past {after_first}"
    );
    assert_eq!(after_second, harness.highest_journal_seq());
}

/// A replica that fails under `degrade` still leaves a committed object — reported, not
/// hidden.
#[tokio::test]
async fn a_failed_replica_degrades_the_object_and_keeps_the_write() {
    let harness = Harness::new(Setup {
        copies: 2,
        ..Setup::default()
    })
    .await;
    harness.member(REPLICA).expect_at_call(1, Fault::Offline);

    let report = write::put_report(
        &harness.store,
        creating("photos/2024.jpg", b"hello pool"),
        cancel(),
    )
    .await
    .unwrap();

    assert!(report.degraded, "the object is below its promise");
    assert_eq!(report.copies_expected, 2);
    assert_eq!(report.copies_present, 1);
    assert_eq!(
        report
            .failed_members
            .iter()
            .map(MemberId::as_str)
            .collect::<Vec<_>>(),
        vec![REPLICA]
    );
    assert_eq!(etag_of(&report.outcome.revision).as_deref(), Some("\"p1\""));

    assert_eq!(
        harness.object_state("photos/2024.jpg"),
        Some((1, "live".to_owned()))
    );
    let locations = harness.locations("photos/2024.jpg");
    assert_eq!(locations.len(), 1);
    assert_eq!(locations[0].0, CONTROL);

    // and the replication crate's own reading agrees with the report
    let object = harness.object_row("photos/2024.jpg").await.unwrap();
    let copies = harness.location_rows("photos/2024.jpg").await;
    let status = status_of(&object, &copies, &harness.store.health_map()).unwrap();
    assert!(status.degraded);
    assert_eq!(status.copies_present, 1);
    assert_eq!(status.copies_expected, 2);
}

/// `on_replica_failure = "fail"` refuses the whole write for a **new** object and leaves
/// nothing behind, because the primary copy was never committed.
#[tokio::test]
async fn a_failed_replica_under_fail_commits_nothing() {
    let harness = Harness::new(Setup {
        copies: 2,
        on_replica_failure: OnReplicaFailure::Fail,
        ..Setup::default()
    })
    .await;
    harness.member(REPLICA).expect_at_call(1, Fault::Offline);

    let error = write::put(
        &harness.store,
        creating("photos/2024.jpg", b"hello pool"),
        cancel(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, StorageError::Unavailable { .. }),
        "{error:?}"
    );

    assert_eq!(
        harness.object_state("photos/2024.jpg"),
        None,
        "no committed object"
    );
    assert_eq!(harness.locations("photos/2024.jpg"), Vec::new());
    assert_eq!(harness.reservations("photos/2024.jpg"), 0);
    assert_eq!(harness.indexed_used(CONTROL), 0);
    assert!(
        harness.member(CONTROL).object("photos/2024.jpg").is_none(),
        "the bytes this put wrote are deleted again"
    );
    assert_eq!(
        harness.journal_states("photos/2024.jpg"),
        vec!["failed", "failed"],
        "both intents are closed as failed, which the sweep will read"
    );
}

// ---------------------------------------------------------------------------
// delete
// ---------------------------------------------------------------------------

/// Delete tombstones the key, clears every copy it can reach, and leaves the copy it cannot
/// reach recorded rather than declared gone.
#[tokio::test]
async fn delete_tombstones_and_clears_every_reachable_copy() {
    let harness = Harness::new(Setup {
        copies: 2,
        ..Setup::default()
    })
    .await;
    harness
        .seed(
            "photos/2024.jpg",
            b"real bytes",
            &[
                (CONTROL, LocationRole::Primary),
                (REPLICA, LocationRole::Replica),
            ],
        )
        .await;
    harness.member(REPLICA).set_offline(true);

    write::delete(
        &harness.store,
        DeleteRequest::new(key("photos/2024.jpg")),
        cancel(),
    )
    .await
    .unwrap();

    // the key is a tombstone; the copy the delete confirmed is gone from the catalog, and
    // the copy it could not ask about keeps its row — those bytes are still in that bucket
    assert_eq!(
        harness.object_state("photos/2024.jpg"),
        Some((1, "deleted".to_owned()))
    );
    let kept: Vec<(String, String)> = harness
        .locations("photos/2024.jpg")
        .into_iter()
        .map(|(member, state, _etag)| (member, state))
        .collect();
    assert_eq!(
        kept,
        vec![(REPLICA.to_owned(), "unverified".to_owned())],
        "the offline copy's row stays: its bytes are there and nothing else names them"
    );
    assert_eq!(harness.indexed_used(CONTROL), 0);
    assert_eq!(
        harness.indexed_used(REPLICA),
        b"real bytes".len() as i64,
        "a bucket holding the bytes of a deleted object still has that much less room"
    );

    // the reachable copy is gone
    assert!(harness.member(CONTROL).object("photos/2024.jpg").is_none());

    // the unreachable one still holds its bytes, and the journal says so
    assert_eq!(
        harness.member(REPLICA).object("photos/2024.jpg").as_deref(),
        Some(&b"real bytes"[..]),
        "an offline member cannot lose bytes it was never asked about"
    );
    assert_eq!(
        harness.journal_states("photos/2024.jpg"),
        vec!["committed", "failed"],
        "the reachable delete settled; the unreachable one stays open for a sweep"
    );
    assert!(
        harness.seq() >= 1,
        "a committed delete moves the watermark like any other commit"
    );
}

/// A delete naming a revision the object is not at is refused, and no member is asked.
#[tokio::test]
async fn a_delete_naming_a_stale_revision_is_refused() {
    let harness = Harness::simple().await;
    harness
        .seed(
            "photos/2024.jpg",
            b"real bytes",
            &[(CONTROL, LocationRole::Primary)],
        )
        .await;

    let mut request = DeleteRequest::new(key("photos/2024.jpg"));
    request.condition = ReadCondition::new(Some(Etag::new("\"p9\"").unwrap()), None);
    assert!(matches!(
        write::delete(&harness.store, request, cancel()).await,
        Err(StorageError::PreconditionFailed)
    ));
    assert_eq!(harness.member(CONTROL).calls().len(), 0);
    assert_eq!(
        harness.object_state("photos/2024.jpg"),
        Some((1, "live".to_owned())),
        "the object is untouched"
    );
}

/// A run of failed calls takes a member `offline` in the catalog, and a run of successes
/// brings it back. The write count is the transition, not the call: the tracker's own
/// thresholds are the gate, so twenty failures are one row write, not twenty.
#[tokio::test]
async fn a_run_of_failures_takes_a_member_offline_and_successes_bring_it_back() {
    let harness = Harness::simple().await;
    let aws = MemberId::new(CONTROL).unwrap();
    let now = 5_000;

    assert_eq!(harness.health(CONTROL), "healthy", "nobody measured it yet");

    // a couple of failures are not an outage
    for _ in 0..3 {
        harness
            .store
            .note_call(
                &aws,
                HealthOutcome::Err {
                    kind: ErrorKind::Transport,
                    at: Instant::now(),
                },
                now,
            )
            .await;
    }
    assert_ne!(
        harness.health(CONTROL),
        "offline",
        "a few faults are not offline"
    );

    // a sustained run is
    for _ in 0..25 {
        harness
            .store
            .note_call(
                &aws,
                HealthOutcome::Err {
                    kind: ErrorKind::Transport,
                    at: Instant::now(),
                },
                now,
            )
            .await;
    }
    assert_eq!(harness.health(CONTROL), "offline");

    // and a sustained run of successes pays for the recovery
    for _ in 0..60 {
        harness
            .store
            .note_call(
                &aws,
                HealthOutcome::Ok {
                    latency: Duration::from_millis(3),
                },
                now,
            )
            .await;
    }
    assert_eq!(harness.health(CONTROL), "healthy");
}
