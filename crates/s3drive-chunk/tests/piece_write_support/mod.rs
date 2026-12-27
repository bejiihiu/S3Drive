//! Shared fixtures for the piece writer tests: a real catalog file, a real
//! `s3drive-fleet::Fleet` over fake member stores, the real placement engine
//! and a `PieceWriter` over them.
//!
//! The fake members are `s3drive-fault-tests`' `FakeMember`: they honour
//! conditional writes, check sha256 on write, answer checksums on head and can
//! be told to lie (offline, lost put response, lying head, rate limit).
//! `SlowStore` wraps one of them with an artificial delay so a test can count
//! puts in flight and cancel one mid-flight.

#![allow(clippy::unwrap_used, clippy::expect_used, dead_code)]

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use s3drive_capacity::PoolLimits;
use s3drive_catalog::pool::ledger::member_capacities;
use s3drive_catalog::pool::{
    CatalogError, ChunkId as CatChunkId, ChunkRow, PieceIntentRow, PieceRow, PoolCatalog, PoolMeta,
    chunk_get, pieces_of_chunk,
};
use s3drive_chunk::{ChunkId, ChunkPolicy, PieceWriter};
use s3drive_fault_tests::fleet::{FakeMember, Fleet as FakeFleet, MemberProfile};
use s3drive_fleet::Fleet;
use s3drive_pool::{
    ConditionalWriteSupport, Endpoint, FailureDomain, HostPolicy, MemberId, MemberSet,
    MetadataPolicy, PiecePlacement, Pool, PoolId, ProviderKind,
};
use s3drive_storage::{
    AbortMultipartRequest, BoxFuture, Capabilities, CompleteMultipartOutcome,
    CompleteMultipartRequest, CopyOutcome, CopyRequest, CreateMultipartOutcome,
    CreateMultipartRequest, DeleteRequest, GetRangeOutcome, GetRangeRequest, HeadRequest,
    ListPageOutcome, ListPartsOutcome, ListPartsRequest, ListRequest, ListUploadsOutcome,
    ListUploadsRequest, ObjectMetadata, ObjectStore, PutOutcome, PutRequest, StorageError,
    UploadPartOutcome, UploadPartRequest,
};
use s3drive_testkit::TestDir;
use tokio_util::sync::CancellationToken;

pub const OPENED: u64 = 1_000;
pub const NOW: u64 = 10_000;
pub const LIMIT: u64 = 1 << 30;

pub fn manifest_id(tag: u8, n: u64) -> ChunkId {
    ChunkId::parse(&format!("{tag:02x}{n:062x}")).unwrap()
}

pub fn cat_id(id: &ChunkId) -> CatChunkId {
    CatChunkId::parse(&id.to_hex()).unwrap()
}

pub fn member(raw: &str) -> MemberId {
    MemberId::new(raw).unwrap()
}

pub fn raw_key(id: &ChunkId) -> String {
    let hex = id.to_hex();
    format!("s3drive/chunks/r/{}/{hex}", &hex[..2])
}

pub fn ec_key(id: &ChunkId, shard: u8) -> String {
    let hex = id.to_hex();
    format!("s3drive/chunks/e/{}/{hex}/{shard}", &hex[..2])
}

pub fn domain(raw: &str) -> FailureDomain {
    FailureDomain::parse(&format!("named:{raw}")).unwrap()
}

/// How many puts were in flight at once across every wrapped member.
#[derive(Default)]
pub struct ConcurrencyMeter {
    active: AtomicUsize,
    max_active: AtomicUsize,
    started: AtomicBool,
}

impl ConcurrencyMeter {
    pub fn max_active(&self) -> usize {
        self.max_active.load(Ordering::SeqCst)
    }

    pub fn started(&self) -> bool {
        self.started.load(Ordering::SeqCst)
    }
}

/// An `ObjectStore` that delays every `put` by `delay` and records how many
/// puts were in flight at once (and whether one started at all). It can also
/// strip the checksum a `head` answers, to exercise the GET-and-hash fallback.
pub struct SlowStore {
    inner: Arc<FakeMember>,
    delay: Duration,
    meter: Arc<ConcurrencyMeter>,
    hide_head_checksum: bool,
}

impl SlowStore {
    pub fn new(
        inner: Arc<FakeMember>,
        delay: Duration,
        meter: Arc<ConcurrencyMeter>,
        hide_head_checksum: bool,
    ) -> Self {
        Self {
            inner,
            delay,
            meter,
            hide_head_checksum,
        }
    }
}

impl ObjectStore for SlowStore {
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
        self.meter.started.store(true, Ordering::SeqCst);
        let active = self.meter.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.meter.max_active.fetch_max(active, Ordering::SeqCst);
        Box::pin(async move {
            tokio::time::sleep(self.delay).await;
            let outcome = self.inner.put(request, cancel).await;
            self.meter.active.fetch_sub(1, Ordering::SeqCst);
            outcome
        })
    }

    fn head<'a>(
        &'a self,
        request: HeadRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ObjectMetadata, StorageError>> {
        Box::pin(async move {
            let mut meta = self.inner.head(request, cancel).await?;
            if self.hide_head_checksum {
                meta.checksum = None;
            }
            Ok(meta)
        })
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
        request: AbortMultipartRequest,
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

/// One member with its name, declared domain and configured capacity ceiling.
pub struct MemberPlan {
    pub name: String,
    pub domain: String,
    pub limit: u64,
}

impl MemberPlan {
    pub fn new(name: &str, domain: &str) -> Self {
        Self {
            name: name.to_owned(),
            domain: domain.to_owned(),
            limit: LIMIT,
        }
    }

    pub fn with_limit(mut self, limit: u64) -> Self {
        self.limit = limit;
        self
    }
}

/// A real catalog + real fleet/placement + piece writer over fake members.
pub struct Fixture {
    pub dir: TestDir,
    pub shared: Arc<Mutex<PoolCatalog>>,
    pub fake: FakeFleet,
    pub fleet: Arc<Fleet>,
    pub placement: Arc<dyn PiecePlacement>,
    pub pool: Pool,
    pub writer: PieceWriter,
    pub policy: ChunkPolicy,
    pub limits: PoolLimits,
    pub meter: Arc<ConcurrencyMeter>,
    pub slow: Vec<(String, Arc<SlowStore>)>,
}

impl Fixture {
    /// Members as `(name, domain)` pairs with a roomy 1 GiB ceiling each.
    pub fn new(tag: &str, members: &[(&str, &str)]) -> Self {
        let plans: Vec<MemberPlan> = members
            .iter()
            .map(|(name, dom)| MemberPlan::new(name, dom))
            .collect();
        Self::assemble(
            tag,
            plans,
            ChunkPolicy::default(),
            PoolLimits::default(),
            None,
            false,
        )
    }

    pub fn with_plans(tag: &str, plans: Vec<MemberPlan>) -> Self {
        Self::assemble(
            tag,
            plans,
            ChunkPolicy::default(),
            PoolLimits::default(),
            None,
            false,
        )
    }

    pub fn with_policy(tag: &str, plans: Vec<MemberPlan>, policy: ChunkPolicy) -> Self {
        Self::assemble(tag, plans, policy, PoolLimits::default(), None, false)
    }

    pub fn with_limits(
        tag: &str,
        plans: Vec<MemberPlan>,
        policy: ChunkPolicy,
        limits: PoolLimits,
    ) -> Self {
        Self::assemble(tag, plans, policy, limits, None, false)
    }

    /// The same fixture with every member store wrapped in a `SlowStore` that
    /// delays puts by `delay`.
    pub fn with_slow_puts(
        tag: &str,
        plans: Vec<MemberPlan>,
        policy: ChunkPolicy,
        delay: Duration,
    ) -> Self {
        Self::assemble(
            tag,
            plans,
            policy,
            PoolLimits::default(),
            Some(delay),
            false,
        )
    }

    /// A wrapped fixture whose members state no checksum on `head`, so
    /// verification has to fetch and hash the object itself.
    pub fn with_hidden_head_checksum(tag: &str, plans: Vec<MemberPlan>) -> Self {
        Self::assemble(
            tag,
            plans,
            ChunkPolicy::default(),
            PoolLimits::default(),
            Some(Duration::ZERO),
            true,
        )
    }

    fn assemble(
        tag: &str,
        plans: Vec<MemberPlan>,
        policy: ChunkPolicy,
        limits: PoolLimits,
        slow_delay: Option<Duration>,
        hide_head_checksum: bool,
    ) -> Self {
        let mut specs = Vec::new();
        for plan in &plans {
            let id = member(&plan.name);
            let endpoint = Endpoint::parse(
                &format!("https://{}.example.com", plan.name),
                &HostPolicy::strict(),
            )
            .unwrap();
            let mut spec = s3drive_pool::MemberSpec::new(
                id,
                ProviderKind::S3,
                endpoint,
                "auto",
                format!("{}-bucket", plan.name),
            )
            .unwrap();
            // chunk-writing tests address real fake-member keys directly; the
            // member prefix has its own storage/fleet/cli tests
            spec.prefix = String::new();
            spec.failure_domain = Some(domain(&plan.domain));
            spec.conditional_writes = ConditionalWriteSupport::Confirmed;
            spec.capacity_limit = Some(plan.limit);
            spec.validate().unwrap();
            specs.push(spec);
        }
        let control = specs[0].id.clone();
        let set = MemberSet::new(specs.clone()).unwrap();
        let pool_id = PoolId::new("test-pool").unwrap();
        let pool = Pool::new(pool_id, set, MetadataPolicy::new(control.clone())).unwrap();

        let dir = TestDir::new(tag);
        let path = dir.join("catalog.db");
        let mut catalog = PoolCatalog::open(&path, PoolMeta::new("test-pool"), OPENED).unwrap();
        catalog.sync_members(&pool.members, OPENED).unwrap();
        let shared = Arc::new(Mutex::new(catalog));

        let profiles: Vec<MemberProfile> = plans
            .iter()
            .map(|plan| {
                MemberProfile::new(&plan.name)
                    .domain(&plan.domain)
                    .conditional_writes(true)
                    .multipart(true)
                    .copy(false)
            })
            .collect();
        let fake = FakeFleet::builder(7).extend(profiles).build();

        let mut builder = Fleet::builder(pool.clone(), control);
        let mut slow = Vec::new();
        let meter = Arc::new(ConcurrencyMeter::default());
        for spec in &specs {
            let inner = fake.handle(spec.id.as_str());
            let store: Arc<dyn ObjectStore> = match slow_delay {
                Some(delay) => {
                    let wrapper = Arc::new(SlowStore::new(
                        inner,
                        delay,
                        Arc::clone(&meter),
                        hide_head_checksum,
                    ));
                    slow.push((spec.id.as_str().to_owned(), Arc::clone(&wrapper)));
                    wrapper
                }
                None => inner,
            };
            builder = builder.member(spec.clone(), store);
        }
        let fleet = Arc::new(builder.build().unwrap());
        let engine = s3drive_placement::PlacementEngine::new(pool.placement.clone()).unwrap();
        let placement: Arc<dyn PiecePlacement> = Arc::new(engine);
        let writer = PieceWriter::new(
            Arc::clone(&fleet),
            Arc::clone(&shared),
            Arc::clone(&placement),
            policy.clone(),
            limits.clone(),
        )
        .unwrap();
        Self {
            dir,
            shared,
            fake,
            fleet,
            placement,
            pool,
            writer,
            policy,
            limits,
            meter,
            slow,
        }
    }

    pub fn spec(&self, name: &str) -> &s3drive_pool::MemberSpec {
        self.pool.member(&member(name)).unwrap()
    }

    pub fn policy_with_concurrency(&self, concurrency: usize) -> ChunkPolicy {
        let mut policy = self.policy.clone();
        policy.write_concurrency = concurrency;
        policy
    }

    pub fn chunk_row(&self, id: &ChunkId) -> Option<ChunkRow> {
        self.shared
            .lock()
            .unwrap()
            .read_with(|conn| chunk_get(conn, &cat_id(id)))
            .unwrap()
    }

    pub fn pieces(&self, id: &ChunkId) -> Vec<PieceRow> {
        self.shared
            .lock()
            .unwrap()
            .read_with(|conn| pieces_of_chunk(conn, &cat_id(id)))
            .unwrap()
    }

    pub fn reservations_for(&self, id: &ChunkId) -> u64 {
        let hex = id.to_hex();
        self.shared
            .lock()
            .unwrap()
            .read_with(|conn| {
                let count: i64 = conn.query_row(
                    "SELECT COUNT(*) FROM reservations WHERE chunk_id = ?1",
                    rusqlite::params![hex],
                    |row| row.get(0),
                )?;
                Ok::<_, CatalogError>(u64::try_from(count).unwrap_or(0))
            })
            .unwrap()
    }

    pub fn total_reservations(&self) -> u64 {
        self.shared
            .lock()
            .unwrap()
            .read_with(|conn| {
                let count: i64 =
                    conn.query_row("SELECT COUNT(*) FROM reservations", [], |row| row.get(0))?;
                Ok::<_, CatalogError>(u64::try_from(count).unwrap_or(0))
            })
            .unwrap()
    }

    pub fn intents(&self, id: &ChunkId) -> Vec<PieceIntentRow> {
        let hex = id.to_hex();
        self.shared
            .lock()
            .unwrap()
            .read_with(|conn| {
                let mut statement =
                    conn.prepare("SELECT * FROM piece_journal WHERE chunk_id = ?1 ORDER BY seq")?;
                let mut rows = statement.query(rusqlite::params![hex])?;
                let mut out = Vec::new();
                while let Some(row) = rows.next()? {
                    out.push(PieceIntentRow::from_row(row)?);
                }
                Ok::<_, CatalogError>(out)
            })
            .unwrap()
    }

    pub fn open_intents(&self, id: &ChunkId) -> Vec<PieceIntentRow> {
        self.intents(id)
            .into_iter()
            .filter(|row| !row.state.is_terminal())
            .collect()
    }

    pub fn indexed_used(&self, name: &str) -> u64 {
        self.shared
            .lock()
            .unwrap()
            .read_with(|conn| {
                let rows = member_capacities(conn)?;
                Ok::<_, CatalogError>(
                    rows.iter()
                        .find(|row| row.member_id == name)
                        .map(|row| row.indexed_used)
                        .unwrap_or(0),
                )
            })
            .unwrap()
    }

    pub fn member_object(&self, name: &str, key: &str) -> Option<Vec<u8>> {
        self.fake
            .member(name)
            .object(key)
            .map(|bytes| bytes.to_vec())
    }

    pub fn member_object_count(&self, name: &str) -> usize {
        self.fake.member(name).object_count()
    }

    pub fn total_objects(&self) -> usize {
        self.fake.members().map(FakeMember::object_count).sum()
    }

    pub fn member_requests(&self, name: &str) -> u64 {
        self.fake.member(name).requests()
    }

    /// Maximum number of puts in flight at once across all wrapped members.
    pub fn max_puts_in_flight(&self) -> usize {
        self.meter.max_active()
    }

    /// Whether any wrapped put started.
    pub fn any_put_started(&self) -> bool {
        self.meter.started()
    }
}
