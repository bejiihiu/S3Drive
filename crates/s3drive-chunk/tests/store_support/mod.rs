//! Shared fixture for the chunk store tests: a real catalog file, a real
//! `s3drive-fleet::Fleet` over `s3drive-fault-tests` fake members, the real
//! placement engine, a real `ChunkControlPlane` on the pinned control member,
//! and a `ChunkStore` built by the real builder.

#![allow(clippy::unwrap_used, clippy::expect_used, dead_code)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use s3drive_capacity::PoolLimits;
use s3drive_catalog::pool::control::MacKey;
use s3drive_catalog::pool::{
    CatalogError, ChunkRefRow, FileRow, PoolCatalog, PoolMeta, file_get, refs_of_generation,
};
use s3drive_chunk::{ChunkPolicy, ChunkStore, ChunkStoreBuilder, LogicalPathResolver};
use s3drive_core::{ByteRange, Etag, ObjectKey, ReadCondition, Revision, WriteCondition};
use s3drive_fault_tests::fleet::{Fleet as FakeFleet, MemberProfile};
use s3drive_fleet::Fleet;
use s3drive_pool::{
    ConditionalWriteSupport, Endpoint, FailureDomain, HostPolicy, MemberId, MemberSet,
    MetadataPolicy, PiecePlacement, Pool, PoolId, ProviderKind,
};
use s3drive_storage::{
    CopyOutcome, CopyRequest, DeleteRequest, GetRangeOutcome, GetRangeRequest, HeadRequest,
    ListPageOutcome, ListRequest, ObjectMetadata, ObjectStore, PutOutcome, PutRequest,
    StorageError,
};
use s3drive_testkit::TestDir;
use s3drive_transaction::{ChunkControlPlane, JournalRecord};
use tokio_util::sync::CancellationToken;

mod delay;

pub use delay::{ConcurrencyMeter, ReadDelayStore};

pub const OPENED: u64 = 1_000;
pub const NOW: u64 = 1_000_000;
pub const LIMIT: u64 = 1 << 30;
pub const CHUNK_SIZE: u64 = 4 << 20;
pub const CHAIN_KEY: [u8; 32] = [0x42; 32];

pub const MIB: usize = 1 << 20;

pub fn member(raw: &str) -> MemberId {
    MemberId::new(raw).unwrap()
}

pub fn domain(raw: &str) -> FailureDomain {
    FailureDomain::parse(&format!("named:{raw}")).unwrap()
}

pub fn storage_key(raw: &str) -> ObjectKey {
    ObjectKey::new(raw).unwrap()
}

pub fn etag(raw: &str) -> Etag {
    Etag::new(raw).unwrap()
}

/// Deterministic bytes.
pub fn content(seed: u8, len: usize) -> Vec<u8> {
    let mut bytes = vec![0_u8; len];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = seed.wrapping_add((index % 251) as u8);
    }
    bytes
}

/// A four-megabyte chunk profile for multi-chunk tests.
pub fn small_chunk_policy() -> ChunkPolicy {
    ChunkPolicy {
        chunk_size: CHUNK_SIZE,
        block_cache_bytes: 8 << 20,
        ..ChunkPolicy::default()
    }
}

/// Logical path resolver a test can fill: key -> logical path.
#[derive(Default)]
pub struct MapPaths {
    paths: Mutex<HashMap<String, String>>,
}

impl MapPaths {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn set(&self, key: &str, path: &str) {
        self.paths
            .lock()
            .unwrap()
            .insert(key.to_owned(), path.to_owned());
    }
}

impl LogicalPathResolver for MapPaths {
    fn path_of(&self, key: &ObjectKey) -> Option<String> {
        self.paths.lock().unwrap().get(key.as_str()).cloned()
    }
}

/// One member plan: name, declared failure domain and capacity ceiling.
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
}

/// Real catalog + real fleet/placement/control plane + real ChunkStore.
pub struct StoreFixture {
    pub shared: Arc<Mutex<PoolCatalog>>,
    pub fake: FakeFleet,
    pub fleet: Arc<Fleet>,
    pub placement: Arc<dyn PiecePlacement>,
    pub pool: Pool,
    pub policy: ChunkPolicy,
    pub limits: PoolLimits,
    pub plane: Arc<ChunkControlPlane>,
    pub chain_key: [u8; 32],
    pub store: Arc<ChunkStore>,
    pub paths: Arc<MapPaths>,
    pub control: MemberId,
    pub meter: Arc<ConcurrencyMeter>,
    pub pool_name: String,
    /// Declared last so the temp directory drops after the catalog handle.
    pub dir: TestDir,
}

impl StoreFixture {
    pub fn new(tag: &str, members: &[(&str, &str)]) -> Self {
        let plans: Vec<MemberPlan> = members
            .iter()
            .map(|(name, dom)| MemberPlan::new(name, dom))
            .collect();
        Self::assemble(tag, plans, ChunkPolicy::default(), None, None, None, None)
    }

    pub fn with_policy(tag: &str, members: &[(&str, &str)], policy: ChunkPolicy) -> Self {
        let plans: Vec<MemberPlan> = members
            .iter()
            .map(|(name, dom)| MemberPlan::new(name, dom))
            .collect();
        Self::assemble(tag, plans, policy, None, None, None, None)
    }

    pub fn with_read_delay(
        tag: &str,
        members: &[(&str, &str)],
        policy: ChunkPolicy,
        delay: Duration,
    ) -> Self {
        let plans: Vec<MemberPlan> = members
            .iter()
            .map(|(name, dom)| MemberPlan::new(name, dom))
            .collect();
        Self::assemble(tag, plans, policy, Some(delay), None, None, None)
    }

    pub fn with_snapshot_interval(
        tag: &str,
        members: &[(&str, &str)],
        policy: ChunkPolicy,
        snapshot_every_ops: u32,
    ) -> Self {
        let plans: Vec<MemberPlan> = members
            .iter()
            .map(|(name, dom)| MemberPlan::new(name, dom))
            .collect();
        Self::assemble(
            tag,
            plans,
            policy,
            None,
            Some(snapshot_every_ops),
            None,
            None,
        )
    }

    pub fn with_catalog_pool_name(tag: &str, members: &[(&str, &str)], pool_name: &str) -> Self {
        let plans: Vec<MemberPlan> = members
            .iter()
            .map(|(name, dom)| MemberPlan::new(name, dom))
            .collect();
        Self::assemble(
            tag,
            plans,
            ChunkPolicy::default(),
            None,
            None,
            Some(pool_name.to_owned()),
            None,
        )
    }

    fn assemble(
        tag: &str,
        plans: Vec<MemberPlan>,
        policy: ChunkPolicy,
        read_delay: Option<Duration>,
        snapshot_every_ops: Option<u32>,
        catalog_name: Option<String>,
        chain_key: Option<[u8; 32]>,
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
            // these fixtures exercise chunk behaviour, not member prefixes:
            // the prefixing itself is covered by the storage/fleet/cli tests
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
        let mut metadata = MetadataPolicy::new(control.clone());
        if let Some(every) = snapshot_every_ops {
            metadata.snapshot_every_ops = every;
        }
        let pool = Pool::new(pool_id, set, metadata).unwrap();

        let dir = TestDir::new(tag);
        let path = dir.join("catalog.db");
        let pool_name = catalog_name.unwrap_or_else(|| "test-pool".to_owned());
        let mut catalog =
            PoolCatalog::open(&path, PoolMeta::new(pool_name.clone()), OPENED).unwrap();
        catalog.sync_members(&pool.members, OPENED).unwrap();
        let catalog_epoch = catalog.epoch().to_owned();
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

        let mut builder = Fleet::builder(pool.clone(), control.clone());
        let meter = Arc::new(ConcurrencyMeter::default());
        for spec in &specs {
            let inner = fake.handle(spec.id.as_str());
            let store: Arc<dyn ObjectStore> = match read_delay {
                Some(delay) => Arc::new(ReadDelayStore::new(inner, delay, Arc::clone(&meter))),
                None => inner,
            };
            builder = builder.member(spec.clone(), store);
        }
        let fleet = Arc::new(builder.build().unwrap());
        let placement: Arc<dyn PiecePlacement> =
            Arc::new(s3drive_placement::PlacementEngine::new(pool.placement.clone()).unwrap());
        let chain_key = chain_key.unwrap_or(CHAIN_KEY);
        let control_store = fleet.control_store().unwrap();
        let plane = Arc::new(
            ChunkControlPlane::new(
                control_store,
                pool.reserved_prefix.trim_end_matches('/'),
                catalog_epoch,
                MacKey::new(chain_key),
            )
            .unwrap(),
        );
        let paths = MapPaths::new();
        let limits = PoolLimits::default();
        let store = ChunkStoreBuilder::new(
            Arc::clone(&fleet),
            Arc::clone(&shared),
            Arc::clone(&plane),
            Arc::clone(&placement),
            limits.clone(),
            policy.clone(),
            dir.join("spool"),
            NOW,
        )
        .with_chain_key(chain_key)
        .with_paths(paths.clone())
        .build()
        .unwrap();
        Self {
            dir,
            shared,
            fake,
            fleet,
            placement,
            pool,
            policy,
            limits,
            plane,
            chain_key,
            store,
            paths,
            control,
            meter,
            pool_name,
        }
    }

    pub fn builder(&self) -> ChunkStoreBuilder {
        ChunkStoreBuilder::new(
            Arc::clone(&self.fleet),
            Arc::clone(&self.shared),
            Arc::clone(&self.plane),
            Arc::clone(&self.placement),
            self.limits.clone(),
            self.policy.clone(),
            self.dir.join("spool"),
            NOW,
        )
        .with_chain_key(self.chain_key)
        .with_paths(self.paths.clone())
    }

    pub fn spec(&self, name: &str) -> &s3drive_pool::MemberSpec {
        self.pool.member(&member(name)).unwrap()
    }

    pub async fn put_raw(
        &self,
        key: &str,
        data: impl Into<Bytes>,
        condition: WriteCondition,
    ) -> Result<PutOutcome, StorageError> {
        self.store
            .put(
                PutRequest {
                    key: storage_key(key),
                    data: data.into(),
                    condition,
                    checksum: None,
                    content_type: None,
                },
                CancellationToken::new(),
            )
            .await
    }

    pub async fn put_new(&self, key: &str, data: impl Into<Bytes>) -> PutOutcome {
        self.put_raw(key, data, WriteCondition::CreateNew)
            .await
            .unwrap()
    }

    pub async fn get_range(
        &self,
        key: &str,
        range: ByteRange,
    ) -> Result<GetRangeOutcome, StorageError> {
        self.store
            .get_range(
                GetRangeRequest::new(storage_key(key), range),
                CancellationToken::new(),
            )
            .await
    }

    pub async fn get_full(&self, key: &str) -> Result<GetRangeOutcome, StorageError> {
        self.get_range(key, ByteRange::open_ended(0)).await
    }

    pub async fn head_with(
        &self,
        key: &str,
        condition: ReadCondition,
    ) -> Result<ObjectMetadata, StorageError> {
        self.store
            .head(
                HeadRequest {
                    key: storage_key(key),
                    condition,
                },
                CancellationToken::new(),
            )
            .await
    }

    pub async fn head(&self, key: &str) -> Result<ObjectMetadata, StorageError> {
        self.head_with(key, ReadCondition::unconditional()).await
    }

    pub async fn delete_with(
        &self,
        key: &str,
        condition: ReadCondition,
    ) -> Result<(), StorageError> {
        self.store
            .delete(
                DeleteRequest {
                    key: storage_key(key),
                    condition,
                },
                CancellationToken::new(),
            )
            .await
    }

    pub async fn copy_raw(
        &self,
        source: &str,
        destination: &str,
        source_condition: ReadCondition,
        condition: WriteCondition,
    ) -> Result<CopyOutcome, StorageError> {
        self.store
            .copy(
                CopyRequest {
                    source: storage_key(source),
                    destination: storage_key(destination),
                    source_condition,
                    condition,
                },
                CancellationToken::new(),
            )
            .await
    }

    pub async fn list(&self, request: ListRequest) -> Result<ListPageOutcome, StorageError> {
        self.store
            .list_page(request, CancellationToken::new())
            .await
    }

    pub async fn journal_records(&self) -> Vec<JournalRecord> {
        self.plane
            .journal_since(0, CancellationToken::new())
            .await
            .unwrap()
    }

    pub fn file_row(&self, key: &str) -> Option<FileRow> {
        self.shared
            .lock()
            .unwrap()
            .read_with(|conn| file_get(conn, key))
            .unwrap()
    }

    pub fn refs(&self, key: &str, generation: u64) -> Vec<ChunkRefRow> {
        self.shared
            .lock()
            .unwrap()
            .read_with(|conn| refs_of_generation(conn, key, generation))
            .unwrap()
    }

    pub fn sql_count(&self, sql: &str) -> i64 {
        self.shared
            .lock()
            .unwrap()
            .read_with(|conn| {
                conn.query_row(sql, [], |row| row.get(0))
                    .map_err(CatalogError::from)
            })
            .unwrap()
    }

    pub fn member_object_count(&self, name: &str) -> usize {
        self.fake.member(name).object_count()
    }

    /// The physical keys of the data pieces the catalog records on one member.
    pub fn piece_objects(&self, name: &str) -> Vec<String> {
        self.shared
            .lock()
            .unwrap()
            .read_with(|conn| {
                let mut statement = conn.prepare(
                    "SELECT physical_key FROM chunk_pieces WHERE member_id = ?1 ORDER BY physical_key",
                )?;
                let mut rows = statement.query(rusqlite::params![name])?;
                let mut out = Vec::new();
                while let Some(row) = rows.next()? {
                    out.push(row.get::<_, String>(0)?);
                }
                Ok::<_, CatalogError>(out)
            })
            .unwrap()
    }

    /// How many data pieces (raw copies or EC shards) sit on one member.
    pub fn piece_object_count(&self, name: &str) -> usize {
        self.piece_objects(name).len()
    }

    /// The physical key of one chunk's piece on one member.
    pub fn piece_key(&self, chunk_id: &str, name: &str) -> String {
        self.shared
            .lock()
            .unwrap()
            .read_with(|conn| {
                conn.query_row(
                    "SELECT physical_key FROM chunk_pieces WHERE chunk_id = ?1 AND member_id = ?2",
                    rusqlite::params![chunk_id, name],
                    |row| row.get::<_, String>(0),
                )
                .map_err(CatalogError::from)
            })
            .unwrap()
    }

    /// The member holding the primary raw piece of one chunk.
    pub fn primary_member(&self, chunk_id: &str) -> String {
        self.shared
            .lock()
            .unwrap()
            .read_with(|conn| {
                conn.query_row(
                    "SELECT member_id FROM chunk_pieces
                      WHERE chunk_id = ?1 AND piece_index = 0 AND role = 'primary'",
                    rusqlite::params![chunk_id],
                    |row| row.get::<_, String>(0),
                )
                .map_err(CatalogError::from)
            })
            .unwrap()
    }

    pub fn member_requests(&self, name: &str) -> u64 {
        self.fake.member(name).requests()
    }

    pub fn object(&self, name: &str, key: &str) -> Option<Vec<u8>> {
        self.fake
            .member(name)
            .object(key)
            .map(|bytes| bytes.to_vec())
    }

    pub fn control_object(&self, key: &str) -> Option<Vec<u8>> {
        self.fake
            .member(self.control.as_str())
            .object(key)
            .map(|bytes| bytes.to_vec())
    }

    /// Read the control head record of one file key.
    pub async fn control_head(&self, key: &str) -> Option<(s3drive_manifest::HeadRecord, Etag)> {
        self.plane
            .read_head(
                &s3drive_manifest::FileRef::of_key(key),
                CancellationToken::new(),
            )
            .await
            .unwrap()
    }

    /// Drop the fixture's half-open connections: the catalog file is shared,
    /// so this is just a helper for tests that need to reopen the catalog.
    pub fn reopen_catalog(&self) -> PoolCatalog {
        PoolCatalog::open(
            &self.dir.join("catalog.db"),
            PoolMeta::new(&self.pool_name),
            OPENED,
        )
        .unwrap()
    }
}

/// The quoted revision text of an outcome revision.
pub fn revision_etag(revision: &Revision) -> Etag {
    revision.etag.clone().unwrap()
}
