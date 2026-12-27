//! Shared fixture for the chunk hostile tests: a real catalog file, a real
//! `s3drive-fleet::Fleet` over the crate's fake members wrapped in a hostile
//! adapter (lying reads, refusing/rewriting deletes, forged listings), the real
//! placement engine, a real control plane and a `ChunkStore` built by the real
//! builder.

#![allow(clippy::unwrap_used, clippy::expect_used, dead_code)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use s3drive_capacity::PoolLimits;
use s3drive_catalog::pool::control::MacKey;
use s3drive_catalog::pool::{
    CatalogError, ChunkId as CatalogChunkId, ChunkRefRow, FileRow, PieceRow, PoolCatalog, PoolMeta,
    chunk_get, file_get, pieces_of_chunk, refs_of_generation,
};
use s3drive_chunk::{ChunkPolicy, ChunkStore, ChunkStoreBuilder};
use s3drive_core::{
    ByteRange, Checksum, CompletedPart, Etag, ObjectKey, ObjectMetadata, PartNumber, ReadCondition,
    Revision, UploadId, WriteCondition,
};
use s3drive_fault_tests::fleet::{FakeMember, Fleet as FakeFleet, MemberProfile};
use s3drive_fleet::Fleet;
use s3drive_pool::{
    ConditionalWriteSupport as PoolConditionalWriteSupport, Endpoint, FailureDomain, HostPolicy,
    MemberId, MemberSet, MetadataPolicy, PiecePlacement, Pool, PoolId, ProviderKind,
};
use s3drive_storage::{
    AbortMultipartRequest, BoxFuture, Capabilities, CompleteMultipartOutcome,
    CompleteMultipartRequest, ConditionalWriteSupport, CopyOutcome, CopyRequest,
    CreateMultipartOutcome, CreateMultipartRequest, DeleteRequest, GetRangeOutcome,
    GetRangeRequest, HeadRequest, ListPageOutcome, ListPartsOutcome, ListPartsRequest, ListRequest,
    ListUploadsOutcome, ListUploadsRequest, ObjectStore, PutOutcome, PutRequest, StorageError,
    UploadPartOutcome, UploadPartRequest,
};
use s3drive_testkit::TestDir;
use s3drive_transaction::ChunkControlPlane;
use tokio_util::sync::CancellationToken;

pub const OPENED: u64 = 1_700_000_000_000;
pub const NOW: u64 = 1_700_000_001_000;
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

pub fn content(seed: u8, len: usize) -> Vec<u8> {
    let mut bytes = vec![0_u8; len];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = seed.wrapping_add((index % 251) as u8);
    }
    bytes
}

pub fn small_policy() -> ChunkPolicy {
    ChunkPolicy {
        chunk_size: CHUNK_SIZE,
        block_cache_bytes: 8 << 20,
        ..ChunkPolicy::default()
    }
}

pub fn policy_with(protection: s3drive_manifest::Protection, dedup: bool) -> ChunkPolicy {
    ChunkPolicy {
        chunk_size: CHUNK_SIZE,
        protection,
        dedup,
        block_cache_bytes: 8 << 20,
        ..ChunkPolicy::default()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadMode {
    Pass,
    /// Returns the right length with every byte flipped.
    WrongBytesSameLength,
    /// Drops the last byte of the body.
    ShortBody,
    /// Appends one byte to the body.
    LongBody,
    /// Reports a total size one byte larger than the object.
    WrongTotalBig,
    /// Reports a total size of zero.
    WrongTotalZero,
    /// Answers 404 like an offline member.
    NotFound,
    /// Answers as unreachable.
    Unavailable,
    /// Answers a 302-shaped provider error carrying a Location.
    Redirect,
    /// Answers a provider Content-Range lie.
    RangeHeaderMismatch,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteMode {
    Pass,
    Unavailable,
    Redirect,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeleteMode {
    Pass,
    /// Refuses the guarded delete with 412 and touches nothing.
    Changed,
    /// Answers 404 and touches nothing.
    NotFound,
    Unavailable,
    Redirect,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeadMode {
    Pass,
    StripLastModified,
    StripEtag,
    Unavailable,
    Redirect,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ListMode {
    Pass,
    /// Always says truncated and hands back the same token forever.
    RepeatToken,
    /// Always says truncated and mints a fresh token forever.
    FreshTokens,
    Unavailable,
}

#[derive(Debug, Clone, Copy)]
pub struct HostileConfig {
    pub read: ReadMode,
    pub write: WriteMode,
    pub delete: DeleteMode,
    pub head: HeadMode,
    pub list: ListMode,
    pub delay_ms: u64,
}

impl Default for HostileConfig {
    fn default() -> Self {
        Self {
            read: ReadMode::Pass,
            write: WriteMode::Pass,
            delete: DeleteMode::Pass,
            head: HeadMode::Pass,
            list: ListMode::Pass,
            delay_ms: 0,
        }
    }
}

#[derive(Debug, Clone)]
pub struct CallLog {
    pub method: &'static str,
    pub key: String,
    pub condition: Option<String>,
}

/// One member adapter with deterministic lies layered over the fake bucket.
pub struct HostileStore {
    inner: Arc<FakeMember>,
    cfg: Mutex<HostileConfig>,
    log: Mutex<Vec<CallLog>>,
    fresh: AtomicU64,
    get_ranges: AtomicU64,
    puts: AtomicU64,
    heads: AtomicU64,
    deletes: AtomicU64,
    lists: AtomicU64,
}

impl HostileStore {
    fn new(inner: Arc<FakeMember>) -> Self {
        Self {
            inner,
            cfg: Mutex::new(HostileConfig::default()),
            log: Mutex::new(Vec::new()),
            fresh: AtomicU64::new(0),
            get_ranges: AtomicU64::new(0),
            puts: AtomicU64::new(0),
            heads: AtomicU64::new(0),
            deletes: AtomicU64::new(0),
            lists: AtomicU64::new(0),
        }
    }

    pub fn inner(&self) -> &Arc<FakeMember> {
        &self.inner
    }

    pub fn set_read(&self, mode: ReadMode) {
        self.cfg.lock().unwrap().read = mode;
    }

    pub fn set_write(&self, mode: WriteMode) {
        self.cfg.lock().unwrap().write = mode;
    }

    pub fn set_delete(&self, mode: DeleteMode) {
        self.cfg.lock().unwrap().delete = mode;
    }

    pub fn set_head(&self, mode: HeadMode) {
        self.cfg.lock().unwrap().head = mode;
    }

    pub fn set_list(&self, mode: ListMode) {
        self.cfg.lock().unwrap().list = mode;
    }

    pub fn set_delay_ms(&self, ms: u64) {
        self.cfg.lock().unwrap().delay_ms = ms;
    }

    pub fn reset_modes(&self) {
        let mut cfg = self.cfg.lock().unwrap();
        *cfg = HostileConfig {
            delay_ms: cfg.delay_ms,
            ..HostileConfig::default()
        };
    }

    pub fn get_range_calls(&self) -> u64 {
        self.get_ranges.load(Ordering::SeqCst)
    }

    pub fn put_calls(&self) -> u64 {
        self.puts.load(Ordering::SeqCst)
    }

    pub fn head_calls(&self) -> u64 {
        self.heads.load(Ordering::SeqCst)
    }

    pub fn delete_calls(&self) -> u64 {
        self.deletes.load(Ordering::SeqCst)
    }

    pub fn list_calls(&self) -> u64 {
        self.lists.load(Ordering::SeqCst)
    }

    pub fn logs(&self) -> Vec<CallLog> {
        self.log.lock().unwrap().clone()
    }

    pub fn delete_logs(&self) -> Vec<CallLog> {
        self.log
            .lock()
            .unwrap()
            .iter()
            .filter(|entry| entry.method == "delete")
            .cloned()
            .collect()
    }

    fn config(&self) -> HostileConfig {
        *self.cfg.lock().unwrap()
    }

    fn log(&self, method: &'static str, key: &ObjectKey, condition: Option<String>) {
        self.log.lock().unwrap().push(CallLog {
            method,
            key: key.as_str().to_owned(),
            condition,
        });
    }

    async fn pause(&self, cfg: HostileConfig) {
        if cfg.delay_ms > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(cfg.delay_ms)).await;
        }
    }
}

impl ObjectStore for HostileStore {
    fn capabilities(&self) -> &Capabilities {
        self.inner.capabilities()
    }

    fn conditional_delete(&self) -> ConditionalWriteSupport {
        self.inner.conditional_delete()
    }

    fn get_range<'a>(
        &'a self,
        request: GetRangeRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<GetRangeOutcome, StorageError>> {
        Box::pin(async move {
            self.get_ranges.fetch_add(1, Ordering::SeqCst);
            self.log(
                "get_range",
                &request.key,
                Some(request.range.to_header_value()),
            );
            let cfg = self.config();
            self.pause(cfg).await;
            let key = request.key.clone();
            let unavailable = || StorageError::Unavailable {
                member: self.inner.id().to_owned(),
                reason: "hostile member is lying".to_owned(),
            };
            match cfg.read {
                ReadMode::Pass => self.inner.get_range(request, cancel).await,
                ReadMode::NotFound => Err(StorageError::NotFound { key }),
                ReadMode::Unavailable => Err(unavailable()),
                ReadMode::Redirect => Err(StorageError::Provider {
                    code: Some("Redirect".to_owned()),
                    message: "302 PermanentRedirect; Location: https://evil.invalid/moved"
                        .to_owned(),
                }),
                ReadMode::RangeHeaderMismatch => Err(StorageError::Provider {
                    code: Some("RangeHeaderMismatch".to_owned()),
                    message: "provider content-range claims a span the body does not carry"
                        .to_owned(),
                }),
                mode => {
                    let mut outcome = self.inner.get_range(request, cancel).await?;
                    match mode {
                        ReadMode::WrongBytesSameLength => {
                            let mut bytes = outcome.data.to_vec();
                            for byte in &mut bytes {
                                *byte ^= 0x5a;
                            }
                            outcome.data = Bytes::from(bytes);
                        }
                        ReadMode::ShortBody => {
                            if !outcome.data.is_empty() {
                                let keep = outcome.data.len() - 1;
                                outcome.data = outcome.data.slice(0..keep);
                            }
                        }
                        ReadMode::LongBody => {
                            let mut bytes = outcome.data.to_vec();
                            bytes.push(0xa5);
                            outcome.data = Bytes::from(bytes);
                        }
                        ReadMode::WrongTotalBig => {
                            outcome.total_size = Some(outcome.total_size.unwrap_or(0) + 1);
                        }
                        ReadMode::WrongTotalZero => {
                            outcome.total_size = Some(0);
                        }
                        _ => unreachable!("handled above"),
                    }
                    Ok(outcome)
                }
            }
        })
    }

    fn put<'a>(
        &'a self,
        request: PutRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<PutOutcome, StorageError>> {
        Box::pin(async move {
            self.puts.fetch_add(1, Ordering::SeqCst);
            let condition_text = format!("{:?}", request.condition);
            self.log("put", &request.key, Some(condition_text));
            let cfg = self.config();
            self.pause(cfg).await;
            match cfg.write {
                WriteMode::Pass => self.inner.put(request, cancel).await,
                WriteMode::Unavailable => Err(StorageError::Unavailable {
                    member: self.inner.id().to_owned(),
                    reason: "hostile member refuses writes".to_owned(),
                }),
                WriteMode::Redirect => Err(StorageError::Provider {
                    code: Some("Redirect".to_owned()),
                    message: "307 TemporaryRedirect to another host".to_owned(),
                }),
            }
        })
    }

    fn head<'a>(
        &'a self,
        request: HeadRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ObjectMetadata, StorageError>> {
        Box::pin(async move {
            self.heads.fetch_add(1, Ordering::SeqCst);
            self.log("head", &request.key, None);
            let cfg = self.config();
            self.pause(cfg).await;
            match cfg.head {
                HeadMode::Pass => self.inner.head(request, cancel).await,
                HeadMode::StripLastModified => {
                    let mut meta = self.inner.head(request, cancel).await?;
                    meta.last_modified = None;
                    Ok(meta)
                }
                HeadMode::StripEtag => {
                    let mut meta = self.inner.head(request, cancel).await?;
                    meta.revision = Revision::default();
                    Ok(meta)
                }
                HeadMode::Unavailable => Err(StorageError::Unavailable {
                    member: self.inner.id().to_owned(),
                    reason: "head is down".to_owned(),
                }),
                HeadMode::Redirect => Err(StorageError::Provider {
                    code: Some("Redirect".to_owned()),
                    message: "301 MovedPermanently".to_owned(),
                }),
            }
        })
    }

    fn list_page<'a>(
        &'a self,
        request: ListRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPageOutcome, StorageError>> {
        Box::pin(async move {
            self.lists.fetch_add(1, Ordering::SeqCst);
            self.log(
                "list_page",
                &storage_key("(prefix)"),
                Some(request.prefix.clone()),
            );
            let cfg = self.config();
            self.pause(cfg).await;
            match cfg.list {
                ListMode::Pass => self.inner.list_page(request, cancel).await,
                ListMode::Unavailable => Err(StorageError::Unavailable {
                    member: self.inner.id().to_owned(),
                    reason: "listing is down".to_owned(),
                }),
                ListMode::RepeatToken => Ok(ListPageOutcome {
                    entries: Vec::new(),
                    common_prefixes: Vec::new(),
                    is_truncated: true,
                    next_continuation_token: Some("repeating-token".to_owned()),
                }),
                ListMode::FreshTokens => {
                    let n = self.fresh.fetch_add(1, Ordering::SeqCst);
                    Ok(ListPageOutcome {
                        entries: Vec::new(),
                        common_prefixes: Vec::new(),
                        is_truncated: true,
                        next_continuation_token: Some(format!("fresh-token-{n}")),
                    })
                }
            }
        })
    }

    fn delete<'a>(
        &'a self,
        request: DeleteRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            self.deletes.fetch_add(1, Ordering::SeqCst);
            let condition_text = request
                .condition
                .if_match
                .as_ref()
                .map(|etag| etag.as_str().to_owned());
            self.log("delete", &request.key, condition_text);
            let cfg = self.config();
            self.pause(cfg).await;
            let key = request.key.clone();
            match cfg.delete {
                DeleteMode::Pass => self.inner.delete(request, cancel).await,
                DeleteMode::Changed => Err(StorageError::PreconditionFailed),
                DeleteMode::NotFound => Err(StorageError::NotFound { key }),
                DeleteMode::Unavailable => Err(StorageError::Unavailable {
                    member: self.inner.id().to_owned(),
                    reason: "delete is down".to_owned(),
                }),
                DeleteMode::Redirect => Err(StorageError::Provider {
                    code: Some("Redirect".to_owned()),
                    message: "308 PermanentRedirect".to_owned(),
                }),
            }
        })
    }

    fn copy<'a>(
        &'a self,
        request: CopyRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CopyOutcome, StorageError>> {
        Box::pin(async move { self.inner.copy(request, cancel).await })
    }

    fn create_multipart<'a>(
        &'a self,
        request: CreateMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CreateMultipartOutcome, StorageError>> {
        Box::pin(async move { self.inner.create_multipart(request, cancel).await })
    }

    fn upload_part<'a>(
        &'a self,
        request: UploadPartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<UploadPartOutcome, StorageError>> {
        Box::pin(async move { self.inner.upload_part(request, cancel).await })
    }

    fn complete_multipart<'a>(
        &'a self,
        request: CompleteMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CompleteMultipartOutcome, StorageError>> {
        Box::pin(async move { self.inner.complete_multipart(request, cancel).await })
    }

    fn abort_multipart<'a>(
        &'a self,
        request: AbortMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move { self.inner.abort_multipart(request, cancel).await })
    }

    fn list_parts<'a>(
        &'a self,
        request: ListPartsRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPartsOutcome, StorageError>> {
        Box::pin(async move { self.inner.list_parts(request, cancel).await })
    }

    fn list_uploads<'a>(
        &'a self,
        request: ListUploadsRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListUploadsOutcome, StorageError>> {
        Box::pin(async move { self.inner.list_uploads(request, cancel).await })
    }
}

pub struct MemberPlan {
    pub name: String,
    pub domain: String,
    pub limit: u64,
    pub conditional_delete: bool,
}

impl MemberPlan {
    pub fn new(name: &str, domain: &str) -> Self {
        Self {
            name: name.to_owned(),
            domain: domain.to_owned(),
            limit: LIMIT,
            conditional_delete: true,
        }
    }

    pub fn conditional_delete(mut self, supported: bool) -> Self {
        self.conditional_delete = supported;
        self
    }
}

/// Real catalog + real fleet (hostile wrappers) + real placement + real control
/// plane + real `ChunkStore`.
pub struct Fixture {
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
    pub control: MemberId,
    pub pool_name: String,
    pub hostile: HashMap<String, Arc<HostileStore>>,
    /// Declared last so the temp directory drops after the catalog handle.
    pub dir: TestDir,
}

impl Fixture {
    pub fn new(tag: &str, members: &[(&str, &str)]) -> Self {
        let plans: Vec<MemberPlan> = members
            .iter()
            .map(|(name, dom)| MemberPlan::new(name, dom))
            .collect();
        Self::assemble(tag, plans, small_policy(), CHAIN_KEY)
    }

    pub fn with_policy(tag: &str, members: &[(&str, &str)], policy: ChunkPolicy) -> Self {
        let plans: Vec<MemberPlan> = members
            .iter()
            .map(|(name, dom)| MemberPlan::new(name, dom))
            .collect();
        Self::assemble(tag, plans, policy, CHAIN_KEY)
    }

    pub fn with_plans(
        tag: &str,
        plans: Vec<MemberPlan>,
        policy: ChunkPolicy,
        chain_key: [u8; 32],
    ) -> Self {
        Self::assemble(tag, plans, policy, chain_key)
    }

    fn assemble(
        tag: &str,
        plans: Vec<MemberPlan>,
        policy: ChunkPolicy,
        chain_key: [u8; 32],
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
            // hostile tests inspect fake-bucket keys directly; member prefixes
            // are covered by the storage/fleet/cli tests
            spec.prefix = String::new();
            spec.failure_domain = Some(domain(&plan.domain));
            spec.conditional_writes = PoolConditionalWriteSupport::Confirmed;
            spec.capacity_limit = Some(plan.limit);
            spec.validate().unwrap();
            specs.push(spec);
        }
        let control = specs[0].id.clone();
        let set = MemberSet::new(specs.clone()).unwrap();
        let pool_id = PoolId::new("test-pool").unwrap();
        let metadata = MetadataPolicy::new(control.clone());
        let pool = Pool::new(pool_id, set, metadata).unwrap();

        let dir = TestDir::new(tag);
        let mut catalog =
            PoolCatalog::open(&dir.join("catalog.db"), PoolMeta::new("test-pool"), OPENED).unwrap();
        catalog.sync_members(&pool.members, OPENED).unwrap();
        let catalog_epoch = catalog.epoch().to_owned();
        let shared = Arc::new(Mutex::new(catalog));

        let profiles: Vec<MemberProfile> = plans
            .iter()
            .map(|plan| {
                MemberProfile::new(&plan.name)
                    .domain(&plan.domain)
                    .conditional_writes(true)
                    .conditional_delete(plan.conditional_delete)
                    .multipart(true)
                    .copy(false)
            })
            .collect();
        let fake = FakeFleet::builder(7).extend(profiles).build();

        let mut builder = Fleet::builder(pool.clone(), control.clone());
        let mut hostile = HashMap::new();
        for spec in &specs {
            let inner = fake.handle(spec.id.as_str());
            let wrapped = Arc::new(HostileStore::new(inner));
            hostile.insert(spec.id.as_str().to_owned(), Arc::clone(&wrapped));
            let store: Arc<dyn ObjectStore> = wrapped;
            builder = builder.member(spec.clone(), store);
        }
        let fleet = Arc::new(builder.build().unwrap());
        let placement: Arc<dyn PiecePlacement> =
            Arc::new(s3drive_placement::PlacementEngine::new(pool.placement.clone()).unwrap());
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
        .build()
        .unwrap();
        Self {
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
            control,
            pool_name: "test-pool".to_owned(),
            hostile,
            dir,
        }
    }

    pub fn hostile(&self, name: &str) -> &Arc<HostileStore> {
        self.hostile.get(name).expect("hostile member handle")
    }

    pub fn set_read(&self, name: &str, mode: ReadMode) {
        self.hostile(name).set_read(mode);
    }

    pub fn set_delete(&self, name: &str, mode: DeleteMode) {
        self.hostile(name).set_delete(mode);
    }

    pub fn set_head(&self, name: &str, mode: HeadMode) {
        self.hostile(name).set_head(mode);
    }

    pub fn set_list(&self, name: &str, mode: ListMode) {
        self.hostile(name).set_list(mode);
    }

    pub fn set_write(&self, name: &str, mode: WriteMode) {
        self.hostile(name).set_write(mode);
    }

    pub fn reset_modes(&self, name: &str) {
        self.hostile(name).reset_modes();
    }

    pub async fn put(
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
        self.put(key, data, WriteCondition::CreateNew)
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

    pub async fn head(&self, key: &str) -> Result<ObjectMetadata, StorageError> {
        self.store
            .head(HeadRequest::new(storage_key(key)), CancellationToken::new())
            .await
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

    pub async fn list(&self, request: ListRequest) -> Result<ListPageOutcome, StorageError> {
        self.store
            .list_page(request, CancellationToken::new())
            .await
    }

    pub async fn copy(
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

    pub async fn create_multipart(&self, key: &str) -> Result<UploadId, StorageError> {
        self.store
            .create_multipart(
                CreateMultipartRequest::new(storage_key(key)),
                CancellationToken::new(),
            )
            .await
            .map(|outcome| outcome.upload_id)
    }

    pub async fn upload_part(
        &self,
        key: &str,
        upload_id: &UploadId,
        part_number: u32,
        data: impl Into<Bytes>,
        checksum: Option<Checksum>,
    ) -> Result<UploadPartOutcome, StorageError> {
        let mut request = UploadPartRequest::new(
            storage_key(key),
            upload_id.clone(),
            PartNumber::new(part_number).unwrap(),
            data.into(),
        );
        request.checksum = checksum;
        self.store
            .upload_part(request, CancellationToken::new())
            .await
    }

    pub async fn complete_multipart(
        &self,
        key: &str,
        upload_id: &UploadId,
        parts: Vec<CompletedPart>,
        condition: WriteCondition,
        checksum: Option<Checksum>,
    ) -> Result<CompleteMultipartOutcome, StorageError> {
        let mut request = CompleteMultipartRequest::new(storage_key(key), upload_id.clone(), parts);
        request.condition = condition;
        request.checksum = checksum;
        self.store
            .complete_multipart(request, CancellationToken::new())
            .await
    }

    pub async fn abort_multipart(
        &self,
        key: &str,
        upload_id: &UploadId,
    ) -> Result<(), StorageError> {
        self.store
            .abort_multipart(
                AbortMultipartRequest {
                    key: storage_key(key),
                    upload_id: upload_id.clone(),
                },
                CancellationToken::new(),
            )
            .await
    }

    pub async fn list_parts(
        &self,
        key: &str,
        upload_id: &UploadId,
    ) -> Result<ListPartsOutcome, StorageError> {
        let request = ListPartsRequest::new(storage_key(key), upload_id.clone());
        self.store
            .list_parts(request, CancellationToken::new())
            .await
    }

    pub async fn list_uploads(
        &self,
        prefix: Option<&str>,
    ) -> Result<ListUploadsOutcome, StorageError> {
        let mut request = ListUploadsRequest::new();
        request.prefix = prefix.map(str::to_owned);
        self.list_uploads_with(request).await
    }

    pub async fn list_uploads_with(
        &self,
        request: ListUploadsRequest,
    ) -> Result<ListUploadsOutcome, StorageError> {
        self.store
            .list_uploads(request, CancellationToken::new())
            .await
    }

    pub async fn close(&self, now_ms: u64) -> Result<(), s3drive_chunk::ChunkError> {
        self.store.close(now_ms, CancellationToken::new()).await
    }

    pub fn file_row(&self, key: &str) -> Option<FileRow> {
        self.shared
            .lock()
            .unwrap()
            .read_with(|conn| file_get(conn, key))
            .unwrap()
    }

    pub fn refs(&self, key: &str) -> Vec<ChunkRefRow> {
        let row = self.file_row(key).expect("file row");
        self.shared
            .lock()
            .unwrap()
            .read_with(|conn| refs_of_generation(conn, key, row.generation))
            .unwrap()
    }

    pub fn chunk_row(&self, chunk_id: &str) -> Option<s3drive_catalog::pool::ChunkRow> {
        let id = CatalogChunkId::parse(chunk_id).unwrap();
        self.shared
            .lock()
            .unwrap()
            .read_with(|conn| chunk_get(conn, &id))
            .unwrap()
    }

    pub fn try_piece_rows(&self, chunk_id: &str) -> Result<Vec<PieceRow>, CatalogError> {
        let id = CatalogChunkId::parse(chunk_id).unwrap();
        self.shared
            .lock()
            .unwrap()
            .read_with(|conn| pieces_of_chunk(conn, &id))
    }

    pub fn piece_rows(&self, chunk_id: &str) -> Vec<PieceRow> {
        self.try_piece_rows(chunk_id).unwrap()
    }

    pub fn sql_exec(&self, sql: &str) {
        self.shared
            .lock()
            .unwrap()
            .write_immediate(|tx| -> Result<(), CatalogError> {
                tx.execute(sql, []).map(|_| ()).map_err(CatalogError::from)
            })
            .unwrap();
    }

    pub fn sql_exec_rows(&self, sql: &str) -> usize {
        self.shared
            .lock()
            .unwrap()
            .write_immediate(|tx| -> Result<usize, CatalogError> {
                tx.execute(sql, []).map_err(CatalogError::from)
            })
            .unwrap()
    }

    pub fn sql_string(&self, sql: &str) -> Option<String> {
        self.shared
            .lock()
            .unwrap()
            .read_with(|conn| {
                use rusqlite::OptionalExtension;
                conn.query_row(sql, [], |row| row.get::<_, Option<String>>(0))
                    .optional()
                    .map(|value| value.flatten())
                    .map_err(CatalogError::from)
            })
            .unwrap()
    }

    pub fn sql_i64(&self, sql: &str) -> i64 {
        self.shared
            .lock()
            .unwrap()
            .read_with(|conn| {
                conn.query_row(sql, [], |row| row.get::<_, i64>(0))
                    .map_err(CatalogError::from)
            })
            .unwrap()
    }

    pub fn sql_strings(&self, sql: &str) -> Vec<String> {
        self.shared
            .lock()
            .unwrap()
            .read_with(|conn| -> Result<Vec<String>, CatalogError> {
                let mut statement = conn.prepare(sql)?;
                let mut rows = statement.query([])?;
                let mut out = Vec::new();
                while let Some(row) = rows.next()? {
                    out.push(row.get::<_, String>(0)?);
                }
                Ok(out)
            })
            .unwrap()
    }

    pub fn control_object(&self, key: &str) -> Option<Vec<u8>> {
        self.fake
            .member(self.control.as_str())
            .object(key)
            .map(|bytes| bytes.to_vec())
    }

    pub fn control_put(&self, key: &str, bytes: &[u8]) -> String {
        self.fake
            .member(self.control.as_str())
            .put_external(key, bytes)
    }

    pub async fn control_delete(&self, key: &str) {
        let store = self.fake.handle(self.control.as_str());
        let request = DeleteRequest::new(storage_key(key));
        let _ = ObjectStore::delete(&*store, request, CancellationToken::new()).await;
    }

    pub fn member_object(&self, member_name: &str, key: &str) -> Option<Vec<u8>> {
        self.fake
            .member(member_name)
            .object(key)
            .map(|bytes| bytes.to_vec())
    }
}

pub fn revision_etag(revision: &Revision) -> Etag {
    revision.etag.clone().expect("outcome revision etag")
}

/// A signed catalog snapshot envelope for a forged body, using the fixture's
/// chain key so the test can exercise semantic validation after the MAC.
pub fn forge_snapshot_envelope(epoch: &str, seq: u64, body: &str, chain_key: &[u8; 32]) -> Vec<u8> {
    use sha2::{Digest as _, Sha256};
    let sha: [u8; 32] = Sha256::digest(body.as_bytes()).into();
    let hex: String = sha.iter().map(|byte| format!("{byte:02x}")).collect();
    let key = MacKey::new(*chain_key);
    let mac = key.mac(&[
        b"s3drive chunk catalog snapshot v1",
        epoch.as_bytes(),
        &seq.to_be_bytes(),
        hex.as_bytes(),
    ]);
    format!(
        "{{\"format\":1,\"epoch\":\"{epoch}\",\"seq\":{seq},\"sha256\":\"{hex}\",\"mac\":\"{mac}\",\"body\":{body}}}"
    )
    .into_bytes()
}

pub fn json_edit(text: &str, from: &str, to: &str) -> String {
    let mutated = text.replace(from, to);
    assert_ne!(mutated, text, "replacement {from:?} did not apply");
    mutated
}
