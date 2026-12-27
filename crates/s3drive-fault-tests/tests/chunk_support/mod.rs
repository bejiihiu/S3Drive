//! Chunk crash/soak harness: the real catalog file, the real fleet, control
//! plane, chunk store and GC over fake members, plus a wire-level fault gate
//! in front of every member and a `crash()` that drops every connection and
//! reopens the catalog, fleet and store over the same files.
//!
//! What is real here:
//!
//! * `PoolCatalog` on a `TestDir` (reopened from the same `catalog.db` after a
//!   crash);
//! * `ChunkControlPlane` pinned to the control member, going through the same
//!   `ProbeStore` the rest of the fleet uses;
//! * `s3drive_fleet::Fleet`, `PlacementEngine`, `ChunkStore`, `PieceWriter`,
//!   `PieceReader` and `s3drive_gc` (mark/sweep/orphans);
//! * the fake members from this crate's `fleet` module (in-memory buckets that
//!   honour conditional writes and survive a crash, because a bucket is a
//!   remote thing, not a process).
//!
//! What is fake: only the network between the engine and a member. Each member
//! is wrapped in a [`ProbeStore`] that can refuse a call before it runs, let
//! the call land and then answer an error (a lost answer), or hang before or
//! after the call so the caller's future can be dropped mid-flight -- which is
//! how a process death is simulated without killing the test process.
//!
//! `crash()` is the process-death half: dropping the store, plane, fleet and
//! catalog connection and reopening them from disk. The fake members keep
//! their objects (and their `put_external` edits); the spool directory and the
//! catalog file stay where they were.

#![allow(clippy::unwrap_used, clippy::expect_used, dead_code)]

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rusqlite::OptionalExtension as _;

use bytes::Bytes;
use s3drive_capacity::PoolLimits;
use s3drive_catalog::pool::control::MacKey;
use s3drive_catalog::pool::model::{
    Checksum as CatalogChecksum, ChunkEncoding as CatalogEncoding, ChunkId as CatalogChunkId,
    FileState, PieceState, UploadState,
};
use s3drive_catalog::pool::{
    CatalogError, PoolCatalog, PoolMeta, chunk_get, file_get, pieces_of_chunk, refs_of_generation,
};
use s3drive_chunk::{ChunkPolicy, ChunkStore, ChunkStoreBuilder, LogicalPathResolver};
use s3drive_core::{
    ByteRange, ChecksumAlgorithm, Etag, ObjectKey, ReadCondition, Revision, WriteCondition,
};
use s3drive_fault_tests::fleet::{
    FakeMember, Fleet as FakeFleet, MemberProfile, Method as WireMethod,
};
use s3drive_fleet::Fleet;
use s3drive_gc::{GcCtx, GcLimits, GcPlan, GcReport};
use s3drive_manifest::FileRef;
use s3drive_pool::{
    ConditionalWriteSupport as PoolConditional, Endpoint, FailureDomain, HostPolicy, MemberId,
    MemberSet, MetadataPolicy, PiecePlacement, Pool, PoolId, ProviderKind,
};
use s3drive_storage::{
    AbortMultipartRequest, BoxFuture, Capabilities, CompleteMultipartOutcome,
    CompleteMultipartRequest, ConditionalWriteSupport, CopyOutcome, CopyRequest,
    CreateMultipartOutcome, CreateMultipartRequest, DeleteRequest, GetRangeOutcome,
    GetRangeRequest, HeadRequest, ListPageOutcome, ListPartsOutcome, ListPartsRequest, ListRequest,
    ListUploadsOutcome, ListUploadsRequest, ObjectMetadata, ObjectStore, PutOutcome, PutRequest,
    StorageError, UploadPartOutcome, UploadPartRequest,
};
use s3drive_testkit::TestDir;
use s3drive_transaction::{ChunkControlPlane, RecoveryReport};
use tokio_util::sync::CancellationToken;

/// The smallest accepted chunk profile (4 MiB). Tests that want several chunks
/// write a few bytes past 4 MiB, which is still cheap on the in-memory fake.
pub const CHUNK_SIZE: u64 = 4 << 20;
pub const MIB: usize = 1 << 20;
pub const CHAIN_KEY: [u8; 32] = [0x42; 32];
pub const LIMIT: u64 = 1 << 30;
pub const OPENED: u64 = 1_000;

pub fn token() -> CancellationToken {
    CancellationToken::new()
}

/// The host clock in ms: the store stamps catalog rows with it, so tests build
/// their recovery windows from this rather than a fixed constant.
pub fn now_real_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(0))
}

/// Deterministic bytes; seed picks the pattern so two contents differ even at
/// the same length.
pub fn content(seed: u8, len: usize) -> Vec<u8> {
    let mut bytes = vec![0_u8; len];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = seed.wrapping_add((index % 251) as u8);
    }
    bytes
}

/// A small chunk profile (4 MiB chunks) with room for the block cache.
pub fn chunk_policy() -> ChunkPolicy {
    ChunkPolicy {
        chunk_size: CHUNK_SIZE,
        block_cache_bytes: 8 << 20,
        ..ChunkPolicy::default()
    }
}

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

/// The catalog spelling of a sha256 piece checksum.
pub fn catalog_checksum(data: &[u8]) -> CatalogChecksum {
    use sha2::Digest as _;
    let digest: [u8; 32] = sha2::Sha256::digest(data).into();
    let wire = s3drive_core::Checksum::from_digest(ChecksumAlgorithm::Sha256, &digest).unwrap();
    CatalogChecksum::from_core(&wire)
}

/// The physical key of a raw chunk piece (`s3drive/chunks/r/<id[..2]>/<id>`).
pub fn raw_piece_key(chunk_hex: &str) -> String {
    format!("s3drive/chunks/r/{}/{chunk_hex}", &chunk_hex[..2])
}

/// The spool directory name of an upload id: `chk1:<uuid>` -> `chk1_<32 hex>`
/// (no colon, no hyphens).
pub fn upload_dir_name(upload_id: &str) -> String {
    let raw = upload_id.strip_prefix("chk1:").unwrap_or(upload_id);
    let hex: String = raw.chars().filter(char::is_ascii_hexdigit).collect();
    format!("chk1_{hex}")
}

/// The physical key of one EC shard (`s3drive/chunks/e/<id[..2]>/<id>/<shard>`).
pub fn ec_piece_key(chunk_hex: &str, shard: u8) -> String {
    format!("s3drive/chunks/e/{}/{chunk_hex}/{shard}", &chunk_hex[..2])
}

// ---------------------------------------------------------------------------
// wire faults
// ---------------------------------------------------------------------------

/// The storage error a refused/lost call answers with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Wire {
    /// The member did not answer (`StorageError::Unavailable`).
    Unavailable,
    /// A conditional write/delete lost its condition (`PreconditionFailed`).
    PreconditionFailed,
    /// A provider 500 (`StorageError::Provider`).
    ServerError,
    /// A definite refusal that wrote nothing (`InvalidRequest`).
    InvalidRequest,
}

impl Wire {
    fn error(self, member: &str, what: &str) -> StorageError {
        match self {
            Self::Unavailable => StorageError::Unavailable {
                member: member.to_owned(),
                reason: format!("{what} did not answer"),
            },
            Self::PreconditionFailed => StorageError::PreconditionFailed,
            Self::ServerError => StorageError::Provider {
                code: Some("500".to_owned()),
                message: format!("member {member} failed {what} with 500"),
            },
            Self::InvalidRequest => {
                StorageError::InvalidRequest(format!("member {member} refused {what}"))
            }
        }
    }
}

/// What the gate does when a rule fires.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Effect {
    /// Refuse without calling the member: nothing is written.
    Before(Wire),
    /// Call the member and then answer this error instead of its answer: the
    /// object is there, the caller sees the failure (lost answer).
    After(Wire),
    /// Never answer and write nothing; the test drops the caller's future.
    HangBefore,
    /// Call the member (the write lands), then never answer; the test drops
    /// the caller's future.
    HangAfter,
}

#[derive(Debug, Clone)]
struct Rule {
    method: Option<WireMethod>,
    key_contains: Option<String>,
    skip: usize,
    effect: Effect,
    fired: bool,
}

/// One programmable fault on the wire in front of a member.
pub struct ProbeStore {
    member: Arc<FakeMember>,
    name: String,
    rules: Mutex<Vec<Rule>>,
    hub: Arc<FaultHub>,
}

/// Rules that fire across every member of the fleet in call order (a rule
/// "the second piece put anywhere lands and then hangs" cannot be attached to
/// one member when the placement picks the member by a hash).
#[derive(Default)]
pub struct FaultHub {
    rules: Mutex<Vec<Rule>>,
}

impl FaultHub {
    fn arm(
        &self,
        method: Option<WireMethod>,
        key_contains: Option<&str>,
        skip: usize,
        effect: Effect,
    ) {
        self.rules.lock().unwrap().push(Rule {
            method,
            key_contains: key_contains.map(str::to_owned),
            skip,
            effect,
            fired: false,
        });
    }

    pub fn clear(&self) {
        self.rules.lock().unwrap().clear();
    }

    pub fn pending(&self) -> usize {
        self.rules
            .lock()
            .unwrap()
            .iter()
            .filter(|rule| !rule.fired)
            .count()
    }
}

fn take_rule(rules: &mut [Rule], method: WireMethod, key: Option<&str>) -> Option<Effect> {
    let position = rules.iter().position(|rule| {
        !rule.fired
            && rule.method.is_none_or(|wanted| wanted == method)
            && rule
                .key_contains
                .as_deref()
                .is_none_or(|needle| key.is_some_and(|k| k.contains(needle)))
    });
    let index = position?;
    if rules[index].skip > 0 {
        rules[index].skip -= 1;
        return None;
    }
    rules[index].fired = true;
    Some(rules[index].effect)
}

impl ProbeStore {
    fn new(member: Arc<FakeMember>, name: &str, hub: Arc<FaultHub>) -> Self {
        Self {
            member,
            name: name.to_owned(),
            rules: Mutex::new(Vec::new()),
            hub,
        }
    }

    pub fn member(&self) -> &FakeMember {
        &self.member
    }

    /// Arm one rule: the `skip`-th (0-based) matching call fires `effect`.
    pub fn arm(
        &self,
        method: Option<WireMethod>,
        key_contains: Option<&str>,
        skip: usize,
        effect: Effect,
    ) {
        self.rules.lock().unwrap().push(Rule {
            method,
            key_contains: key_contains.map(str::to_owned),
            skip,
            effect,
            fired: false,
        });
    }

    pub fn arm_put_before(&self, key_contains: &str, wire: Wire) {
        self.arm(
            Some(WireMethod::Put),
            Some(key_contains),
            0,
            Effect::Before(wire),
        );
    }

    pub fn arm_put_after(&self, key_contains: &str, wire: Wire) {
        self.arm(
            Some(WireMethod::Put),
            Some(key_contains),
            0,
            Effect::After(wire),
        );
    }

    pub fn arm_put_nth_before(&self, key_contains: &str, skip: usize, wire: Wire) {
        self.arm(
            Some(WireMethod::Put),
            Some(key_contains),
            skip,
            Effect::Before(wire),
        );
    }

    pub fn arm_put_nth_after(&self, key_contains: &str, skip: usize, wire: Wire) {
        self.arm(
            Some(WireMethod::Put),
            Some(key_contains),
            skip,
            Effect::After(wire),
        );
    }

    pub fn arm_put_hang_before(&self, key_contains: &str) {
        self.arm(
            Some(WireMethod::Put),
            Some(key_contains),
            0,
            Effect::HangBefore,
        );
    }

    pub fn arm_put_hang_after(&self, key_contains: &str) {
        self.arm(
            Some(WireMethod::Put),
            Some(key_contains),
            0,
            Effect::HangAfter,
        );
    }

    pub fn arm_read_before(&self, key_contains: &str, wire: Wire) {
        self.arm(
            Some(WireMethod::GetRange),
            Some(key_contains),
            0,
            Effect::Before(wire),
        );
    }

    pub fn arm_head_before(&self, key_contains: &str, wire: Wire) {
        self.arm(
            Some(WireMethod::Head),
            Some(key_contains),
            0,
            Effect::Before(wire),
        );
    }

    pub fn arm_delete_before(&self, key_contains: &str, wire: Wire) {
        self.arm(
            Some(WireMethod::Delete),
            Some(key_contains),
            0,
            Effect::Before(wire),
        );
    }

    pub fn arm_delete_after(&self, key_contains: &str, wire: Wire) {
        self.arm(
            Some(WireMethod::Delete),
            Some(key_contains),
            0,
            Effect::After(wire),
        );
    }

    pub fn arm_any_before(&self, wire: Wire) {
        self.arm(None, None, 0, Effect::Before(wire));
    }

    pub fn clear(&self) {
        self.rules.lock().unwrap().clear();
    }

    pub fn pending(&self) -> usize {
        self.rules
            .lock()
            .unwrap()
            .iter()
            .filter(|rule| !rule.fired)
            .count()
    }

    fn take(&self, method: WireMethod, key: Option<&str>) -> Option<Effect> {
        if let Some(effect) = take_rule(&mut self.rules.lock().unwrap(), method, key) {
            return Some(effect);
        }
        take_rule(&mut self.hub.rules.lock().unwrap(), method, key)
    }

    async fn run<T>(
        &self,
        method: WireMethod,
        key: Option<String>,
        call: impl std::future::Future<Output = Result<T, StorageError>>,
    ) -> Result<T, StorageError> {
        match self.take(method, key.as_deref()) {
            None => call.await,
            Some(Effect::Before(wire)) => Err(wire.error(&self.name, method.as_str())),
            Some(Effect::After(wire)) => match call.await {
                Ok(_) => Err(wire.error(&self.name, method.as_str())),
                Err(error) => Err(error),
            },
            Some(Effect::HangBefore) => {
                std::future::pending::<()>().await;
                unreachable!("pending never resolves")
            }
            Some(Effect::HangAfter) => {
                let _ = call.await;
                std::future::pending::<()>().await;
                unreachable!("pending never resolves")
            }
        }
    }
}

impl ObjectStore for ProbeStore {
    fn capabilities(&self) -> &Capabilities {
        self.member.capabilities()
    }

    fn conditional_delete(&self) -> ConditionalWriteSupport {
        self.member.conditional_delete()
    }

    fn get_range<'a>(
        &'a self,
        request: GetRangeRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<GetRangeOutcome, StorageError>> {
        let key = request.key.as_str().to_owned();
        Box::pin(async move {
            self.run(
                WireMethod::GetRange,
                Some(key),
                self.member.get_range(request, cancel),
            )
            .await
        })
    }

    fn put<'a>(
        &'a self,
        request: PutRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<PutOutcome, StorageError>> {
        let key = request.key.as_str().to_owned();
        Box::pin(async move {
            self.run(WireMethod::Put, Some(key), self.member.put(request, cancel))
                .await
        })
    }

    fn head<'a>(
        &'a self,
        request: HeadRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ObjectMetadata, StorageError>> {
        let key = request.key.as_str().to_owned();
        Box::pin(async move {
            self.run(
                WireMethod::Head,
                Some(key),
                self.member.head(request, cancel),
            )
            .await
        })
    }

    fn list_page<'a>(
        &'a self,
        request: ListRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPageOutcome, StorageError>> {
        let key = request.prefix.clone();
        Box::pin(async move {
            self.run(
                WireMethod::ListPage,
                Some(key),
                self.member.list_page(request, cancel),
            )
            .await
        })
    }

    fn delete<'a>(
        &'a self,
        request: DeleteRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        let key = request.key.as_str().to_owned();
        Box::pin(async move {
            self.run(
                WireMethod::Delete,
                Some(key),
                self.member.delete(request, cancel),
            )
            .await
        })
    }

    fn copy<'a>(
        &'a self,
        request: CopyRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CopyOutcome, StorageError>> {
        let key = request.destination.as_str().to_owned();
        Box::pin(async move {
            self.run(
                WireMethod::Copy,
                Some(key),
                self.member.copy(request, cancel),
            )
            .await
        })
    }

    fn create_multipart<'a>(
        &'a self,
        request: CreateMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CreateMultipartOutcome, StorageError>> {
        let key = request.key.as_str().to_owned();
        Box::pin(async move {
            self.run(
                WireMethod::CreateMultipart,
                Some(key),
                self.member.create_multipart(request, cancel),
            )
            .await
        })
    }

    fn upload_part<'a>(
        &'a self,
        request: UploadPartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<UploadPartOutcome, StorageError>> {
        let key = request.key.as_str().to_owned();
        Box::pin(async move {
            self.run(
                WireMethod::UploadPart,
                Some(key),
                self.member.upload_part(request, cancel),
            )
            .await
        })
    }

    fn complete_multipart<'a>(
        &'a self,
        request: CompleteMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CompleteMultipartOutcome, StorageError>> {
        let key = request.key.as_str().to_owned();
        Box::pin(async move {
            self.run(
                WireMethod::CompleteMultipart,
                Some(key),
                self.member.complete_multipart(request, cancel),
            )
            .await
        })
    }

    fn abort_multipart<'a>(
        &'a self,
        request: AbortMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        let key = request.key.as_str().to_owned();
        Box::pin(async move {
            self.run(
                WireMethod::AbortMultipart,
                Some(key),
                self.member.abort_multipart(request, cancel),
            )
            .await
        })
    }

    fn list_parts<'a>(
        &'a self,
        request: ListPartsRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPartsOutcome, StorageError>> {
        let key = request.key.as_str().to_owned();
        Box::pin(async move {
            self.run(
                WireMethod::ListParts,
                Some(key),
                self.member.list_parts(request, cancel),
            )
            .await
        })
    }

    fn list_uploads<'a>(
        &'a self,
        request: ListUploadsRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListUploadsOutcome, StorageError>> {
        let key = request.prefix.clone().unwrap_or_default();
        Box::pin(async move {
            self.run(
                WireMethod::ListUploads,
                Some(key),
                self.member.list_uploads(request, cancel),
            )
            .await
        })
    }
}

// ---------------------------------------------------------------------------
// logical paths
// ---------------------------------------------------------------------------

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

// ---------------------------------------------------------------------------
// the world
// ---------------------------------------------------------------------------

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

struct Live {
    shared: Arc<Mutex<PoolCatalog>>,
    fleet: Arc<Fleet>,
    plane: Arc<ChunkControlPlane>,
    store: Arc<ChunkStore>,
}

/// Everything a chunk crash test holds: the directory, the fake members (which
/// are remote and survive a crash), the fault gates and -- while mounted -- the
/// live catalog, fleet, plane and store.
pub struct ChunkWorld {
    specs: Vec<s3drive_pool::MemberSpec>,
    pool: Pool,
    pub policy: ChunkPolicy,
    limits: PoolLimits,
    chain_key: [u8; 32],
    pub control: MemberId,
    pool_name: String,
    paths: Arc<MapPaths>,
    probes: HashMap<String, Arc<ProbeStore>>,
    hub: Arc<FaultHub>,
    fake: FakeFleet,
    live: Option<Live>,
    /// Dropped last, after the live catalog connection is gone.
    dir: TestDir,
}

impl ChunkWorld {
    pub fn new(tag: &str, members: &[(&str, &str)]) -> Self {
        let plans: Vec<MemberPlan> = members
            .iter()
            .map(|(name, dom)| MemberPlan::new(name, dom))
            .collect();
        let mut world = Self::assemble(tag, plans, chunk_policy());
        world.mount();
        world
    }

    pub fn with_policy(tag: &str, members: &[(&str, &str)], policy: ChunkPolicy) -> Self {
        let plans: Vec<MemberPlan> = members
            .iter()
            .map(|(name, dom)| MemberPlan::new(name, dom))
            .collect();
        let mut world = Self::assemble(tag, plans, policy);
        world.mount();
        world
    }

    pub fn with_plans(tag: &str, plans: Vec<MemberPlan>, policy: ChunkPolicy) -> Self {
        let mut world = Self::assemble(tag, plans, policy);
        world.mount();
        world
    }

    fn assemble(tag: &str, plans: Vec<MemberPlan>, policy: ChunkPolicy) -> Self {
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
            // chunk crash/soak tests inspect fake-bucket keys directly; member
            // prefixes are covered by the storage/fleet/cli tests
            spec.prefix = String::new();
            spec.failure_domain = Some(domain(&plan.domain));
            spec.conditional_writes = PoolConditional::Confirmed;
            spec.capacity_limit = Some(plan.limit);
            spec.validate().unwrap();
            specs.push(spec);
        }
        let control = specs[0].id.clone();
        let set = MemberSet::new(specs.clone()).unwrap();
        let pool_id = PoolId::new("test-pool").unwrap();
        let metadata = MetadataPolicy::new(control.clone());
        let pool = Pool::new(pool_id, set, metadata).unwrap();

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

        let hub = Arc::new(FaultHub::default());
        let mut probes = HashMap::new();
        for spec in &specs {
            let inner = fake.handle(spec.id.as_str());
            probes.insert(
                spec.id.as_str().to_owned(),
                Arc::new(ProbeStore::new(inner, spec.id.as_str(), Arc::clone(&hub))),
            );
        }
        let dir = TestDir::new(tag);
        Self {
            specs,
            pool,
            policy,
            limits: PoolLimits::default(),
            chain_key: CHAIN_KEY,
            control,
            pool_name: "test-pool".to_owned(),
            paths: MapPaths::new(),
            probes,
            hub,
            fake,
            live: None,
            dir,
        }
    }

    /// Open the catalog, fleet, control plane and store over the world's files.
    pub fn mount(&mut self) {
        assert!(self.live.is_none(), "the world is already mounted");
        let path = self.dir.join("catalog.db");
        let mut catalog = PoolCatalog::open(&path, PoolMeta::new(&self.pool_name), OPENED).unwrap();
        catalog.sync_members(&self.pool.members, OPENED).unwrap();
        let epoch = catalog.epoch().to_owned();
        let shared = Arc::new(Mutex::new(catalog));

        let mut builder = Fleet::builder(self.pool.clone(), self.control.clone());
        for spec in &self.specs {
            let probe = self.probes[spec.id.as_str()].clone();
            let store: Arc<dyn ObjectStore> = probe;
            builder = builder.member(spec.clone(), store);
        }
        let fleet = Arc::new(builder.build().unwrap());
        let placement: Arc<dyn PiecePlacement> =
            Arc::new(s3drive_placement::PlacementEngine::new(self.pool.placement.clone()).unwrap());
        let plane = Arc::new(
            ChunkControlPlane::new(
                fleet.control_store().unwrap(),
                self.pool.reserved_prefix.trim_end_matches('/'),
                epoch,
                MacKey::new(self.chain_key),
            )
            .unwrap(),
        );
        let store = ChunkStoreBuilder::new(
            Arc::clone(&fleet),
            Arc::clone(&shared),
            Arc::clone(&plane),
            placement,
            self.limits.clone(),
            self.policy.clone(),
            self.dir.join("spool"),
            OPENED,
        )
        .with_chain_key(self.chain_key)
        .with_paths(self.paths.clone())
        .build()
        .unwrap();
        self.live = Some(Live {
            shared,
            fleet,
            plane,
            store,
        });
    }

    /// Simulate a process death: drop the store, plane, fleet and catalog
    /// connection and forget every armed wire rule. The fake members, the
    /// catalog file and the spool stay as they are.
    pub fn crash(&mut self) {
        self.live = None;
        for probe in self.probes.values() {
            probe.clear();
        }
        self.hub.clear();
    }

    /// `crash()` then `mount()`: the store comes back over the same files.
    pub fn remount(&mut self) {
        self.crash();
        self.mount();
    }

    pub fn dir_path(&self) -> PathBuf {
        self.dir.path().to_path_buf()
    }

    pub fn spool_path(&self) -> PathBuf {
        self.dir.join("spool")
    }

    pub fn catalog(&self) -> &Arc<Mutex<PoolCatalog>> {
        &self.live.as_ref().expect("mount the world first").shared
    }

    pub fn store(&self) -> &Arc<ChunkStore> {
        &self.live.as_ref().expect("mount the world first").store
    }

    pub fn plane(&self) -> &Arc<ChunkControlPlane> {
        &self.live.as_ref().expect("mount the world first").plane
    }

    pub fn fleet(&self) -> &Arc<Fleet> {
        &self.live.as_ref().expect("mount the world first").fleet
    }

    pub fn paths(&self) -> &Arc<MapPaths> {
        &self.paths
    }

    pub fn probe(&self, name: &str) -> &Arc<ProbeStore> {
        self.probes
            .get(name)
            .unwrap_or_else(|| panic!("no member named {name}"))
    }

    pub fn hub(&self) -> &Arc<FaultHub> {
        &self.hub
    }

    /// Arm a one-shot rule across every member: matching calls pass `skip`
    /// times, then `effect` fires on the next one.
    pub fn hub_arm(
        &self,
        method: Option<WireMethod>,
        key_contains: Option<&str>,
        skip: usize,
        effect: Effect,
    ) {
        self.hub.arm(method, key_contains, skip, effect);
    }

    /// The data objects one member holds (piece keys under `s3drive/chunks/`),
    /// which is what "bytes landed on the member" means -- control-plane
    /// objects live under `.s3drive/chunks/` on the same bucket for the control
    /// member and are not pieces.
    pub async fn data_object_keys(&self, member: &str) -> Vec<String> {
        let outcome = ObjectStore::list_page(
            self.probe(member).as_ref(),
            ListRequest::new("s3drive/chunks/"),
            token(),
        )
        .await
        .unwrap();
        outcome
            .entries
            .into_iter()
            .map(|meta| meta.key.as_str().to_owned())
            .collect()
    }

    pub async fn data_object_count(&self, member: &str) -> usize {
        self.data_object_keys(member).await.len()
    }

    pub async fn all_data_object_count(&self) -> usize {
        let mut total = 0;
        for spec in &self.specs {
            total += self.data_object_count(spec.id.as_str()).await;
        }
        total
    }

    pub fn fake_member(&self, name: &str) -> &FakeMember {
        self.fake.member(name)
    }

    // -----------------------------------------------------------------------
    // object operations
    // -----------------------------------------------------------------------

    pub async fn put_cond(
        &self,
        key: &str,
        data: impl Into<Bytes>,
        condition: WriteCondition,
    ) -> Result<PutOutcome, StorageError> {
        self.store()
            .put(
                PutRequest {
                    key: storage_key(key),
                    data: data.into(),
                    condition,
                    checksum: None,
                    content_type: None,
                },
                token(),
            )
            .await
    }

    pub async fn put_new(&self, key: &str, data: impl Into<Bytes>) -> PutOutcome {
        self.put_cond(key, data, WriteCondition::CreateNew)
            .await
            .unwrap()
    }

    pub async fn get_range(
        &self,
        key: &str,
        range: ByteRange,
    ) -> Result<GetRangeOutcome, StorageError> {
        self.store()
            .get_range(GetRangeRequest::new(storage_key(key), range), token())
            .await
    }

    pub async fn get_full(&self, key: &str) -> Result<Vec<u8>, StorageError> {
        let outcome = self.get_range(key, ByteRange::open_ended(0)).await?;
        Ok(outcome.data.to_vec())
    }

    pub async fn head_meta(&self, key: &str) -> Result<ObjectMetadata, StorageError> {
        self.store()
            .head(
                HeadRequest {
                    key: storage_key(key),
                    condition: ReadCondition::unconditional(),
                },
                token(),
            )
            .await
    }

    pub async fn delete_cond(
        &self,
        key: &str,
        condition: ReadCondition,
    ) -> Result<(), StorageError> {
        self.store()
            .delete(
                DeleteRequest {
                    key: storage_key(key),
                    condition,
                },
                token(),
            )
            .await
    }

    pub async fn copy_cond(
        &self,
        source: &str,
        destination: &str,
        source_condition: ReadCondition,
        condition: WriteCondition,
    ) -> Result<CopyOutcome, StorageError> {
        self.store()
            .copy(
                CopyRequest {
                    source: storage_key(source),
                    destination: storage_key(destination),
                    source_condition,
                    condition,
                },
                token(),
            )
            .await
    }

    pub async fn list(&self, request: ListRequest) -> Result<ListPageOutcome, StorageError> {
        self.store().list_page(request, token()).await
    }

    pub async fn list_prefix(&self, prefix: &str) -> Result<ListPageOutcome, StorageError> {
        self.list(ListRequest::new(prefix)).await
    }

    // -----------------------------------------------------------------------
    // multipart helpers
    // -----------------------------------------------------------------------

    pub async fn create_upload(&self, key: &str) -> Result<CreateMultipartOutcome, StorageError> {
        let mut request = CreateMultipartRequest::new(storage_key(key));
        request.checksum_algorithm = Some(ChecksumAlgorithm::Sha256);
        self.store().create_multipart(request, token()).await
    }

    pub async fn upload_part(
        &self,
        key: &str,
        upload_id: &s3drive_core::UploadId,
        number: u32,
        data: impl Into<Bytes>,
    ) -> Result<UploadPartOutcome, StorageError> {
        let request = UploadPartRequest::new(
            storage_key(key),
            upload_id.clone(),
            s3drive_core::PartNumber::new(number).unwrap(),
            data.into(),
        );
        self.store().upload_part(request, token()).await
    }

    pub async fn complete_upload(
        &self,
        key: &str,
        upload_id: &s3drive_core::UploadId,
        etags: &[(u32, String)],
        condition: WriteCondition,
    ) -> Result<CompleteMultipartOutcome, StorageError> {
        let parts: Vec<s3drive_core::CompletedPart> = etags
            .iter()
            .map(|(number, etag)| {
                s3drive_core::CompletedPart::new(
                    s3drive_core::PartNumber::new(*number).unwrap(),
                    Etag::new(etag).unwrap(),
                )
            })
            .collect();
        let mut request = CompleteMultipartRequest::new(storage_key(key), upload_id.clone(), parts);
        request.condition = condition;
        self.store().complete_multipart(request, token()).await
    }

    pub async fn abort_upload(
        &self,
        key: &str,
        upload_id: &s3drive_core::UploadId,
    ) -> Result<(), StorageError> {
        self.store()
            .abort_multipart(
                AbortMultipartRequest {
                    key: storage_key(key),
                    upload_id: upload_id.clone(),
                },
                token(),
            )
            .await
    }

    // -----------------------------------------------------------------------
    // direct bucket surgery (a foreign writer / an out-of-band delete)
    // -----------------------------------------------------------------------

    /// Delete one object straight from a fake bucket, bypassing the store and
    /// the catalog: the member lost the bytes without telling anybody.
    pub async fn remove_object(&self, member: &str, key: &str) {
        ObjectStore::delete(
            self.probe(member).as_ref(),
            DeleteRequest {
                key: storage_key(key),
                condition: ReadCondition::unconditional(),
            },
            token(),
        )
        .await
        .unwrap();
    }

    /// The spool directory the store derives for one upload id
    /// (`chk1:<uuid>` -> `chk1_<32 hex>`).
    pub fn spool_upload_dir(&self, upload_id: &str) -> PathBuf {
        self.spool_path().join(upload_dir_name(upload_id))
    }

    // -----------------------------------------------------------------------
    // recovery and gc
    // -----------------------------------------------------------------------

    /// Recover assuming the whole open work is stale: everything touched
    /// before the caller's real "now" is outside the live window.
    pub async fn recover_stale(&self, now_ms: u64, stale_before_ms: u64) -> RecoveryReport {
        self.store()
            .recover(now_ms, stale_before_ms, token())
            .await
            .unwrap()
    }

    /// One recovery pass with a window that makes the already-written rows
    /// stale, followed by a second pass that must change nothing.
    pub async fn recover_twice(&self) -> RecoveryReport {
        let now = now_real_ms() + 120_000;
        let stale_before = now - 60_000;
        let first = self.recover_stale(now, stale_before).await;
        let second = self.recover_stale(now, stale_before).await;
        assert_eq!(
            second.changes, 0,
            "the second recovery pass over the same state must change nothing: {second:?}"
        );
        assert!(
            second.intents.is_empty(),
            "the second pass saw intents again: {:?}",
            second.intents
        );
        assert!(
            second.txns.is_empty(),
            "the second pass saw transactions again: {:?}",
            second.txns
        );
        first
    }

    pub async fn gc_mark(&self, now_ms: u64) -> GcPlan {
        let control_store = self.fleet().control_store().unwrap();
        let ctx = GcCtx {
            catalog: self.catalog(),
            pieces: self.store().gc_piece_deleter(),
            control: self.plane(),
            control_store,
        };
        s3drive_gc::mark(&ctx, now_ms, "test", &token())
            .await
            .unwrap()
    }

    pub async fn gc_sweep(&self, now_ms: u64, grace_ms: u64) -> GcReport {
        let control_store = self.fleet().control_store().unwrap();
        let ctx = GcCtx {
            catalog: self.catalog(),
            pieces: self.store().gc_piece_deleter(),
            control: self.plane(),
            control_store,
        };
        s3drive_gc::sweep(&ctx, now_ms, grace_ms, &GcLimits::default(), &token())
            .await
            .unwrap()
    }

    pub async fn gc_orphans(&self, now_ms: u64, grace_ms: u64) -> (u64, u64) {
        let control_store = self.fleet().control_store().unwrap();
        let ctx = GcCtx {
            catalog: self.catalog(),
            pieces: self.store().gc_piece_deleter(),
            control: self.plane(),
            control_store,
        };
        s3drive_gc::sweep_orphan_metadata(&ctx, now_ms, grace_ms, &token())
            .await
            .unwrap()
    }

    // -----------------------------------------------------------------------
    // catalog reads
    // -----------------------------------------------------------------------

    pub fn read<T, E: std::fmt::Debug>(
        &self,
        f: impl FnOnce(&rusqlite::Connection) -> Result<T, E>,
    ) -> T {
        self.catalog().lock().unwrap().read_with(f).unwrap()
    }

    pub fn write<T, E: From<rusqlite::Error> + std::fmt::Debug>(
        &self,
        f: impl FnOnce(&mut rusqlite::Transaction<'_>) -> Result<T, E>,
    ) -> T {
        self.catalog().lock().unwrap().write_immediate(f).unwrap()
    }

    pub fn sql_count(&self, sql: &str) -> i64 {
        self.read(|conn| {
            conn.query_row(sql, [], |row| row.get::<_, i64>(0))
                .map_err(CatalogError::from)
        })
    }

    pub fn count_reservations(&self) -> i64 {
        self.sql_count("SELECT COUNT(*) FROM reservations")
    }

    pub fn count_open_intents(&self) -> i64 {
        self.sql_count(
            "SELECT COUNT(*) FROM piece_journal WHERE state NOT IN ('committed', 'abandoned')",
        )
    }

    pub fn count_open_txns(&self) -> i64 {
        self.sql_count(
            "SELECT COUNT(*) FROM chunk_transactions WHERE state NOT IN ('complete', 'aborted')",
        )
    }

    pub fn count_open_uploads(&self) -> i64 {
        self.sql_count("SELECT COUNT(*) FROM chunk_uploads WHERE state = 'open'")
    }

    pub fn count_chunk_rows(&self) -> i64 {
        self.sql_count("SELECT COUNT(*) FROM chunks")
    }

    pub fn count_ready_zero_chunks(&self) -> i64 {
        self.sql_count("SELECT COUNT(*) FROM chunks WHERE ready = 0")
    }

    pub fn count_piece_rows(&self) -> i64 {
        self.sql_count("SELECT COUNT(*) FROM chunk_pieces")
    }

    pub fn file_row(&self, key: &str) -> Option<s3drive_catalog::pool::FileRow> {
        self.read(|conn| file_get(conn, key))
    }

    pub fn refs(&self, key: &str, generation: u64) -> Vec<s3drive_catalog::pool::ChunkRefRow> {
        self.read(|conn| refs_of_generation(conn, key, generation))
    }

    pub fn chunk(&self, id: &str) -> Option<s3drive_catalog::pool::ChunkRow> {
        let cat_id = CatalogChunkId::parse(id).unwrap();
        self.read(|conn| chunk_get(conn, &cat_id))
    }

    pub fn pieces_of(&self, id: &str) -> Vec<s3drive_catalog::pool::PieceRow> {
        let cat_id = CatalogChunkId::parse(id).unwrap();
        self.read(|conn| pieces_of_chunk(conn, &cat_id))
    }

    pub fn capacity_rows(&self) -> Vec<s3drive_catalog::pool::ledger::MemberCapacityRow> {
        self.read(s3drive_catalog::pool::ledger::member_capacities)
    }

    pub fn indexed_used(&self, member: &str) -> u64 {
        self.capacity_rows()
            .into_iter()
            .find(|row| row.member_id == member)
            .map_or(0, |row| row.indexed_used)
    }

    pub fn live_file_keys(&self) -> Vec<String> {
        self.read(|conn| {
            let mut statement = conn.prepare(
                "SELECT file_key FROM chunk_files WHERE state = 'live' ORDER BY file_key",
            )?;
            let mut rows = statement.query([])?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                out.push(row.get::<_, String>(0)?);
            }
            Ok::<_, CatalogError>(out)
        })
    }

    /// The physical keys of the piece rows one member holds in the catalog.
    pub fn piece_keys_of_member(&self, member: &str) -> Vec<String> {
        self.read(|conn| {
            let mut statement = conn.prepare(
                "SELECT physical_key FROM chunk_pieces WHERE member_id = ?1 ORDER BY physical_key",
            )?;
            let mut rows = statement.query(rusqlite::params![member])?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                out.push(row.get::<_, String>(0)?);
            }
            Ok::<_, CatalogError>(out)
        })
    }

    // -----------------------------------------------------------------------
    // invariants
    // -----------------------------------------------------------------------

    /// Check everything that must hold right after recovery or a completed
    /// operation, except the control-head agreement (use
    /// [`Self::check_invariants`] for the full set).
    ///
    /// * `capacity.indexed_used` == Σ `chunk_pieces` bytes per member;
    /// * every live file's generation refs are dense, point at ready chunks
    ///   whose expected pieces are all present in the catalog and really sit
    ///   on the fake members at the recorded size;
    /// * no open multipart spool directory is left without an open upload row;
    /// * no chunk row is left unready without being explained (callers that
    ///   expect unreferenced leftovers check them explicitly).
    pub fn check_local_invariants(&self) {
        let mut problems = Vec::new();

        let report = self.read(s3drive_catalog::pool::ledger::reconcile);
        for drifted in report.drifted() {
            problems.push(format!(
                "ledger drift on {}: stored {} derived {} (drift {})",
                drifted.member_id, drifted.stored, drifted.derived, drifted.drift
            ));
        }
        for row in self.capacity_rows() {
            let sum =
                self.read(|conn| s3drive_catalog::pool::member_piece_bytes(conn, &row.member_id));
            if row.indexed_used != sum {
                problems.push(format!(
                    "member {}: indexed_used {} != Σ piece bytes {}",
                    row.member_id, row.indexed_used, sum
                ));
            }
        }

        for key in self.live_file_keys() {
            let Some(file) = self.file_row(&key) else {
                problems.push(format!("live key {key} has no file row"));
                continue;
            };
            let refs = self.refs(&key, file.generation);
            for (position, chunk_ref) in refs.iter().enumerate() {
                if chunk_ref.chunk_index != position as u64 {
                    problems.push(format!(
                        "file {key} gen {}: ref at position {position} has index {}",
                        file.generation, chunk_ref.chunk_index
                    ));
                }
                let chunk = self.chunk(chunk_ref.chunk_id.as_str());
                let Some(chunk) = chunk else {
                    problems.push(format!(
                        "file {key} gen {} refs missing chunk {}",
                        file.generation, chunk_ref.chunk_id
                    ));
                    continue;
                };
                if !chunk.ready {
                    problems.push(format!(
                        "file {key} gen {} refs unready chunk {}",
                        file.generation, chunk_ref.chunk_id
                    ));
                }
                if chunk.size != chunk_ref.size {
                    problems.push(format!(
                        "chunk {} size {} != ref size {}",
                        chunk_ref.chunk_id, chunk.size, chunk_ref.size
                    ));
                }
                let pieces = self.pieces_of(chunk_ref.chunk_id.as_str());
                let expected = expected_pieces(chunk.encoding, chunk.copies);
                if pieces.len() != expected {
                    problems.push(format!(
                        "chunk {} has {} piece rows, expected {expected}",
                        chunk_ref.chunk_id,
                        pieces.len()
                    ));
                }
                let expected_bytes: u64 = match chunk.encoding {
                    CatalogEncoding::Ec42 => {
                        u64::from(s3drive_capacity::shard_size_for(chunk.size))
                    }
                    CatalogEncoding::Raw => chunk.size,
                };
                for piece in &pieces {
                    if !matches!(piece.state, PieceState::Present | PieceState::Stale) {
                        problems.push(format!(
                            "chunk {} piece {} on {} is {:?}, neither Present nor Stale",
                            chunk_ref.chunk_id, piece.piece_index, piece.member_id, piece.state
                        ));
                    }
                    let object = self
                        .fake_member(&piece.member_id)
                        .object(&piece.physical_key);
                    match object {
                        None => problems.push(format!(
                            "chunk {} piece {} missing on member {} at {}",
                            chunk_ref.chunk_id,
                            piece.piece_index,
                            piece.member_id,
                            piece.physical_key
                        )),
                        Some(bytes) if bytes.len() as u64 != expected_bytes => {
                            problems.push(format!(
                                "chunk {} piece {} on {} is {} bytes, expected {expected_bytes}",
                                chunk_ref.chunk_id,
                                piece.piece_index,
                                piece.member_id,
                                bytes.len()
                            ))
                        }
                        Some(_) => {}
                    }
                }
            }
        }

        let open_dirs: Vec<String> = self.read(|conn| {
            let mut statement =
                conn.prepare("SELECT upload_id FROM chunk_uploads WHERE state = 'open'")?;
            let mut rows = statement.query([])?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                let id: String = row.get(0)?;
                out.push(upload_dir_name(&id));
            }
            Ok::<_, CatalogError>(out)
        });
        let spool = self.spool_path();
        if let Ok(entries) = std::fs::read_dir(&spool) {
            for entry in entries.flatten() {
                if !entry.path().is_dir() {
                    continue;
                }
                let name = entry.file_name().to_string_lossy().into_owned();
                if name.starts_with("chk1_") && !open_dirs.contains(&name) {
                    problems.push(format!("spool directory {name} has no open upload row"));
                }
            }
        }

        assert!(
            problems.is_empty(),
            "chunk invariants broken:\n  {}",
            problems.join("\n  ")
        );
    }

    /// Check the local invariants and that every file row (live or deleted)
    /// agrees with its control head.
    pub async fn check_invariants(&self) {
        self.check_local_invariants();
        let mut problems = Vec::new();
        let keys: Vec<String> = self.read(|conn| {
            let mut statement =
                conn.prepare("SELECT file_key FROM chunk_files ORDER BY file_key")?;
            let mut rows = statement.query([])?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                out.push(row.get::<_, String>(0)?);
            }
            Ok::<_, CatalogError>(out)
        });
        for key in keys {
            let row = self.file_row(&key).unwrap();
            let file_ref = FileRef::of_key(&key);
            let head = self
                .plane()
                .read_head(&file_ref, token())
                .await
                .unwrap_or_else(|error| panic!("head for {key} unreadable: {error}"));
            match (row.state, head) {
                (FileState::Live, Some((head, _))) => {
                    if head.deleted {
                        problems.push(format!("live file {key} has a deleted head"));
                    }
                    if head.generation != row.generation {
                        problems.push(format!(
                            "live file {key}: head gen {} != row gen {}",
                            head.generation, row.generation
                        ));
                    }
                    if Some(head.manifest_sha256.as_str()) != row.manifest_sha256.as_deref() {
                        problems.push(format!(
                            "live file {key}: head manifest sha does not match the row"
                        ));
                    }
                }
                (FileState::Live, None) => {
                    problems.push(format!("live file {key} has no control head"));
                }
                (FileState::Deleted, Some((head, _))) => {
                    if !head.deleted || head.generation != row.generation {
                        problems.push(format!(
                            "deleted file {key}: head gen {} deleted {} != row gen {}",
                            head.generation, head.deleted, row.generation
                        ));
                    }
                }
                (FileState::Deleted, None) => {
                    problems.push(format!("deleted file {key} has no control head"));
                }
            }
        }
        assert!(
            problems.is_empty(),
            "head/row invariants broken:\n  {}",
            problems.join("\n  ")
        );
    }

    /// Everything recovery settles: no reservations, no open transactions, no
    /// open intents, no open uploads.
    pub fn check_recovery_clean(&self) {
        assert_eq!(
            self.count_reservations(),
            0,
            "reservations left after recovery"
        );
        assert_eq!(
            self.count_open_txns(),
            0,
            "open transactions left after recovery"
        );
        assert_eq!(
            self.count_open_intents(),
            0,
            "open intents left after recovery"
        );
        assert_eq!(
            self.count_open_uploads(),
            0,
            "open uploads left after recovery"
        );
    }
}

fn expected_pieces(encoding: CatalogEncoding, copies: u8) -> usize {
    match encoding {
        CatalogEncoding::Ec42 => 6,
        CatalogEncoding::Raw => usize::from(copies).max(1),
    }
}

/// A /dev/null future: run `future` and drop it after `timeout`. Used with a
/// `HangBefore`/`HangAfter` gate to kill the caller mid-flight.
pub async fn drop_after<T>(
    timeout: Duration,
    future: impl std::future::Future<Output = T>,
) -> Option<T> {
    tokio::time::timeout(timeout, future).await.ok()
}

/// The quoted revision etag of a revision, which is what conditions compare.
pub fn revision_etag(revision: &Revision) -> Etag {
    revision.etag.clone().unwrap()
}

/// Wait out the store's `now` for a GC grace window: a candidate marked at
/// `marked_at` is due once `marked_at <= now - grace`.
pub fn due_now() -> u64 {
    now_real_ms() + 10 * 60_000
}

/// The catalog spelling of a chunk encoding, for test assertions.
pub fn encoding_raw() -> CatalogEncoding {
    CatalogEncoding::Raw
}

/// A helper that puts `bytes` into the fake member directly (not through the
/// store), as a foreign writer would.
pub fn plant_object(world: &ChunkWorld, member_name: &str, key: &str, bytes: &[u8]) -> String {
    world.fake_member(member_name).put_external(key, bytes)
}

/// Upload state lookup by raw SQL so a test can assert a completed upload row
/// stays around for idempotent repeats.
pub fn upload_state(world: &ChunkWorld, upload_id: &str) -> Option<UploadState> {
    world.read(|conn| {
        let text: Option<String> = conn
            .query_row(
                "SELECT state FROM chunk_uploads WHERE upload_id = ?1",
                rusqlite::params![upload_id],
                |row| row.get(0),
            )
            .optional()?;
        Ok::<_, CatalogError>(text.map(|raw| match raw.as_str() {
            "open" => UploadState::Open,
            "completed" => UploadState::Completed,
            _ => UploadState::Aborted,
        }))
    })
}
