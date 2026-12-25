//! Test harness: an in-memory metadata store, a real block cache over a fake
//! object store, and one engine wired the way production wires them.
//!
//! the fake store is deliberately small but honest about the two things the
//! engine's safety story depends on: write conditions are actually enforced,
//! and a multipart complete can be made to "land and lose its response" --
//! the crash window recovery exists for.

#![allow(clippy::unwrap_used, clippy::expect_used, missing_docs, dead_code)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use s3drive_cache::{BlockFetcher, CacheConfig, CacheEngine, CacheMode};
use s3drive_consistency::conflict::ConflictPolicy;
use s3drive_core::{
    Checksum, ChecksumAlgorithm, Etag, ObjectKey, ObjectMetadata, Revision, UploadId,
    WriteCondition,
};
use s3drive_fs::{EngineConfig, FileEngine, SharedIndex, block_fetcher, shared_index};
use s3drive_metadata::MetadataDb;
use s3drive_namespace::{EntryId, EntryRecord, ManagedConfig, NamespaceMode};
use s3drive_storage::{
    AbortMultipartRequest, BoxFuture, Capabilities, CompleteMultipartOutcome,
    CompleteMultipartRequest, ConditionalWriteSupport, CopyOutcome, CopyRequest,
    CreateMultipartOutcome, CreateMultipartRequest, DeleteRequest, GetRangeOutcome,
    GetRangeRequest, HeadRequest, ListPageOutcome, ListPartsOutcome, ListPartsRequest, ListRequest,
    ListUploadsOutcome, ListUploadsRequest, ObjectStore, PutOutcome, PutRequest, StorageError,
    UploadPartOutcome, UploadPartRequest,
};
use s3drive_testkit::TestDir;
use tokio_util::sync::CancellationToken;

/// Block size the harness caches in. small so a few bytes span blocks.
pub const BLOCK: u64 = 64;

/// How the next multipart complete should misbehave.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompleteFault {
    /// behave normally.
    None,
    /// commit the object, then fail as if the response was lost on the wire.
    LandThenFail,
    /// fail before touching the object (the upload never landed).
    FailBeforeApply,
}

struct FakeObject {
    data: Bytes,
    etag: String,
    /// What the bucket would report as the object's `LastModified`.
    modified: SystemTime,
}

struct FakePart {
    data: Bytes,
    etag: String,
}

struct FakeUpload {
    parts: BTreeMap<u32, FakePart>,
}

struct FakeState {
    objects: BTreeMap<String, FakeObject>,
    uploads: BTreeMap<String, FakeUpload>,
    next: u64,
    fault: CompleteFault,
}

/// One bucket in memory. clone the `Arc`, not the state.
pub struct FakeStore {
    state: Mutex<FakeState>,
    caps: Capabilities,
    fault_flag: AtomicU8,
    delay_ms: AtomicU64,
    /// Calls of each shape: how a commit went out is a behaviour, not an
    /// implementation detail.
    puts: AtomicUsize,
    heads: AtomicUsize,
    /// A provider that answers every `head` with a service error: the
    /// "bucket is down, the volume is not" case.
    head_broken: AtomicBool,
    multiparts: AtomicUsize,
    parts: AtomicUsize,
    parts_in_flight: AtomicUsize,
    parts_peak: AtomicUsize,
    /// Part number `upload_part` refuses with a provider error (0 = none).
    part_fault: AtomicU32,
    /// `put` number that loses its condition check (0 = none): somebody else
    /// wrote between the caller's `head` and its conditional write.
    lose_put_at: AtomicU64,
    put_checksums: Mutex<Vec<Option<Checksum>>>,
    complete_checksums: Mutex<Vec<Option<Checksum>>>,
}

impl FakeStore {
    pub fn new() -> Self {
        Self::with_checksums(Vec::new())
    }

    /// A store that advertises the given checksum algorithms (a probed
    /// provider that verifies what it receives).
    pub fn with_checksums(algorithms: Vec<ChecksumAlgorithm>) -> Self {
        Self {
            state: Mutex::new(FakeState {
                objects: BTreeMap::new(),
                uploads: BTreeMap::new(),
                next: 1,
                fault: CompleteFault::None,
            }),
            caps: Capabilities {
                conditional_writes: ConditionalWriteSupport::Confirmed,
                multipart: true,
                range_reads: true,
                checksums: algorithms,
                ..Capabilities::default()
            },
            fault_flag: AtomicU8::new(0),
            delay_ms: AtomicU64::new(0),
            puts: AtomicUsize::new(0),
            heads: AtomicUsize::new(0),
            head_broken: AtomicBool::new(false),
            multiparts: AtomicUsize::new(0),
            parts: AtomicUsize::new(0),
            parts_in_flight: AtomicUsize::new(0),
            parts_peak: AtomicUsize::new(0),
            part_fault: AtomicU32::new(0),
            lose_put_at: AtomicU64::new(0),
            put_checksums: Mutex::new(Vec::new()),
            complete_checksums: Mutex::new(Vec::new()),
        }
    }

    /// How many `put` calls the store answered.
    pub fn put_count(&self) -> usize {
        self.puts.load(Ordering::SeqCst)
    }

    /// How many `head` calls the store answered.
    pub fn head_count(&self) -> usize {
        self.heads.load(Ordering::SeqCst)
    }

    /// Answer every `head` with a service error, as an endpoint that is down
    /// does (everything else keeps working, so the test can tell a dead
    /// bucket from a dead volume).
    pub fn set_head_broken(&self, broken: bool) {
        self.head_broken.store(broken, Ordering::SeqCst);
    }

    /// How many multipart uploads were started.
    pub fn multipart_count(&self) -> usize {
        self.multiparts.load(Ordering::SeqCst)
    }

    /// How many parts were uploaded, over every commit.
    pub fn part_count(&self) -> usize {
        self.parts.load(Ordering::SeqCst)
    }

    /// The most `upload_part` calls that were ever inside the store at once.
    pub fn parts_peak(&self) -> usize {
        self.parts_peak.load(Ordering::SeqCst)
    }

    /// Make `upload_part` refuse part `number` the way a provider refuses a
    /// part it lost (`0` disables the fault).
    pub fn fail_part(&self, number: u32) {
        self.part_fault.store(number, Ordering::SeqCst);
    }

    /// Make `put` number `number` (1-based, counting every put this store
    /// answered) lose its condition check: somebody else wrote between our
    /// `head` and our conditional write.
    pub fn lose_put_number(&self, number: u64) {
        self.lose_put_at.store(number, Ordering::SeqCst);
    }

    /// The checksums every put carried, in order.
    pub fn put_checksums(&self) -> Vec<Option<Checksum>> {
        self.put_checksums.lock().unwrap().clone()
    }

    /// The checksums every multipart complete carried, in order.
    pub fn complete_checksums(&self) -> Vec<Option<Checksum>> {
        self.complete_checksums.lock().unwrap().clone()
    }

    /// Make every call take `delay` before it answers: the deadline tests
    /// need a store that is slow, not one that is broken.
    pub fn set_delay(&self, delay: Duration) {
        self.delay_ms.store(
            delay.as_millis().try_into().unwrap_or(u64::MAX),
            Ordering::SeqCst,
        );
    }

    async fn wait(&self) {
        let millis = self.delay_ms.load(Ordering::SeqCst);
        if millis > 0 {
            tokio::time::sleep(Duration::from_millis(millis)).await;
        }
    }

    /// Pretend the provider never confirmed conditional writes. build the
    /// store this way before wiring it into a harness -- capabilities are
    /// handed out by reference and cannot change under a live engine.
    pub fn unconditioned() -> Self {
        let mut store = Self::new();
        store.caps.conditional_writes = ConditionalWriteSupport::Unavailable;
        store
    }

    /// A provider that enforces conditions but has no multipart lifecycle at
    /// all: whatever the threshold, a commit past it has nowhere to go.
    pub fn without_multipart() -> Self {
        let mut store = Self::new();
        store.caps.multipart = false;
        store
    }

    /// Confirms the condition on a plain put and drops it on a multipart
    /// complete: the combination that would make a big upload look guarded
    /// while overwriting whatever is there.
    pub fn confirms_put_only() -> Self {
        let mut store = Self::new();
        store.caps.conditional_complete = ConditionalWriteSupport::Unavailable;
        store
    }

    pub fn set_fault(&self, fault: CompleteFault) {
        let code = match fault {
            CompleteFault::None => 0,
            CompleteFault::LandThenFail => 1,
            CompleteFault::FailBeforeApply => 2,
        };
        self.fault_flag.store(code, Ordering::SeqCst);
        self.state.lock().unwrap().fault = fault;
    }

    /// Bytes currently in the bucket under `key`.
    pub fn object(&self, key: &str) -> Option<Bytes> {
        self.state
            .lock()
            .unwrap()
            .objects
            .get(key)
            .map(|object| object.data.clone())
    }

    /// Somebody else wrote the object: new bytes, new etag.
    pub fn external_put(&self, key: &str, data: &[u8]) -> String {
        self.external_put_at(key, data, SystemTime::now())
    }

    /// Somebody else wrote the object at a known time — the bucket's
    /// `LastModified` is part of what an open adopts, so a test needs to say
    /// when "their" write happened.
    pub fn external_put_at(&self, key: &str, data: &[u8], at: SystemTime) -> String {
        let mut state = self.state.lock().unwrap();
        let etag = state.next_etag();
        state.objects.insert(
            key.to_owned(),
            FakeObject {
                data: Bytes::copy_from_slice(data),
                etag: etag.clone(),
                modified: at,
            },
        );
        etag
    }

    /// Somebody else deleted the object (a lifecycle rule, another client,
    /// a hand in the console).
    pub fn external_delete(&self, key: &str) {
        self.state.lock().unwrap().objects.remove(key);
    }

    pub fn upload_count(&self) -> usize {
        self.state.lock().unwrap().uploads.len()
    }
}

impl Default for FakeStore {
    fn default() -> Self {
        Self::new()
    }
}

impl FakeState {
    fn next_etag(&mut self) -> String {
        let n = self.next;
        self.next += 1;
        format!("\"e{n}\"")
    }

    fn condition_ok(&self, key: &str, condition: &WriteCondition) -> bool {
        let existing = self.objects.get(key);
        match condition {
            WriteCondition::Unconditional => true,
            WriteCondition::CreateNew => existing.is_none(),
            WriteCondition::MatchEtag(etag) => existing.is_some_and(|o| o.etag == etag.as_str()),
            WriteCondition::MatchRevision(revision) => match (&revision.etag, existing) {
                (Some(etag), Some(object)) => object.etag == etag.as_str(),
                _ => false,
            },
        }
    }
}

fn not_found(key: &ObjectKey) -> StorageError {
    StorageError::NotFound { key: key.clone() }
}

fn revision_of(etag: &str) -> Revision {
    Revision::from_etag(Etag::new(etag).unwrap())
}

type StoreResult<T> = std::result::Result<T, StorageError>;

impl ObjectStore for FakeStore {
    fn capabilities(&self) -> &Capabilities {
        // do not hand out a reference to a temporary; the caps live here.
        &self.caps
    }

    fn get_range<'a>(
        &'a self,
        request: GetRangeRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<GetRangeOutcome>> {
        Box::pin(async move {
            let state = self.state.lock().unwrap();
            let Some(object) = state.objects.get(request.key.as_str()) else {
                return Err(not_found(&request.key));
            };
            if let Some(if_match) = &request.condition.if_match
                && object.etag != if_match.as_str()
            {
                return Err(StorageError::PreconditionFailed);
            }
            let len = object.data.len() as u64;
            let start = request.range.start().min(len);
            let end = request
                .range
                .end_inclusive()
                .map_or(len.saturating_sub(1), |end| end.min(len.saturating_sub(1)));
            let data = if start >= len || end < start {
                Bytes::new()
            } else {
                object.data.slice(start as usize..=end as usize)
            };
            Ok(GetRangeOutcome {
                data,
                revision: revision_of(&object.etag),
                total_size: Some(len),
                checksum: None,
            })
        })
    }

    fn put<'a>(
        &'a self,
        request: PutRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<PutOutcome>> {
        Box::pin(async move {
            self.puts.fetch_add(1, Ordering::SeqCst);
            let number = self.puts.load(Ordering::SeqCst) as u64;
            self.put_checksums
                .lock()
                .unwrap()
                .push(request.checksum.clone());
            self.wait().await;
            if self.lose_put_at.load(Ordering::SeqCst) == number {
                self.lose_put_at.store(0, Ordering::SeqCst);
                return Err(StorageError::PreconditionFailed);
            }
            // a commit's last call may land and lose its answer, or fail
            // before it lands -- one call for a single put, `complete` for a
            // multipart. the crash window is the same either way.
            let fault = self.state.lock().unwrap().fault;
            if fault == CompleteFault::FailBeforeApply {
                return Err(StorageError::provider(
                    Some("InternalError".into()),
                    "put failed before it landed",
                ));
            }
            let mut state = self.state.lock().unwrap();
            if !state.condition_ok(request.key.as_str(), &request.condition) {
                return Err(StorageError::PreconditionFailed);
            }
            let etag = state.next_etag();
            let size = request.data.len() as u64;
            state.objects.insert(
                request.key.as_str().to_owned(),
                FakeObject {
                    data: request.data,
                    etag: etag.clone(),
                    modified: SystemTime::now(),
                },
            );
            if fault == CompleteFault::LandThenFail {
                return Err(StorageError::provider(
                    Some("InternalError".into()),
                    "the object landed but the response was lost",
                ));
            }
            Ok(PutOutcome {
                key: request.key,
                revision: revision_of(&etag),
                size,
                checksum: None,
            })
        })
    }

    fn head<'a>(
        &'a self,
        request: HeadRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<ObjectMetadata>> {
        Box::pin(async move {
            self.heads.fetch_add(1, Ordering::SeqCst);
            self.wait().await;
            if self.head_broken.load(Ordering::SeqCst) {
                return Err(StorageError::provider(
                    Some("ServiceUnavailable".into()),
                    "the endpoint is down",
                ));
            }
            let state = self.state.lock().unwrap();
            let Some(object) = state.objects.get(request.key.as_str()) else {
                return Err(not_found(&request.key));
            };
            if let Some(if_match) = &request.condition.if_match
                && object.etag != if_match.as_str()
            {
                return Err(StorageError::PreconditionFailed);
            }
            Ok(ObjectMetadata::new(
                request.key.clone(),
                object.data.len() as u64,
                revision_of(&object.etag),
            )
            .with_last_modified(object.modified))
        })
    }

    fn list_page<'a>(
        &'a self,
        _request: ListRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<ListPageOutcome>> {
        Box::pin(async { Err(StorageError::InvalidRequest("not implemented".to_owned())) })
    }

    fn delete<'a>(
        &'a self,
        request: DeleteRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async move {
            let mut state = self.state.lock().unwrap();
            let Some(object) = state.objects.get(request.key.as_str()) else {
                return Err(not_found(&request.key));
            };
            if let Some(if_match) = &request.condition.if_match
                && object.etag != if_match.as_str()
            {
                return Err(StorageError::PreconditionFailed);
            }
            state.objects.remove(request.key.as_str());
            Ok(())
        })
    }

    fn copy<'a>(
        &'a self,
        _request: CopyRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<CopyOutcome>> {
        Box::pin(async { Err(StorageError::InvalidRequest("not implemented".to_owned())) })
    }

    fn create_multipart<'a>(
        &'a self,
        _request: CreateMultipartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<CreateMultipartOutcome>> {
        Box::pin(async move {
            self.multiparts.fetch_add(1, Ordering::SeqCst);
            let mut state = self.state.lock().unwrap();
            let n = state.next;
            state.next += 1;
            let upload_id = UploadId::new(format!("u{n}")).unwrap();
            state.uploads.insert(
                upload_id.as_str().to_owned(),
                FakeUpload {
                    parts: BTreeMap::new(),
                },
            );
            Ok(CreateMultipartOutcome { upload_id })
        })
    }

    fn upload_part<'a>(
        &'a self,
        request: UploadPartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<UploadPartOutcome>> {
        Box::pin(async move {
            self.parts.fetch_add(1, Ordering::SeqCst);
            let in_flight = self.parts_in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.parts_peak.fetch_max(in_flight, Ordering::SeqCst);
            let outcome = async {
                self.wait().await;
                if self.part_fault.load(Ordering::SeqCst) == request.part_number.get() {
                    return Err(StorageError::provider(
                        Some("InternalError".into()),
                        "the part upload failed",
                    ));
                }
                let mut state = self.state.lock().unwrap();
                let n = state.next;
                state.next += 1;
                let etag = format!("\"p{n}\"");
                let Some(upload) = state.uploads.get_mut(request.upload_id.as_str()) else {
                    return Err(StorageError::NoSuchUpload(
                        request.upload_id.as_str().to_owned(),
                    ));
                };
                upload.parts.insert(
                    request.part_number.get(),
                    FakePart {
                        data: request.data,
                        etag: etag.clone(),
                    },
                );
                Ok(UploadPartOutcome {
                    etag: Etag::new(etag).unwrap(),
                    checksum: None,
                })
            }
            .await;
            self.parts_in_flight.fetch_sub(1, Ordering::SeqCst);
            outcome
        })
    }

    fn complete_multipart<'a>(
        &'a self,
        request: CompleteMultipartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<CompleteMultipartOutcome>> {
        Box::pin(async move {
            self.complete_checksums
                .lock()
                .unwrap()
                .push(request.checksum.clone());
            let mut state = self.state.lock().unwrap();
            let fault = state.fault;
            if fault == CompleteFault::FailBeforeApply {
                return Err(StorageError::provider(
                    Some("InternalError".into()),
                    "complete failed before it landed",
                ));
            }
            if !state.condition_ok(request.key.as_str(), &request.condition) {
                return Err(StorageError::PreconditionFailed);
            }
            let Some(upload) = state.uploads.remove(request.upload_id.as_str()) else {
                return Err(StorageError::NoSuchUpload(
                    request.upload_id.as_str().to_owned(),
                ));
            };
            let mut data = Vec::new();
            for part in &request.parts {
                let Some(bytes) = upload.parts.get(&part.part_number.get()) else {
                    return Err(StorageError::InvalidRequest(format!(
                        "part {} was never uploaded",
                        part.part_number
                    )));
                };
                data.extend_from_slice(&bytes.data);
            }
            let etag = state.next_etag();
            let size = data.len() as u64;
            state.objects.insert(
                request.key.as_str().to_owned(),
                FakeObject {
                    data: Bytes::from(data),
                    etag: etag.clone(),
                    modified: SystemTime::now(),
                },
            );
            if fault == CompleteFault::LandThenFail {
                return Err(StorageError::provider(
                    Some("InternalError".into()),
                    "the object landed but the response was lost",
                ));
            }
            Ok(CompleteMultipartOutcome {
                revision: revision_of(&etag),
                size: Some(size),
                checksum: None,
            })
        })
    }

    fn abort_multipart<'a>(
        &'a self,
        request: AbortMultipartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async move {
            self.state
                .lock()
                .unwrap()
                .uploads
                .remove(request.upload_id.as_str());
            Ok(())
        })
    }

    fn list_parts<'a>(
        &'a self,
        request: ListPartsRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<ListPartsOutcome>> {
        Box::pin(async move {
            let state = self.state.lock().unwrap();
            let Some(upload) = state.uploads.get(request.upload_id.as_str()) else {
                return Err(StorageError::NoSuchUpload(
                    request.upload_id.as_str().to_owned(),
                ));
            };
            // one page is all this fake ever has; the resume path only needs to
            // see what the provider really holds
            let parts = upload
                .parts
                .iter()
                .filter(|(number, _)| {
                    request
                        .part_number_marker
                        .as_ref()
                        .is_none_or(|marker| **number > marker.get())
                })
                .map(|(number, part)| s3drive_core::PartInfo {
                    part_number: s3drive_core::PartNumber::new(*number).unwrap(),
                    etag: Some(Etag::new(part.etag.clone()).unwrap()),
                    size: part.data.len() as u64,
                    checksum: None,
                })
                .collect();
            Ok(ListPartsOutcome {
                parts,
                is_truncated: false,
                next_part_number_marker: None,
            })
        })
    }

    fn list_uploads<'a>(
        &'a self,
        _request: ListUploadsRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<ListUploadsOutcome>> {
        Box::pin(async { Err(StorageError::InvalidRequest("not implemented".to_owned())) })
    }
}

/// Everything a test needs, wired like production.
///
/// `dir` is a [`TestDir`] and the last field: the engine and its cache drop
/// first, and only then is the tree (staging files, cache blocks) removed.
pub struct Harness {
    pub engine: FileEngine,
    pub store: Arc<FakeStore>,
    pub index: SharedIndex,
    pub dir: TestDir,
}

impl Harness {
    /// A fresh engine over fresh in-memory metadata and a fresh fake bucket.
    pub async fn new() -> Self {
        Self::with_store(Arc::new(FakeStore::new())).await
    }

    /// Like [`Harness::new`] but over a store the test prepared (a provider
    /// with unconfirmed conditional writes, say).
    pub async fn with_store(store: Arc<FakeStore>) -> Self {
        Self::with_store_tuned(store, |config| config).await
    }

    /// [`Harness::with_store`] with a say in the engine configuration (the
    /// unconditional-commit cases).
    pub async fn with_store_tuned(
        store: Arc<FakeStore>,
        tune: impl FnOnce(EngineConfig) -> EngineConfig,
    ) -> Self {
        let dir = TestDir::new("fs-it");
        let db = MetadataDb::open_in_memory(
            NamespaceMode::Managed(ManagedConfig::default()),
            SystemTime::now(),
        )
        .unwrap();
        Self::over_tuned(shared_index(db), store, dir, tune).await
    }

    /// A fresh engine whose index runs in `mode` (the native-mode cases: same
    /// engine, different key rules).
    pub async fn in_mode(mode: NamespaceMode) -> Self {
        let dir = TestDir::new("fs-it");
        let db = MetadataDb::open_in_memory(mode, SystemTime::now()).unwrap();
        Self::over(shared_index(db), Arc::new(FakeStore::new()), dir).await
    }

    /// A fresh engine (managed mode, fresh bucket) whose `EngineConfig` the
    /// caller tunes -- the commit-shape cases need a part size and a put
    /// threshold of their own.
    pub async fn tuned(tune: impl FnOnce(EngineConfig) -> EngineConfig) -> Self {
        let dir = TestDir::new("fs-it");
        let db = MetadataDb::open_in_memory(
            NamespaceMode::Managed(ManagedConfig::default()),
            SystemTime::now(),
        )
        .unwrap();
        Self::over_tuned(shared_index(db), Arc::new(FakeStore::new()), dir, tune).await
    }

    /// A fresh engine whose conflict area decides by `policy`: the
    /// `on_conflict = "local" | "remote"` cases.
    pub async fn with_conflict_policy(policy: ConflictPolicy) -> Self {
        let dir = TestDir::new("fs-it");
        let db = MetadataDb::open_in_memory(
            NamespaceMode::Managed(ManagedConfig::default()),
            SystemTime::now(),
        )
        .unwrap();
        let area = dir.join("conflicts");
        Self::over_tuned(
            shared_index(db),
            Arc::new(FakeStore::new()),
            dir,
            move |config| config.with_conflicts(area, policy),
        )
        .await
    }

    /// The volume root id (what a Windows handle to `\` carries).
    pub async fn root_id(&self) -> EntryId {
        self.index.lock().await.root_id()
    }

    /// A second engine over the same metadata and bucket: the "after a
    /// restart" shape.
    pub async fn over(index: SharedIndex, store: Arc<FakeStore>, dir: TestDir) -> Self {
        Self::over_tuned(index, store, dir, |config| config).await
    }

    /// [`Harness::over`] with a say in the engine configuration (the
    /// store-deadline cases).
    pub async fn over_tuned(
        index: SharedIndex,
        store: Arc<FakeStore>,
        dir: TestDir,
        tune: impl FnOnce(EngineConfig) -> EngineConfig,
    ) -> Self {
        Self::over_full(index, store, dir, tune, None).await
    }

    /// [`Harness::over_tuned`] with a namespace catalog wired in, the way a
    /// managed mount wires one.
    pub async fn over_full(
        index: SharedIndex,
        store: Arc<FakeStore>,
        dir: TestDir,
        tune: impl FnOnce(EngineConfig) -> EngineConfig,
        catalog: Option<Arc<s3drive_catalog::CatalogMirror>>,
    ) -> Self {
        let config = CacheConfig::new(BLOCK, 1 << 20, 1 << 20, CacheMode::Standard).unwrap();
        let fetcher: Arc<dyn BlockFetcher> = block_fetcher(index.clone(), store.clone());
        let cache = Arc::new(
            CacheEngine::open(&dir.join("cache"), config, fetcher)
                .await
                .unwrap(),
        );
        let engine = FileEngine::with_shared_index(
            index.clone(),
            store.clone(),
            cache,
            tune(
                EngineConfig::new(dir.join("staging"))
                    .with_conflicts(dir.join("conflicts"), ConflictPolicy::Manual),
            ),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        let engine = match catalog {
            Some(catalog) => engine.with_catalog(catalog).unwrap(),
            None => engine,
        };
        Self {
            engine,
            store,
            index,
            dir,
        }
    }

    /// A fresh engine that gives every store call `limit` before calling it
    /// a timeout.
    pub async fn with_store_timeout(limit: Duration) -> Self {
        let dir = TestDir::new("fs-it");
        let db = MetadataDb::open_in_memory(
            NamespaceMode::Managed(ManagedConfig::default()),
            SystemTime::now(),
        )
        .unwrap();
        Self::over_tuned(
            shared_index(db),
            Arc::new(FakeStore::new()),
            dir,
            |config| config.with_store_timeout(limit),
        )
        .await
    }

    /// Create an empty file in the root and return its record.
    pub async fn create_file(&self, name: &str) -> EntryRecord {
        self.engine.create_file("", name).await.unwrap()
    }

    /// Bytes the bucket holds for an entry, if any.
    pub fn object(&self, entry: &EntryRecord) -> Option<Bytes> {
        self.store.object(&entry.object_key)
    }

    /// Drop the engine, keeping metadata and bucket for a "restart". The tree
    /// moves to the next harness, so it survives the restart and is removed
    /// when that one goes.
    pub fn restart(self) -> (SharedIndex, Arc<FakeStore>, TestDir) {
        (self.index, self.store, self.dir)
    }
}
