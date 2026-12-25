//! The two pieces every test here needs: a bucket that can be made to
//! misbehave on purpose, and a world that survives a "process death".
//!
//! ## why a second fake store
//!
//! the fs crate's test harness already has one, and it models exactly one
//! fault (a multipart complete that lands without answering). this one models
//! the rest of the ways a network lies: a part that dies mid-transfer, a
//! complete that fails before it applies, 412/409 at the worst moment, an
//! abort that fails, a listing that drops the connection, a read that comes
//! back short. every injection is one-shot and armed explicitly, so a test
//! names the exact failure it is about and nothing is random without a seed.
//!
//! ## why a world instead of a harness
//!
//! the durability story is about what survives a process that is not there
//! any more. an in-memory metadata store cannot demonstrate that. a [`World`]
//! owns a real sqlite file in WAL mode, a staging directory and a cache
//! directory; [`Session`] is one mounted engine over it; [`Session::crash`]
//! drops the engine the way a process death would and [`World::copy_state`]
//! copies the on-disk state (database, its WAL, staging, cache) so the next
//! mount sees exactly what a hard kill would have left behind, including a
//! journal that is not at a state boundary.

#![allow(clippy::unwrap_used, clippy::expect_used, dead_code)]

pub mod soak;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use bytes::Bytes;
use s3drive_cache::{CacheConfig, CacheEngine, CacheError, CacheMode};
use s3drive_core::{Etag, ObjectKey, ObjectMetadata, Revision, UploadId, WriteCondition};
use s3drive_fs::{
    Access, EngineConfig, FileEngine, FileHandle, FsError, SharedIndex, block_fetcher, shared_index,
};
use s3drive_metadata::{MetadataDb, MetadataError};
use s3drive_namespace::{EntryId, EntryRecord, ManagedConfig, NamespaceMode, NativeConfig};
use s3drive_storage::{
    AbortMultipartRequest, BoxFuture, Capabilities, CompleteMultipartOutcome,
    CompleteMultipartRequest, ConditionalWriteSupport, CopyOutcome, CopyRequest,
    CreateMultipartOutcome, CreateMultipartRequest, DeleteRequest, GetRangeOutcome,
    GetRangeRequest, HeadRequest, ListPageOutcome, ListPartsOutcome, ListPartsRequest, ListRequest,
    ListUploadsOutcome, ListUploadsRequest, ListedUpload, ObjectStore, PutOutcome, PutRequest,
    StorageError, UploadPartOutcome, UploadPartRequest,
};
use s3drive_testkit::TestDir;
use tokio_util::sync::CancellationToken;

/// Block size the small tests cache in: a handful of bytes spans blocks.
pub const TINY_BLOCK: u64 = 64;

/// Block size the byte-heavy crash tests use: a multipart part is a few
/// thousand blocks instead of eighty thousand, which keeps a re-upload in
/// milliseconds.
pub const BLOCK: u64 = 4096;

/// Provider minimum for a non-final multipart part. Anything smaller is
/// refused by `EngineConfig::validate`, so this is the part size for every
/// multipart test.
pub const PART: u64 = 5 * 1024 * 1024;

// ---------------------------------------------------------------------------
// deterministic pseudo randomness
// ---------------------------------------------------------------------------

/// SplitMix64. present so a "random" fault schedule is reproducible from a
/// seed and a failure prints the seed that reproduces it.
pub struct SplitMix64(u64);

impl SplitMix64 {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Uniform-ish value in `0..n`.
    pub fn below(&mut self, n: u64) -> u64 {
        assert!(n > 0);
        self.next_u64() % n
    }
}

/// Deterministic payload: same seed, same bytes, no allocator luck.
pub fn payload_of(seed: u64, len: u64) -> Vec<u8> {
    let mut state = SplitMix64::new(seed ^ 0x5AFE_BEEF);
    (0..len).map(|_| state.next_u64() as u8).collect()
}

// ---------------------------------------------------------------------------
// gates: a store call that parks until the test releases it
// ---------------------------------------------------------------------------

/// One handshake: the store says "I am here" and waits to be let go. no
/// sleeps, so a test that parks a commit can drive a reader in the window
/// with no timing assumptions at all.
#[derive(Debug, Default)]
pub struct Gate {
    started: tokio::sync::Notify,
    release: tokio::sync::Notify,
    reached: AtomicBool,
}

impl Gate {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Wait until the store reached the gated call.
    pub async fn wait_until_reached(&self) {
        self.started.notified().await;
    }

    /// Let the gated call go.
    pub fn open(&self) {
        self.release.notify_one();
    }

    /// Whether the store actually parked.
    pub fn reached(&self) -> bool {
        self.reached.load(Ordering::SeqCst)
    }

    async fn pass(&self) {
        self.reached.store(true, Ordering::SeqCst);
        self.started.notify_one();
        self.release.notified().await;
    }
}

// ---------------------------------------------------------------------------
// the bucket, and the ways it lies
// ---------------------------------------------------------------------------

/// What the next matching store call should do instead of its job. Armed
/// one-shot: a test says `store.arm(...)` right before the operation that
/// must hit it, so nothing else in the test is affected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Injection {
    /// `upload_part` for this part number dies after a partial transfer: the
    /// provider keeps nothing.
    PartInterrupted { part: u32 },
    /// `complete_multipart` applies the object and then loses its response.
    CompleteLandsThenFails,
    /// `complete_multipart` fails without touching the object.
    CompleteFailsBeforeApply,
    /// `complete_multipart` is rejected with 412.
    CompletePreconditionFailed,
    /// `complete_multipart` is rejected with 409.
    CompleteConflict,
    /// `complete_multipart` is rejected the way a provider rejects a body that
    /// does not match the checksum it was promised (`BadDigest`).
    CompleteChecksumMismatch,
    /// `abort_multipart` fails (the bucket keeps the parts).
    AbortFails,
    /// `put` applies the object and then loses its response (empty files).
    PutLandsThenFails,
    /// `list_uploads` drops the connection mid-listing.
    ListUploadsBreaks,
    /// `get_range` answers 206 with one byte missing (a truncated body).
    GetRangeShort,
    /// `head` answers 503.
    HeadUnavailable,
}

struct StoredObject {
    data: Bytes,
    etag: String,
}

struct StoredPart {
    data: Bytes,
    etag: String,
}

struct StoredUpload {
    parts: BTreeMap<u32, StoredPart>,
}

struct Bucket {
    objects: BTreeMap<String, StoredObject>,
    uploads: BTreeMap<String, StoredUpload>,
    next: u64,
}

impl Bucket {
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

#[derive(Default)]
struct Counters {
    puts: AtomicUsize,
    creates: AtomicUsize,
    parts: AtomicUsize,
    completes: AtomicUsize,
    aborts: AtomicUsize,
    heads: AtomicUsize,
    gets: AtomicUsize,
    lists: AtomicUsize,
    part_lists: AtomicUsize,
}

/// One bucket in memory, with an armable fault list. clone the `Arc`, never
/// the state.
pub struct FaultStore {
    state: Mutex<Bucket>,
    caps: Capabilities,
    armed: Mutex<Vec<Injection>>,
    gate: Mutex<Option<Arc<Gate>>>,
    after_apply: Mutex<Option<Arc<Gate>>>,
    complete_checksums: Mutex<Vec<Option<s3drive_core::Checksum>>>,
    counters: Counters,
}

impl FaultStore {
    pub fn new() -> Self {
        Self::with_checksums(Vec::new())
    }

    /// A bucket that advertises the given checksum algorithms — a provider that
    /// verified what it received, as far as this fake is concerned.
    pub fn with_checksums(algorithms: Vec<s3drive_core::ChecksumAlgorithm>) -> Self {
        Self {
            state: Mutex::new(Bucket {
                objects: BTreeMap::new(),
                uploads: BTreeMap::new(),
                next: 1,
            }),
            caps: Capabilities {
                conditional_writes: ConditionalWriteSupport::Confirmed,
                multipart: true,
                range_reads: true,
                checksums: algorithms,
                ..Capabilities::default()
            },
            armed: Mutex::new(Vec::new()),
            gate: Mutex::new(None),
            after_apply: Mutex::new(None),
            complete_checksums: Mutex::new(Vec::new()),
            counters: Counters::default(),
        }
    }

    pub fn arc() -> Arc<Self> {
        Arc::new(Self::new())
    }

    /// An `Arc` of a bucket that advertises checksums.
    pub fn arc_with_checksums(algorithms: Vec<s3drive_core::ChecksumAlgorithm>) -> Arc<Self> {
        Arc::new(Self::with_checksums(algorithms))
    }

    /// Arm one injection for the next matching call.
    pub fn arm(&self, injection: Injection) {
        self.armed.lock().unwrap().push(injection);
    }

    /// Arm several at once (an operation that fails and then cannot abort).
    pub fn arm_all(&self, injections: impl IntoIterator<Item = Injection>) {
        self.armed.lock().unwrap().extend(injections);
    }

    /// Park the next `complete_multipart` on `gate` until the test opens it.
    pub fn gate_complete(&self, gate: Arc<Gate>) {
        *self.gate.lock().unwrap() = Some(gate);
    }

    /// Park the next *successful* `complete_multipart` after the object has
    /// landed but before the call answers: the bucket already has the new
    /// bytes and nobody knows it yet.
    pub fn gate_complete_after_apply(&self, gate: Arc<Gate>) {
        *self.after_apply.lock().unwrap() = Some(gate);
    }

    /// Injections still waiting for a call that never came -- a test that
    /// armed something it did not hit should say so rather than pass quietly.
    pub fn pending_injections(&self) -> Vec<Injection> {
        self.armed.lock().unwrap().clone()
    }

    /// Bytes the bucket holds under `key`.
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
        let mut state = self.state.lock().unwrap();
        let etag = state.next_etag();
        state.objects.insert(
            key.to_owned(),
            StoredObject {
                data: Bytes::copy_from_slice(data),
                etag: etag.clone(),
            },
        );
        etag
    }

    pub fn upload_count(&self) -> usize {
        self.state.lock().unwrap().uploads.len()
    }

    pub fn object_count(&self) -> usize {
        self.state.lock().unwrap().objects.len()
    }

    pub fn puts(&self) -> usize {
        self.counters.puts.load(Ordering::SeqCst)
    }

    pub fn parts(&self) -> usize {
        self.counters.parts.load(Ordering::SeqCst)
    }

    /// How many multipart uploads were started: a resume continues one, a dead
    /// upload forces a new one.
    pub fn creates(&self) -> usize {
        self.counters.creates.load(Ordering::SeqCst)
    }

    pub fn completes(&self) -> usize {
        self.counters.completes.load(Ordering::SeqCst)
    }

    pub fn aborts(&self) -> usize {
        self.counters.aborts.load(Ordering::SeqCst)
    }

    pub fn lists(&self) -> usize {
        self.counters.lists.load(Ordering::SeqCst)
    }

    /// How many `list_parts` calls the store answered: the resume path asks the
    /// provider what it holds, and nothing else does.
    pub fn part_lists(&self) -> usize {
        self.counters.part_lists.load(Ordering::SeqCst)
    }

    /// The provider expired every in-progress upload the way a lifecycle rule
    /// does: the parts are gone, the ids are unknown.
    pub fn expire_uploads(&self) {
        self.state.lock().unwrap().uploads.clear();
    }

    /// The checksum every `complete_multipart` carried, in order.
    pub fn complete_checksums(&self) -> Vec<Option<s3drive_core::Checksum>> {
        self.complete_checksums.lock().unwrap().clone()
    }

    /// Take the first armed injection matching `wanted`.
    fn take(&self, wanted: impl Fn(&Injection) -> bool) -> Option<Injection> {
        let mut armed = self.armed.lock().unwrap();
        let position = armed.iter().position(wanted)?;
        Some(armed.remove(position))
    }
}

impl Default for FaultStore {
    fn default() -> Self {
        Self::new()
    }
}

fn not_found(key: &ObjectKey) -> StorageError {
    StorageError::NotFound { key: key.clone() }
}

fn revision_of(etag: &str) -> Revision {
    Revision::from_etag(Etag::new(etag).unwrap())
}

fn connection_dropped(what: &str) -> StorageError {
    StorageError::provider(
        Some("RequestTimeout".to_owned()),
        format!("the connection dropped during {what}"),
    )
}

type StoreResult<T> = std::result::Result<T, StorageError>;

impl ObjectStore for FaultStore {
    fn capabilities(&self) -> &Capabilities {
        &self.caps
    }

    fn get_range<'a>(
        &'a self,
        request: GetRangeRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<GetRangeOutcome>> {
        Box::pin(async move {
            self.counters.gets.fetch_add(1, Ordering::SeqCst);
            let short = self.take(|i| matches!(i, Injection::GetRangeShort));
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
            let mut data = if start >= len || end < start {
                Bytes::new()
            } else {
                object.data.slice(start as usize..=end as usize)
            };
            if short.is_some() && !data.is_empty() {
                // a 206 whose body stopped one byte early: the status line
                // said the range, the bytes did not arrive.
                data = data.slice(0..data.len() - 1);
            }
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
            self.counters.puts.fetch_add(1, Ordering::SeqCst);
            let lost = self.take(|i| matches!(i, Injection::PutLandsThenFails));
            let mut state = self.state.lock().unwrap();
            if !state.condition_ok(request.key.as_str(), &request.condition) {
                return Err(StorageError::PreconditionFailed);
            }
            let etag = state.next_etag();
            let size = request.data.len() as u64;
            state.objects.insert(
                request.key.as_str().to_owned(),
                StoredObject {
                    data: request.data,
                    etag: etag.clone(),
                },
            );
            if lost.is_some() {
                return Err(connection_dropped("put (the object landed)"));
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
            self.counters.heads.fetch_add(1, Ordering::SeqCst);
            if self
                .take(|i| matches!(i, Injection::HeadUnavailable))
                .is_some()
            {
                return Err(StorageError::provider(
                    Some("503".to_owned()),
                    "head is unavailable",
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
            ))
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
            self.counters.creates.fetch_add(1, Ordering::SeqCst);
            let mut state = self.state.lock().unwrap();
            let n = state.next;
            state.next += 1;
            let upload_id = UploadId::new(format!("u{n}")).unwrap();
            state.uploads.insert(
                upload_id.as_str().to_owned(),
                StoredUpload {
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
            self.counters.parts.fetch_add(1, Ordering::SeqCst);
            let interrupted = self.take(|injection| {
                matches!(injection, Injection::PartInterrupted { part } if *part == request.part_number.get())
            });
            if interrupted.is_some() {
                return Err(connection_dropped("upload_part"));
            }
            let mut state = self.state.lock().unwrap();
            let n = state.next;
            state.next += 1;
            let Some(upload) = state.uploads.get_mut(request.upload_id.as_str()) else {
                return Err(StorageError::NoSuchUpload(
                    request.upload_id.as_str().to_owned(),
                ));
            };
            let etag = format!("\"p{n}\"");
            upload.parts.insert(
                request.part_number.get(),
                StoredPart {
                    data: request.data,
                    etag: etag.clone(),
                },
            );
            Ok(UploadPartOutcome {
                etag: Etag::new(etag).unwrap(),
                checksum: None,
            })
        })
    }

    fn complete_multipart<'a>(
        &'a self,
        request: CompleteMultipartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<CompleteMultipartOutcome>> {
        Box::pin(async move {
            self.counters.completes.fetch_add(1, Ordering::SeqCst);
            self.complete_checksums
                .lock()
                .unwrap()
                .push(request.checksum.clone());
            let gate = self.gate.lock().unwrap().take();
            if let Some(gate) = gate {
                gate.pass().await;
            }
            let fault = self.take(|injection| {
                matches!(
                    injection,
                    Injection::CompleteLandsThenFails
                        | Injection::CompleteFailsBeforeApply
                        | Injection::CompletePreconditionFailed
                        | Injection::CompleteConflict
                        | Injection::CompleteChecksumMismatch
                )
            });
            // no awaits inside this block: the state lock must never be held
            // across a yield point, and the after-apply gate is one
            let outcome = {
                let mut state = self.state.lock().unwrap();
                (|| -> StoreResult<CompleteMultipartOutcome> {
                    match fault {
                        Some(Injection::CompleteFailsBeforeApply) => {
                            return Err(connection_dropped("complete_multipart (nothing landed)"));
                        }
                        Some(Injection::CompletePreconditionFailed) => {
                            return Err(StorageError::PreconditionFailed);
                        }
                        Some(Injection::CompleteConflict) => {
                            return Err(StorageError::ConditionalConflict);
                        }
                        Some(Injection::CompleteChecksumMismatch) => {
                            // exactly what a strict endpoint answers when the
                            // assembled object does not match the checksum it
                            // was promised
                            return Err(StorageError::provider(
                                Some("BadDigest".to_owned()),
                                "the checksum of the assembled object did not match",
                            ));
                        }
                        Some(Injection::CompleteLandsThenFails) => {
                            // apply below, then pretend the answer never arrived
                        }
                        _ => {}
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
                        StoredObject {
                            data: Bytes::from(data),
                            etag: etag.clone(),
                        },
                    );
                    if fault == Some(Injection::CompleteLandsThenFails) {
                        return Err(connection_dropped("complete_multipart (the object landed)"));
                    }
                    Ok(CompleteMultipartOutcome {
                        revision: revision_of(&etag),
                        size: Some(size),
                        checksum: None,
                    })
                })()
            };
            if outcome.is_ok() {
                let after = self.after_apply.lock().unwrap().take();
                if let Some(gate) = after {
                    gate.pass().await;
                }
            }
            outcome
        })
    }

    fn abort_multipart<'a>(
        &'a self,
        request: AbortMultipartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async move {
            self.counters.aborts.fetch_add(1, Ordering::SeqCst);
            if self.take(|i| matches!(i, Injection::AbortFails)).is_some() {
                return Err(connection_dropped("abort_multipart"));
            }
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
            self.counters.part_lists.fetch_add(1, Ordering::SeqCst);
            let state = self.state.lock().unwrap();
            let Some(upload) = state.uploads.get(request.upload_id.as_str()) else {
                return Err(StorageError::NoSuchUpload(
                    request.upload_id.as_str().to_owned(),
                ));
            };
            // one page: this bucket never holds more parts than a page, and the
            // resume path only needs to see what is really there
            let parts = upload
                .parts
                .iter()
                .filter_map(|(number, part)| {
                    if let Some(marker) = request.part_number_marker
                        && *number <= marker.get()
                    {
                        return None;
                    }
                    Some(s3drive_core::PartInfo {
                        part_number: s3drive_core::PartNumber::new(*number).ok()?,
                        etag: Etag::new(part.etag.clone()).ok(),
                        size: part.data.len() as u64,
                        checksum: None,
                    })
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
        Box::pin(async move {
            self.counters.lists.fetch_add(1, Ordering::SeqCst);
            if self
                .take(|i| matches!(i, Injection::ListUploadsBreaks))
                .is_some()
            {
                return Err(connection_dropped("list_uploads"));
            }
            let state = self.state.lock().unwrap();
            let uploads = state
                .uploads
                .keys()
                .map(|id| ListedUpload {
                    key: ObjectKey::new("any-key").unwrap(),
                    upload_id: UploadId::new(id.clone()).unwrap(),
                    // undated on purpose: an upload we cannot date is one no
                    // sweep is allowed to abort, and this fake never invents
                    // a timestamp it does not have
                    initiated: None,
                })
                .collect();
            Ok(ListUploadsOutcome {
                uploads,
                ..ListUploadsOutcome::default()
            })
        })
    }
}

// ---------------------------------------------------------------------------
// the world: on-disk metadata, staging, cache
// ---------------------------------------------------------------------------

/// The managed namespace mode with defaults (index-authoritative keys).
pub fn managed_mode() -> NamespaceMode {
    NamespaceMode::Managed(ManagedConfig::default())
}

/// The native namespace mode with an empty prefix (path becomes the key).
pub fn native_mode() -> NamespaceMode {
    NamespaceMode::Native(NativeConfig::new("").expect("empty prefix is valid"))
}

/// A volume's local state on disk. cheap to clone; the `Arc` inside `store`
/// is shared, everything else is a path.
///
/// The tree belongs to the last clone: `guard` removes it (database, its WAL,
/// staging, cache) when the last world or session over it is gone. A `World`
/// built from a path someone else made (`World::at`) carries no guard, because
/// that someone else owns the removal.
#[derive(Clone)]
pub struct World {
    pub root: PathBuf,
    pub store: Arc<FaultStore>,
    pub mode: NamespaceMode,
    pub block_size: u64,
    pub part_size: u64,
    /// How many parts of one commit may be on the wire at once. A test that
    /// counts part uploads wants this at 1, so the count is not a race.
    pub part_concurrency: usize,
    pub cache_mode: CacheMode,
    /// L1 (RAM) budget in bytes; `None` keeps the derived default.
    pub l1_capacity: Option<u64>,
    /// L2 (disk) budget in bytes; `None` keeps `block_size * 4096`.
    pub l2_capacity: Option<u64>,
    /// How long the metadata connection waits on a locked table before it
    /// reports `SQLITE_BUSY`. production default (5s) is the right shape for
    /// a mount; a test that locks the database on purpose wants less.
    pub busy_timeout: std::time::Duration,
    /// How hard sqlite is told to sync. `Full` is the production default and
    /// stays that way here; a long soak may ask for `Normal` because every
    /// simulated crash is a *process* death (the OS keeps the page cache), so
    /// the ordering being tested is the journal's, not the platter's.
    pub synchronous: s3drive_metadata::Synchronous,
    /// Where the sqlite file lives. siblings share it; a copy has its own.
    pub db_path: PathBuf,
    /// Removes the tree on the last drop. last field: everything a world opens
    /// lives under the tree, so nothing may still hold a file when it goes.
    guard: Option<TestDir>,
}

impl World {
    /// A fresh managed-mode world under the system temp directory.
    pub fn new(tag: &str) -> Self {
        Self::owned("fault", tag, managed_mode())
    }

    /// A fresh native-mode world: object keys are paths, so two worlds
    /// writing `a.txt` talk about the same bucket object.
    pub fn native(tag: &str) -> Self {
        Self::owned("fault", tag, native_mode())
    }

    fn owned(prefix: &str, tag: &str, mode: NamespaceMode) -> Self {
        let guard = TestDir::new(&format!("{prefix}-{tag}"));
        let root = guard.path().to_path_buf();
        Self::over(root.join("meta.db"), root, mode, Some(guard))
    }

    /// A world over an existing directory (the child process of the
    /// kill test rebuilds itself from a path).
    pub fn at(db_path: impl Into<PathBuf>, root: impl Into<PathBuf>, mode: NamespaceMode) -> Self {
        Self::over(db_path, root, mode, None)
    }

    fn over(
        db_path: impl Into<PathBuf>,
        root: impl Into<PathBuf>,
        mode: NamespaceMode,
        guard: Option<TestDir>,
    ) -> Self {
        Self {
            root: root.into(),
            store: FaultStore::arc(),
            mode,
            block_size: BLOCK,
            part_size: PART,
            part_concurrency: 4,
            cache_mode: CacheMode::Minimal,
            l1_capacity: None,
            l2_capacity: None,
            busy_timeout: std::time::Duration::from_secs(5),
            synchronous: s3drive_metadata::Synchronous::Full,
            db_path: db_path.into(),
            guard,
        }
    }

    /// Override the cache mode (the cache-corruption tests need L2).
    pub fn with_cache_mode(mut self, mode: CacheMode) -> Self {
        self.cache_mode = mode;
        self
    }

    /// Override the block size (tiny blocks for multi-block tests).
    pub fn with_block_size(mut self, block_size: u64) -> Self {
        self.block_size = block_size;
        self
    }

    /// Override how many parts of one commit are in flight.
    pub fn with_part_concurrency(mut self, concurrency: usize) -> Self {
        self.part_concurrency = concurrency;
        self
    }

    /// Override the L2 byte budget. A budget below one block is a legal
    /// config (`CacheConfig` only forbids zero) and its behaviour is what the
    /// resource tests pin: blocks that do not fit are refused, not looped on.
    pub fn with_l2_capacity(mut self, bytes: u64) -> Self {
        self.l2_capacity = Some(bytes);
        self
    }

    /// Override the L1 byte budget.
    pub fn with_l1_capacity(mut self, bytes: u64) -> Self {
        self.l1_capacity = Some(bytes);
        self
    }

    /// Shorter or longer metadata busy timeout.
    pub fn with_busy_timeout(mut self, limit: std::time::Duration) -> Self {
        self.busy_timeout = limit;
        self
    }

    /// How hard sqlite syncs on commit. see the field docs: a soak that
    /// simulates process death, not power loss, can turn the fsyncs down.
    pub fn with_synchronous(mut self, synchronous: s3drive_metadata::Synchronous) -> Self {
        self.synchronous = synchronous;
        self
    }

    /// Share one bucket between worlds without sharing their local state.
    pub fn with_store(mut self, store: Arc<FaultStore>) -> Self {
        self.store = store;
        self
    }

    pub fn staging_dir(&self) -> PathBuf {
        self.root.join("staging")
    }

    pub fn cache_dir(&self) -> PathBuf {
        self.root.join("cache")
    }

    /// The staging file an entry would use.
    pub fn staging_path(&self, id: EntryId) -> PathBuf {
        self.staging_dir().join(format!("{id}.stage"))
    }

    pub fn meta_files(&self) -> Vec<PathBuf> {
        let mut out = vec![self.db_path.clone()];
        for suffix in ["-wal", "-shm"] {
            let mut path = self.db_path.clone().into_os_string();
            path.push(suffix);
            out.push(PathBuf::from(path));
        }
        out
    }

    /// Mount an engine over this world: open the database (running
    /// migrations and WAL recovery, exactly like a service start), open the
    /// block cache, wire the engine.
    ///
    /// # Panics
    ///
    /// When anything on the local disk refuses the mount. Tests that are
    /// *about* a host refusing (ACL, read-only, no space) use
    /// [`World::try_mount`] instead: an expectation there would hide the
    /// exact error they came to look at.
    pub async fn mount(&self) -> Session {
        self.try_mount().await.expect("the world must mount")
    }

    /// [`World::mount`] with the failure kept typed, so a resource test can
    /// say *which* layer refused instead of catching a panic.
    pub async fn try_mount(&self) -> Result<Session, MountFailure> {
        let db = MetadataDb::open_with_options(
            &self.db_path,
            self.mode.clone(),
            SystemTime::now(),
            s3drive_metadata::OpenOptions {
                busy_timeout: self.busy_timeout,
                synchronous: self.synchronous,
            },
        )
        .map_err(MountFailure::Metadata)?;
        let index: SharedIndex = shared_index(db);
        let capacity = self.block_size.saturating_mul(4096);
        let l1 = self.l1_capacity.unwrap_or(capacity);
        let l2 = self.l2_capacity.unwrap_or(capacity);
        let config = CacheConfig::new(self.block_size, l1, l2, self.cache_mode)
            .map_err(MountFailure::Cache)?;
        let fetcher = block_fetcher(index.clone(), self.store.clone());
        let cache = Arc::new(
            CacheEngine::open(self.cache_dir(), config, fetcher)
                .await
                .map_err(MountFailure::Cache)?,
        );
        let engine = FileEngine::with_shared_index(
            index,
            self.store.clone(),
            cache,
            EngineConfig::new(self.staging_dir())
                .with_part_size(self.part_size)
                .with_part_concurrency(self.part_concurrency)
                // the suite is about the multipart lifecycle -- interrupted
                // parts, orphan sweeps, lost completions -- so every commit
                // takes it, whatever the production threshold would do with a
                // payload this size
                .with_put_threshold(0),
            CancellationToken::new(),
        )
        .await
        .map_err(MountFailure::Engine)?;
        Ok(Session {
            engine,
            world: self.clone(),
        })
    }

    /// A sibling world: same bucket, same database file, its own cache and
    /// staging directories. the shape of a second reader on one volume.
    pub fn sibling(&self, tag: &str) -> Self {
        let mut world = self.clone();
        world.root = self.root.join(format!("sibling-{tag}"));
        std::fs::create_dir_all(world.root.join("staging")).unwrap();
        world
    }

    /// Copy the on-disk files -- database, its WAL, staging, cache -- into a
    /// fresh root. the absolute paths stored inside the database still point
    /// at the original tree, so a copy is for *attacking*: open-time checks,
    /// scans, corruption. never mount a copy and expect it to resume work.
    pub fn copy_state(&self, tag: &str) -> Self {
        let root = self.root.join(format!("copy-{tag}"));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let db_path = root.join("meta.db");
        copy_if_exists(&self.db_path, &db_path);
        let mut wal = self.db_path.clone().into_os_string();
        wal.push("-wal");
        let mut wal_dest = db_path.clone().into_os_string();
        wal_dest.push("-wal");
        copy_if_exists(Path::new(&wal), Path::new(&wal_dest));
        // the -shm is the shared-memory map of the writer; sqlite rebuilds it
        // from the WAL, and copying a stale one is asking for a false failure
        copy_tree(&self.staging_dir(), &root.join("staging"));
        copy_tree(&self.cache_dir(), &root.join("cache"));
        let mut world = self.clone();
        world.root = root;
        world.db_path = db_path;
        world
    }
}

/// One mounted engine plus the world it runs on.
pub struct Session {
    pub engine: FileEngine,
    pub world: World,
}

/// Which layer of a mount refused a host that cannot take it. Three layers
/// open in order, and a resource test cares *which* one said no: the cache
/// directory and the staging directory are separate failures with separate
/// blast radii.
#[derive(Debug)]
pub enum MountFailure {
    /// The sqlite database (or its directory) would not open.
    Metadata(MetadataError),
    /// The block cache would not open.
    Cache(CacheError),
    /// The engine would not start -- in practice, the staging directory.
    Engine(FsError),
}

impl std::fmt::Display for MountFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Metadata(error) => write!(f, "metadata: {error}"),
            Self::Cache(error) => write!(f, "cache: {error}"),
            Self::Engine(error) => write!(f, "engine: {error}"),
        }
    }
}

impl Session {
    pub fn index(&self) -> SharedIndex {
        self.engine.index()
    }

    pub fn staging_path(&self, id: EntryId) -> PathBuf {
        self.world.staging_path(id)
    }

    /// Create a file and stage `data` into it without flushing. the returned
    /// handle is not closed: closing would commit, and these tests are about
    /// what a crash does to a commit that has not happened.
    pub async fn stage_write(&self, name: &str, data: &[u8]) -> (EntryRecord, FileHandle) {
        self.try_stage_write(name, data)
            .await
            .expect("the write must land in staging")
    }

    /// [`Session::stage_write`] with the failure kept: the host refusing a
    /// staging write is a `FsError`, not a panic.
    pub async fn try_stage_write(
        &self,
        name: &str,
        data: &[u8],
    ) -> Result<(EntryRecord, FileHandle), FsError> {
        let entry = self.engine.create_file("", name).await?;
        let handle = self.engine.open_entry(entry, Access::ReadWrite).await?;
        handle.write_at(0, data).await?;
        let entry = self.engine.getattr(name).await?;
        Ok((entry, handle))
    }

    /// Create a file, write `data` and close the handle: one committed
    /// revision, no staging left over.
    pub async fn commit_write(&self, name: &str, data: &[u8]) -> EntryRecord {
        self.try_commit_write(name, data)
            .await
            .expect("the close must commit")
    }

    /// [`Session::commit_write`] with the failure kept.
    pub async fn try_commit_write(&self, name: &str, data: &[u8]) -> Result<EntryRecord, FsError> {
        let (entry, handle) = self.try_stage_write(name, data).await?;
        handle.close().await?;
        self.engine.getattr_by_id(entry.id).await
    }

    /// Read a whole file through the engine.
    pub async fn read_all(&self, name: &str) -> Bytes {
        self.try_read_all(name).await.expect("read must succeed")
    }

    /// [`Session::read_all`] without the expectation: a test that is about a
    /// read *failing* needs the error, not a panic.
    pub async fn try_read_all(&self, name: &str) -> Result<Bytes, s3drive_fs::FsError> {
        let entry = self.engine.getattr(name).await?;
        let handle = self.engine.open(name, Access::Read).await?;
        let data = handle
            .read_at(
                0,
                usize::try_from(entry.size).map_err(|_| {
                    s3drive_fs::FsError::InvalidConfig("test file does not fit usize".to_owned())
                })?,
            )
            .await?;
        handle.close().await?;
        Ok(data)
    }

    /// Stop the engine the way a process death does: no flush, no cleanup, no
    /// goodbye. the disk stays exactly where it was, so the next
    /// [`World::mount`] finds the same database, journal and staging files --
    /// which is what makes a "crash" test meaningful without killing anything.
    ///
    /// (what a hard kill adds on top is an uncheckpointed WAL; `tests/process_kill.rs`
    /// covers that with a real killed child.)
    pub fn crash(self) -> World {
        drop(self.engine);
        self.world
    }
}

fn copy_if_exists(from: &Path, to: &Path) {
    if from.exists() {
        std::fs::copy(from, to).unwrap();
    }
}

fn copy_tree(from: &Path, to: &Path) {
    if !from.exists() {
        return;
    }
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// Every `.bin`/`.meta` pair in a cache directory, sorted so a test picks
/// the same file every run.
pub fn cache_files(cache_root: &Path) -> Vec<PathBuf> {
    let blocks = cache_root.join("s3drive-cache-v1").join("blocks");
    let mut files: Vec<PathBuf> = std::fs::read_dir(&blocks)
        .map(|entries| entries.filter_map(|e| e.ok().map(|e| e.path())).collect())
        .unwrap_or_default();
    files.sort();
    files
}

/// The one-line summary of what a recovery pass did, for failure messages.
pub fn describe(report: &s3drive_fs::RecoveryReport) -> String {
    format!(
        "examined={} resumed={:?} rolled_back={:?} conflicts={:?} deferred={:?} purged={:?} \
         cleaned={:?} failed={:?}",
        report.examined,
        report.resumed,
        report.rolled_back,
        report.conflicts,
        report.deferred,
        report.purged,
        report.cleaned,
        report
            .failed
            .iter()
            .map(|failure| failure.reason.clone())
            .collect::<Vec<_>>()
    )
}
