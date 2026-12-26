//! Shared fixtures for the collector tests: a real `PoolCatalog` on a
//! `TestDir`, a scripted `PieceDeleter`, and an in-memory control bucket that
//! honors conditional writes and carries `Last-Modified` like a member does.

#![allow(clippy::unwrap_used, clippy::expect_used, dead_code, missing_docs)]

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use s3drive_catalog::federation::control::MacKey;
use s3drive_catalog::pool::gc::MAX_GC_BATCH;
use s3drive_catalog::pool::model::{
    Checksum, ChunkEncoding, ChunkId, FileRef, PieceRole, PieceState,
};
use s3drive_catalog::pool::{
    GenerationCommit, NewChunk, NewChunkRef, NewPiece, PoolCatalog, PoolMeta, chunk_insert,
    commit_generation, piece_upsert, tombstone_file,
};
use s3drive_core::{Etag, ObjectKey, ReadCondition, Revision, WriteCondition};
use s3drive_gc::{GcCtx, PieceDeleteOutcome, PieceDeleteRequest, PieceDeleter};
use s3drive_storage::{
    AbortMultipartRequest, BoxFuture, Capabilities, CompleteMultipartOutcome,
    CompleteMultipartRequest, ConditionalWriteSupport, CopyOutcome, CopyRequest,
    CreateMultipartOutcome, CreateMultipartRequest, DeleteRequest, GetRangeOutcome,
    GetRangeRequest, HeadRequest, ListPageOutcome, ListPartsOutcome, ListPartsRequest, ListRequest,
    ListUploadsOutcome, ListUploadsRequest, ObjectMetadata, ObjectStore, PutOutcome, PutRequest,
    StorageError, UploadPartOutcome, UploadPartRequest,
};
use s3drive_testkit::TestDir;
use s3drive_transaction::ChunkControlPlane;
use tokio_util::sync::CancellationToken;

pub const NOW: u64 = 1_700_000_000_000;
pub const BLOCK: u64 = 1_048_576;
pub const EPOCH: &str = "0b6f0c1e-0000-4000-8000-000000000001";
pub const CHECKSUM: &str = "sha256:AAAA";

pub fn hex64(tag: u8, n: u64) -> String {
    format!("{tag:02x}{n:062x}")
}

pub fn chunk(n: u64) -> ChunkId {
    ChunkId::parse(&hex64(0xaa, n)).unwrap()
}

pub fn chunk_hex(n: u64) -> String {
    hex64(0xaa, n)
}

/// The derived file ref of one logical key (`blake3(file_key)`).
pub fn file_ref(key: &str) -> FileRef {
    FileRef::of_key(key)
}

/// One control-plane manifest key in this build's layout for `key`.
pub fn manifest_key_of(key: &str, generation: u64) -> String {
    format!(
        ".s3drive/chunks/manifests/{}/{generation:020}.cbor",
        file_ref(key).as_str()
    )
}

/// One control-plane head key in this build's layout for `key`.
pub fn head_key_of(key: &str) -> String {
    format!(".s3drive/chunks/heads/{}.json", file_ref(key).as_str())
}

pub fn sha(n: u64) -> String {
    hex64(0xc0, n)
}

pub fn raw_physical(n: u64) -> String {
    format!("s3drive/chunks/r/{}/{}", &chunk_hex(n)[..2], chunk_hex(n))
}

pub fn ec_physical(n: u64, shard: u8) -> String {
    format!(
        "s3drive/chunks/e/{}/{}/{}",
        &chunk_hex(n)[..2],
        chunk_hex(n),
        shard
    )
}

pub fn blocks_digest(n: u64) -> String {
    hex64(0xdd, n)
}

pub fn checksum() -> Checksum {
    Checksum::parse(CHECKSUM).unwrap()
}

/// One control-plane manifest key in this build's layout (arbitrary ref id).
pub fn manifest_key(ref_n: u64, generation: u64) -> String {
    format!(
        ".s3drive/chunks/manifests/{}/{generation:020}.cbor",
        hex64(0xbb, ref_n)
    )
}

/// One control-plane head key in this build's layout (arbitrary ref id).
pub fn head_key(ref_n: u64) -> String {
    format!(".s3drive/chunks/heads/{}.json", hex64(0xbb, ref_n))
}

// ---------------------------------------------------------------------------
// in-memory conditional bucket
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct FakeObject {
    data: Bytes,
    etag: String,
    last_modified: SystemTime,
}

struct State {
    objects: BTreeMap<String, FakeObject>,
    next: u64,
}

impl State {
    fn next_etag(&mut self) -> String {
        self.next += 1;
        format!("\"e{}\"", self.next)
    }
}

/// A member bucket in memory: conditional put/delete, `head` and paginated
/// `list_page`, with `Last-Modified` on every object.
pub struct FakeBucket {
    state: Mutex<State>,
    caps: Capabilities,
    puts: AtomicU64,
    gets: AtomicU64,
    lists: AtomicU64,
    deletes: AtomicU64,
    heads: AtomicU64,
    reject_condition: AtomicBool,
    no_etag: AtomicBool,
    no_time: AtomicBool,
    conditional_delete: AtomicBool,
}

impl FakeBucket {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State {
                objects: BTreeMap::new(),
                next: 0,
            }),
            caps: Capabilities {
                conditional_writes: ConditionalWriteSupport::Confirmed,
                multipart: false,
                range_reads: true,
                checksums: Vec::new(),
                ..Capabilities::default()
            },
            puts: AtomicU64::new(0),
            gets: AtomicU64::new(0),
            lists: AtomicU64::new(0),
            deletes: AtomicU64::new(0),
            heads: AtomicU64::new(0),
            reject_condition: AtomicBool::new(false),
            no_etag: AtomicBool::new(false),
            no_time: AtomicBool::new(false),
            conditional_delete: AtomicBool::new(true),
        })
    }

    fn at(moment_ms: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_millis(moment_ms)
    }

    /// Write an object directly (not through the control plane), stamped at
    /// `moment_ms`. Overwrites an existing key with fresh bytes and etag.
    pub fn put_external_at(&self, key: &str, body: &[u8], moment_ms: u64) -> String {
        let mut state = self.state.lock().unwrap();
        let etag = state.next_etag();
        state.objects.insert(
            key.to_owned(),
            FakeObject {
                data: Bytes::copy_from_slice(body),
                etag: etag.clone(),
                last_modified: Self::at(moment_ms),
            },
        );
        etag
    }

    pub fn object(&self, key: &str) -> Option<Bytes> {
        self.state
            .lock()
            .unwrap()
            .objects
            .get(key)
            .map(|object| object.data.clone())
    }

    pub fn keys(&self) -> Vec<String> {
        self.state.lock().unwrap().objects.keys().cloned().collect()
    }

    /// Make every conditional delete answer 412 (something rewrote the object).
    pub fn reject_condition(&self, reject: bool) {
        self.reject_condition.store(reject, Ordering::SeqCst);
    }

    /// Answer `head` without an etag (a member that does not tell).
    pub fn hide_etag(&self, hide: bool) {
        self.no_etag.store(hide, Ordering::SeqCst);
    }

    /// Answer `head`/`list` without `Last-Modified`.
    pub fn hide_time(&self, hide: bool) {
        self.no_time.store(hide, Ordering::SeqCst);
    }

    /// Whether this member's adapter claims conditional deletes.
    pub fn confirm_conditional_delete(&self, confirm: bool) {
        self.conditional_delete.store(confirm, Ordering::SeqCst);
    }

    pub fn counts(&self) -> BucketCounts {
        BucketCounts {
            deletes: self.deletes.load(Ordering::SeqCst),
            heads: self.heads.load(Ordering::SeqCst),
            lists: self.lists.load(Ordering::SeqCst),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BucketCounts {
    pub deletes: u64,
    pub heads: u64,
    pub lists: u64,
}

fn metadata(key: &str, object: &FakeObject, with_time: bool, with_etag: bool) -> ObjectMetadata {
    let revision = if with_etag {
        Revision::from_etag(Etag::new(object.etag.clone()).unwrap())
    } else {
        Revision::default()
    };
    let mut meta = ObjectMetadata::new(
        ObjectKey::new(key).unwrap(),
        object.data.len() as u64,
        revision,
    );
    if with_time {
        meta = meta.with_last_modified(object.last_modified);
    }
    meta
}

impl ObjectStore for FakeBucket {
    fn capabilities(&self) -> &Capabilities {
        &self.caps
    }

    fn conditional_delete(&self) -> ConditionalWriteSupport {
        if self.conditional_delete.load(Ordering::SeqCst) {
            ConditionalWriteSupport::Confirmed
        } else {
            ConditionalWriteSupport::Unavailable
        }
    }

    fn get_range<'a>(
        &'a self,
        request: GetRangeRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<GetRangeOutcome, StorageError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(StorageError::Cancelled);
            }
            self.gets.fetch_add(1, Ordering::SeqCst);
            let state = self.state.lock().unwrap();
            let object =
                state
                    .objects
                    .get(request.key.as_str())
                    .ok_or_else(|| StorageError::NotFound {
                        key: request.key.clone(),
                    })?;
            let len = object.data.len();
            let start = usize::try_from(request.range.start()).unwrap_or(usize::MAX);
            if start > len {
                return Err(StorageError::InvalidRequest(
                    "range past the end".to_owned(),
                ));
            }
            let end = request
                .range
                .end_inclusive()
                .map(|end| usize::try_from(end).unwrap_or(usize::MAX) + 1)
                .map_or(len, |end| end.min(len));
            Ok(GetRangeOutcome {
                data: object.data.slice(start..end.max(start)),
                revision: Revision::from_etag(Etag::new(object.etag.clone()).unwrap()),
                total_size: Some(len as u64),
                checksum: None,
            })
        })
    }

    fn put<'a>(
        &'a self,
        request: PutRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<PutOutcome, StorageError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(StorageError::Cancelled);
            }
            let mut state = self.state.lock().unwrap();
            let existing = state.objects.get(request.key.as_str()).cloned();
            let holds = match &request.condition {
                WriteCondition::Unconditional => true,
                WriteCondition::CreateNew => existing.is_none(),
                WriteCondition::MatchEtag(etag) => {
                    existing.is_some_and(|object| object.etag == etag.as_str())
                }
                WriteCondition::MatchRevision(revision) => match (&revision.etag, &existing) {
                    (Some(etag), Some(object)) => object.etag == etag.as_str(),
                    _ => false,
                },
            };
            if !holds {
                return Err(StorageError::PreconditionFailed);
            }
            self.puts.fetch_add(1, Ordering::SeqCst);
            let etag = state.next_etag();
            let size = request.data.len() as u64;
            state.objects.insert(
                request.key.as_str().to_owned(),
                FakeObject {
                    data: request.data,
                    etag: etag.clone(),
                    last_modified: SystemTime::now(),
                },
            );
            Ok(PutOutcome {
                key: request.key,
                revision: Revision::from_etag(Etag::new(etag).unwrap()),
                size,
                checksum: None,
            })
        })
    }

    fn head<'a>(
        &'a self,
        request: HeadRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ObjectMetadata, StorageError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(StorageError::Cancelled);
            }
            self.heads.fetch_add(1, Ordering::SeqCst);
            let state = self.state.lock().unwrap();
            let object =
                state
                    .objects
                    .get(request.key.as_str())
                    .ok_or_else(|| StorageError::NotFound {
                        key: request.key.clone(),
                    })?;
            Ok(metadata(
                request.key.as_str(),
                object,
                !self.no_time.load(Ordering::SeqCst),
                !self.no_etag.load(Ordering::SeqCst),
            ))
        })
    }

    fn list_page<'a>(
        &'a self,
        request: ListRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPageOutcome, StorageError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(StorageError::Cancelled);
            }
            request.validate()?;
            self.lists.fetch_add(1, Ordering::SeqCst);
            let state = self.state.lock().unwrap();
            let with_time = !self.no_time.load(Ordering::SeqCst);
            let items: Vec<ObjectMetadata> = state
                .objects
                .iter()
                .filter(|(key, _)| key.starts_with(&request.prefix))
                .map(|(key, object)| metadata(key, object, with_time, true))
                .collect();
            let start = request
                .continuation_token
                .as_deref()
                .and_then(|token| token.parse::<usize>().ok())
                .unwrap_or(0)
                .min(items.len());
            let end = (start + request.max_keys as usize).min(items.len());
            let is_truncated = end < items.len();
            Ok(ListPageOutcome {
                entries: items[start..end].to_vec(),
                common_prefixes: Vec::new(),
                is_truncated,
                next_continuation_token: is_truncated.then(|| end.to_string()),
            })
        })
    }

    fn delete<'a>(
        &'a self,
        request: DeleteRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(StorageError::Cancelled);
            }
            self.deletes.fetch_add(1, Ordering::SeqCst);
            let mut state = self.state.lock().unwrap();
            let object =
                state
                    .objects
                    .get(request.key.as_str())
                    .ok_or_else(|| StorageError::NotFound {
                        key: request.key.clone(),
                    })?;
            if self.reject_condition.load(Ordering::SeqCst) {
                return Err(StorageError::PreconditionFailed);
            }
            if request.condition.if_match.is_none() && !request.condition.is_unconditional() {
                return Err(StorageError::InvalidRequest(
                    "unsupported read condition".to_owned(),
                ));
            }
            if let Some(etag) = &request.condition.if_match
                && object.etag != etag.as_str()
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
    ) -> BoxFuture<'a, Result<CopyOutcome, StorageError>> {
        Box::pin(async { Err(StorageError::InvalidRequest("copy not used".to_owned())) })
    }

    fn create_multipart<'a>(
        &'a self,
        _request: CreateMultipartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CreateMultipartOutcome, StorageError>> {
        Box::pin(async {
            Err(StorageError::InvalidRequest(
                "multipart not used".to_owned(),
            ))
        })
    }

    fn upload_part<'a>(
        &'a self,
        _request: UploadPartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<UploadPartOutcome, StorageError>> {
        Box::pin(async {
            Err(StorageError::InvalidRequest(
                "multipart not used".to_owned(),
            ))
        })
    }

    fn complete_multipart<'a>(
        &'a self,
        _request: CompleteMultipartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CompleteMultipartOutcome, StorageError>> {
        Box::pin(async {
            Err(StorageError::InvalidRequest(
                "multipart not used".to_owned(),
            ))
        })
    }

    fn abort_multipart<'a>(
        &'a self,
        _request: AbortMultipartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async {
            Err(StorageError::InvalidRequest(
                "multipart not used".to_owned(),
            ))
        })
    }

    fn list_parts<'a>(
        &'a self,
        _request: ListPartsRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPartsOutcome, StorageError>> {
        Box::pin(async {
            Err(StorageError::InvalidRequest(
                "multipart not used".to_owned(),
            ))
        })
    }

    fn list_uploads<'a>(
        &'a self,
        _request: ListUploadsRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListUploadsOutcome, StorageError>> {
        Box::pin(async {
            Err(StorageError::InvalidRequest(
                "multipart not used".to_owned(),
            ))
        })
    }
}

// ---------------------------------------------------------------------------
// scripted piece deleter
// ---------------------------------------------------------------------------

/// A `PieceDeleter` whose answers are scripted per `(member, piece_index,
/// physical_key)`; the default answer is `Deleted`. Every call is recorded with
/// the etag it carried so tests can pin the condition.
pub struct FakeDeleter {
    outcomes: Mutex<HashMap<String, VecDeque<PieceDeleteOutcome>>>,
    calls: Mutex<Vec<PieceDeleteRequest>>,
    conditional_delete: Mutex<HashMap<String, ConditionalWriteSupport>>,
}

impl FakeDeleter {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            outcomes: Mutex::new(HashMap::new()),
            calls: Mutex::new(Vec::new()),
            conditional_delete: Mutex::new(HashMap::new()),
        })
    }

    /// Answer what this member's adapter says about `DeleteObject` with
    /// `If-Match`. Members not mentioned here confirm it (the common fixture).
    pub fn set_conditional_delete(&self, member: &str, support: ConditionalWriteSupport) {
        self.conditional_delete
            .lock()
            .unwrap()
            .insert(member.to_owned(), support);
    }

    fn slot(member: &str, piece_index: u8, physical: &str) -> String {
        format!("{member}:{piece_index}:{physical}")
    }

    /// Queue answers for one piece; the last one repeats.
    pub fn script(
        &self,
        member: &str,
        piece_index: u8,
        physical: &str,
        outcomes: Vec<PieceDeleteOutcome>,
    ) {
        self.outcomes
            .lock()
            .unwrap()
            .insert(Self::slot(member, piece_index, physical), outcomes.into());
    }

    pub fn calls(&self) -> Vec<PieceDeleteRequest> {
        self.calls.lock().unwrap().clone()
    }
}

impl PieceDeleter for FakeDeleter {
    fn conditional_delete_support(&self, member_id: &str) -> ConditionalWriteSupport {
        self.conditional_delete
            .lock()
            .unwrap()
            .get(member_id)
            .copied()
            .unwrap_or(ConditionalWriteSupport::Confirmed)
    }

    fn delete_piece<'a>(
        &'a self,
        request: &'a PieceDeleteRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, PieceDeleteOutcome> {
        let request = request.clone();
        Box::pin(async move {
            self.calls.lock().unwrap().push(request.clone());
            if cancel.is_cancelled() {
                return PieceDeleteOutcome::Cancelled;
            }
            let key = Self::slot(
                &request.member_id,
                request.piece_index,
                &request.physical_key,
            );
            let mut outcomes = self.outcomes.lock().unwrap();
            match outcomes.get_mut(&key) {
                Some(queue) if queue.len() > 1 => queue.pop_front().unwrap(),
                Some(queue) => queue
                    .front()
                    .cloned()
                    .unwrap_or(PieceDeleteOutcome::Deleted),
                None => PieceDeleteOutcome::Deleted,
            }
        })
    }
}

// ---------------------------------------------------------------------------
// catalog + control fixture
// ---------------------------------------------------------------------------

/// One test world: real catalog on disk, in-memory control bucket with a real
/// control plane, scripted deleter.
pub struct Fixture {
    pub catalog: Mutex<PoolCatalog>,
    pub bucket: Arc<FakeBucket>,
    pub control: ChunkControlPlane,
    pub deleter: Arc<FakeDeleter>,
    pub path: PathBuf,
    pub _dir: TestDir,
}

impl Fixture {
    pub fn new(tag: &str) -> Self {
        let dir = TestDir::new(tag);
        let path = dir.join("catalog.db");
        let catalog = PoolCatalog::open(&path, PoolMeta::new("pool"), NOW).unwrap();
        let bucket = FakeBucket::new();
        let control =
            ChunkControlPlane::new(bucket.clone(), ".s3drive", EPOCH, MacKey::new([7u8; 32]))
                .unwrap();
        let fixture = Self {
            catalog: Mutex::new(catalog),
            bucket,
            control,
            deleter: FakeDeleter::new(),
            path,
            _dir: dir,
        };
        for id in ["m1", "m2", "m3", "m4", "m5", "m6"] {
            fixture.add_member(id);
        }
        fixture
    }

    pub fn ctx(&self) -> GcCtx<'_> {
        GcCtx {
            catalog: &self.catalog,
            pieces: self.deleter.clone(),
            control: &self.control,
            control_store: self.bucket.clone(),
        }
    }

    pub fn write<T>(
        &self,
        f: impl FnOnce(&mut rusqlite::Transaction<'_>) -> Result<T, s3drive_gc::GcError>,
    ) -> T {
        self.catalog.lock().unwrap().write_immediate(f).unwrap()
    }

    pub fn read<T>(
        &self,
        f: impl FnOnce(&rusqlite::Connection) -> Result<T, s3drive_catalog::pool::FederationError>,
    ) -> T {
        self.catalog.lock().unwrap().read(f).unwrap()
    }

    fn add_member(&self, id: &str) {
        self.write(|tx| {
            tx.execute(
                "INSERT INTO members(id, provider, endpoint, region, bucket, prefix, mode, weight,
                     capacity_limit, failure_domain, health, lifecycle, health_at_ms, added_at_ms,
                     detached_at_ms)
                 VALUES (?1, 's3', ?2, 'eu', 'pool', ?3, 'managed', 1, NULL, ?4, 'healthy',
                     'attached', NULL, 10, NULL)",
                rusqlite::params![id, format!("https://{id}.example"), format!("p/{id}/"), id],
            )?;
            Ok(())
        });
    }

    /// Insert a chunk row, ready, with one block digest per MiB.
    pub fn add_chunk(&self, n: u64, size: u64, encoding: ChunkEncoding, copies: u8) {
        let blocks = size.div_ceil(BLOCK) as usize;
        let mut digests = Vec::with_capacity(blocks * 32);
        for block in 0..blocks {
            digests.extend_from_slice(&[block as u8; 32]);
        }
        self.write(|tx| {
            chunk_insert(
                tx,
                NewChunk::new(chunk(n), size, checksum(), encoding, copies, digests, NOW)
                    .with_ready(true),
            )?;
            Ok(())
        });
    }

    pub fn chunk_row(&self, n: u64) -> Option<s3drive_catalog::pool::model::ChunkRow> {
        self.catalog
            .lock()
            .unwrap()
            .read(|conn| s3drive_catalog::pool::chunk_get(conn, &chunk(n)))
            .unwrap()
    }

    pub fn add_piece(
        &self,
        chunk_n: u64,
        piece_index: u8,
        role: PieceRole,
        member: &str,
        physical: &str,
        etag: Option<&str>,
    ) {
        let chunk_id = chunk(chunk_n);
        let row = self.chunk_row(chunk_n).unwrap();
        let size = row.size;
        let piece_bytes = match role {
            PieceRole::Shard => u64::from(s3drive_capacity::shard_size_for(size)),
            _ => size,
        };
        let shard = match row.encoding {
            ChunkEncoding::Ec42 => Some(piece_index),
            ChunkEncoding::Raw => None,
        };
        let prefix = format!("p/{member}/");
        let key_digest = s3drive_pool::piece_key_digest(&prefix, "pool", chunk_id.as_str(), shard);
        let fingerprint = s3drive_pool::member_endpoint_fingerprint(
            member,
            &format!("https://{member}.example"),
            "pool",
            &prefix,
        );
        self.write(|tx| {
            piece_upsert(
                tx,
                NewPiece {
                    chunk_id: chunk_id.clone(),
                    piece_index,
                    role,
                    member_id: member.to_owned(),
                    physical_key: physical.to_owned(),
                    key_digest: key_digest.clone(),
                    endpoint_fingerprint: fingerprint.clone(),
                    checksum: checksum(),
                    member_etag: etag.map(str::to_owned),
                    member_size: Some(piece_bytes),
                    state: PieceState::Present,
                    verified_at_ms: Some(NOW),
                    written_at_ms: NOW,
                },
            )?;
            Ok(())
        });
    }

    /// Add a raw single-copy chunk with one primary piece on `member`.
    pub fn add_raw_chunk(&self, n: u64, size: u64, member: &str, etag: Option<&str>) {
        self.add_chunk(n, size, ChunkEncoding::Raw, 1);
        let physical = format!("s3drive/chunks/r/{}/{}", &chunk_hex(n)[..2], chunk_hex(n));
        self.add_piece(n, 0, PieceRole::Primary, member, &physical, etag);
    }

    /// Add a mirror-2 chunk: primary on `m1`, replica on `m2`.
    pub fn add_mirror_chunk(&self, n: u64, size: u64, etag: Option<&str>) {
        self.add_chunk(n, size, ChunkEncoding::Raw, 2);
        let physical = format!("s3drive/chunks/r/{}/{}", &chunk_hex(n)[..2], chunk_hex(n));
        self.add_piece(n, 0, PieceRole::Primary, "m1", &physical, etag);
        self.add_piece(n, 0, PieceRole::Replica, "m2", &physical, etag);
    }

    /// Add an ec-4-2 chunk: shards 0..5 on m1..m6.
    pub fn add_ec_chunk(&self, n: u64, size: u64, etag: Option<&str>) {
        self.add_chunk(n, size, ChunkEncoding::Ec42, 1);
        for shard in 0..6u8 {
            let member = format!("m{}", shard + 1);
            let physical = format!(
                "s3drive/chunks/e/{}/{}/{}",
                &chunk_hex(n)[..2],
                chunk_hex(n),
                shard
            );
            self.add_piece(n, shard, PieceRole::Shard, &member, &physical, etag);
        }
    }

    pub fn ref_of(
        &self,
        index: u64,
        chunk_n: u64,
        size: u64,
        encoding: ChunkEncoding,
    ) -> NewChunkRef {
        NewChunkRef {
            chunk_index: index,
            chunk_id: chunk(chunk_n),
            size,
            checksum: checksum(),
            encoding,
            blocks_digest: blocks_digest(chunk_n),
        }
    }

    /// Commit one generation of a file over the given chunk refs.
    pub fn commit(
        &self,
        key: &str,
        _ref_n: u64,
        manifest_n: u64,
        base: u64,
        refs: Vec<NewChunkRef>,
        now_ms: u64,
    ) {
        let size: u64 = refs.iter().map(|reference| reference.size).sum();
        let generation = base + 1;
        let commit = GenerationCommit {
            file_key: key.to_owned(),
            file_ref: file_ref(key),
            base_generation: base,
            manifest_key: manifest_key_of(key, generation),
            manifest_sha256: sha(manifest_n),
            size,
            chunk_size: 4 * BLOCK,
            head_etag: Some(format!("\"head-{generation}\"")),
            refs,
            now_ms,
        };
        self.write(|tx| {
            commit_generation(tx, commit)?;
            Ok(())
        });
    }

    pub fn tombstone(&self, key: &str, base: u64, now_ms: u64) {
        self.write(|tx| {
            tombstone_file(
                tx,
                s3drive_catalog::pool::FileTombstone {
                    file_key: key.to_owned(),
                    base_generation: base,
                    head_etag: None,
                    now_ms,
                },
            )?;
            Ok(())
        });
    }

    /// An active snapshot pinning `(file_key, generation)`.
    pub fn snapshot(&self, snapshot_id: &str, file_key: &str, generation: u64, manifest_n: u64) {
        self.write(|tx| {
            s3drive_catalog::pool::snapshots::create_snapshot(
                tx,
                s3drive_catalog::pool::snapshots::NewSnapshot {
                    id: snapshot_id.to_owned(),
                    name: None,
                    record_key: format!(".s3drive/chunks/snapshots/{snapshot_id}.json"),
                },
                NOW,
            )?;
            s3drive_catalog::pool::snapshots::snapshot_add_ref(
                tx,
                snapshot_id,
                s3drive_catalog::pool::snapshots::NewSnapshotRef {
                    file_key: file_key.to_owned(),
                    generation,
                    manifest_sha256: sha(manifest_n),
                },
            )?;
            Ok(())
        });
    }

    /// An open (`upload`) chunk transaction naming one chunk.
    pub fn open_txn(&self, txn_id: &str, ref_n: u64, chunk_n: u64) {
        self.write(|tx| {
            tx.execute(
                "INSERT INTO chunk_transactions(id, kind, file_key, file_ref, upload_id,
                     base_generation, new_generation, state, chunk_size, size, manifest_key,
                     manifest_sha256, control_etag, detail, created_at_ms, touched_at_ms)
                 VALUES (?1, 'put', 's3drive/data/txn', ?2, NULL, 0, 1, 'upload', 4194304, 4,
                     NULL, NULL, NULL, NULL, 10, 20)",
                rusqlite::params![txn_id, hex64(0xbb, ref_n)],
            )?;
            tx.execute(
                "INSERT INTO chunk_txn_chunks(txn_id, chunk_index, chunk_id, size, checksum,
                     encoding, copies, state)
                 VALUES (?1, 0, ?2, 4, 'sha256:AAAA', 'raw', 1, 'uploaded')",
                rusqlite::params![txn_id, chunk_hex(chunk_n)],
            )?;
            Ok(())
        });
    }

    /// An open upload naming one chunk.
    pub fn open_upload(&self, upload_id: &str, ref_n: u64, chunk_n: u64) {
        self.write(|tx| {
            tx.execute(
                "INSERT INTO chunk_uploads(upload_id, file_key, file_ref, base_generation,
                     new_generation, base_etag, chunk_size, protection, state, bytes_received,
                     chunks_finalized, spool_dir, created_at_ms, touched_at_ms)
                 VALUES (?1, 's3drive/data/up', ?2, 0, 1, NULL, 4194304, 'single', 'open', 0, 0,
                     NULL, 10, 20)",
                rusqlite::params![upload_id, hex64(0xbb, ref_n)],
            )?;
            tx.execute(
                "INSERT INTO chunk_upload_chunks(upload_id, chunk_index, chunk_id, size, checksum,
                     encoding, copies)
                 VALUES (?1, 0, ?2, 4, 'sha256:AAAA', 'raw', 1)",
                rusqlite::params![upload_id, chunk_hex(chunk_n)],
            )?;
            Ok(())
        });
    }

    /// A non-terminal piece intent for `chunk_n`.
    pub fn open_intent(&self, op: &str, chunk_n: u64, state: &str) {
        self.write(|tx| {
            tx.execute(
                "INSERT INTO piece_journal(op, chunk_id, piece_index, src_member, src_physical,
                     src_etag, dst_member, dst_physical, bytes, checksum, state, attempts,
                     created_at_ms, touched_at_ms, detail)
                 VALUES (?1, ?2, 0, 'm1', 'p', '\"e\"', 'm1', 'p', 4, 'sha256:AAAA', ?3, 0, 10,
                     10, NULL)",
                rusqlite::params![op, chunk_hex(chunk_n), state],
            )?;
            Ok(())
        });
    }

    /// A chunk_transactions row of a given state naming a manifest key and a
    /// file ref, for orphan-protection checks.
    pub fn txn_naming(&self, id: &str, state: &str, ref_n: u64, manifest_key: &str) {
        self.write(|tx| {
            tx.execute(
                "INSERT INTO chunk_transactions(id, kind, file_key, file_ref, upload_id,
                     base_generation, new_generation, state, chunk_size, size, manifest_key,
                     manifest_sha256, control_etag, detail, created_at_ms, touched_at_ms)
                 VALUES (?1, 'put', 's3drive/data/x', ?2, NULL, 0, 1, ?3, 4194304, 4, ?4, NULL,
                     NULL, NULL, 10, 20)",
                rusqlite::params![id, hex64(0xbb, ref_n), state, manifest_key],
            )?;
            Ok(())
        });
    }

    pub fn candidates(&self) -> Vec<s3drive_catalog::pool::model::GcCandidateRow> {
        self.catalog
            .lock()
            .unwrap()
            .read(s3drive_catalog::pool::gc::gc_candidates)
            .unwrap()
    }

    pub fn candidate(&self, n: u64) -> Option<s3drive_catalog::pool::model::GcCandidateRow> {
        self.catalog
            .lock()
            .unwrap()
            .read(|conn| s3drive_catalog::pool::gc::candidate_get(conn, &chunk(n)))
            .unwrap()
    }

    pub fn maybe_candidate(
        &self,
        id: &ChunkId,
    ) -> Option<s3drive_catalog::pool::model::GcCandidateRow> {
        self.catalog
            .lock()
            .unwrap()
            .read(|conn| s3drive_catalog::pool::gc::candidate_get(conn, id))
            .unwrap()
    }

    pub fn piece_count(&self, n: u64) -> u64 {
        self.read(|conn| {
            Ok(conn.query_row(
                "SELECT COUNT(*) FROM chunk_pieces WHERE chunk_id = ?1",
                rusqlite::params![chunk_hex(n)],
                |row| row.get::<_, i64>(0),
            )? as u64)
        })
    }

    pub fn chunk_exists(&self, n: u64) -> bool {
        self.chunk_row(n).is_some()
    }

    pub fn file_row(&self, key: &str) -> Option<s3drive_catalog::pool::FileRow> {
        self.read(|conn| s3drive_catalog::pool::file_get(conn, key))
    }

    pub fn generation_row(
        &self,
        key: &str,
        generation: u64,
    ) -> Option<s3drive_catalog::pool::GenerationRow> {
        self.read(|conn| s3drive_catalog::pool::generation_get(conn, key, generation))
    }

    pub fn refs_of(&self, key: &str, generation: u64) -> Vec<s3drive_catalog::pool::ChunkRefRow> {
        self.read(|conn| s3drive_catalog::pool::refs_of_generation(conn, key, generation))
    }

    pub fn indexed_used(&self, member: &str) -> u64 {
        self.read(|conn| {
            let stored: Option<i64> = conn
                .query_row(
                    "SELECT indexed_used FROM capacity WHERE member_id = ?1",
                    rusqlite::params![member],
                    |row| row.get(0),
                )
                .ok();
            Ok(stored.unwrap_or(0) as u64)
        })
    }

    /// Open piece-intent rows (`state`, `src_etag`) for a chunk, oldest first.
    pub fn intents(&self, n: u64) -> Vec<(String, String, Option<String>)> {
        self.read(|conn| {
            Ok(
                s3drive_catalog::pool::journal::open_piece_intents_for_chunk(conn, &chunk(n))?
                    .into_iter()
                    .map(|row| {
                        (
                            row.op.as_str().to_owned(),
                            row.state.as_str().to_owned(),
                            row.src_etag,
                        )
                    })
                    .collect(),
            )
        })
    }

    /// Every journal row (`op`, `state`) for a chunk, terminal included.
    pub fn all_intents(&self, n: u64) -> Vec<(String, String, u64)> {
        self.read(|conn| {
            let mut stmt = conn.prepare(
                "SELECT op, state, attempts FROM piece_journal WHERE chunk_id = ?1 ORDER BY seq",
            )?;
            let mut rows = stmt.query(rusqlite::params![chunk_hex(n)])?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                out.push((row.get(0)?, row.get(1)?, row.get::<_, i64>(2)? as u64));
            }
            Ok(out)
        })
    }

    /// Run `mark` for `now_ms` and return the plan.
    pub async fn mark(&self, now_ms: u64) -> s3drive_gc::GcPlan {
        s3drive_gc::mark(&self.ctx(), now_ms, "run-1", &CancellationToken::new())
            .await
            .unwrap()
    }

    /// Run `sweep` with default limits and a fresh token.
    pub async fn sweep(&self, now_ms: u64, grace_ms: u64) -> s3drive_gc::GcReport {
        s3drive_gc::sweep(
            &self.ctx(),
            now_ms,
            grace_ms,
            &s3drive_gc::GcLimits::default(),
            &CancellationToken::new(),
        )
        .await
        .unwrap()
    }
}

pub fn default_limits() -> s3drive_gc::GcLimits {
    s3drive_gc::GcLimits {
        max_candidates: MAX_GC_BATCH,
        max_pieces: 10_000,
    }
}

/// A token that cancels itself after one more check is not needed: tests use a
/// pre-cancelled token or a scripted `Cancelled` outcome.
pub fn cancelled() -> CancellationToken {
    let token = CancellationToken::new();
    token.cancel();
    token
}

pub fn condition_match(etag: &str) -> ReadCondition {
    ReadCondition::new(Some(Etag::new(etag.to_owned()).unwrap()), None)
}
