//! Fake member stores and chunk/piece fixtures for the reader tests.
//!
//! The fake is a test double only: it lives in the test tree, never in the
//! library. It models the parts of [`ObjectStore`] the reader uses (range
//! GET), counts calls, can be told to return wrong bytes/lengths/headers, and
//! refuses any other operation loudly so an unexpected call fails the test.

#![allow(dead_code)]

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use s3drive_catalog::pool::{
    CHUNK_BLOCK_SIZE, Checksum as RowChecksum, ChunkEncoding as RowEncoding, ChunkId as RowChunkId,
    ChunkRow, PieceRole, PieceRow, PieceState,
};
use s3drive_chunk::{
    BlockCache, ChunkId, PieceReader, ReadMembers, compute_chunk_digests, piece_checksum,
};
use s3drive_core::{ChecksumAlgorithm, ObjectMetadata, Revision};
use s3drive_pool::{MemberHealth, MemberId};
use s3drive_replication::MemberHealthMap;
use s3drive_storage::{
    AbortMultipartRequest, BoxFuture, Capabilities, CompleteMultipartOutcome,
    CompleteMultipartRequest, CopyOutcome, CopyRequest, CreateMultipartOutcome,
    CreateMultipartRequest, DeleteRequest, GetRangeOutcome, GetRangeRequest, HeadRequest,
    ListPageOutcome, ListPartsOutcome, ListPartsRequest, ListRequest, ListUploadsOutcome,
    ListUploadsRequest, ObjectStore, PutOutcome, PutRequest, StorageError, UploadPartOutcome,
    UploadPartRequest,
};
use tokio_util::sync::CancellationToken;

pub const KIB: usize = 1024;
pub const MIB: usize = 1 << 20;

/// What a fake member does to one object's range GET.
#[derive(Debug, Clone)]
pub enum Fault {
    /// Answer 404 — an offline member wearing the costume of a deletion.
    NotFound,
    /// Member is unreachable.
    Unavailable(String),
    /// Provider-shaped error (Content-Range mismatch, 416, ...).
    Provider(String, String),
    /// Truncate the body to `n` bytes.
    ShortBody(usize),
    /// Append `n` extra bytes to the body.
    LongBody(usize),
    /// Same length, first byte flipped.
    Corrupt,
    /// Report a lying total object size.
    WrongTotal(u64),
    /// Omit total_size from the response (allowed).
    NoTotal,
}

/// One fake member's adapter.
pub struct FakeStore {
    caps: Capabilities,
    objects: Mutex<HashMap<String, Bytes>>,
    faults: Mutex<HashMap<String, Fault>>,
    delay_ms: AtomicU64,
    calls: AtomicU64,
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
    log: Mutex<Vec<(String, u64, u64)>>,
}

impl FakeStore {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            caps: Capabilities {
                range_reads: true,
                checksums: vec![ChecksumAlgorithm::Sha256],
                ..Capabilities::default()
            },
            objects: Mutex::new(HashMap::new()),
            faults: Mutex::new(HashMap::new()),
            delay_ms: AtomicU64::new(0),
            calls: AtomicU64::new(0),
            in_flight: AtomicUsize::new(0),
            max_in_flight: AtomicUsize::new(0),
            log: Mutex::new(Vec::new()),
        })
    }

    pub fn put_object(&self, key: &str, data: impl Into<Bytes>) {
        lock(&self.objects).insert(key.to_owned(), data.into());
    }

    pub fn remove_object(&self, key: &str) {
        lock(&self.objects).remove(key);
    }

    pub fn set_fault(&self, key: &str, fault: Fault) {
        lock(&self.faults).insert(key.to_owned(), fault);
    }

    pub fn clear_fault(&self, key: &str) {
        lock(&self.faults).remove(key);
    }

    pub fn set_delay_ms(&self, ms: u64) {
        self.delay_ms.store(ms, Ordering::SeqCst);
    }

    pub fn calls(&self) -> u64 {
        self.calls.load(Ordering::SeqCst)
    }

    pub fn max_in_flight(&self) -> usize {
        self.max_in_flight.load(Ordering::SeqCst)
    }

    pub fn log(&self) -> Vec<(String, u64, u64)> {
        lock(&self.log).clone()
    }

    pub fn reset_counts(&self) {
        self.calls.store(0, Ordering::SeqCst);
        lock(&self.log).clear();
    }
}

struct InFlight<'a> {
    current: &'a AtomicUsize,
}

impl<'a> InFlight<'a> {
    fn enter(current: &'a AtomicUsize, max: &'a AtomicUsize) -> Self {
        let now = current.fetch_add(1, Ordering::SeqCst) + 1;
        max.fetch_max(now, Ordering::SeqCst);
        Self { current }
    }
}

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.current.fetch_sub(1, Ordering::SeqCst);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn refused<T: Send + 'static>() -> BoxFuture<'static, Result<T, StorageError>> {
    Box::pin(async {
        Err(StorageError::InvalidRequest(
            "the fake member only serves range reads".to_owned(),
        ))
    })
}

impl ObjectStore for FakeStore {
    fn capabilities(&self) -> &Capabilities {
        &self.caps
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
            let key_text = request.key.as_str().to_owned();
            let start = request.range.start();
            let requested = request.range.len().unwrap_or(0);
            self.calls.fetch_add(1, Ordering::SeqCst);
            lock(&self.log).push((key_text.clone(), start, requested));

            let _flight = InFlight::enter(&self.in_flight, &self.max_in_flight);
            let delay = self.delay_ms.load(Ordering::SeqCst);
            if delay > 0 {
                tokio::select! {
                    () = cancel.cancelled() => return Err(StorageError::Cancelled),
                    () = tokio::time::sleep(std::time::Duration::from_millis(delay)) => {}
                }
            }
            if cancel.is_cancelled() {
                return Err(StorageError::Cancelled);
            }

            let object = match lock(&self.objects).get(&key_text) {
                Some(bytes) => bytes.clone(),
                None => {
                    return Err(StorageError::NotFound {
                        key: request.key.clone(),
                    });
                }
            };
            let total = object.len() as u64;
            let fault = lock(&self.faults).get(&key_text).cloned();
            let mut total_size = Some(total);
            let mut data = slice_object(&object, start, requested);

            match fault {
                None => {}
                Some(Fault::NotFound) => {
                    return Err(StorageError::NotFound {
                        key: request.key.clone(),
                    });
                }
                Some(Fault::Unavailable(reason)) => {
                    return Err(StorageError::Unavailable {
                        member: "fake".to_owned(),
                        reason,
                    });
                }
                Some(Fault::Provider(code, message)) => {
                    return Err(StorageError::provider(Some(code), message));
                }
                Some(Fault::ShortBody(n)) => {
                    let mut short = data.to_vec();
                    short.truncate(n);
                    data = Bytes::from(short);
                }
                Some(Fault::LongBody(extra)) => {
                    let mut long = data.to_vec();
                    long.extend(std::iter::repeat_n(0xEE, extra));
                    data = Bytes::from(long);
                }
                Some(Fault::Corrupt) => {
                    let mut wrong = data.to_vec();
                    if let Some(first) = wrong.first_mut() {
                        *first ^= 0xFF;
                    }
                    data = Bytes::from(wrong);
                }
                Some(Fault::WrongTotal(claimed)) => {
                    total_size = Some(claimed);
                }
                Some(Fault::NoTotal) => {
                    total_size = None;
                }
            }
            Ok(GetRangeOutcome {
                data,
                revision: Revision::default(),
                total_size,
                checksum: None,
            })
        })
    }

    fn put<'a>(
        &'a self,
        _request: PutRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<PutOutcome, StorageError>> {
        refused()
    }

    fn head<'a>(
        &'a self,
        _request: HeadRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ObjectMetadata, StorageError>> {
        refused()
    }

    fn list_page<'a>(
        &'a self,
        _request: ListRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPageOutcome, StorageError>> {
        refused()
    }

    fn delete<'a>(
        &'a self,
        _request: DeleteRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        refused()
    }

    fn copy<'a>(
        &'a self,
        _request: CopyRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CopyOutcome, StorageError>> {
        refused()
    }

    fn create_multipart<'a>(
        &'a self,
        _request: CreateMultipartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CreateMultipartOutcome, StorageError>> {
        refused()
    }

    fn upload_part<'a>(
        &'a self,
        _request: UploadPartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<UploadPartOutcome, StorageError>> {
        refused()
    }

    fn complete_multipart<'a>(
        &'a self,
        _request: CompleteMultipartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CompleteMultipartOutcome, StorageError>> {
        refused()
    }

    fn abort_multipart<'a>(
        &'a self,
        _request: AbortMultipartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        refused()
    }

    fn list_parts<'a>(
        &'a self,
        _request: ListPartsRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPartsOutcome, StorageError>> {
        refused()
    }

    fn list_uploads<'a>(
        &'a self,
        _request: ListUploadsRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListUploadsOutcome, StorageError>> {
        refused()
    }
}

fn slice_object(object: &Bytes, start: u64, len: u64) -> Bytes {
    let total = object.len() as u64;
    if start >= total {
        return Bytes::new();
    }
    let end = start.saturating_add(len).min(total);
    let from = start as usize;
    let to = end as usize;
    object.slice(from..to)
}

/// Map of fake members, keyed by member id text.
#[derive(Default)]
pub struct FakeMembers {
    stores: HashMap<String, Arc<FakeStore>>,
}

impl FakeMembers {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with(mut self, member: &str, store: Arc<FakeStore>) -> Self {
        self.stores.insert(member.to_owned(), store);
        self
    }
}

impl ReadMembers for FakeMembers {
    fn store(&self, member: &MemberId) -> Option<Arc<dyn ObjectStore>> {
        self.stores
            .get(member.as_str())
            .map(|store| Arc::clone(store) as Arc<dyn ObjectStore>)
    }
}

pub fn reader(members: FakeMembers, cache_bytes: usize, concurrency: usize) -> PieceReader {
    PieceReader::new(
        Arc::new(members),
        Arc::new(BlockCache::new(cache_bytes)),
        concurrency,
    )
}

pub fn health_map(entries: &[(&str, MemberHealth)]) -> MemberHealthMap {
    let mut map = MemberHealthMap::new();
    for (name, state) in entries {
        let Ok(id) = MemberId::new(*name) else {
            panic!("test member id {name:?} is invalid");
        };
        map.set(&id, *state);
    }
    map
}

/// 64 lowercase hex characters for a numeric seed.
pub fn id_hex(seed: u64) -> String {
    format!("{seed:064x}")
}

/// Distinct, cheap content.
pub fn content(seed: u8, len: usize) -> Vec<u8> {
    let mut bytes = vec![0_u8; len];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = seed.wrapping_add((index % 251) as u8);
    }
    bytes
}

fn checksum_of(bytes: &[u8]) -> RowChecksum {
    match piece_checksum(bytes) {
        Ok(wire) => RowChecksum::from_core(&wire),
        Err(error) => panic!("test checksum failed: {error}"),
    }
}

/// Build a chunk row matching `content` (zero bytes is allowed as the
/// synthetic empty-chunk case; real chunks are never empty).
pub fn chunk_row(seed: u64, content: &[u8], encoding: RowEncoding, copies: u8) -> ChunkRow {
    let id_text = id_hex(seed);
    let row_id = match RowChunkId::parse(&id_text) {
        Ok(id) => id,
        Err(error) => panic!("test chunk id {id_text} is invalid: {error}"),
    };
    if content.is_empty() {
        return ChunkRow {
            id: row_id,
            size: 0,
            checksum: checksum_of(&[]),
            encoding,
            copies,
            block_size: CHUNK_BLOCK_SIZE,
            block_digests: Vec::new(),
            ready: true,
            created_at_ms: 0,
        };
    }
    let digests = match compute_chunk_digests(content) {
        Ok(digests) => digests,
        Err(error) => panic!("test chunk digests failed: {error}"),
    };
    let block_digests: Vec<u8> = digests
        .block_digests
        .iter()
        .flat_map(|digest| digest.iter().copied())
        .collect();
    ChunkRow {
        id: row_id,
        size: content.len() as u64,
        checksum: RowChecksum::from_core(&digests.checksum_wire),
        encoding,
        copies,
        block_size: CHUNK_BLOCK_SIZE,
        block_digests,
        ready: true,
        created_at_ms: 0,
    }
}

pub fn raw_key(seed: u64) -> String {
    format!("s3drive/chunks/r/{}", id_hex(seed))
}

pub fn shard_key(seed: u64, shard: u8) -> String {
    format!("s3drive/chunks/e/{}/{shard}", id_hex(seed))
}

/// A piece row with every catalog field filled in.
#[allow(clippy::too_many_arguments)]
pub fn piece_row(
    chunk: &ChunkRow,
    piece_index: u8,
    role: PieceRole,
    member: &str,
    physical_key: &str,
    checksum: RowChecksum,
    state: PieceState,
) -> PieceRow {
    PieceRow {
        chunk_id: chunk.id.clone(),
        piece_index,
        role,
        member_id: member.to_owned(),
        physical_key: physical_key.to_owned(),
        key_digest: format!("kd-{member}-{piece_index}"),
        endpoint_fingerprint: "fp-test".to_owned(),
        checksum,
        member_etag: Some(format!("etag-{member}-{piece_index}")),
        member_size: None,
        state,
        verified_at_ms: Some(1),
        written_at_ms: 1,
    }
}

/// One raw piece row for `content` stored under `key` by `member`.
pub fn raw_piece(
    chunk: &ChunkRow,
    content: &[u8],
    role: PieceRole,
    member: &str,
    key: &str,
) -> PieceRow {
    piece_row(
        chunk,
        0,
        role,
        member,
        key,
        checksum_of(content),
        PieceState::Present,
    )
}

/// Everything an EC 4+2 test chunk needs: row, six shard buffers, piece rows.
pub struct EcChunk {
    pub seed: u64,
    pub row: ChunkRow,
    pub content: Vec<u8>,
    pub shards: [Vec<u8>; 6],
    pub pieces: Vec<PieceRow>,
    pub members: [&'static str; 6],
    pub stores: [Arc<FakeStore>; 6],
    pub keys: [String; 6],
}

/// Build an EC chunk with all six shards present on six fake members named
/// `m0`..`m5`.
pub fn ec_chunk(seed: u64, content: &[u8]) -> EcChunk {
    let row = chunk_row(seed, content, RowEncoding::Ec42, 1);
    let set = match s3drive_erasure::encode(content) {
        Ok(set) => set,
        Err(error) => panic!("test EC encode failed: {error}"),
    };
    let shards = set.shards;
    let members = ["m0", "m1", "m2", "m3", "m4", "m5"];
    let stores: [Arc<FakeStore>; 6] = std::array::from_fn(|_| FakeStore::new());
    let keys: [String; 6] = std::array::from_fn(|shard| shard_key(seed, shard as u8));
    let mut pieces = Vec::new();
    for shard in 0..6_usize {
        let key = &keys[shard];
        stores[shard].put_object(key, shards[shard].clone());
        let checksum = checksum_of(&shards[shard]);
        pieces.push(piece_row(
            &row,
            shard as u8,
            PieceRole::Shard,
            members[shard],
            key,
            checksum,
            PieceState::Present,
        ));
    }
    EcChunk {
        seed,
        row,
        content: content.to_vec(),
        shards,
        pieces,
        members,
        stores,
        keys,
    }
}

pub fn health_all(members: &[&str]) -> MemberHealthMap {
    let entries: Vec<(&str, MemberHealth)> = members
        .iter()
        .map(|name| (*name, MemberHealth::Healthy))
        .collect();
    health_map(&entries)
}

pub fn chunk_id_of(seed: u64) -> ChunkId {
    let text = id_hex(seed);
    match ChunkId::parse(&text) {
        Ok(id) => id,
        Err(error) => panic!("test chunk id {seed} is invalid: {error}"),
    }
}
