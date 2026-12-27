//! An in-memory bucket that honors conditional writes like S3 does.
//!
//! Only what the control plane calls is real: put (with `CreateNew` /
//! `If-Match`), get_range, head, list_page (with continuation tokens and two
//! hostile-lister switches) and delete under a read condition. Everything
//! else answers "not implemented" instead of pretending.

#![allow(clippy::unwrap_used, clippy::expect_used, dead_code, missing_docs)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use s3drive_catalog::pool::control::MacKey;
use s3drive_core::{Etag, ObjectKey, Revision, WriteCondition};
use s3drive_storage::{
    AbortMultipartRequest, BoxFuture, Capabilities, CompleteMultipartOutcome,
    CompleteMultipartRequest, ConditionalWriteSupport, CopyOutcome, CopyRequest,
    CreateMultipartOutcome, CreateMultipartRequest, DeleteRequest, GetRangeOutcome,
    GetRangeRequest, HeadRequest, ListPageOutcome, ListPartsOutcome, ListPartsRequest, ListRequest,
    ListUploadsOutcome, ListUploadsRequest, ObjectMetadata, ObjectStore, PutOutcome, PutRequest,
    StorageError, UploadPartOutcome, UploadPartRequest,
};
use sha2::{Digest as _, Sha256};
use tokio_util::sync::CancellationToken;

struct FakeObject {
    data: Bytes,
    etag: String,
}

#[derive(Default)]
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

/// One bucket in memory. Clone the `Arc`, not the state.
pub struct FakeBucket {
    state: Mutex<State>,
    caps: Capabilities,
    puts: AtomicU64,
    gets: AtomicU64,
    lists: AtomicU64,
    deletes: AtomicU64,
    heads: AtomicU64,
    conflict_on_condition: AtomicBool,
    repeat_tokens: AtomicBool,
    fresh_tokens: AtomicBool,
    fail_puts_under: Mutex<Option<String>>,
    fail_gets_under: Mutex<Option<String>>,
    fail_heads_under: Mutex<Option<String>>,
}

impl FakeBucket {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State::default()),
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
            conflict_on_condition: AtomicBool::new(false),
            repeat_tokens: AtomicBool::new(false),
            fresh_tokens: AtomicBool::new(false),
            fail_puts_under: Mutex::new(None),
            fail_gets_under: Mutex::new(None),
            fail_heads_under: Mutex::new(None),
        })
    }

    /// Refuse every PUT whose key starts with `prefix` with `Unavailable`, as
    /// an unreachable member would.
    pub fn fail_puts_under(&self, prefix: &str) {
        *self.fail_puts_under.lock().unwrap() = Some(prefix.to_owned());
    }

    /// Stop refusing PUTs under a prefix again.
    pub fn allow_puts(&self) {
        *self.fail_puts_under.lock().unwrap() = None;
    }

    /// Refuse every GET whose key starts with `prefix` with `Unavailable`.
    pub fn fail_gets_under(&self, prefix: &str) {
        *self.fail_gets_under.lock().unwrap() = Some(prefix.to_owned());
    }

    /// Refuse every HEAD whose key starts with `prefix` with `Unavailable`, as
    /// an unreachable member would.
    pub fn fail_heads_under(&self, prefix: &str) {
        *self.fail_heads_under.lock().unwrap() = Some(prefix.to_owned());
    }

    /// Stop refusing HEADs under a prefix again.
    pub fn allow_heads(&self) {
        *self.fail_heads_under.lock().unwrap() = None;
    }

    /// Somebody else wrote an object (another client, a previous build).
    pub fn put_external(&self, key: &str, body: &[u8]) -> String {
        let mut state = self.state.lock().unwrap();
        let etag = state.next_etag();
        state.objects.insert(
            key.to_owned(),
            FakeObject {
                data: Bytes::copy_from_slice(body),
                etag: etag.clone(),
            },
        );
        etag
    }

    /// Replace an object's bytes in place, keeping its etag: a tamper that
    /// does not look like a new write.
    pub fn tamper(&self, key: &str, edit: impl FnOnce(&[u8]) -> Vec<u8>) {
        let mut state = self.state.lock().unwrap();
        let object = state
            .objects
            .get_mut(key)
            .unwrap_or_else(|| panic!("no object at {key} to tamper with"));
        object.data = Bytes::from(edit(&object.data));
    }

    pub fn object(&self, key: &str) -> Option<Bytes> {
        self.state
            .lock()
            .unwrap()
            .objects
            .get(key)
            .map(|object| object.data.clone())
    }

    pub fn remove(&self, key: &str) -> bool {
        self.state.lock().unwrap().objects.remove(key).is_some()
    }

    pub fn keys(&self) -> Vec<String> {
        self.state.lock().unwrap().objects.keys().cloned().collect()
    }

    /// Answer failed conditions with 409 instead of 412.
    pub fn conflict_on_condition(&self) {
        self.conflict_on_condition.store(true, Ordering::SeqCst);
    }

    /// Answer every listing as truncated and hand back the token it was
    /// given: a lister that would list the same page forever.
    pub fn repeat_tokens(&self) {
        self.repeat_tokens.store(true, Ordering::SeqCst);
    }

    /// Answer every listing as truncated with a fresh empty page and a fresh
    /// token forever: a lister that never ends.
    pub fn fresh_tokens(&self) {
        self.fresh_tokens.store(true, Ordering::SeqCst);
    }

    pub fn counts(&self) -> Counts {
        Counts {
            puts: self.puts.load(Ordering::SeqCst),
            gets: self.gets.load(Ordering::SeqCst),
            lists: self.lists.load(Ordering::SeqCst),
            deletes: self.deletes.load(Ordering::SeqCst),
            heads: self.heads.load(Ordering::SeqCst),
        }
    }

    pub fn total_calls(&self) -> u64 {
        let counts = self.counts();
        counts.puts + counts.gets + counts.lists + counts.deletes + counts.heads
    }

    fn condition_failed(&self) -> StorageError {
        if self.conflict_on_condition.load(Ordering::SeqCst) {
            StorageError::ConditionalConflict
        } else {
            StorageError::PreconditionFailed
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Counts {
    pub puts: u64,
    pub gets: u64,
    pub lists: u64,
    pub deletes: u64,
    pub heads: u64,
}

fn holds(condition: &WriteCondition, existing: Option<&FakeObject>) -> bool {
    match condition {
        WriteCondition::Unconditional => true,
        WriteCondition::CreateNew => existing.is_none(),
        WriteCondition::MatchEtag(etag) => {
            existing.is_some_and(|object| object.etag == etag.as_str())
        }
        WriteCondition::MatchRevision(revision) => match (&revision.etag, existing) {
            (Some(etag), Some(object)) => object.etag == etag.as_str(),
            _ => false,
        },
    }
}

fn metadata(key: &str, object: &FakeObject) -> ObjectMetadata {
    ObjectMetadata::new(
        ObjectKey::new(key).unwrap(),
        object.data.len() as u64,
        Revision::from_etag(Etag::new(object.etag.clone()).unwrap()),
    )
}

impl ObjectStore for FakeBucket {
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
            if self
                .fail_gets_under
                .lock()
                .unwrap()
                .as_deref()
                .is_some_and(|prefix| request.key.as_str().starts_with(prefix))
            {
                return Err(StorageError::Unavailable {
                    member: "control".to_owned(),
                    reason: "injected get failure".to_owned(),
                });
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
                return Err(StorageError::InvalidRequest(format!(
                    "range starts at {start}, past the object's {len} bytes"
                )));
            }
            let end = match request.range.end_inclusive() {
                Some(end) => usize::try_from(end)
                    .unwrap_or(usize::MAX)
                    .saturating_add(1)
                    .min(len),
                None => len,
            };
            if start == len && len > 0 {
                return Err(StorageError::InvalidRequest(
                    "range starts at the end of a non-empty object".to_owned(),
                ));
            }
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
            if self
                .fail_puts_under
                .lock()
                .unwrap()
                .as_deref()
                .is_some_and(|prefix| request.key.as_str().starts_with(prefix))
            {
                return Err(StorageError::Unavailable {
                    member: "control".to_owned(),
                    reason: "injected put failure".to_owned(),
                });
            }
            let mut state = self.state.lock().unwrap();
            let existing = state.objects.get(request.key.as_str());
            if !holds(&request.condition, existing) {
                return Err(self.condition_failed());
            }
            self.puts.fetch_add(1, Ordering::SeqCst);
            let etag = state.next_etag();
            let size = request.data.len() as u64;
            state.objects.insert(
                request.key.as_str().to_owned(),
                FakeObject {
                    data: request.data,
                    etag: etag.clone(),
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
            if self
                .fail_heads_under
                .lock()
                .unwrap()
                .as_deref()
                .is_some_and(|prefix| request.key.as_str().starts_with(prefix))
            {
                return Err(StorageError::Unavailable {
                    member: "control".to_owned(),
                    reason: "injected head failure".to_owned(),
                });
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
            Ok(metadata(request.key.as_str(), object))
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
            if self.repeat_tokens.load(Ordering::SeqCst) {
                let token = request
                    .continuation_token
                    .clone()
                    .unwrap_or_else(|| "0".to_owned());
                return Ok(ListPageOutcome {
                    entries: Vec::new(),
                    common_prefixes: Vec::new(),
                    is_truncated: true,
                    next_continuation_token: Some(token),
                });
            }
            if self.fresh_tokens.load(Ordering::SeqCst) {
                let next = request
                    .continuation_token
                    .as_deref()
                    .and_then(|token| token.parse::<u64>().ok())
                    .unwrap_or(0)
                    + 1;
                return Ok(ListPageOutcome {
                    entries: Vec::new(),
                    common_prefixes: Vec::new(),
                    is_truncated: true,
                    next_continuation_token: Some(next.to_string()),
                });
            }
            let state = self.state.lock().unwrap();
            let items: Vec<ObjectMetadata> = state
                .objects
                .iter()
                .filter(|(key, _)| key.starts_with(&request.prefix))
                .map(|(key, object)| metadata(key, object))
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

/// Test fixture: one plane over one fake bucket.
pub struct Fixture {
    pub bucket: Arc<FakeBucket>,
    pub plane: s3drive_transaction::ChunkControlPlane,
}

impl Fixture {
    pub fn new() -> Self {
        let bucket = FakeBucket::new();
        let plane = s3drive_transaction::ChunkControlPlane::new(
            bucket.clone(),
            ".s3drive",
            EPOCH,
            MacKey::new([7u8; 32]),
        )
        .unwrap();
        Self { bucket, plane }
    }
}

pub const EPOCH: &str = "0b6f0c1e-0000-4000-8000-000000000001";
pub const OTHER_EPOCH: &str = "0b6f0c1e-0000-4000-8000-000000000002";

pub fn mac_key() -> MacKey {
    MacKey::new([7u8; 32])
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    let digest: [u8; 32] = Sha256::digest(bytes).into();
    let mut out = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

pub fn hex64(fill: char) -> String {
    let mut out = String::with_capacity(64);
    for _ in 0..64 {
        out.push(fill);
    }
    out
}

/// A valid zero-byte manifest for `file_ref` generation `generation`.
pub fn empty_manifest(
    file_ref: &s3drive_manifest::FileRef,
    generation: u64,
) -> s3drive_manifest::Manifest {
    s3drive_manifest::Manifest {
        format: s3drive_manifest::MANIFEST_FORMAT_VERSION,
        file_ref: file_ref.clone(),
        generation,
        parent_generation: None,
        size: 0,
        chunk_size: 4 << 20,
        block_size: s3drive_manifest::BLOCK_SIZE,
        chunks: Vec::new(),
        created_at_ms: 1_700_000_000_000,
        enc: None,
    }
}

pub fn encoded_manifest(
    file_ref: &s3drive_manifest::FileRef,
    generation: u64,
) -> (Vec<u8>, String) {
    let bytes = empty_manifest(file_ref, generation)
        .encode(1 << 20)
        .unwrap();
    let sha = sha256_hex(&bytes);
    (bytes, sha)
}

pub fn head_record(
    plane: &s3drive_transaction::ChunkControlPlane,
    file_ref: &s3drive_manifest::FileRef,
    generation: u64,
    manifest_sha256: &str,
) -> s3drive_manifest::HeadRecord {
    s3drive_manifest::HeadRecord {
        format: s3drive_manifest::HEAD_FORMAT_VERSION,
        epoch: plane.epoch().to_owned(),
        file_ref: file_ref.clone(),
        generation,
        manifest_key: plane.manifest_key(file_ref, generation),
        manifest_sha256: manifest_sha256.to_owned(),
        size: 0,
        chunk_size: 4 << 20,
        deleted: false,
        committed_at_ms: 1_700_000_000_000,
    }
}

pub fn txn_record(
    plane: &s3drive_transaction::ChunkControlPlane,
    id: &str,
    file_ref: &s3drive_manifest::FileRef,
    base_generation: u64,
) -> s3drive_transaction::TxnRecord {
    let _ = plane;
    s3drive_transaction::TxnRecord {
        format: s3drive_transaction::TXN_FORMAT_VERSION,
        id: id.to_owned(),
        kind: s3drive_transaction::TxnKind::Put,
        file_ref: file_ref.clone(),
        file_key: "dir/file.bin".to_owned(),
        base_generation,
        new_generation: base_generation + 1,
        state: s3drive_transaction::TxnState::Prepare,
        manifest_sha256: None,
        size: 0,
        updated_at_ms: 1_700_000_000_000,
    }
}
