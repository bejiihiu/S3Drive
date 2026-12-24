//! The smallest honest object store: one bucket in memory.
//!
//! Written for the benches and kept minimal on purpose (the test harness in
//! `s3drive-fs/tests` carries crash-window faults this does not need):
//!
//! - conditional writes are actually evaluated, so a commit path that sends a
//!   stale `If-Match` fails here exactly like it would at a provider;
//! - the multipart lifecycle is real (create / upload part / complete /
//!   abort), because the commit bench measures that walk;
//! - every call bumps a counter, so a bench can prove it measured what it
//!   claims (one fetch, one complete, no hidden retry).
//!
//! There is no latency model. Numbers from here are "work done locally",
//! never "what a network costs".

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use s3drive_core::{Etag, ObjectKey, ObjectMetadata, Revision, UploadId, WriteCondition};
use s3drive_storage::{
    AbortMultipartRequest, BoxFuture, Capabilities, CompleteMultipartOutcome,
    CompleteMultipartRequest, ConditionalWriteSupport, CopyOutcome, CopyRequest,
    CreateMultipartOutcome, CreateMultipartRequest, DeleteRequest, GetRangeOutcome,
    GetRangeRequest, HeadRequest, ListPageOutcome, ListPartsOutcome, ListPartsRequest, ListRequest,
    ListUploadsOutcome, ListUploadsRequest, ObjectStore, PutOutcome, PutRequest, StorageError,
    UploadPartOutcome, UploadPartRequest,
};
use tokio_util::sync::CancellationToken;

struct Object {
    data: Bytes,
    etag: String,
}

struct Upload {
    parts: BTreeMap<u32, Bytes>,
}

struct State {
    objects: BTreeMap<String, Object>,
    uploads: BTreeMap<String, Upload>,
    next: u64,
}

impl State {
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

/// One bucket in memory. Clone the `Arc`, never the store.
pub struct FakeStore {
    state: Mutex<State>,
    caps: Capabilities,
    calls: AtomicUsize,
}

impl FakeStore {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(State {
                objects: BTreeMap::new(),
                uploads: BTreeMap::new(),
                next: 1,
            }),
            caps: Capabilities {
                conditional_writes: ConditionalWriteSupport::Confirmed,
                multipart: true,
                range_reads: true,
                ..Capabilities::default()
            },
            calls: AtomicUsize::new(0),
        }
    }

    /// How many calls this store answered since the last [`FakeStore::reset`].
    pub fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    pub fn reset(&self) {
        self.calls.store(0, Ordering::SeqCst);
    }

    /// Bytes currently under `key`, if the object exists.
    pub fn object(&self, key: &str) -> Option<Bytes> {
        self.state
            .lock()
            .unwrap()
            .objects
            .get(key)
            .map(|object| object.data.clone())
    }

    fn revision_of(&self, etag: &str) -> Revision {
        Revision::from_etag(Etag::new(etag).unwrap())
    }
}

impl Default for FakeStore {
    fn default() -> Self {
        Self::new()
    }
}

fn not_found(key: &ObjectKey) -> StorageError {
    StorageError::NotFound { key: key.clone() }
}

fn unsupported<T>(what: &str) -> Result<T, StorageError> {
    Err(StorageError::InvalidRequest(format!(
        "{what} does not exist on the benchmark store"
    )))
}

impl ObjectStore for FakeStore {
    fn capabilities(&self) -> &Capabilities {
        &self.caps
    }

    fn get_range<'a>(
        &'a self,
        request: GetRangeRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<GetRangeOutcome, StorageError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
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
            let revision = self.revision_of(&object.etag);
            Ok(GetRangeOutcome {
                data,
                revision,
                total_size: Some(len),
                checksum: None,
            })
        })
    }

    fn put<'a>(
        &'a self,
        request: PutRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<PutOutcome, StorageError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let mut state = self.state.lock().unwrap();
            if !state.condition_ok(request.key.as_str(), &request.condition) {
                return Err(StorageError::PreconditionFailed);
            }
            let etag = state.next_etag();
            let size = request.data.len() as u64;
            state.objects.insert(
                request.key.as_str().to_owned(),
                Object {
                    data: request.data,
                    etag: etag.clone(),
                },
            );
            let revision = self.revision_of(&etag);
            Ok(PutOutcome {
                key: request.key,
                revision,
                size,
                checksum: None,
            })
        })
    }

    fn head<'a>(
        &'a self,
        request: HeadRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ObjectMetadata, StorageError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let state = self.state.lock().unwrap();
            let Some(object) = state.objects.get(request.key.as_str()) else {
                return Err(not_found(&request.key));
            };
            let revision = self.revision_of(&object.etag);
            Ok(ObjectMetadata::new(
                request.key.clone(),
                object.data.len() as u64,
                revision,
            ))
        })
    }

    fn list_page<'a>(
        &'a self,
        _request: ListRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPageOutcome, StorageError>> {
        Box::pin(async { unsupported("list_page") })
    }

    fn delete<'a>(
        &'a self,
        request: DeleteRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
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
    ) -> BoxFuture<'a, Result<CopyOutcome, StorageError>> {
        Box::pin(async { unsupported("copy") })
    }

    fn create_multipart<'a>(
        &'a self,
        _request: CreateMultipartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CreateMultipartOutcome, StorageError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let mut state = self.state.lock().unwrap();
            let n = state.next;
            state.next += 1;
            let upload_id = UploadId::new(format!("u{n}")).unwrap();
            state.uploads.insert(
                upload_id.as_str().to_owned(),
                Upload {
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
    ) -> BoxFuture<'a, Result<UploadPartOutcome, StorageError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let mut state = self.state.lock().unwrap();
            let n = state.next;
            state.next += 1;
            let Some(upload) = state.uploads.get_mut(request.upload_id.as_str()) else {
                return Err(StorageError::NoSuchUpload(
                    request.upload_id.as_str().to_owned(),
                ));
            };
            upload.parts.insert(request.part_number.get(), request.data);
            Ok(UploadPartOutcome {
                etag: Etag::new(format!("\"p{n}\"")).unwrap(),
                checksum: None,
            })
        })
    }

    fn complete_multipart<'a>(
        &'a self,
        request: CompleteMultipartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CompleteMultipartOutcome, StorageError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let mut state = self.state.lock().unwrap();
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
                data.extend_from_slice(bytes);
            }
            let etag = state.next_etag();
            let size = data.len() as u64;
            state.objects.insert(
                request.key.as_str().to_owned(),
                Object {
                    data: Bytes::from(data),
                    etag: etag.clone(),
                },
            );
            let revision = self.revision_of(&etag);
            Ok(CompleteMultipartOutcome {
                revision,
                size: Some(size),
                checksum: None,
            })
        })
    }

    fn abort_multipart<'a>(
        &'a self,
        request: AbortMultipartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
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
        _request: ListPartsRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPartsOutcome, StorageError>> {
        Box::pin(async { unsupported("list_parts") })
    }

    fn list_uploads<'a>(
        &'a self,
        _request: ListUploadsRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListUploadsOutcome, StorageError>> {
        Box::pin(async { unsupported("list_uploads") })
    }
}

/// A block fetcher that answers with zeros of the asked length.
///
/// Two jobs: give the cache a "network" that costs nothing but a copy, and
/// let the single-flight bench hold the one leader fetch open until every
/// follower has had a chance to join it (`gated`).
pub struct ZeroFetcher {
    calls: AtomicUsize,
    gated: bool,
    started: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl ZeroFetcher {
    /// A fetcher that answers immediately.
    pub fn new() -> Self {
        Self::with_gate(false)
    }

    /// A fetcher whose first call parks until [`ZeroFetcher::release`] is
    /// called, so concurrent getters really do pile up on one flight.
    pub fn with_gate(gated: bool) -> Self {
        Self {
            calls: AtomicUsize::new(0),
            gated,
            started: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        }
    }

    pub fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    pub fn reset(&self) {
        self.calls.store(0, Ordering::SeqCst);
    }

    /// Wait for the gated leader to arrive.
    pub async fn started(&self) {
        self.started.notified().await;
    }

    /// Let the gated leader finish. One permit is enough per iteration; the
    /// next gated call parks on its own `notified()` again.
    pub fn release(&self) {
        self.release.notify_one();
    }
}

impl Default for ZeroFetcher {
    fn default() -> Self {
        Self::new()
    }
}

impl s3drive_cache::BlockFetcher for ZeroFetcher {
    fn fetch_block<'a>(
        &'a self,
        request: &'a s3drive_cache::FetchRequest,
        _token: CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<Bytes, s3drive_cache::BlockFetchError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.gated {
                self.started.notify_one();
                self.release.notified().await;
            }
            let len = request
                .range()
                .len()
                .map_or(0, |len| usize::try_from(len).unwrap_or(usize::MAX));
            Ok(Bytes::from(vec![0u8; len]))
        })
    }
}

/// A block fetcher with a latency model: pays a fixed sleep per block.
///
/// [`ZeroFetcher`] makes every fetch free, which is right for "how much local
/// work is this" and useless for "how long does a cold read take" — there the
/// only question is how many round trips overlap. This answers zeros after
/// `delay`, so a range read's time is a count of waves.
pub struct DelayFetcher {
    delay: std::time::Duration,
    calls: AtomicUsize,
}

impl DelayFetcher {
    /// Every block costs `delay`.
    pub fn new(delay: std::time::Duration) -> Self {
        Self {
            delay,
            calls: AtomicUsize::new(0),
        }
    }

    pub fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    pub fn reset(&self) {
        self.calls.store(0, Ordering::SeqCst);
    }
}

impl s3drive_cache::BlockFetcher for DelayFetcher {
    fn fetch_block<'a>(
        &'a self,
        request: &'a s3drive_cache::FetchRequest,
        _token: CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<Bytes, s3drive_cache::BlockFetchError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(self.delay).await;
            let len = request
                .range()
                .len()
                .map_or(0, |len| usize::try_from(len).unwrap_or(usize::MAX));
            Ok(Bytes::from(vec![0u8; len]))
        })
    }
}
