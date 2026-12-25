//! An in-memory bucket that lists like S3 does.
//!
//! The things these tests are about are the *shape* of a listing — prefixes,
//! delimiters, page boundaries, continuation tokens — so the fake implements
//! exactly those, plus the put/get/delete a catalog needs. Everything else
//! answers "not implemented" instead of pretending.

#![allow(clippy::unwrap_used, clippy::expect_used, dead_code, missing_docs)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use s3drive_core::{Etag, ObjectKey, ObjectMetadata, Revision, WriteCondition};
use s3drive_storage::{
    AbortMultipartRequest, BoxFuture, Capabilities, CompleteMultipartOutcome,
    CompleteMultipartRequest, ConditionalWriteSupport, CopyOutcome, CopyRequest,
    CreateMultipartOutcome, CreateMultipartRequest, DeleteRequest, GetRangeOutcome,
    GetRangeRequest, HeadRequest, ListPageOutcome, ListPartsOutcome, ListPartsRequest, ListRequest,
    ListUploadsOutcome, ListUploadsRequest, ObjectStore, PutOutcome, PutRequest, StorageError,
    UploadPartOutcome, UploadPartRequest,
};
use tokio_util::sync::CancellationToken;

struct FakeObject {
    data: Bytes,
    etag: String,
    modified: SystemTime,
}

#[derive(Default)]
struct State {
    objects: BTreeMap<String, FakeObject>,
    next: u64,
}

/// One bucket in memory. Clone the `Arc`, not the state.
pub struct FakeBucket {
    state: Mutex<State>,
    caps: Capabilities,
    list_calls: AtomicU64,
    puts: AtomicU64,
    broken_lists: AtomicBool,
    repeat_tokens: AtomicBool,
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
            list_calls: AtomicU64::new(0),
            puts: AtomicU64::new(0),
            broken_lists: AtomicBool::new(false),
            repeat_tokens: AtomicBool::new(false),
        })
    }

    /// Somebody else wrote an object (another client, a previous S3Drive).
    pub fn put_external(&self, key: &str, body: &[u8]) -> String {
        let mut state = self.state.lock().unwrap();
        let etag = state.next_etag();
        state.objects.insert(
            key.to_owned(),
            FakeObject {
                data: Bytes::copy_from_slice(body),
                etag: etag.clone(),
                modified: SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000),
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

    /// Somebody removed one object from the bucket.
    pub fn remove(&self, key: &str) -> bool {
        self.state.lock().unwrap().objects.remove(key).is_some()
    }

    pub fn keys(&self) -> Vec<String> {
        self.state.lock().unwrap().objects.keys().cloned().collect()
    }

    pub fn key_count(&self) -> usize {
        self.state.lock().unwrap().objects.len()
    }

    pub fn list_calls(&self) -> u64 {
        self.list_calls.load(Ordering::SeqCst)
    }

    pub fn put_count(&self) -> u64 {
        self.puts.load(Ordering::SeqCst)
    }

    /// Answer every listing with a provider error (an endpoint that is down).
    pub fn break_listings(&self) {
        self.broken_lists.store(true, Ordering::SeqCst);
    }

    /// Answer every listing as truncated and hand back the token it was
    /// given: a provider that would list the same page forever.
    pub fn repeat_tokens(&self) {
        self.repeat_tokens.store(true, Ordering::SeqCst);
    }

    /// Everything under `prefix`, the way a test wants to look at it.
    pub fn under(&self, prefix: &str) -> Vec<String> {
        self.keys()
            .into_iter()
            .filter(|key| key.starts_with(prefix))
            .collect()
    }

    /// One listing answer, with S3's own rules: the delimiter collapses the
    /// rest of a key into a common prefix, and the page counts both.
    fn page(&self, request: &ListRequest) -> ListPageOutcome {
        if self.repeat_tokens.load(Ordering::SeqCst) {
            let token = request
                .continuation_token
                .clone()
                .unwrap_or_else(|| "0".to_owned());
            return ListPageOutcome {
                entries: Vec::new(),
                common_prefixes: Vec::new(),
                is_truncated: true,
                next_continuation_token: Some(token),
            };
        }
        let items = self.items(request);
        let start = request
            .continuation_token
            .as_deref()
            .and_then(|token| token.parse::<usize>().ok())
            .unwrap_or(0)
            .min(items.len());
        let end = (start + request.max_keys as usize).min(items.len());
        let mut entries = Vec::new();
        let mut prefixes = Vec::new();
        for item in &items[start..end] {
            match item {
                Item::Entry(meta) => entries.push(meta.clone()),
                Item::Prefix(prefix) => prefixes.push(prefix.clone()),
            }
        }
        let is_truncated = end < items.len();
        ListPageOutcome {
            entries,
            common_prefixes: prefixes,
            is_truncated,
            next_continuation_token: is_truncated.then(|| end.to_string()),
        }
    }

    /// Every item a listing under `request.prefix` would return, in key order.
    fn items(&self, request: &ListRequest) -> Vec<Item> {
        let delimiter = request.delimiter.as_deref();
        let state = self.state.lock().unwrap();
        let mut items = Vec::new();
        let mut last_prefix: Option<String> = None;
        for (key, object) in state.objects.iter() {
            if !key.starts_with(&request.prefix) {
                continue;
            }
            match delimiter {
                Some(delimiter) => {
                    let rest = &key[request.prefix.len()..];
                    match rest.find(delimiter) {
                        Some(position) => {
                            let common = format!("{}{}", request.prefix, &rest[..=position]);
                            if last_prefix.as_deref() != Some(common.as_str()) {
                                last_prefix = Some(common.clone());
                                items.push(Item::Prefix(common));
                            }
                        }
                        None => items.push(Item::Entry(metadata(key, object))),
                    }
                }
                None => items.push(Item::Entry(metadata(key, object))),
            }
        }
        items
    }
}

enum Item {
    Entry(ObjectMetadata),
    Prefix(String),
}

fn metadata(key: &str, object: &FakeObject) -> ObjectMetadata {
    ObjectMetadata::new(
        ObjectKey::new(key).unwrap(),
        object.data.len() as u64,
        Revision::from_etag(Etag::new(object.etag.clone()).unwrap()),
    )
    .with_last_modified(object.modified)
}

impl State {
    fn next_etag(&mut self) -> String {
        self.next += 1;
        format!("\"e{}\"", self.next)
    }
}

fn not_found(key: &ObjectKey) -> StorageError {
    StorageError::NotFound { key: key.clone() }
}

type StoreResult<T> = std::result::Result<T, StorageError>;

impl ObjectStore for FakeBucket {
    fn capabilities(&self) -> &Capabilities {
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
                revision: Revision::from_etag(Etag::new(object.etag.clone()).unwrap()),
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
            let mut state = self.state.lock().unwrap();
            let exists = state.objects.contains_key(request.key.as_str());
            if request.condition == WriteCondition::CreateNew && exists {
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
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<ObjectMetadata>> {
        Box::pin(async move {
            let state = self.state.lock().unwrap();
            let Some(object) = state.objects.get(request.key.as_str()) else {
                return Err(not_found(&request.key));
            };
            Ok(metadata(request.key.as_str(), object))
        })
    }

    fn list_page<'a>(
        &'a self,
        request: ListRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<ListPageOutcome>> {
        Box::pin(async move {
            self.list_calls.fetch_add(1, Ordering::SeqCst);
            if self.broken_lists.load(Ordering::SeqCst) {
                return Err(StorageError::provider(
                    Some("ServiceUnavailable".to_owned()),
                    "the endpoint is down",
                ));
            }
            request.validate()?;
            Ok(self.page(&request))
        })
    }

    fn delete<'a>(
        &'a self,
        request: DeleteRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async move {
            let mut state = self.state.lock().unwrap();
            if state.objects.remove(request.key.as_str()).is_none() {
                return Err(not_found(&request.key));
            }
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
        Box::pin(async { Err(StorageError::InvalidRequest("not implemented".to_owned())) })
    }

    fn upload_part<'a>(
        &'a self,
        _request: UploadPartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<UploadPartOutcome>> {
        Box::pin(async { Err(StorageError::InvalidRequest("not implemented".to_owned())) })
    }

    fn complete_multipart<'a>(
        &'a self,
        _request: CompleteMultipartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<CompleteMultipartOutcome>> {
        Box::pin(async { Err(StorageError::InvalidRequest("not implemented".to_owned())) })
    }

    fn abort_multipart<'a>(
        &'a self,
        _request: AbortMultipartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<()>> {
        Box::pin(async { Err(StorageError::InvalidRequest("not implemented".to_owned())) })
    }

    fn list_parts<'a>(
        &'a self,
        _request: ListPartsRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<ListPartsOutcome>> {
        Box::pin(async { Err(StorageError::InvalidRequest("not implemented".to_owned())) })
    }

    fn list_uploads<'a>(
        &'a self,
        _request: ListUploadsRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, StoreResult<ListUploadsOutcome>> {
        Box::pin(async { Err(StorageError::InvalidRequest("not implemented".to_owned())) })
    }
}
