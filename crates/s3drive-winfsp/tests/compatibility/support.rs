//! A bucket in memory and an engine over it, for the live mount tests.
//!
//! the point of these tests is the adapter, not the provider, so the object
//! store is a `BTreeMap` with the two properties the engine's safety story
//! leans on: write conditions are actually enforced, and a missing key is a
//! typed not-found. small files go through `put`; the multipart calls exist so
//! a commit over the part threshold works, not because these tests exercise
//! multipart itself.
//!
//! the fixture is deliberately smaller than the engine crate's own: those tests
//! drive crash windows (a complete that lands and loses its reply), these drive
//! a mounted volume through `std::fs`.

#![allow(clippy::unwrap_used, clippy::expect_used, dead_code)]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use bytes::Bytes;
use s3drive_cache::{BlockFetcher, CacheConfig, CacheEngine, CacheMode};
use s3drive_core::{Etag, ObjectKey, ObjectMetadata, Revision, UploadId, WriteCondition};
use s3drive_fs::{EngineConfig, FileEngine, block_fetcher, shared_index};
use s3drive_metadata::MetadataDb;
use s3drive_namespace::{ManagedConfig, NamespaceMode};
use s3drive_storage::{
    AbortMultipartRequest, BoxFuture, Capabilities, CompleteMultipartOutcome,
    CompleteMultipartRequest, ConditionalWriteSupport, CopyOutcome, CopyRequest,
    CreateMultipartOutcome, CreateMultipartRequest, DeleteRequest, GetRangeOutcome,
    GetRangeRequest, HeadRequest, ListPageOutcome, ListPartsOutcome, ListPartsRequest, ListRequest,
    ListUploadsOutcome, ListUploadsRequest, ObjectStore, PutOutcome, PutRequest, StorageError,
    UploadPartOutcome, UploadPartRequest,
};
use tokio_util::sync::CancellationToken;

/// Cache block size for the fixture. the volume's allocation unit is 4 KiB, so
/// a block and a cluster are the same size and offsets round as a user expects.
pub const BLOCK: u64 = 4096;

struct FakeObject {
    data: Bytes,
    etag: String,
}

struct FakeUpload {
    parts: BTreeMap<u32, Bytes>,
}

#[derive(Default)]
struct FakeState {
    objects: BTreeMap<String, FakeObject>,
    uploads: BTreeMap<String, FakeUpload>,
    next: u64,
}

impl FakeState {
    fn next_etag(&mut self) -> String {
        self.next += 1;
        format!("\"e{}\"", self.next)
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

/// One bucket in memory.
#[derive(Default)]
pub struct FakeStore {
    state: Mutex<FakeState>,
    caps: Capabilities,
}

impl FakeStore {
    /// A store that accepts conditional writes, multipart and range reads.
    pub fn new() -> Self {
        Self {
            state: Mutex::new(FakeState::default()),
            caps: Capabilities {
                conditional_writes: ConditionalWriteSupport::Confirmed,
                multipart: true,
                range_reads: true,
                ..Capabilities::default()
            },
        }
    }

    /// Bytes the bucket holds under `key`, if any.
    pub fn object(&self, key: &str) -> Option<Bytes> {
        self.state
            .lock()
            .unwrap()
            .objects
            .get(key)
            .map(|object| object.data.clone())
    }

    /// Every key the bucket holds, for a test that wants to see the commit.
    pub fn keys(&self) -> Vec<String> {
        self.state.lock().unwrap().objects.keys().cloned().collect()
    }
}

fn not_found(key: &ObjectKey) -> StorageError {
    StorageError::NotFound { key: key.clone() }
}

fn revision_of(etag: &str) -> Revision {
    Revision::from_etag(Etag::new(etag).unwrap())
}

type StoreResult<T> = Result<T, StorageError>;

impl ObjectStore for FakeStore {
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
                },
            );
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
            let state = self.state.lock().unwrap();
            let Some(object) = state.objects.get(request.key.as_str()) else {
                return Err(not_found(&request.key));
            };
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
            if !state.objects.contains_key(request.key.as_str()) {
                return Err(not_found(&request.key));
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
            let mut state = self.state.lock().unwrap();
            let id = state.next + 1;
            state.next = id;
            let upload_id = UploadId::new(format!("u{id}")).unwrap();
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
            let mut state = self.state.lock().unwrap();
            let Some(upload) = state.uploads.get_mut(request.upload_id.as_str()) else {
                return Err(StorageError::NoSuchUpload(
                    request.upload_id.as_str().to_owned(),
                ));
            };
            upload.parts.insert(request.part_number.get(), request.data);
            Ok(UploadPartOutcome {
                etag: Etag::new("\"part\"").unwrap(),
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
                FakeObject {
                    data: Bytes::from(data),
                    etag: etag.clone(),
                },
            );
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

/// A fresh engine over a fresh bucket, wired the way a mount wires one.
pub struct Fixture {
    pub engine: Arc<FileEngine>,
    pub store: Arc<FakeStore>,
    pub dir: PathBuf,
    /// The engine's token. the mount trips it on unmount, so a test hands this
    /// one to the mount rather than building a second.
    pub cancel: CancellationToken,
}

impl Fixture {
    /// Build the fixture. the staging directory is new; the bucket is empty.
    pub async fn new() -> Self {
        Self::with_staging(temp_staging_dir()).await
    }

    /// Build the fixture under an explicit directory (a test that wants to look
    /// at staging afterwards).
    pub async fn with_staging(dir: PathBuf) -> Self {
        let db = MetadataDb::open_in_memory(
            NamespaceMode::Managed(ManagedConfig::default()),
            SystemTime::now(),
        )
        .unwrap();
        let cancel = CancellationToken::new();
        let index = shared_index(db);
        let store = Arc::new(FakeStore::new());
        let cache_config = CacheConfig::new(BLOCK, 1 << 20, 1 << 20, CacheMode::Standard).unwrap();
        let fetcher: Arc<dyn BlockFetcher> = block_fetcher(index.clone(), store.clone());
        let cache = Arc::new(
            CacheEngine::open(&dir.join("cache"), cache_config, fetcher)
                .await
                .unwrap(),
        );
        let engine = FileEngine::with_shared_index(
            index,
            store.clone(),
            cache,
            EngineConfig::new(dir.join("staging")),
            cancel.clone(),
        )
        .await
        .unwrap();
        Self {
            engine: Arc::new(engine),
            store,
            dir,
            cancel,
        }
    }
}

/// A staging directory nobody else is using.
fn temp_staging_dir() -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |span| span.as_nanos());
    std::env::temp_dir().join(format!(
        "s3drive-winfsp-live-{nanos}-{}",
        NEXT.fetch_add(1, Ordering::Relaxed)
    ))
}
