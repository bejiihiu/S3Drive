//! Shared test fixtures: one throwaway metadata store per test plus a fake
//! object store that only knows about multipart uploads.
#![allow(dead_code, clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, SystemTime};

use s3drive_metadata::{JournalState, JournalStore, MetadataDb, NamespaceStore, StagingStore};
use s3drive_namespace::{EntryId, NamespaceMode, Revision};
use s3drive_storage::{
    AbortMultipartRequest, BoxFuture, Capabilities, CompleteMultipartOutcome,
    CompleteMultipartRequest, CopyOutcome, CopyRequest, CreateMultipartOutcome,
    CreateMultipartRequest, DeleteRequest, GetRangeOutcome, GetRangeRequest, HeadRequest,
    ListPageOutcome, ListPartsOutcome, ListPartsRequest, ListRequest, ListUploadsOutcome,
    ListUploadsRequest, ListedUpload, ObjectMetadata, ObjectStore, PutOutcome, PutRequest,
    StorageError, UploadPartOutcome, UploadPartRequest,
};
use s3drive_testkit::TestDir;
use tokio_util::sync::CancellationToken;

/// A fixed instant, so journal timestamps are readable in failures.
pub fn ts(secs: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(secs)
}

/// A metadata db in its own temp directory plus staging bytes next to it.
///
/// The directory is a [`TestDir`], and it is the *last* field on purpose: the
/// sqlite handle (`db`) drops before it, so the tree is gone when the guard
/// removes it. Removing a directory out from under an open database is what
/// used to leave thousands of `s3drive-consistency-*` trees behind -- and then
/// hand the next run, on a reused pid, a database full of another test's rows.
pub struct Fixture {
    pub db: MetadataDb,
    pub dir: TestDir,
    pub now: SystemTime,
}

impl Fixture {
    pub fn new(tag: &str) -> Self {
        let dir = TestDir::new(&format!("consistency-{tag}"));
        let now = SystemTime::now();
        let db = MetadataDb::open(
            &dir.join("meta.db"),
            NamespaceMode::Managed(Default::default()),
            now,
        )
        .expect("open metadata db");
        Self { db, dir, now }
    }

    /// A regular file under the root, ready to be written to.
    pub fn file(&mut self, name: &str) -> EntryId {
        let root = self.db.root_id();
        self.db
            .create_file(root, name, 0, Revision::none(), self.now)
            .expect("create file entry")
            .id
    }

    /// Bytes on disk plus a dirty staging row for them: the state a crashed
    /// writer leaves behind after reaching `staged`.
    pub fn staged(&mut self, name: &str) -> (EntryId, PathBuf) {
        let entry = self.file(name);
        let path = self.bytes(name);
        self.db
            .register_staging(&path, Some(entry), 7, self.now)
            .expect("register staging");
        (entry, path)
    }

    /// Raw bytes in the fixture dir, no registry row.
    pub fn bytes(&self, name: &str) -> PathBuf {
        let path = self.dir.join(name);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).expect("create bytes dir");
        }
        std::fs::write(&path, b"payload").expect("write staging bytes");
        path
    }

    pub fn exists(&self, path: &Path) -> bool {
        path.exists()
    }

    pub fn dirty_files(&self) -> Vec<PathBuf> {
        self.db
            .list_dirty_staging()
            .expect("list dirty")
            .into_iter()
            .map(|f| f.path)
            .collect()
    }

    pub fn pinned_files(&self) -> Vec<PathBuf> {
        self.db
            .list_pinned_staging()
            .expect("list pinned")
            .into_iter()
            .map(|f| f.path)
            .collect()
    }
}

/// Two hours before now: past any `min_age` a test asks for.
pub fn stale(now: SystemTime) -> SystemTime {
    now - Duration::from_secs(2 * 3600)
}

/// Advance a journal operation one legal step.
pub fn advance(db: &mut MetadataDb, id: uuid::Uuid, to: JournalState, now: SystemTime) {
    db.transition_journal(id, to, now)
        .expect("legal journal transition");
}

/// What the fake bucket can be told to do.
#[derive(Default)]
pub struct FakeStore {
    caps: Capabilities,
    uploads: Mutex<Vec<ListedUpload>>,
    /// (key, upload_id) pairs that were aborted, in call order.
    aborted: Mutex<Vec<(String, String)>>,
    /// When set, every abort reports the upload as already gone.
    abort_missing: Mutex<bool>,
    /// Objects the bucket serves: key -> etag.
    objects: Mutex<BTreeMap<String, String>>,
}

impl FakeStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add_upload(&self, key: &str, upload_id: &str, initiated: Option<&str>) {
        self.lock(&self.uploads).push(ListedUpload {
            key: s3drive_core::ObjectKey::new(key).expect("valid key"),
            upload_id: s3drive_core::UploadId::new(upload_id).expect("valid upload id"),
            initiated: initiated.map(str::to_owned),
        });
    }

    /// The upload landed: the bucket now serves `key` under `etag`.
    pub fn land(&self, key: &str, etag: &str) {
        self.lock(&self.objects)
            .insert(key.to_owned(), etag.to_owned());
    }

    pub fn aborted(&self) -> Vec<(String, String)> {
        self.lock(&self.aborted).clone()
    }

    pub fn abort_finds_nothing(&self) {
        *self.lock(&self.abort_missing) = true;
    }

    fn lock<'a, T>(&'a self, mutex: &'a Mutex<T>) -> MutexGuard<'a, T> {
        mutex
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

fn unsupported(what: &str) -> StorageError {
    StorageError::InvalidRequest(format!("fake store has no {what}"))
}

macro_rules! unsupported_op {
    ($name:ident, $request:ty, $outcome:ty) => {
        fn $name<'a>(
            &'a self,
            _request: $request,
            _cancel: CancellationToken,
        ) -> BoxFuture<'a, Result<$outcome, StorageError>> {
            Box::pin(async { Err(unsupported(stringify!($name))) })
        }
    };
}

impl ObjectStore for FakeStore {
    fn capabilities(&self) -> &Capabilities {
        &self.caps
    }

    unsupported_op!(get_range, GetRangeRequest, GetRangeOutcome);
    unsupported_op!(put, PutRequest, PutOutcome);
    unsupported_op!(list_page, ListRequest, ListPageOutcome);
    unsupported_op!(delete, DeleteRequest, ());
    unsupported_op!(copy, CopyRequest, CopyOutcome);
    unsupported_op!(
        create_multipart,
        CreateMultipartRequest,
        CreateMultipartOutcome
    );
    unsupported_op!(upload_part, UploadPartRequest, UploadPartOutcome);
    unsupported_op!(
        complete_multipart,
        CompleteMultipartRequest,
        CompleteMultipartOutcome
    );
    unsupported_op!(list_parts, ListPartsRequest, ListPartsOutcome);

    fn head<'a>(
        &'a self,
        request: HeadRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ObjectMetadata, StorageError>> {
        Box::pin(async move {
            let etag = self.lock(&self.objects).get(request.key.as_str()).cloned();
            let Some(etag) = etag else {
                return Err(StorageError::NotFound { key: request.key });
            };
            let revision = s3drive_core::Revision {
                etag: Some(s3drive_core::Etag::new(etag).expect("valid etag")),
                version_id: None,
            };
            Ok(ObjectMetadata::new(request.key, 0, revision))
        })
    }

    fn list_uploads<'a>(
        &'a self,
        request: ListUploadsRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListUploadsOutcome, StorageError>> {
        Box::pin(async move {
            request.validate()?;
            let uploads = self
                .lock(&self.uploads)
                .iter()
                .filter(|upload| {
                    request
                        .prefix
                        .as_deref()
                        .is_none_or(|prefix| upload.key.as_str().starts_with(prefix))
                })
                .cloned()
                .collect();
            Ok(ListUploadsOutcome {
                uploads,
                ..ListUploadsOutcome::default()
            })
        })
    }

    fn abort_multipart<'a>(
        &'a self,
        request: AbortMultipartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            if *self.lock(&self.abort_missing) {
                return Err(StorageError::NoSuchUpload(
                    request.upload_id.as_str().to_owned(),
                ));
            }
            self.lock(&self.aborted).push((
                request.key.as_str().to_owned(),
                request.upload_id.as_str().to_owned(),
            ));
            Ok(())
        })
    }
}
