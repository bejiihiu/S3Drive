//! A read-delaying `ObjectStore` wrapper for the concurrency tests.

#![allow(clippy::unwrap_used, clippy::expect_used, dead_code)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use s3drive_fault_tests::fleet::FakeMember;
use s3drive_storage::{
    AbortMultipartRequest, BoxFuture, Capabilities, CompleteMultipartOutcome,
    CompleteMultipartRequest, CopyOutcome, CopyRequest, CreateMultipartOutcome,
    CreateMultipartRequest, DeleteRequest, GetRangeOutcome, GetRangeRequest, HeadRequest,
    ListPageOutcome, ListPartsOutcome, ListPartsRequest, ListRequest, ListUploadsOutcome,
    ListUploadsRequest, ObjectMetadata, ObjectStore, PutOutcome, PutRequest, StorageError,
    UploadPartOutcome, UploadPartRequest,
};
use tokio_util::sync::CancellationToken;

/// How many reads were in flight at once across every wrapped member.
#[derive(Default)]
pub struct ConcurrencyMeter {
    active: AtomicUsize,
    max_active: AtomicUsize,
    started: AtomicBool,
}

impl ConcurrencyMeter {
    pub fn max_active(&self) -> usize {
        self.max_active.load(Ordering::SeqCst)
    }

    pub fn started(&self) -> bool {
        self.started.load(Ordering::SeqCst)
    }

    pub fn reset(&self) {
        self.max_active.store(0, Ordering::SeqCst);
        self.started.store(false, Ordering::SeqCst);
    }
}

/// An `ObjectStore` that delays every `get_range` and records the peak number
/// of reads in flight.
pub struct ReadDelayStore {
    inner: Arc<FakeMember>,
    delay: Duration,
    meter: Arc<ConcurrencyMeter>,
}

impl ReadDelayStore {
    pub fn new(inner: Arc<FakeMember>, delay: Duration, meter: Arc<ConcurrencyMeter>) -> Self {
        Self {
            inner,
            delay,
            meter,
        }
    }
}

impl ObjectStore for ReadDelayStore {
    fn capabilities(&self) -> &Capabilities {
        self.inner.capabilities()
    }

    fn get_range<'a>(
        &'a self,
        request: GetRangeRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<GetRangeOutcome, StorageError>> {
        self.meter.started.store(true, Ordering::SeqCst);
        let active = self.meter.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.meter.max_active.fetch_max(active, Ordering::SeqCst);
        Box::pin(async move {
            tokio::time::sleep(self.delay).await;
            let outcome = self.inner.get_range(request, cancel).await;
            self.meter.active.fetch_sub(1, Ordering::SeqCst);
            outcome
        })
    }

    fn put<'a>(
        &'a self,
        request: PutRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<PutOutcome, StorageError>> {
        self.inner.put(request, cancel)
    }

    fn head<'a>(
        &'a self,
        request: HeadRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ObjectMetadata, StorageError>> {
        self.inner.head(request, cancel)
    }

    fn list_page<'a>(
        &'a self,
        request: ListRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPageOutcome, StorageError>> {
        self.inner.list_page(request, cancel)
    }

    fn delete<'a>(
        &'a self,
        request: DeleteRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        self.inner.delete(request, cancel)
    }

    fn copy<'a>(
        &'a self,
        request: CopyRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CopyOutcome, StorageError>> {
        self.inner.copy(request, cancel)
    }

    fn create_multipart<'a>(
        &'a self,
        request: CreateMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CreateMultipartOutcome, StorageError>> {
        self.inner.create_multipart(request, cancel)
    }

    fn upload_part<'a>(
        &'a self,
        request: UploadPartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<UploadPartOutcome, StorageError>> {
        self.inner.upload_part(request, cancel)
    }

    fn complete_multipart<'a>(
        &'a self,
        request: CompleteMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CompleteMultipartOutcome, StorageError>> {
        self.inner.complete_multipart(request, cancel)
    }

    fn abort_multipart<'a>(
        &'a self,
        request: AbortMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        self.inner.abort_multipart(request, cancel)
    }

    fn list_parts<'a>(
        &'a self,
        request: ListPartsRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPartsOutcome, StorageError>> {
        self.inner.list_parts(request, cancel)
    }

    fn list_uploads<'a>(
        &'a self,
        request: ListUploadsRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListUploadsOutcome, StorageError>> {
        self.inner.list_uploads(request, cancel)
    }
}
