//! Shared fixtures for the fleet integration tests: a real `MemberSpec` per member
//! and an `ObjectStore` double that only answers capabilities.
//!
//! The fleet never calls a store method — it only holds the adapter and reads what it
//! says it can do — so the double refuses every call loudly instead of pretending to
//! store bytes. A test that reaches a member call has found a bug in the fleet.

#![allow(dead_code)]

use std::sync::Arc;

use s3drive_core::{ChecksumAlgorithm, ObjectMetadata};
use s3drive_fleet::MemberStore;
use s3drive_pool::{
    ConditionalWriteSupport as SpecWrites, Endpoint, HostPolicy, MemberId, MemberSpec, ProviderKind,
};
use s3drive_storage::{
    AbortMultipartRequest, BoxFuture, Capabilities, CompleteMultipartOutcome,
    CompleteMultipartRequest, ConditionalWriteSupport as AdapterWrites, CopyOutcome, CopyRequest,
    CreateMultipartOutcome, CreateMultipartRequest, DeleteRequest, GetRangeOutcome,
    GetRangeRequest, HeadRequest, ListPageOutcome, ListPartsOutcome, ListPartsRequest, ListRequest,
    ListUploadsOutcome, ListUploadsRequest, ObjectStore, PutOutcome, PutRequest, StorageError,
    UploadPartOutcome, UploadPartRequest,
};
use tokio_util::sync::CancellationToken;

/// A valid member id from a short name.
pub fn id(raw: &str) -> MemberId {
    match MemberId::new(raw) {
        Ok(id) => id,
        Err(error) => panic!("test member id {raw:?} is invalid: {error}"),
    }
}

/// A valid pool member whose spec confirms conditional writes, so it may take pieces.
///
/// `name` keys both the endpoint host and the bucket, so two members never collide on
/// `(endpoint, bucket, prefix)`.
pub fn spec(name: &str) -> MemberSpec {
    let endpoint = match Endpoint::parse(
        &format!("https://{name}.example.com"),
        &HostPolicy::strict(),
    ) {
        Ok(endpoint) => endpoint,
        Err(error) => panic!("test endpoint for {name:?} is invalid: {error}"),
    };
    let mut spec = match MemberSpec::new(
        id(name),
        ProviderKind::S3,
        endpoint,
        "auto",
        format!("{name}-bucket"),
    ) {
        Ok(spec) => spec,
        Err(error) => panic!("test member spec {name:?} is invalid: {error}"),
    };
    spec.conditional_writes = SpecWrites::Confirmed;
    spec
}

/// A member whose spec leaves conditional writes unconfirmed.
pub fn unconfirmed_spec(name: &str) -> MemberSpec {
    let mut spec = spec(name);
    spec.conditional_writes = SpecWrites::Unknown;
    spec
}

/// A member with a confirmed spec but an adapter that ignores conditions.
pub fn spec_with_unconfirmed_adapter(name: &str) -> (MemberSpec, Arc<dyn ObjectStore>) {
    let spec = spec(name);
    let store = store(ignores_conditions());
    (spec, store)
}

/// An adapter whose capabilities confirm everything: the shape a probed endpoint has.
pub fn confirmed() -> Capabilities {
    Capabilities {
        conditional_writes: AdapterWrites::Confirmed,
        conditional_complete: AdapterWrites::Confirmed,
        multipart: true,
        checksums: vec![ChecksumAlgorithm::Sha256],
        path_style: false,
        versioning: false,
        copy: true,
        range_reads: true,
    }
}

/// The member that accepts `If-None-Match` and ignores it.
pub fn ignores_conditions() -> Capabilities {
    Capabilities {
        conditional_writes: AdapterWrites::Unavailable,
        conditional_complete: AdapterWrites::Unavailable,
        ..confirmed()
    }
}

/// An adapter nobody probed yet.
pub fn unprobed() -> Capabilities {
    Capabilities {
        conditional_writes: AdapterWrites::Unknown,
        conditional_complete: AdapterWrites::Unknown,
        ..confirmed()
    }
}

/// A member store over a test adapter with the given capabilities.
pub fn member_store(name: &str, capabilities: Capabilities) -> MemberStore {
    let store = store(capabilities);
    MemberStore::new(spec(name), store)
}

/// The adapter double carrying `capabilities`.
pub fn store(capabilities: Capabilities) -> Arc<dyn ObjectStore> {
    Arc::new(FakeStore { capabilities })
}

struct FakeStore {
    capabilities: Capabilities,
}

impl ObjectStore for FakeStore {
    fn capabilities(&self) -> &Capabilities {
        &self.capabilities
    }

    fn get_range<'a>(
        &'a self,
        _request: GetRangeRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<GetRangeOutcome, StorageError>> {
        refuse()
    }

    fn put<'a>(
        &'a self,
        _request: PutRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<PutOutcome, StorageError>> {
        refuse()
    }

    fn head<'a>(
        &'a self,
        _request: HeadRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ObjectMetadata, StorageError>> {
        refuse()
    }

    fn list_page<'a>(
        &'a self,
        _request: ListRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPageOutcome, StorageError>> {
        refuse()
    }

    fn delete<'a>(
        &'a self,
        _request: DeleteRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        refuse()
    }

    fn copy<'a>(
        &'a self,
        _request: CopyRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CopyOutcome, StorageError>> {
        refuse()
    }

    fn create_multipart<'a>(
        &'a self,
        _request: CreateMultipartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CreateMultipartOutcome, StorageError>> {
        refuse()
    }

    fn upload_part<'a>(
        &'a self,
        _request: UploadPartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<UploadPartOutcome, StorageError>> {
        refuse()
    }

    fn complete_multipart<'a>(
        &'a self,
        _request: CompleteMultipartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CompleteMultipartOutcome, StorageError>> {
        refuse()
    }

    fn abort_multipart<'a>(
        &'a self,
        _request: AbortMultipartRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        refuse()
    }

    fn list_parts<'a>(
        &'a self,
        _request: ListPartsRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPartsOutcome, StorageError>> {
        refuse()
    }

    fn list_uploads<'a>(
        &'a self,
        _request: ListUploadsRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListUploadsOutcome, StorageError>> {
        refuse()
    }
}

pub fn refuse<'a, T>() -> BoxFuture<'a, Result<T, StorageError>> {
    Box::pin(async {
        Err(StorageError::InvalidRequest(
            "the fleet tests never call a member store".to_owned(),
        ))
    })
}

/// Poll one immediately-ready future without pulling a runtime dependency into
/// the fleet tests (the trait's futures box and await, they never yield here).
pub fn block_on<F: std::future::Future>(future: F) -> F::Output {
    use std::task::{Context, Poll, Wake, Waker};

    struct ThreadWaker(std::thread::Thread);
    impl Wake for ThreadWaker {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.unpark();
        }
    }

    let waker = Waker::from(Arc::new(ThreadWaker(std::thread::current())));
    let mut context = Context::from_waker(&waker);
    let future = std::pin::pin!(future);
    let mut future = future;
    loop {
        match future.as_mut().poll(&mut context) {
            Poll::Ready(output) => return output,
            Poll::Pending => std::thread::park(),
        }
    }
}
