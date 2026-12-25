//! The lock's four store calls, and nothing else.
//!
//! The decision above (see `super::take`) is about exclusivity; this module is
//! about S3 -- a conditional create, a conditional replace, a conditional
//! delete -- and it is apart from that decision so the decision can be tested
//! with a fake instead of a bucket.

use std::sync::Arc;

use bytes::Bytes;
use s3drive_core::{ByteRange, Etag, ObjectKey, ReadCondition, WriteCondition};
use s3drive_storage::objects::{DeleteRequest, GetRangeRequest, PutRequest};
use s3drive_storage::{BoxFuture, ObjectStore, StorageError};
use tokio_util::sync::CancellationToken;

/// An object the lock was read from: what it says and the revision it says it
/// at, so a take-over or a release is conditional on exactly that revision.
pub(super) struct Present {
    pub(super) etag: Etag,
    pub(super) body: Vec<u8>,
}

/// The store verbs a lock needs, and nothing else.
///
/// Narrow on purpose: the decision above is about exclusivity, not about S3, so
/// the tests drive it with a fake instead of a bucket.
pub(super) trait LockIo: Send + Sync {
    fn read<'a>(
        &'a self,
        key: &'a ObjectKey,
    ) -> BoxFuture<'a, Result<Option<Present>, StorageError>>;

    fn create<'a>(
        &'a self,
        key: &'a ObjectKey,
        body: Vec<u8>,
    ) -> BoxFuture<'a, Result<Etag, StorageError>>;

    fn replace<'a>(
        &'a self,
        key: &'a ObjectKey,
        body: Vec<u8>,
        base: Etag,
    ) -> BoxFuture<'a, Result<Etag, StorageError>>;

    fn remove<'a>(
        &'a self,
        key: &'a ObjectKey,
        base: Etag,
    ) -> BoxFuture<'a, Result<(), StorageError>>;
}

/// The lock over a real bucket: four store calls and no policy of its own.
pub(super) struct BucketLock {
    pub(super) store: Arc<dyn ObjectStore>,
    /// The engine's token is tripped by unmount and the lock is released after
    /// that, so these calls carry a token of their own.
    pub(super) cancel: CancellationToken,
}

impl BucketLock {
    async fn put(&self, request: PutRequest) -> Result<Etag, StorageError> {
        let outcome = self.store.put(request, self.cancel.clone()).await?;
        outcome.revision.etag.ok_or_else(|| {
            StorageError::InvalidRequest(
                "the provider answered a write without an etag; the exclusive lock needs one \
                 to take it over or release it conditionally"
                    .to_owned(),
            )
        })
    }
}

impl LockIo for BucketLock {
    fn read<'a>(
        &'a self,
        key: &'a ObjectKey,
    ) -> BoxFuture<'a, Result<Option<Present>, StorageError>> {
        Box::pin(async move {
            // whole-object read: `get_range` also answers the revision, so one
            // request gives both the body and what a take-over must match
            let request = GetRangeRequest::new(key.clone(), ByteRange::open_ended(0));
            match self.store.get_range(request, self.cancel.clone()).await {
                Ok(outcome) => {
                    let etag = outcome.revision.etag.ok_or_else(|| {
                        StorageError::InvalidRequest(
                            "the provider answered a read without an etag; the exclusive lock \
                             needs one to take it over or release it conditionally"
                                .to_owned(),
                        )
                    })?;
                    Ok(Some(Present {
                        etag,
                        body: outcome.data.to_vec(),
                    }))
                }
                Err(StorageError::NotFound { .. }) => Ok(None),
                Err(error) => Err(error),
            }
        })
    }

    fn create<'a>(
        &'a self,
        key: &'a ObjectKey,
        body: Vec<u8>,
    ) -> BoxFuture<'a, Result<Etag, StorageError>> {
        Box::pin(async move {
            let mut request = PutRequest::new(key.clone(), Bytes::from(body));
            // `If-None-Match: *`: exactly one of two racing mounts can win, and
            // the adapter only sends it on an endpoint that confirmed one
            request.condition = WriteCondition::CreateNew;
            request.content_type = Some("application/json".to_owned());
            self.put(request).await
        })
    }

    fn replace<'a>(
        &'a self,
        key: &'a ObjectKey,
        body: Vec<u8>,
        base: Etag,
    ) -> BoxFuture<'a, Result<Etag, StorageError>> {
        Box::pin(async move {
            let mut request = PutRequest::new(key.clone(), Bytes::from(body));
            request.condition = WriteCondition::MatchEtag(base);
            request.content_type = Some("application/json".to_owned());
            self.put(request).await
        })
    }

    fn remove<'a>(
        &'a self,
        key: &'a ObjectKey,
        base: Etag,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            let mut request = DeleteRequest::new(key.clone());
            request.condition = ReadCondition::new(Some(base), None);
            self.store.delete(request, self.cancel.clone()).await
        })
    }
}
