//! The `S3Store` itself: one client, one bucket, one semaphore, one retry
//! budget. Every [`ObjectStore`] method goes through [`S3Store::run`] which
//! acquires a semaphore permit, runs the operation through the centralized
//! retry budget (`s3drive-utils::retry`), checks cancellation, and classifies
//! provider errors by code.
//!
//! Cancellation is checked before issuing a request and the tokio
//! `CancellationToken` is raced against the semaphore acquire so a shutdown
//! never blocks waiting for a permit.
//!
//! The operation bodies live next to their responsibility: `objects` for
//! single-object calls, `listing` for the page-based ones, `multipart` for
//! the upload lifecycle. The trait impl below only wires them up.

use std::sync::Arc;
use std::time::Duration;

use s3drive_storage::{
    BoxFuture, ObjectStore, StorageError,
    capabilities::Capabilities,
    multipart::{
        AbortMultipartRequest, CompleteMultipartOutcome, CompleteMultipartRequest,
        CreateMultipartOutcome, CreateMultipartRequest, ListPartsOutcome, ListPartsRequest,
        ListUploadsOutcome, ListUploadsRequest, UploadPartOutcome, UploadPartRequest,
    },
    objects::{
        CopyOutcome, CopyRequest, DeleteRequest, GetRangeOutcome, GetRangeRequest, HeadRequest,
        ListPageOutcome, ListRequest, PutOutcome, PutRequest,
    },
};
use s3drive_utils::retry::{RetryError, retry};
use tokio_util::sync::CancellationToken;

use crate::error::{CODE_SDK_TIMEOUT, classify_sdk, should_retry};
use crate::listing;
use crate::multipart;
use crate::objects;

/// [`ObjectStore`] over a single S3-compatible bucket.
///
/// Holds exactly one [`aws_sdk_s3::Client`] (built once in
/// [`S3StoreConfig::build`](crate::S3StoreConfig::build)), one semaphore, one retry policy. `Clone` is
/// cheap — all handles are `Arc` or `Clone`-cheap, and clones share the same
/// connection pool and semaphore.
pub struct S3Store {
    pub(crate) client: aws_sdk_s3::Client,
    pub(crate) bucket: String,
    pub(crate) capabilities: Capabilities,
    pub(crate) conditional_delete: s3drive_storage::ConditionalWriteSupport,
    semaphore: Arc<tokio::sync::Semaphore>,
    max_concurrent_requests: usize,
    request_timeout: Duration,
    retry_policy: s3drive_utils::RetryPolicy,
}

impl Clone for S3Store {
    fn clone(&self) -> Self {
        Self {
            client: self.client.clone(),
            bucket: self.bucket.clone(),
            capabilities: self.capabilities.clone(),
            conditional_delete: self.conditional_delete,
            semaphore: Arc::clone(&self.semaphore),
            max_concurrent_requests: self.max_concurrent_requests,
            request_timeout: self.request_timeout,
            retry_policy: self.retry_policy.clone(),
        }
    }
}

impl S3Store {
    /// Assemble from parts constructed by [`S3StoreConfig::build`](crate::S3StoreConfig::build).
    pub(crate) fn from_parts(
        client: aws_sdk_s3::Client,
        bucket: String,
        capabilities: Capabilities,
        conditional_delete: s3drive_storage::ConditionalWriteSupport,
        max_concurrent_requests: usize,
        request_timeout: Duration,
        retry_policy: s3drive_utils::RetryPolicy,
    ) -> Self {
        Self {
            client,
            bucket,
            capabilities,
            conditional_delete,
            semaphore: Arc::new(tokio::sync::Semaphore::new(max_concurrent_requests)),
            max_concurrent_requests,
            request_timeout,
            retry_policy,
        }
    }

    /// Bucket name this store talks to.
    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    /// Configured cap on simultaneous in-flight provider requests.
    pub fn max_concurrent_requests(&self) -> usize {
        self.max_concurrent_requests
    }

    /// Deadline applied to each provider attempt (body streaming included).
    pub fn request_timeout(&self) -> Duration {
        self.request_timeout
    }

    /// The one retry budget every operation on this store runs under.
    pub fn retry_policy(&self) -> &s3drive_utils::RetryPolicy {
        &self.retry_policy
    }

    /// Ask whether this bucket exists and the caller may use it.
    ///
    /// The cheapest request the endpoint offers: no key, no body, one status
    /// code. The capability probe uses it to tell "this endpoint does not answer
    /// this bucket" from "this endpoint does not do conditional writes", which
    /// is the difference between a broken install and a read-only provider.
    pub async fn head_bucket(&self, cancel: CancellationToken) -> Result<(), StorageError> {
        self.run(
            &cancel,
            |e| should_retry(e, false),
            || async {
                self.client
                    .head_bucket()
                    .bucket(&self.bucket)
                    .send()
                    .await
                    .map_err(|error| classify_sdk(error, None, None))?;
                Ok(())
            },
        )
        .await
    }

    /// Run one logical operation: acquire a semaphore permit, then run
    /// `op` through the centralized retry budget. Cancellation is checked
    /// before the permit and raced against the acquire.
    ///
    /// `op` must clone any captured values it needs inside its body, since
    /// `retry` may call it more than once.
    pub(crate) async fn run<T, F, Fut>(
        &self,
        cancel: &CancellationToken,
        is_retryable: impl FnMut(&StorageError) -> bool,
        mut op: F,
    ) -> Result<T, StorageError>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<T, StorageError>>,
    {
        let semaphore = Arc::clone(&self.semaphore);
        let request_timeout = self.request_timeout;
        let result = retry(&self.retry_policy, cancel, is_retryable, || {
            // Build the operation future *before* the async block: an
            // async block is lazy, so nothing runs until we await it
            // under the permit below -- but calling `op()` here is what
            // lets the closure stay `FnMut` (each call mints a fresh
            // future) instead of moving `op` into the first attempt.
            let op_fut = op();
            let semaphore = Arc::clone(&semaphore);
            let cancel = cancel.clone();
            async move {
                if cancel.is_cancelled() {
                    return Err(StorageError::Cancelled);
                }
                let permit = match tokio::select! {
                    res = semaphore.acquire() => res,
                    _ = cancel.cancelled() => return Err(StorageError::Cancelled),
                } {
                    Ok(p) => p,
                    Err(_) => return Err(StorageError::Cancelled),
                };
                // one attempt under a deadline that also covers reading the
                // response body; a stalled member cannot hold the permit past
                // it. no background task: the sleep future lives in this
                // select and is dropped with it.
                let attempt = tokio::time::timeout(request_timeout, op_fut);
                // race the in-flight request against cancellation too:
                // dropping `op_fut` aborts the SDK send / body stream,
                // which is the only prompt stop available above the
                // transport. note the ambiguity this creates for writes
                // (the request may have landed) -- see crate docs.
                let result = tokio::select! {
                    biased;
                    res = attempt => match res {
                        Ok(result) => result,
                        Err(_) => Err(StorageError::provider(
                            Some(CODE_SDK_TIMEOUT.to_owned()),
                            format!(
                                "s3 request exceeded the {} ms request timeout",
                                request_timeout.as_millis()
                            ),
                        )),
                    },
                    _ = cancel.cancelled() => Err(StorageError::Cancelled),
                };
                drop(permit);
                result
            }
        })
        .await;
        match result {
            Ok(v) => Ok(v),
            Err(RetryError::Cancelled) => Err(StorageError::Cancelled),
            Err(RetryError::Failed(e)) => Err(e),
        }
    }
}

// -- ObjectStore impl --

impl ObjectStore for S3Store {
    fn capabilities(&self) -> &Capabilities {
        &self.capabilities
    }

    fn conditional_delete(&self) -> s3drive_storage::ConditionalWriteSupport {
        self.conditional_delete
    }

    fn get_range<'a>(
        &'a self,
        request: GetRangeRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<GetRangeOutcome, StorageError>> {
        objects::get_range(self, request, cancel)
    }

    fn put<'a>(
        &'a self,
        request: PutRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<PutOutcome, StorageError>> {
        objects::put(self, request, cancel)
    }

    fn head<'a>(
        &'a self,
        request: HeadRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<s3drive_core::ObjectMetadata, StorageError>> {
        objects::head(self, request, cancel)
    }

    fn list_page<'a>(
        &'a self,
        request: ListRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPageOutcome, StorageError>> {
        listing::list_page(self, request, cancel)
    }

    fn delete<'a>(
        &'a self,
        request: DeleteRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        objects::delete(self, request, cancel)
    }

    fn copy<'a>(
        &'a self,
        request: CopyRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CopyOutcome, StorageError>> {
        objects::copy(self, request, cancel)
    }

    fn create_multipart<'a>(
        &'a self,
        request: CreateMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CreateMultipartOutcome, StorageError>> {
        multipart::create_multipart(self, request, cancel)
    }

    fn upload_part<'a>(
        &'a self,
        request: UploadPartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<UploadPartOutcome, StorageError>> {
        multipart::upload_part(self, request, cancel)
    }

    fn complete_multipart<'a>(
        &'a self,
        request: CompleteMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CompleteMultipartOutcome, StorageError>> {
        multipart::complete_multipart(self, request, cancel)
    }

    fn abort_multipart<'a>(
        &'a self,
        request: AbortMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        multipart::abort_multipart(self, request, cancel)
    }

    fn list_parts<'a>(
        &'a self,
        request: ListPartsRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPartsOutcome, StorageError>> {
        listing::list_parts(self, request, cancel)
    }

    fn list_uploads<'a>(
        &'a self,
        request: ListUploadsRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListUploadsOutcome, StorageError>> {
        listing::list_uploads(self, request, cancel)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use s3drive_storage::capabilities::ConditionalWriteSupport;

    fn caps_confirmed() -> Capabilities {
        Capabilities {
            conditional_writes: ConditionalWriteSupport::Confirmed,
            ..Capabilities::default()
        }
    }

    #[test]
    fn capabilities_reflect_config() {
        assert!(caps_confirmed().conditional_writes.is_confirmed());
        assert!(!Capabilities::default().conditional_writes.is_confirmed());
    }

    #[test]
    fn store_knows_its_bucket() {
        let store = crate::config::S3StoreConfig::new("test-bucket")
            .with_capabilities(caps_confirmed())
            .build()
            .unwrap();
        assert_eq!(store.bucket(), "test-bucket");
        assert!(store.capabilities().conditional_writes.is_confirmed());
    }
}
