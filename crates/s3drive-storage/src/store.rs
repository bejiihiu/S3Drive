//! The `ObjectStore` trait itself.
//!
//! Every method takes an owned [`CancellationToken`]: tokens form trees
//! (service shutdown -> mount -> operation), implementations must stop
//! promptly when theirs fires, and the token is the one cancellation
//! mechanism -- there is no second, ad-hoc one hiding in request structs.
//!
//! Retry semantics are the caller's business, driven by
//! `StorageError::is_retryable` through the centralized retry util. One
//! special case to know: a `ConditionalConflict` on multipart complete is
//! NOT a retry of the complete call -- the whole upload must be restarted
//! (new create, all parts again), which is a new logical attempt upstream.

use std::future::Future;
use std::pin::Pin;

use tokio_util::sync::CancellationToken;

use crate::capabilities::Capabilities;
use crate::error::StorageError;
use crate::multipart::{
    AbortMultipartRequest, CompleteMultipartOutcome, CompleteMultipartRequest,
    CreateMultipartOutcome, CreateMultipartRequest, ListPartsOutcome, ListPartsRequest,
    ListUploadsOutcome, ListUploadsRequest, UploadPartOutcome, UploadPartRequest,
};
use crate::objects::{
    CopyOutcome, CopyRequest, DeleteRequest, GetRangeOutcome, GetRangeRequest, HeadRequest,
    ListPageOutcome, ListRequest, PutOutcome, PutRequest,
};
use s3drive_core::ObjectMetadata;

/// Boxed future returned by every [`ObjectStore`] method (see crate docs for
/// why: dyn-compatible without another dependency layer).
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Fail fast when cancellation already fired. Adapters call this before
/// issuing a request instead of discovering cancellation from a timeout.
pub fn ensure_not_cancelled(token: &CancellationToken) -> Result<(), StorageError> {
    if token.is_cancelled() {
        Err(StorageError::Cancelled)
    } else {
        Ok(())
    }
}

/// One bucket of file objects behind a provider adapter.
pub trait ObjectStore: Send + Sync {
    fn capabilities(&self) -> &Capabilities;

    /// Read exactly `request.range` of the object (fewer bytes only at EOF
    /// for an open-ended range). Verifies `expected_checksum` when set.
    fn get_range<'a>(
        &'a self,
        request: GetRangeRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<GetRangeOutcome, StorageError>>;

    /// Write a whole object in one operation, honoring `request.condition`.
    fn put<'a>(
        &'a self,
        request: PutRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<PutOutcome, StorageError>>;

    /// Metadata of one object, honoring the read condition.
    fn head<'a>(
        &'a self,
        request: HeadRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ObjectMetadata, StorageError>>;

    /// One page of a listing.
    fn list_page<'a>(
        &'a self,
        request: ListRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPageOutcome, StorageError>>;

    /// Delete one object, honoring the read condition.
    fn delete<'a>(
        &'a self,
        request: DeleteRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>>;

    /// Server-side copy from source to destination.
    fn copy<'a>(
        &'a self,
        request: CopyRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CopyOutcome, StorageError>>;

    /// Start a multipart upload. Carries no write condition by design --
    /// conditions apply at complete time.
    fn create_multipart<'a>(
        &'a self,
        request: CreateMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CreateMultipartOutcome, StorageError>>;

    /// Upload one part of an in-progress multipart upload.
    fn upload_part<'a>(
        &'a self,
        request: UploadPartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<UploadPartOutcome, StorageError>>;

    /// Complete a multipart upload, honoring `request.condition` here.
    fn complete_multipart<'a>(
        &'a self,
        request: CompleteMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CompleteMultipartOutcome, StorageError>>;

    /// Abort an in-progress multipart upload, discarding its parts.
    fn abort_multipart<'a>(
        &'a self,
        request: AbortMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>>;

    /// List the parts uploaded so far, one page at a time.
    fn list_parts<'a>(
        &'a self,
        request: ListPartsRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPartsOutcome, StorageError>>;

    /// List the in-progress multipart uploads, one page at a time.
    ///
    /// Added after the trait froze (minimal expansion): recovering from a
    /// crashed writer requires rediscovering its uploads, and no other
    /// method can do that. The default impl keeps pre-existing implementors
    /// source-compatible -- they simply report the operation as invalid --
    /// while real adapters override it. Silence would be worse: a caller
    /// doing abandoned-upload cleanup must get a loud unsupported, not an
    /// empty page that looks like "nothing to clean up".
    fn list_uploads<'a>(
        &'a self,
        _request: ListUploadsRequest,
        _cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListUploadsOutcome, StorageError>> {
        Box::pin(async {
            Err(crate::error::StorageError::InvalidRequest(
                "list_uploads is not implemented by this store".to_owned(),
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn cancellation_helper() {
        let token = CancellationToken::new();
        assert!(ensure_not_cancelled(&token).is_ok());
        token.cancel();
        assert!(matches!(
            ensure_not_cancelled(&token),
            Err(StorageError::Cancelled)
        ));
        // child tokens inherit cancellation, parent stays alive -- the tree
        // shape service shutdown relies on.
        let parent = CancellationToken::new();
        let child = parent.child_token();
        parent.cancel();
        assert!(child.is_cancelled());
    }
}
