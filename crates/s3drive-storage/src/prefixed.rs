//! A member key prefix applied as a store decorator.
//!
//! A pool member can own only part of a bucket (`MemberSpec::prefix`). The
//! provider adapter speaks in bucket keys, the pool speaks in pool keys; this
//! decorator is the one place the two meet: every key going down is prefixed,
//! every key coming back is stripped, and listings are bounded to the member's
//! own subtree so one bucket can host several members without their keys
//! colliding.
//!
//! The prefix is normalized the same way `s3drive-pool` stores it: `""` means
//! the bucket root (the decorator is a pass-through), anything else ends with
//! exactly one `/` and a physical key is `prefix + key`. A prefix that cannot
//! form a valid object key fails the operation with a typed
//! [`StorageError::InvalidRequest`]; it is never truncated or silently dropped.

use std::sync::Arc;

use s3drive_core::{ObjectKey, ObjectMetadata};
use tokio_util::sync::CancellationToken;

use crate::capabilities::{Capabilities, ConditionalWriteSupport};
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
use crate::store::{BoxFuture, ObjectStore};

/// S3's own object key ceiling, in UTF-8 bytes.
const MAX_KEY_BYTES: usize = 1024;

/// The head of a hostile-long key for an error message, never the whole value.
fn preview_text(text: &str) -> String {
    let mut out = String::new();
    for character in text.chars() {
        if out.len() + character.len_utf8() > 72 {
            out.push('…');
            break;
        }
        out.push(character);
    }
    out
}

/// A physical key over S3's ceiling would only fail at the provider after the
/// caller has already planned and reserved bytes, so the decorator refuses it
/// up front.
fn ensure_key_fits(physical: &str) -> Result<(), StorageError> {
    if physical.len() > MAX_KEY_BYTES {
        return Err(StorageError::InvalidRequest(format!(
            "physical key {:?} is {} bytes, over S3's {MAX_KEY_BYTES}-byte object key limit",
            preview_text(physical),
            physical.len()
        )));
    }
    Ok(())
}

/// One member's view of a bucket, scoped to its configured key prefix.
///
/// `prefix` is `""` for the bucket root; otherwise it ends with `/` and every
/// physical object key starts with it. Upload ids and continuation tokens are
/// opaque provider tokens and pass through untouched; only object keys, listing
/// prefixes and upload key markers are rewritten.
pub struct PrefixedStore {
    inner: Arc<dyn ObjectStore>,
    prefix: String,
}

impl PrefixedStore {
    /// Wrap `inner` so every operation happens under `prefix`.
    ///
    /// An empty `prefix` makes the decorator a pass-through. A trailing slash
    /// is optional on input and is normalized to exactly one in the stored
    /// form. Invalid characters are not rejected here: a pool member spec is
    /// validated before it gets here, and a prefix that still cannot form a
    /// valid key fails each operation with `InvalidRequest` rather than
    /// producing a silently mangled key.
    #[must_use]
    pub fn new(inner: Arc<dyn ObjectStore>, prefix: impl AsRef<str>) -> Self {
        let raw = prefix.as_ref();
        let body = raw.trim_end_matches('/');
        let prefix = if raw.is_empty() {
            String::new()
        } else if body.is_empty() {
            // only slashes: keep them so the key build refuses it loudly
            raw.to_owned()
        } else {
            format!("{body}/")
        };
        Self { inner, prefix }
    }

    /// The normalized prefix this view applies (empty for the bucket root).
    #[must_use]
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// The wrapped adapter.
    #[must_use]
    pub fn inner(&self) -> &Arc<dyn ObjectStore> {
        &self.inner
    }

    fn physical_key(&self, key: &ObjectKey) -> Result<ObjectKey, StorageError> {
        let physical = if self.prefix.is_empty() {
            key.as_str().to_owned()
        } else {
            format!("{}{}", self.prefix, key.as_str())
        };
        ensure_key_fits(&physical)?;
        if self.prefix.is_empty() {
            return Ok(key.clone());
        }
        ObjectKey::new(physical).map_err(|error| {
            StorageError::InvalidRequest(format!(
                "member prefix {:?} + key {:?} is not a valid object key: {error}",
                self.prefix,
                preview_text(key.as_str())
            ))
        })
    }

    fn strip_text(&self, raw: &str) -> Option<String> {
        if self.prefix.is_empty() {
            return Some(raw.to_owned());
        }
        let rest = raw.strip_prefix(self.prefix.as_str())?;
        (!rest.is_empty()).then(|| rest.to_owned())
    }

    fn strip_key(&self, raw: &str) -> Option<ObjectKey> {
        let stripped = self.strip_text(raw)?;
        ObjectKey::new(stripped).ok()
    }

    fn physical_prefix(&self, relative: &str) -> Result<String, StorageError> {
        let physical = if self.prefix.is_empty() {
            relative.to_owned()
        } else {
            format!("{}{}", self.prefix, relative)
        };
        if physical.len() > MAX_KEY_BYTES {
            return Err(StorageError::InvalidRequest(format!(
                "listing prefix {:?} is {} bytes, over S3's {MAX_KEY_BYTES}-byte key limit",
                preview_text(&physical),
                physical.len()
            )));
        }
        Ok(physical)
    }

    fn map_error(&self, error: StorageError) -> StorageError {
        match error {
            StorageError::NotFound { key } => match self.strip_key(key.as_str()) {
                Some(stripped) => StorageError::NotFound { key: stripped },
                None => StorageError::NotFound { key },
            },
            other => other,
        }
    }

    fn outside_prefix(&self, key: &str) -> StorageError {
        StorageError::InvalidRequest(format!(
            "the member adapter answered with key {key:?}, outside member prefix {:?}",
            self.prefix
        ))
    }

    fn strip_outcome_key(&self, key: &ObjectKey) -> Result<ObjectKey, StorageError> {
        self.strip_key(key.as_str())
            .ok_or_else(|| self.outside_prefix(key.as_str()))
    }
}

impl ObjectStore for PrefixedStore {
    fn capabilities(&self) -> &Capabilities {
        self.inner.capabilities()
    }

    fn conditional_delete(&self) -> ConditionalWriteSupport {
        self.inner.conditional_delete()
    }

    fn get_range<'a>(
        &'a self,
        mut request: GetRangeRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<GetRangeOutcome, StorageError>> {
        Box::pin(async move {
            request.key = self.physical_key(&request.key)?;
            self.inner
                .get_range(request, cancel)
                .await
                .map_err(|error| self.map_error(error))
        })
    }

    fn put<'a>(
        &'a self,
        mut request: PutRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<PutOutcome, StorageError>> {
        Box::pin(async move {
            request.key = self.physical_key(&request.key)?;
            let mut outcome = self
                .inner
                .put(request, cancel)
                .await
                .map_err(|error| self.map_error(error))?;
            outcome.key = self.strip_outcome_key(&outcome.key)?;
            Ok(outcome)
        })
    }

    fn head<'a>(
        &'a self,
        mut request: HeadRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ObjectMetadata, StorageError>> {
        Box::pin(async move {
            request.key = self.physical_key(&request.key)?;
            let mut metadata: ObjectMetadata = self
                .inner
                .head(request, cancel)
                .await
                .map_err(|error| self.map_error(error))?;
            metadata.key = self.strip_outcome_key(&metadata.key)?;
            Ok(metadata)
        })
    }

    fn list_page<'a>(
        &'a self,
        mut request: ListRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPageOutcome, StorageError>> {
        Box::pin(async move {
            request.validate()?;
            request.prefix = self.physical_prefix(&request.prefix)?;
            let mut page = self
                .inner
                .list_page(request, cancel)
                .await
                .map_err(|error| self.map_error(error))?;
            page.entries = page
                .entries
                .into_iter()
                .filter_map(|mut metadata| {
                    metadata.key = self.strip_key(metadata.key.as_str())?;
                    Some(metadata)
                })
                .collect();
            page.common_prefixes = page
                .common_prefixes
                .into_iter()
                .filter_map(|prefix| self.strip_text(&prefix))
                .collect();
            Ok(page)
        })
    }

    fn delete<'a>(
        &'a self,
        mut request: DeleteRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            request.key = self.physical_key(&request.key)?;
            self.inner
                .delete(request, cancel)
                .await
                .map_err(|error| self.map_error(error))
        })
    }

    fn copy<'a>(
        &'a self,
        mut request: CopyRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CopyOutcome, StorageError>> {
        Box::pin(async move {
            request.source = self.physical_key(&request.source)?;
            request.destination = self.physical_key(&request.destination)?;
            let mut outcome = self
                .inner
                .copy(request, cancel)
                .await
                .map_err(|error| self.map_error(error))?;
            outcome.key = self.strip_outcome_key(&outcome.key)?;
            Ok(outcome)
        })
    }

    fn create_multipart<'a>(
        &'a self,
        mut request: CreateMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CreateMultipartOutcome, StorageError>> {
        Box::pin(async move {
            request.key = self.physical_key(&request.key)?;
            self.inner
                .create_multipart(request, cancel)
                .await
                .map_err(|error| self.map_error(error))
        })
    }

    fn upload_part<'a>(
        &'a self,
        mut request: UploadPartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<UploadPartOutcome, StorageError>> {
        Box::pin(async move {
            request.key = self.physical_key(&request.key)?;
            self.inner
                .upload_part(request, cancel)
                .await
                .map_err(|error| self.map_error(error))
        })
    }

    fn complete_multipart<'a>(
        &'a self,
        mut request: CompleteMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CompleteMultipartOutcome, StorageError>> {
        Box::pin(async move {
            request.validate()?;
            request.key = self.physical_key(&request.key)?;
            self.inner
                .complete_multipart(request, cancel)
                .await
                .map_err(|error| self.map_error(error))
        })
    }

    fn abort_multipart<'a>(
        &'a self,
        mut request: AbortMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            request.key = self.physical_key(&request.key)?;
            self.inner
                .abort_multipart(request, cancel)
                .await
                .map_err(|error| self.map_error(error))
        })
    }

    fn list_parts<'a>(
        &'a self,
        mut request: ListPartsRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPartsOutcome, StorageError>> {
        Box::pin(async move {
            request.validate()?;
            request.key = self.physical_key(&request.key)?;
            self.inner
                .list_parts(request, cancel)
                .await
                .map_err(|error| self.map_error(error))
        })
    }

    fn list_uploads<'a>(
        &'a self,
        mut request: ListUploadsRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListUploadsOutcome, StorageError>> {
        Box::pin(async move {
            request.validate()?;
            request.prefix = match request.prefix {
                Some(prefix) => Some(self.physical_prefix(&prefix)?),
                None if self.prefix.is_empty() => None,
                None => Some(self.physical_prefix("")?),
            };
            if let Some(marker) = request.key_marker.take() {
                request.key_marker = Some(self.physical_prefix(&marker)?);
            }
            let mut outcome = self
                .inner
                .list_uploads(request, cancel)
                .await
                .map_err(|error| self.map_error(error))?;
            outcome.uploads = outcome
                .uploads
                .into_iter()
                .filter_map(|mut upload| {
                    upload.key = self.strip_key(upload.key.as_str())?;
                    Some(upload)
                })
                .collect();
            outcome.common_prefixes = outcome
                .common_prefixes
                .into_iter()
                .filter_map(|prefix| self.strip_text(&prefix))
                .collect();
            if !self.prefix.is_empty() {
                outcome.next_key_marker = outcome
                    .next_key_marker
                    .and_then(|marker| self.strip_text(&marker));
            }
            Ok(outcome)
        })
    }
}
