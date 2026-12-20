//! The bridge from the block cache to the object store.
//!
//! the cache asks for one block by `(file id, revision, block index)` and
//! knows nothing about object keys; the store knows keys and nothing about
//! files. this type sits between them: it resolves the id to the entry's
//! object key through the index, asks the store for the block's range, and
//! refuses to hand back bytes from a revision other than the one the block
//! key was minted for.
//!
//! the revision guard is the reason reads are allowed to be unconditional.
//! sending `If-Match` would be stricter on the wire, but it needs a
//! provider that confirmed conditional *reads* -- and comparing the
//! revision the store reports with the one we asked for gives the same
//! guarantee at zero capability cost: bytes from a moved object are never
//! cached under the old key.

use std::sync::Arc;

use bytes::Bytes;
use s3drive_cache::fetcher::BoxFuture;
use s3drive_cache::{BlockFetchError, BlockFetcher, FetchRequest};
use s3drive_core::{ObjectKey, ReadCondition};
use s3drive_namespace::EntryId;
use s3drive_storage::{GetRangeRequest, ObjectStore, StorageError, ensure_not_cancelled};
use tokio_util::sync::CancellationToken;

use crate::metadata::SharedIndex;

/// Resolves entry ids to object keys and fetches block ranges through one
/// [`ObjectStore`].
pub struct StoreBlockFetcher {
    index: SharedIndex,
    store: Arc<dyn ObjectStore>,
}

impl StoreBlockFetcher {
    /// Build a fetcher over the index and store the engine also uses.
    #[must_use]
    pub fn new(index: SharedIndex, store: Arc<dyn ObjectStore>) -> Self {
        Self { index, store }
    }
}

impl BlockFetcher for StoreBlockFetcher {
    fn fetch_block<'a>(
        &'a self,
        request: &'a FetchRequest,
        token: CancellationToken,
    ) -> BoxFuture<'a, std::result::Result<Bytes, BlockFetchError>> {
        Box::pin(async move {
            ensure_not_cancelled(&token).map_err(|_| BlockFetchError::Cancelled)?;
            let wanted = request.revision();
            let Some(want_etag) = wanted.etag.clone() else {
                // nothing was ever committed under this id, so there is no
                // block to fetch. the engine serves zeros instead and should
                // never have asked.
                return Err(BlockFetchError::Permanent(
                    "block fetch for an entry with no committed revision".to_owned(),
                ));
            };

            let object_key = {
                let entry_id = EntryId::from_uuid(request.file_id().as_uuid());
                let index = self.index.lock().await;
                match index.get_entry(entry_id) {
                    Ok(Some(entry)) => entry.object_key,
                    Ok(None) => return Err(BlockFetchError::NotFound),
                    Err(e) => {
                        return Err(BlockFetchError::Permanent(format!(
                            "namespace lookup for {entry_id} failed: {e}"
                        )));
                    }
                }
            };
            let key = ObjectKey::new(object_key).map_err(|e| {
                BlockFetchError::Permanent(format!("entry has an unusable object key: {e}"))
            })?;

            let outcome = self
                .store
                .get_range(
                    GetRangeRequest {
                        key,
                        range: request.range(),
                        condition: ReadCondition::unconditional(),
                        expected_checksum: None,
                    },
                    token,
                )
                .await
                .map_err(classify)?;

            if outcome.revision.etag.as_ref() != Some(&want_etag) {
                return Err(BlockFetchError::Permanent(format!(
                    "object moved under the read: wanted etag {}, store returned {:?}",
                    want_etag.as_str(),
                    outcome.revision.etag.map(|e| e.as_str().to_owned())
                )));
            }
            Ok(outcome.data)
        })
    }
}

/// Classify a storage failure for the cache's retry policy. only what the
/// store itself calls retryable is transient; a moved object or a missing
/// key is a fact, not a hiccup.
fn classify(error: StorageError) -> BlockFetchError {
    match &error {
        StorageError::Cancelled => BlockFetchError::Cancelled,
        StorageError::NotFound { .. } => BlockFetchError::NotFound,
        StorageError::PreconditionFailed => {
            BlockFetchError::Permanent("precondition failed on read".to_owned())
        }
        StorageError::ConditionalConflict => {
            BlockFetchError::Permanent("conditional conflict on read".to_owned())
        }
        StorageError::ChecksumMismatch { expected, actual } => BlockFetchError::Permanent(format!(
            "checksum mismatch reading a block: expected {expected}, got {actual}"
        )),
        StorageError::InvalidRequest(reason) => {
            BlockFetchError::Permanent(format!("invalid read request: {reason}"))
        }
        StorageError::NoSuchUpload(id) => {
            BlockFetchError::Permanent(format!("no such upload: {id}"))
        }
        StorageError::Provider { .. } => {
            if error.is_retryable() {
                BlockFetchError::Transient(error.to_string())
            } else {
                BlockFetchError::Permanent(error.to_string())
            }
        }
    }
}

/// Convenience: box a fetcher for `CacheEngine::open`.
#[must_use]
pub fn block_fetcher(index: SharedIndex, store: Arc<dyn ObjectStore>) -> Arc<dyn BlockFetcher> {
    Arc::new(StoreBlockFetcher::new(index, store))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn retryable_provider_errors_stay_transient() {
        let slow = StorageError::provider(Some("SlowDown".into()), "slow down");
        assert!(matches!(classify(slow), BlockFetchError::Transient(_)));
        let bad = StorageError::provider(Some("InvalidPart".into()), "bad part");
        assert!(matches!(classify(bad), BlockFetchError::Permanent(_)));
    }

    #[test]
    fn facts_are_permanent() {
        assert!(matches!(
            classify(StorageError::PreconditionFailed),
            BlockFetchError::Permanent(_)
        ));
        assert!(matches!(
            classify(StorageError::ConditionalConflict),
            BlockFetchError::Permanent(_)
        ));
        assert!(matches!(
            classify(StorageError::Cancelled),
            BlockFetchError::Cancelled
        ));
        assert!(matches!(
            classify(StorageError::NotFound {
                key: ObjectKey::new("a").unwrap()
            }),
            BlockFetchError::NotFound
        ));
        assert!(matches!(
            classify(StorageError::InvalidRequest("nope".into())),
            BlockFetchError::Permanent(_)
        ));
    }
}
