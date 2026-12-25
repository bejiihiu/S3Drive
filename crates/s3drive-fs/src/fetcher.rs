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
            check_block_body(request.range(), &outcome)?;
            Ok(outcome.data)
        })
    }
}

/// A body that stopped before the requested range ended is legal only when
/// the *object* ends there too, and only the store's total size can prove
/// that: the last block of a file is short by definition. anything else --
/// a body cut inside the object, or a provider that never said how long the
/// object is -- is a broken read. letting it through is how invented zeros
/// get cached under a perfectly good revision, because the caller cannot
/// tell a hole from a body that never arrived.
fn check_block_body(
    range: s3drive_core::ByteRange,
    outcome: &s3drive_storage::GetRangeOutcome,
) -> std::result::Result<(), BlockFetchError> {
    let got = outcome.data.len() as u64;
    let Some(want) = range.len() else {
        return Ok(());
    };
    if got >= want {
        return Ok(());
    }
    let ends_with_the_object = outcome
        .total_size
        .is_some_and(|total| range.start().checked_add(got) == Some(total));
    if ends_with_the_object {
        return Ok(());
    }
    Err(BlockFetchError::Permanent(format!(
        "short block body: {} of {want} bytes for {range:?}, object size {:?}",
        got, outcome.total_size
    )))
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
        // a full member cannot be fixed by reading again, so a read treats it as
        // a fact. (A read should not meet this at all; a write does.)
        StorageError::InsufficientCapacity {
            member,
            needed,
            free,
        } => BlockFetchError::Permanent(format!(
            "member {member} has no room on a read: needed {needed} bytes, {free} free"
        )),
        // a member is unreachable: the caller retries another copy or another
        // member, never the same call, so a single-store read cannot retry it in
        // place and reports it as a fact with the reason kept
        StorageError::Unavailable { member, reason } => {
            BlockFetchError::Permanent(format!("member {member} unavailable: {reason}"))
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

    fn body(len: usize, total: Option<u64>) -> s3drive_storage::GetRangeOutcome {
        s3drive_storage::GetRangeOutcome {
            data: Bytes::from(vec![0x11; len]),
            revision: s3drive_core::Revision::new(
                Some(s3drive_core::Etag::new("e1").unwrap()),
                None,
            )
            .unwrap(),
            total_size: total,
            checksum: None,
        }
    }

    #[test]
    fn a_short_body_must_end_at_the_object() {
        let whole = s3drive_core::ByteRange::new(0, 63).unwrap();
        // 64 wanted, 63 arrived, the object is 200 bytes: the cut is inside
        assert!(check_block_body(whole, &body(63, Some(200))).is_err());
        // the object itself is 63 bytes: the last block is legitimately short
        assert!(check_block_body(whole, &body(63, Some(63))).is_ok());
        // no total size is no proof, and "cannot prove" is not "fine"
        assert!(check_block_body(whole, &body(63, None)).is_err());
        // an exact body is always fine
        assert!(check_block_body(whole, &body(64, Some(200))).is_ok());
    }
}
