//! Member calls of the piece writer: the `CreateNew` put (with adopt on
//! `PreconditionFailed`), the VERIFY read, and the conditional delete used by
//! rollback.
//!
//! Nothing here touches the catalog. Each function takes a member store and a
//! piece plan, honours the caller's cancellation token (a cancelled select is
//! reported as ambiguous, never as "not landed"), and never deletes an object
//! without an etag: an unconditional delete is exactly the hole security C4/C5
//! closes.

use s3drive_core::{ByteRange, ChecksumAlgorithm, Etag, ObjectKey, ReadCondition, WriteCondition};
use s3drive_fleet::MemberStore;
use s3drive_storage::{
    DeleteRequest, GetRangeRequest, HeadRequest, ObjectMetadata, PutRequest, StorageError,
};
use tokio_util::sync::CancellationToken;

use crate::digests::shard_digest;
use crate::errors::ChunkError;
use crate::piece_write::error::PieceWriteError;
use crate::piece_write::plan::PlannedPiece;

/// A piece the member accepted (or whose identical object we adopted).
#[derive(Debug, Clone)]
pub(super) struct PutLanded {
    /// The member's etag for the object, when it answered one.
    pub(super) etag: Option<String>,
    /// Size the member reported for the object.
    pub(super) size: u64,
    /// True when the object already existed with our checksum and was adopted
    /// rather than written by this call.
    pub(super) adopted: bool,
}

/// The outcome of one member put.
pub(super) enum PutResult {
    /// The bytes are on the member.
    Landed(PutLanded),
    /// The put did not land, or we cannot tell.
    Failed {
        /// The typed refusal.
        error: PieceWriteError,
        /// True when the attempt definitely stored nothing (safe to abandon
        /// the intent); false when the bytes may exist and recovery must HEAD
        /// the key before settling the intent.
        definite: bool,
    },
}

impl PutResult {
    fn failed(error: PieceWriteError, definite: bool) -> Self {
        PutResult::Failed { error, definite }
    }
}

/// Whether a storage error proves nothing was stored on the member.
fn definite_no_land(error: &StorageError) -> bool {
    match error {
        StorageError::InvalidRequest(_)
        | StorageError::ChecksumMismatch { .. }
        | StorageError::InsufficientCapacity { .. }
        | StorageError::NotFound { .. }
        | StorageError::NoSuchUpload(_) => true,
        StorageError::Provider { .. } if !error.is_retryable() => true,
        _ => false,
    }
}

fn object_key(raw: &str) -> Result<ObjectKey, PieceWriteError> {
    ObjectKey::new(raw.to_owned()).map_err(|error| ChunkError::Core(error).into())
}

/// PUT one piece with `CreateNew` and the piece checksum.
///
/// A `PreconditionFailed` (or `ConditionalConflict`) is not a failure by
/// itself: the key is HEADed and, when the object already carries our expected
/// size and checksum, adopted — our own earlier write from a lost response or a
/// crash leftover. Anything else under the key is a [`ChunkError::PieceCollision`]:
/// immutable pieces are never overwritten.
pub(super) async fn put_piece(
    store: &MemberStore,
    piece: &PlannedPiece,
    cancel: &CancellationToken,
) -> PutResult {
    if cancel.is_cancelled() {
        return PutResult::failed(ChunkError::Cancelled.into(), true);
    }
    let key = match object_key(&piece.physical_key) {
        Ok(key) => key,
        Err(error) => return PutResult::failed(error, true),
    };
    let request = PutRequest {
        key: key.clone(),
        data: piece.bytes.clone(),
        condition: WriteCondition::CreateNew,
        checksum: Some(piece.checksum.clone()),
        content_type: None,
    };
    let answer = tokio::select! {
        biased;
        _ = cancel.cancelled() => {
            return PutResult::failed(StorageError::Cancelled.into(), false);
        }
        outcome = store.store().put(request, cancel.clone()) => outcome,
    };
    match answer {
        Ok(outcome) => {
            if outcome.size != piece.bytes.len() as u64 {
                return PutResult::failed(
                    ChunkError::Integrity {
                        what: format!("stored piece {}", piece.physical_key),
                        expected: piece.bytes.len().to_string(),
                        actual: outcome.size.to_string(),
                    }
                    .into(),
                    false,
                );
            }
            if let Some(returned) = &outcome.checksum
                && returned != &piece.checksum
            {
                return PutResult::failed(
                    ChunkError::Integrity {
                        what: format!("provider checksum of {}", piece.physical_key),
                        expected: piece.checksum.to_string(),
                        actual: returned.to_string(),
                    }
                    .into(),
                    false,
                );
            }
            PutResult::Landed(PutLanded {
                etag: outcome.revision.etag.map(|etag| etag.as_str().to_owned()),
                size: outcome.size,
                adopted: false,
            })
        }
        Err(StorageError::PreconditionFailed) | Err(StorageError::ConditionalConflict) => {
            adopt_existing(store, piece, &key, cancel).await
        }
        Err(error) => {
            let definite = definite_no_land(&error);
            PutResult::failed(error.into(), definite)
        }
    }
}

/// `CreateNew` refused because the key exists: HEAD it and adopt our own bytes
/// or refuse a foreign object. Never overwrite.
async fn adopt_existing(
    store: &MemberStore,
    piece: &PlannedPiece,
    key: &ObjectKey,
    cancel: &CancellationToken,
) -> PutResult {
    match head(store, key, cancel).await {
        Ok(meta) => match object_matches(store, key, &meta, piece, cancel).await {
            Ok(true) => PutResult::Landed(PutLanded {
                etag: meta.revision.etag.map(|etag| etag.as_str().to_owned()),
                size: meta.size,
                adopted: true,
            }),
            Ok(false) => PutResult::failed(
                ChunkError::PieceCollision {
                    member: store.id().as_str().to_owned(),
                    key: piece.physical_key.clone(),
                }
                .into(),
                true,
            ),
            Err(error) => PutResult::failed(error.into(), false),
        },
        Err(StorageError::NotFound { .. }) => {
            // the foreign object vanished between the PUT and the HEAD; the
            // attempt did not land and the caller may retry.
            PutResult::failed(StorageError::PreconditionFailed.into(), false)
        }
        Err(error) => PutResult::failed(error.into(), false),
    }
}

/// The outcome of the VERIFY read of one piece.
pub(super) enum VerifyOutcome {
    /// The member holds exactly our bytes: size, etag (when recorded) and the
    /// checksum digest all agree.
    Present {
        /// The member's etag now.
        etag: Option<String>,
        /// The member's reported size.
        size: u64,
    },
    /// The member answered, but what it holds is not what the catalog promised.
    Mismatch {
        /// What was expected.
        expected: String,
        /// What the member showed.
        actual: String,
    },
    /// The member could not be asked (transport, cancellation).
    Unavailable(PieceWriteError),
}

/// HEAD a piece (and GET it when the provider states no SHA-256 header) and
/// compare size, etag and checksum against the planned piece.
pub(super) async fn verify_piece(
    store: &MemberStore,
    piece: &PlannedPiece,
    recorded_etag: Option<&str>,
    cancel: &CancellationToken,
) -> VerifyOutcome {
    if cancel.is_cancelled() {
        return VerifyOutcome::Unavailable(ChunkError::Cancelled.into());
    }
    let key = match object_key(&piece.physical_key) {
        Ok(key) => key,
        Err(error) => return VerifyOutcome::Unavailable(error),
    };
    let meta = match head(store, &key, cancel).await {
        Ok(meta) => meta,
        Err(StorageError::NotFound { .. }) => {
            return VerifyOutcome::Mismatch {
                expected: "the piece object present".to_owned(),
                actual: "not found on the member".to_owned(),
            };
        }
        Err(error) => return VerifyOutcome::Unavailable(error.into()),
    };
    let expected_size = piece.bytes.len() as u64;
    if meta.size != expected_size {
        return VerifyOutcome::Mismatch {
            expected: format!("size {expected_size}"),
            actual: format!("size {}", meta.size),
        };
    }
    if let Some(recorded) = recorded_etag {
        let now = meta.revision.etag.as_ref().map(Etag::as_str);
        if now != Some(recorded) {
            return VerifyOutcome::Mismatch {
                expected: format!("etag {recorded}"),
                actual: now.unwrap_or("<no etag>").to_owned(),
            };
        }
    }
    match object_matches(store, &key, &meta, piece, cancel).await {
        Ok(true) => VerifyOutcome::Present {
            etag: meta
                .revision
                .etag
                .map(|etag| etag.as_str().to_owned())
                .or_else(|| recorded_etag.map(str::to_owned)),
            size: meta.size,
        },
        Ok(false) => VerifyOutcome::Mismatch {
            expected: format!("checksum {}", piece.checksum),
            actual: "the member's bytes hash to a different value".to_owned(),
        },
        Err(error) => VerifyOutcome::Unavailable(error.into()),
    }
}

/// Whether the object the HEAD described carries exactly this piece's bytes.
///
/// When the member answers a SHA-256 checksum header that settles it (after the
/// size check); when it answers no usable checksum the whole object is fetched
/// and hashed locally, so a lying `Content-Length` or a missing header never
/// lets an unverified object through.
async fn object_matches(
    store: &MemberStore,
    key: &ObjectKey,
    meta: &ObjectMetadata,
    piece: &PlannedPiece,
    cancel: &CancellationToken,
) -> Result<bool, StorageError> {
    let expected_size = piece.bytes.len() as u64;
    if meta.size != expected_size {
        return Ok(false);
    }
    if let Some(checksum) = &meta.checksum
        && checksum.clone().algorithm() == ChecksumAlgorithm::Sha256
    {
        return Ok(checksum == &piece.checksum);
    }
    let request = GetRangeRequest {
        key: key.clone(),
        range: ByteRange::open_ended(0),
        condition: ReadCondition::unconditional(),
        expected_checksum: None,
    };
    let answer = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err(StorageError::Cancelled),
        outcome = store.store().get_range(request, cancel.clone()) => outcome,
    };
    let outcome = answer?;
    if outcome.data.len() as u64 != expected_size {
        return Ok(false);
    }
    Ok(shard_digest(&outcome.data) == piece.digest)
}

/// HEAD one object with cancellation.
async fn head(
    store: &MemberStore,
    key: &ObjectKey,
    cancel: &CancellationToken,
) -> Result<ObjectMetadata, StorageError> {
    let request = HeadRequest::new(key.clone());
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(StorageError::Cancelled),
        outcome = store.store().head(request, cancel.clone()) => outcome,
    }
}

/// Whether a conditional delete confirmed the object is gone.
pub(super) enum DeleteOutcome {
    /// The member confirmed the delete (or the object was already missing).
    Confirmed,
    /// The object could not be confirmed gone: no etag, or the member refused.
    NotConfirmed,
}

/// Delete one piece we wrote, only under the etag we recorded.
///
/// Missing etag means no call at all: an unconditional delete is never issued.
/// `NotFound` counts as success (the member has no object under the key).
pub(super) async fn delete_own_piece(
    store: &MemberStore,
    physical_key: &str,
    etag: Option<&str>,
    cancel: &CancellationToken,
) -> DeleteOutcome {
    let Some(etag) = etag else {
        return DeleteOutcome::NotConfirmed;
    };
    let Ok(etag) = Etag::new(etag.to_owned()) else {
        return DeleteOutcome::NotConfirmed;
    };
    let Ok(key) = object_key(physical_key) else {
        return DeleteOutcome::NotConfirmed;
    };
    let request = DeleteRequest {
        key,
        condition: ReadCondition::new(Some(etag), None),
    };
    let answer = tokio::select! {
        biased;
        _ = cancel.cancelled() => return DeleteOutcome::NotConfirmed,
        outcome = store.store().delete(request, cancel.clone()) => outcome,
    };
    match answer {
        Ok(()) | Err(StorageError::NotFound { .. }) => DeleteOutcome::Confirmed,
        Err(_) => DeleteOutcome::NotConfirmed,
    }
}
