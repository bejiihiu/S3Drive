//! Conditional piece deletion: the chunk store half of GC and piece moves.
//!
//! The catalog's `member_etag` is the guard. A piece row without an etag, a
//! member that does not confirm conditional deletes, or a detached member all
//! defer (`Deferred`) - the store never falls back to an unconditional delete
//! (design §5.3.1 "missing etag → refuse and defer").
//!
//! Two vocabularies live here: the crate's own [`PieceDeleter`] (chunk id +
//! piece index, design §3.1) and the adapter for `s3drive_gc::PieceDeleter`
//! (which takes the concrete piece row the sweep already re-checked). Both
//! run the same conditional delete through one helper.

use std::sync::{Arc, Mutex};

use s3drive_catalog::pool::PoolCatalog;
use s3drive_core::{Etag, ObjectKey, ReadCondition, WriteCondition};
use s3drive_fleet::Fleet;
use s3drive_gc::{
    DeferReason as GcDeferReason, PieceDeleteOutcome as GcPieceDeleteOutcome, PieceDeleteRequest,
    PieceDeleter as GcPieceDeleter,
};
use s3drive_manifest::ChunkId;
use s3drive_pool::{MemberId, MemberLifecycle};
use s3drive_storage::{BoxFuture, ConditionalWriteSupport, DeleteRequest, StorageError};
use tokio_util::sync::CancellationToken;

use crate::errors::ChunkError;

/// Why a conditional piece delete did not happen now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeferReason {
    /// The piece row has no recorded etag, or the member (or its adapter) does
    /// not confirm conditional deletes. The store never deletes blindly.
    NoConditionalDelete,
    /// The member could not be reached; the bytes may or may not be there.
    Unavailable(String),
    /// The member asked to try again later (transient provider refusal).
    Transient(String),
}

/// What one conditional piece delete answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeletePieceOutcome {
    /// The member deleted the object.
    Deleted,
    /// The member answered 404 (or the catalog has no such piece): success.
    NotFound,
    /// The condition did not hold (412/409): the object is not the one the
    /// catalog recorded. Nothing was deleted.
    Changed,
    /// Nothing was deleted now; leave it for a later pass.
    Deferred(DeferReason),
    /// The caller's token fired before or during the call.
    Cancelled,
    /// A hard failure worth reporting; retried later.
    Failed(String),
}

/// The chunk store's piece-delete trait (design §3.1): conditionally delete
/// the pieces of one chunk at `piece_index`.
///
/// Raw chunks keep both mirror copies at `piece_index = 0`; the call walks
/// every row at that index and deletes each under its own recorded etag. A
/// chunk with no rows at the index answers [`DeletePieceOutcome::NotFound`].
pub trait PieceDeleter: Send + Sync {
    /// Delete the pieces of `chunk_id` at `piece_index`, each under its
    /// recorded etag.
    fn delete_piece<'a>(
        &'a self,
        chunk_id: &'a ChunkId,
        piece_index: u8,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<DeletePieceOutcome, ChunkError>>;
}

/// The store's implementation of both piece-delete traits.
pub struct StorePieceDeleter {
    fleet: Arc<Fleet>,
    catalog: Arc<Mutex<PoolCatalog>>,
}

impl StorePieceDeleter {
    pub(super) fn new(fleet: Arc<Fleet>, catalog: Arc<Mutex<PoolCatalog>>) -> Self {
        Self { fleet, catalog }
    }
}

impl PieceDeleter for StorePieceDeleter {
    fn delete_piece<'a>(
        &'a self,
        chunk_id: &'a ChunkId,
        piece_index: u8,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<DeletePieceOutcome, ChunkError>> {
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Ok(DeletePieceOutcome::Cancelled);
            }
            let rows = super::txns::read_pieces_for_index(&self.catalog, chunk_id, piece_index)?;
            if rows.is_empty() {
                return Ok(DeletePieceOutcome::NotFound);
            }
            let mut any_deleted = false;
            for row in &rows {
                let outcome = delete_one(
                    &self.fleet,
                    &row.member_id,
                    &row.physical_key,
                    row.member_etag.as_deref(),
                    &cancel,
                )
                .await;
                match outcome {
                    DeletePieceOutcome::Deleted => any_deleted = true,
                    DeletePieceOutcome::NotFound => {}
                    other => return Ok(other),
                }
            }
            Ok(if any_deleted {
                DeletePieceOutcome::Deleted
            } else {
                DeletePieceOutcome::NotFound
            })
        })
    }
}

impl GcPieceDeleter for StorePieceDeleter {
    /// The member store's own answer on the conditional-delete axis; an unknown
    /// member stays `Unknown` so the sweep defers instead of deleting blindly.
    fn conditional_delete_support(&self, member_id: &str) -> ConditionalWriteSupport {
        let Ok(id) = MemberId::new(member_id.to_owned()) else {
            return ConditionalWriteSupport::Unknown;
        };
        match self.fleet.member(&id) {
            Some(member) => member.store().conditional_delete(),
            None => ConditionalWriteSupport::Unknown,
        }
    }

    fn delete_piece<'a>(
        &'a self,
        request: &'a PieceDeleteRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, GcPieceDeleteOutcome> {
        Box::pin(async move {
            let outcome = delete_one(
                &self.fleet,
                &request.member_id,
                &request.physical_key,
                Some(&request.etag),
                &cancel,
            )
            .await;
            match outcome {
                DeletePieceOutcome::Deleted => GcPieceDeleteOutcome::Deleted,
                DeletePieceOutcome::NotFound => GcPieceDeleteOutcome::NotFound,
                DeletePieceOutcome::Changed => GcPieceDeleteOutcome::Changed,
                DeletePieceOutcome::Deferred(reason) => {
                    GcPieceDeleteOutcome::Deferred(match reason {
                        DeferReason::NoConditionalDelete => GcDeferReason::NoConditionalDelete,
                        DeferReason::Unavailable(reason) => GcDeferReason::Unavailable(reason),
                        DeferReason::Transient(reason) => GcDeferReason::Transient(reason),
                    })
                }
                DeletePieceOutcome::Cancelled => GcPieceDeleteOutcome::Cancelled,
                DeletePieceOutcome::Failed(reason) => GcPieceDeleteOutcome::Failed(reason),
            }
        })
    }
}

/// One conditional delete against one member object. Never sends an
/// unconditional delete.
async fn delete_one(
    fleet: &Fleet,
    member_id: &str,
    physical_key: &str,
    etag: Option<&str>,
    cancel: &CancellationToken,
) -> DeletePieceOutcome {
    if cancel.is_cancelled() {
        return DeletePieceOutcome::Cancelled;
    }
    let Some(etag_raw) = etag else {
        return DeletePieceOutcome::Deferred(DeferReason::NoConditionalDelete);
    };
    let Ok(etag) = Etag::new(etag_raw.to_owned()) else {
        return DeletePieceOutcome::Deferred(DeferReason::NoConditionalDelete);
    };
    let Ok(member_key) = MemberId::new(member_id.to_owned()) else {
        return DeletePieceOutcome::Failed(format!(
            "piece row names an unusable member id {member_id:?}"
        ));
    };
    let Some(member) = fleet.member(&member_key) else {
        return DeletePieceOutcome::Deferred(DeferReason::Unavailable(format!(
            "member {member_id} is not in this fleet"
        )));
    };
    if member.lifecycle() == MemberLifecycle::Detached {
        return DeletePieceOutcome::Deferred(DeferReason::Unavailable(format!(
            "member {member_id} is detached"
        )));
    }
    let condition = WriteCondition::MatchEtag(etag.clone());
    if !member.capabilities().supports_condition(&condition) {
        return DeletePieceOutcome::Deferred(DeferReason::NoConditionalDelete);
    }
    let Ok(key) = ObjectKey::new(physical_key.to_owned()) else {
        return DeletePieceOutcome::Failed(format!(
            "physical key {physical_key:?} is not an object key"
        ));
    };
    let request = DeleteRequest {
        key,
        condition: ReadCondition::new(Some(etag), None),
    };
    let answer = tokio::select! {
        biased;
        () = cancel.cancelled() => return DeletePieceOutcome::Cancelled,
        answer = member.store().delete(request, cancel.clone()) => answer,
    };
    match answer {
        Ok(()) => DeletePieceOutcome::Deleted,
        Err(StorageError::NotFound { .. }) => DeletePieceOutcome::NotFound,
        Err(StorageError::PreconditionFailed | StorageError::ConditionalConflict) => {
            DeletePieceOutcome::Changed
        }
        Err(StorageError::Cancelled) => DeletePieceOutcome::Cancelled,
        Err(StorageError::Unavailable { reason, .. }) => {
            DeletePieceOutcome::Deferred(DeferReason::Unavailable(reason))
        }
        Err(error) if error.is_retryable() => {
            DeletePieceOutcome::Deferred(DeferReason::Transient(error.to_string()))
        }
        Err(error) => DeletePieceOutcome::Failed(error.to_string()),
    }
}
