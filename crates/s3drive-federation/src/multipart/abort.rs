//! Ending an upload without an object: the member's abort is best effort, the map row is
//! the promise.

use s3drive_catalog::federation::MultipartRow;
use s3drive_storage::{AbortMultipartRequest, StorageError, ensure_not_cancelled};
use tokio_util::sync::CancellationToken;

use crate::{FederatedStore, MemberStore};

use super::{decode, end_upload, ensure_row_matches, load_row, physical_key, upload_id};

/// Abort an upload: the member's abort is best effort, the map row is the promise.
///
/// An upload the pool's map does not hold is already over, so a second abort — or one
/// after an orphan sweep — answers `Ok`. A member that cannot be reached is logged and not
/// reported: the caller's state is settled by the row, and the member's leftover is what
/// `list_uploads` and the provider's own sweep are for.
///
/// # Errors
///
/// [`StorageError::InvalidRequest`] for an id this build cannot route, or a catalog that
/// cannot take the row out.
pub async fn abort_multipart(
    store: &FederatedStore,
    request: AbortMultipartRequest,
    cancel: CancellationToken,
) -> Result<(), StorageError> {
    ensure_not_cancelled(&cancel)?;
    let (member_id, raw) = decode(request.upload_id.as_str())?;
    let upload_key = request.upload_id.as_str().to_owned();

    // the row is the pool's handle on this upload: without it there is nothing of ours to
    // abort, and a bare raw id must not be replayed at a member
    let Some(row) = load_row(store, &upload_key).await? else {
        return Ok(());
    };
    ensure_row_matches(&row, &request.key, &member_id)?;

    match store.member(&member_id) {
        Some(member) => {
            let abort = AbortMultipartRequest {
                key: physical_key(&row.physical_key)?,
                upload_id: upload_id(raw)?,
            };
            abort_quietly(&member, abort, cancel).await;
        }
        None => tracing::warn!(
            member = member_id.as_str(),
            upload = upload_key.as_str(),
            "aborting an upload on a member this store has no adapter for"
        ),
    }

    end_upload(store, &upload_key).await
}

/// Forward an abort and swallow the answer: cleanup is not the caller's problem.
pub(super) async fn abort_quietly(
    member: &MemberStore,
    request: AbortMultipartRequest,
    cancel: CancellationToken,
) {
    if let Err(error) = member.object_store().abort_multipart(request, cancel).await {
        tracing::warn!(
            member = member.id().as_str(),
            error = %error,
            "a member did not confirm an abort; the upload is forgotten anyway"
        );
    }
}

/// Abort a map row the pool is replacing, at the member that still holds it.
pub(super) async fn abort_row_at_member(
    store: &FederatedStore,
    row: &MultipartRow,
    cancel: CancellationToken,
) {
    let Ok((member_id, raw)) = decode(&row.upload_key) else {
        return;
    };
    let Some(member) = store.member(&member_id) else {
        return;
    };
    let (Ok(physical), Ok(upload_id)) = (physical_key(&row.physical_key), upload_id(raw)) else {
        return;
    };
    abort_quietly(
        &member,
        AbortMultipartRequest {
            key: physical,
            upload_id,
        },
        cancel,
    )
    .await;
}
