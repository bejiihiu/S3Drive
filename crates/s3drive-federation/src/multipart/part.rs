//! Feeding an upload: the part ceiling, the member's room, the claim that follows a part.

use s3drive_catalog::federation::MultipartRow;
use s3drive_catalog::federation::multipart as map;
use s3drive_pool::MemberId;
use s3drive_storage::{StorageError, UploadPartOutcome, UploadPartRequest, ensure_not_cancelled};
use tokio_util::sync::CancellationToken;

use crate::{FederatedStore, MemberStore};

use super::{
    bookkeeping, capacity_error, decode, ensure_row_matches, load_row, now_ms, physical_key,
    refuse_unknown, storage_from_store, unavailable, upload_id,
};

/// Send one part to the member its upload id names, claiming its bytes.
///
/// The claim happens *after* the member accepted the part, and the room is checked
/// *before* it: a failed part costs the member nothing and keeps the upload alive.
///
/// # Errors
///
/// [`StorageError::NoSuchUpload`] for an upload the pool's map does not hold,
/// [`StorageError::InvalidRequest`] for a doctored id or a part past the ceiling,
/// [`StorageError::InsufficientCapacity`] when the member has no room for the part, or
/// whatever the member answered. A cancellation is honoured before any of it.
pub async fn upload_part(
    store: &FederatedStore,
    request: UploadPartRequest,
    cancel: CancellationToken,
) -> Result<UploadPartOutcome, StorageError> {
    ensure_not_cancelled(&cancel)?;
    let now = now_ms();
    let (member_id, raw) = decode(request.upload_id.as_str())?;
    let upload_key = request.upload_id.as_str().to_owned();

    let Some(row) = load_row(store, &upload_key).await? else {
        return Err(refuse_unknown(store, &request.key, &upload_key, &member_id).await);
    };
    ensure_row_matches(&row, &request.key, &member_id)?;
    let member = store
        .member(&member_id)
        .ok_or_else(|| unavailable(&member_id, "the pool has no store for it"))?;
    let physical = physical_key(&row.physical_key)?;

    let ceiling = ceiling_of(&row, &member);
    if request.part_number.get() > ceiling {
        return Err(StorageError::InvalidRequest(format!(
            "part {} is past this upload's last part ({ceiling}) on member {}",
            request.part_number.get(),
            member_id.as_str()
        )));
    }
    let bytes = request.data.len() as u64;
    ensure_room(store, &member_id, bytes, now).await?;
    let part_number = request.part_number;

    let outcome = member
        .object_store()
        .upload_part(
            UploadPartRequest {
                key: physical,
                upload_id: upload_id(raw)?,
                part_number,
                data: request.data,
                checksum: request.checksum,
            },
            cancel,
        )
        .await?;

    // only now do the bytes exist: the claim follows the part, so a failed part has
    // nothing to give back
    store
        .catalog()
        .write(move |tx| {
            map::multipart_touch(tx, &upload_key, part_number, bytes, now).map_err(bookkeeping)
        })
        .await
        .map_err(storage_from_store)?;
    Ok(outcome)
}

/// The last part this upload may have: what the map recorded, clipped by what the member
/// declared.
fn ceiling_of(row: &MultipartRow, member: &MemberStore) -> u32 {
    map::part_ceiling(row).min(member.spec().max_parts)
}

/// Refuse a part the member has no room for, before it costs a round trip.
///
/// The number is `free_of`, the same arithmetic the ledger and `pool status` use. A source
/// that does not describe the member is a wiring bug and is named: guessing room is how a
/// pool overfills a bucket.
///
/// `now` is the instant the calling operation read once; a second opinion about the time
/// inside one call is how two rows of one upload end up stamped apart.
async fn ensure_room(
    store: &FederatedStore,
    member: &MemberId,
    bytes: u64,
    now: u64,
) -> Result<(), StorageError> {
    if bytes == 0 {
        return Ok(());
    }
    let limits = store.capacity().limits();
    let view = store
        .capacity()
        .view(now)
        .map_err(|error| capacity_error(&error))?;
    let Some(row) = view.member(member) else {
        return Err(StorageError::Provider {
            code: Some("capacity".to_owned()),
            message: format!(
                "the capacity source does not describe member {}, so there is no room to check",
                member.as_str()
            ),
        });
    };
    let free = s3drive_capacity::free_of(&row.capacity, &limits);
    if bytes > free {
        return Err(StorageError::InsufficientCapacity {
            member: member.as_str().to_owned(),
            needed: bytes,
            free,
        });
    }
    Ok(())
}
