//! Opening an upload: the placement decision, the member's own create, the map row.

use s3drive_catalog::federation::multipart as map;
use s3drive_storage::{
    AbortMultipartRequest, CreateMultipartOutcome, CreateMultipartRequest, StorageError,
    ensure_not_cancelled,
};
use tokio_util::sync::CancellationToken;

use crate::FederatedStore;

use super::abort::{abort_quietly, abort_row_at_member};
use super::place::place;
use super::{bookkeeping, encode, now_ms, physical_key, storage_from_store, upload_id};

/// The claim a fresh upload takes before any part exists.
///
/// One byte, because the seam does not carry the object's size at create: it is enough to
/// say "this upload will write something" (the map refuses a claim of nothing) and small
/// enough to be true. Every accepted part takes its real bytes on top.
const FIRST_CLAIM_BYTES: u64 = 1;

/// Start a multipart upload: one member, one physical key, one map row.
///
/// The member comes from placement for a key the pool does not hold, and is the current
/// primary for an overwrite — a rewrite is not a placement decision. The id
/// returned upward is the encoded one; the engine treats it as opaque.
///
/// # Errors
///
/// [`StorageError::Provider`] with the code `placement` when no member can take the
/// object or `capacity` when the pool's numbers cannot be read; the member's own refusals
/// as they arrive; [`StorageError::InvalidRequest`] for a member that declares no
/// multipart, or a control key (which never follows placement).
pub async fn create_multipart(
    store: &FederatedStore,
    request: CreateMultipartRequest,
    cancel: CancellationToken,
) -> Result<CreateMultipartOutcome, StorageError> {
    ensure_not_cancelled(&cancel)?;
    let key = request.key;
    let now = now_ms();
    if store.pool().is_reserved(key.as_str()) {
        return Err(StorageError::InvalidRequest(format!(
            "{} is a control key; control objects never take a multipart upload",
            key.as_str()
        )));
    }

    // a placement decision is taken under an epoch: if a reload moves it before this
    // upload starts, the decision is stale and is made again against the new member set
    let mut attempts = 0_u8;
    let target = loop {
        let state = store.snapshot();
        let target = place(store, &state, &key, now).await?;
        if state.pool.epoch == store.snapshot().pool.epoch {
            break target;
        }
        attempts += 1;
        if attempts >= 3 {
            return Err(StorageError::Unavailable {
                member: "(the pool)".to_owned(),
                reason: "the pool membership changed while this upload was being placed; \
                         nothing was created, try again"
                    .to_owned(),
            });
        }
    };
    let member = &target.member_store;
    if !member.spec().supports_multipart || member.spec().max_parts == 0 {
        return Err(StorageError::InvalidRequest(format!(
            "member {} declares no multipart uploads, so part 1 would be refused there",
            target.member.as_str()
        )));
    }
    let physical = physical_key(&target.physical_key)?;

    // the member first: its raw id is what the map and the caller both need, and an
    // upload the map never hears about would be a claim nobody holds
    let mut create = CreateMultipartRequest::new(physical.clone());
    create.checksum_algorithm = request.checksum_algorithm;
    let created = member
        .object_store()
        .create_multipart(create, cancel.clone())
        .await?;
    let raw = created.upload_id;
    let upload_key = encode(target.member.as_str(), raw.as_str())?;

    // the begin closure has to own its strings: it runs on the blocking pool
    let begin_key = upload_key.clone();
    let begin_object = key.as_str().to_owned();
    let begin_member = target.member.as_str().to_owned();
    let begin_physical = target.physical_key.clone();
    let expected_version = target.expected_version;
    let begun = match store
        .catalog()
        .write(move |tx| {
            let mut begin = map::MultipartBegin::new(
                &begin_key,
                &begin_object,
                &begin_member,
                &begin_physical,
                FIRST_CLAIM_BYTES,
            )
            // a new upload replaces whatever row the pool left for this key: the caller
            // only creates when it has nothing to resume, and the single-writer rule means
            // that row is a leftover rather than a neighbour's work
            .replacing_open_upload();
            if let Some(version) = expected_version {
                begin = begin.expecting(version);
            }
            map::multipart_begin(tx, begin, now).map_err(bookkeeping)
        })
        .await
    {
        Ok(begun) => begun,
        Err(error) => {
            // the member accepted an upload the pool cannot record: give it back, or it
            // lingers there until the provider's own sweep
            abort_quietly(
                member,
                AbortMultipartRequest {
                    key: physical,
                    upload_id: raw,
                },
                cancel,
            )
            .await;
            return Err(storage_from_store(error));
        }
    };

    if let Some(replaced) = begun.replaced {
        abort_row_at_member(store, &replaced, cancel).await;
    }

    Ok(CreateMultipartOutcome {
        upload_id: upload_id(upload_key)?,
    })
}
