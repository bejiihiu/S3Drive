//! Turning a finished upload into a pool object: the condition, the member's complete, and
//! the one transaction that commits the object and ends the row.

use s3drive_catalog::federation::objects::{self, CommittedLocation, CommittedPut};
use s3drive_catalog::federation::{
    FederationError, LocationRole, LocationState, ObjectOrigin, multipart as map,
};
use s3drive_core::{ObjectKey, WriteCondition};
use s3drive_pool::MemberId;
use s3drive_storage::{
    CompleteMultipartOutcome, CompleteMultipartRequest, HeadRequest, StorageError,
    ensure_not_cancelled,
};
use tokio_util::sync::CancellationToken;

use crate::{FederatedStore, MemberStore, StoreError};

use super::{
    decode, end_upload, ensure_row_matches, load_row, now_ms, object_row, physical_key,
    refuse_unknown, storage_from_store, unavailable, upload_id,
};

/// Turn a finished upload into a pool object, in one catalog transaction.
///
/// The write condition is answered by the catalog — once before the member is asked, so a
/// spent upload costs no bandwidth, and once again inside the committing transaction, so
/// no member's opinion can publish a write the pool refused. The member's own complete
/// runs with the member's recorded etag, never a pool revision.
///
/// Failures split in two: a *refusal* (`412`, `409`, `BadDigest`, `NoSuchUpload`) ends the
/// upload and hands its claim back, because the upload is spent; a *failure without a
/// verdict* (unreachable, cancelled) keeps the row, because the bytes may have landed and
/// the recovery pass settles what the pool can still see.
///
/// # Errors
///
/// [`StorageError::PreconditionFailed`] when the object moved under the upload or the
/// caller's condition does not hold, the member's refusals as they arrive,
/// [`StorageError::InvalidRequest`] for a doctored id.
pub async fn complete_multipart(
    store: &FederatedStore,
    request: CompleteMultipartRequest,
    cancel: CancellationToken,
) -> Result<CompleteMultipartOutcome, StorageError> {
    ensure_not_cancelled(&cancel)?;
    request.validate()?;
    let now = now_ms();
    let key = request.key.clone();
    let (member_id, raw) = decode(request.upload_id.as_str())?;
    let upload_key = request.upload_id.as_str().to_owned();

    let Some(row) = load_row(store, &upload_key).await? else {
        return Err(refuse_unknown(store, &key, &upload_key, &member_id).await);
    };
    ensure_row_matches(&row, &key, &member_id)?;
    let member = store
        .member(&member_id)
        .ok_or_else(|| unavailable(&member_id, "the pool has no store for it"))?;
    let physical = physical_key(&row.physical_key)?;

    // the pool's condition, answered here: the revision the upload started over has to
    // still be the object's
    let version = current_version(store, &key).await?;
    if let Some(expected) = row.expected_version
        && expected != version
    {
        end_upload(store, &upload_key).await?;
        return Err(moved_under_the_upload(&key, expected, version));
    }
    let member_etag = recorded_etag(store, &key, &member_id).await?;
    let condition =
        match crate::revision::write_condition(&request.condition, version, member_etag.as_deref())
        {
            Ok(condition) => condition,
            // the condition is spent: the upload is not completed twice, and its claim has no
            // object to become
            Err(StorageError::PreconditionFailed) => {
                end_upload(store, &upload_key).await?;
                return Err(StorageError::PreconditionFailed);
            }
            // a condition naming no pool revision is a malformed call: the upload is still
            // good, so the row stays for the caller's retry
            Err(error) => return Err(error),
        };

    let parts = request.parts.clone();
    let checksum = request.checksum.clone();
    let answer = member
        .object_store()
        .complete_multipart(
            CompleteMultipartRequest {
                key: physical.clone(),
                upload_id: upload_id(raw)?,
                parts,
                condition,
                checksum: checksum.clone(),
            },
            cancel.clone(),
        )
        .await;
    let landed = match answer {
        Ok(outcome) => outcome,
        Err(error) => return Err(after_member_refusal(store, &upload_key, error).await),
    };

    // a real provider's complete answer carries no size (aws-sdk-s3 1.166.0 returns
    // none), so ask the member that just assembled the object
    let size = match landed.size {
        Some(size) => size,
        None => head_size(&member, physical, cancel).await?,
    };
    let copies = store
        .pool()
        .resolve_replication(store.path_of(&key).as_deref())
        .copies;
    let settled = settle(
        store,
        Settlement {
            key,
            upload_key,
            member: member_id,
            physical_key: row.physical_key,
            size,
            copies,
            condition: request.condition,
            now,
        },
    )
    .await?;

    match settled {
        Settled::Committed { version } => Ok(CompleteMultipartOutcome {
            revision: crate::revision::revision_of(version),
            size: Some(size),
            // the composite digest, handed back to the caller that asked for it; it is
            // not the object's checksum and does not go into the catalog
            checksum: landed.checksum.or(checksum),
        }),
        Settled::Refused => Err(StorageError::PreconditionFailed),
    }
}

/// Everything the committing transaction needs, owned so it can cross to a blocking task.
struct Settlement {
    key: ObjectKey,
    upload_key: String,
    member: MemberId,
    physical_key: String,
    size: u64,
    copies: u8,
    condition: WriteCondition,
    now: u64,
}

enum Settled {
    Committed { version: u64 },
    Refused,
}

/// Commit the object and end the upload in one transaction — or refuse and end it.
///
/// The refusal path commits too, on purpose: "the upload is spent" and "the claim is
/// still held" must not both be true, so the row goes in the transaction that answers no.
/// `commit_put` checks the condition before it writes anything, which is what makes that
/// single transaction honest.
async fn settle(store: &FederatedStore, settlement: Settlement) -> Result<Settled, StorageError> {
    store
        .catalog()
        // IMMEDIATE: the upload's expected version and the object's condition are read here
        // and then written, and both have to come from one state
        .write_immediate(move |tx| {
            let Settlement {
                key,
                upload_key,
                member,
                physical_key,
                size,
                copies,
                condition,
                now,
            } = settlement;
            let Some(row) = map::multipart_get(tx, &upload_key).map_err(StoreError::from)? else {
                // a sweep ended the upload while the member was assembling it. The bytes
                // are real but the pool lost the handle: refusing keeps the ledger from
                // double-counting, and the recovery pass rolls the head forward
                return Err(StoreError::Catalog(FederationError::CorruptRow {
                    table: "multipart",
                    id: upload_key.clone(),
                    reason: "the upload ended under a complete that was already in flight"
                        .to_owned(),
                }));
            };
            // an upload that started over one revision cannot commit over another
            let version = objects::object_get(tx, key.as_str())
                .map_err(StoreError::from)?
                .map(|row| row.version)
                .unwrap_or(0);
            if let Some(expected) = row.expected_version
                && expected != version
            {
                map::multipart_end(tx, &upload_key).map_err(StoreError::from)?;
                return Ok(Settled::Refused);
            }

            let mut put = CommittedPut::new(key.as_str(), size, ObjectOrigin::Created, now);
            put.copies_expected = copies;
            put.condition = condition;
            let mut location =
                CommittedLocation::new(member.as_str(), physical_key, LocationRole::Primary);
            location.member_size = Some(size);
            // right after a write the copy is recorded as unverified: only a verify pass
            // is allowed to say "present"
            location.state = LocationState::Unverified;
            put.locations.push(location);

            match objects::commit_put(tx, put) {
                Ok(outcome) => {
                    map::multipart_end(tx, &upload_key).map_err(StoreError::from)?;
                    Ok(Settled::Committed {
                        version: outcome.version,
                    })
                }
                // the condition did not hold: the upload is spent either way, so the row
                // leaves in this same transaction
                Err(error) if error.is_conflict() => {
                    map::multipart_end(tx, &upload_key).map_err(StoreError::from)?;
                    Ok(Settled::Refused)
                }
                Err(error) => Err(StoreError::Object(error)),
            }
        })
        .await
        .map_err(storage_from_store)
}

/// The object's size as the member that just assembled it reports it.
async fn head_size(
    member: &MemberStore,
    physical: ObjectKey,
    cancel: CancellationToken,
) -> Result<u64, StorageError> {
    let head = member
        .object_store()
        .head(HeadRequest::new(physical), cancel)
        .await?;
    Ok(head.size)
}

/// What to do with a complete the member refused or could not answer.
async fn after_member_refusal(
    store: &FederatedStore,
    upload_key: &str,
    error: StorageError,
) -> StorageError {
    if is_spent(&error)
        && let Err(release) = end_upload(store, upload_key).await
    {
        tracing::warn!(
            upload = upload_key,
            error = %release,
            "an upload the member refused could not be taken out of the map"
        );
    }
    error
}

/// Does this failure mean the upload will never be completed?
///
/// A refusal is a verdict about *this* upload; everything else — an unreachable member, a
/// cancellation, a lost response — leaves the bytes in an unknown state, and the row is
/// how the recovery pass still finds them.
fn is_spent(error: &StorageError) -> bool {
    match error {
        StorageError::PreconditionFailed
        | StorageError::ConditionalConflict
        | StorageError::NoSuchUpload(_) => true,
        StorageError::Provider {
            code: Some(code), ..
        } => matches!(
            code.as_str(),
            "BadDigest" | "InvalidPart" | "InvalidPartOrder" | "EntityTooSmall"
        ),
        _ => false,
    }
}

async fn current_version(store: &FederatedStore, key: &ObjectKey) -> Result<u64, StorageError> {
    Ok(object_row(store, key).await?.map_or(0, |row| row.version))
}

async fn recorded_etag(
    store: &FederatedStore,
    key: &ObjectKey,
    member: &MemberId,
) -> Result<Option<String>, StorageError> {
    let key_owned = key.as_str().to_owned();
    let member = member.as_str().to_owned();
    let copies = store
        .catalog()
        .read(move |catalog| catalog.read(|conn| objects::locations_of(conn, &key_owned)))
        .await
        .map_err(storage_from_store)?;
    Ok(copies
        .into_iter()
        .find(|copy| copy.member_id == member)
        .and_then(|copy| copy.member_etag))
}

fn moved_under_the_upload(key: &ObjectKey, expected: u64, found: u64) -> StorageError {
    tracing::warn!(
        key = key.as_str(),
        expected,
        found,
        "an upload started over a revision the object has left; refusing the complete"
    );
    StorageError::PreconditionFailed
}
