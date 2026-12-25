//! Multipart uploads across the seam, with the member carried in the upload id.
//!
//! The seam's multipart calls carry `(key, upload_id, part_number)` and no member, so
//! the pool encodes the member in the id it hands upward:
//! `fed1:<member-id>:<raw-upload-id>`. The codec lives in
//! [`s3drive_catalog::federation::multipart`] (`encode_upload_id` / `decode_upload_id`)
//! and splits on the first two colons only, so a raw id that contains colons
//! round-trips. An id this build cannot decode — a foreign version, a member the pool
//! cannot spell, a missing separator — is refused with the reason, never guessed at.
//!
//! ## What each call owns
//!
//! ```text
//! create_multipart   placement (or the current primary of an overwrite), the member's
//!                    own create, then the map row that carries member, physical key,
//!                    the expected version and the first claim
//! upload_part        decode -> the row -> the part ceiling -> the member's room
//!                    -> the member -> the claim grows by the part's bytes
//! complete_multipart the pool's condition (catalog), the member's complete under the
//!                    member's own recorded etag, then one transaction that commits the
//!                    object and ends the row
//! abort_multipart    the member's abort (best effort), then the row, ending the claim
//! list_parts         decode and forward
//! list_uploads       fan out, merge, and hand back the pool's own continuation token
//! ```
//!
//! This file holds the four write calls and the small print they share; the placement
//! decision lives in `place.rs` and the two listing calls in `listing.rs`.
//!
//! ## The claim is the row, and it moves exactly once
//!
//! `multipart.bytes_reserved` *is* this upload's reservation: the ledger's `held`
//! counts `Σ reservations.bytes + Σ multipart.bytes_reserved`, so a second row for the
//! same bytes would promise them twice. The row therefore grows by each accepted part
//! and shrinks only by ending — complete and abort both hand back whatever is left,
//! because the row is deleted in the same transaction that settles the object.
//!
//! Three consequences worth stating out loud:
//!
//! 1. **A part claims its bytes after the member accepted them**, which is the order
//!    `multipart_touch` documents. A failed part claims nothing, so there is nothing to
//!    give back, and the upload survives (a part failure is a retry — the repository
//!    learned that the hard way). Reserving *before* the call would leave a claim behind
//!    on every failed part with no way to shrink it: the row is an aggregate and the map
//!    has no decrement.
//! 2. **The room is checked before the part goes on the wire**, from the ledger's own
//!    numbers, so an upload is refused part by part instead of overfilling its member
//!    and failing at complete. The window is one part per writer in flight, not the whole
//!    object.
//! 3. **A part re-sent under a number the row already counted grows the claim again**
//!    (the row is an aggregate, not a part list). That is the safe direction — a claim
//!    that is too big squeezes the member until the upload ends, while one that is too
//!    small would let the next write overcommit — and the committed ledger is exact
//!    either way, because the row leaves `pending` and the object enters `used` in one
//!    transaction.
//!
//! ## What the pool refuses to guess
//!
//! The seam's `CreateMultipartRequest` carries no object size and no part size, so the
//! pool cannot claim the whole object up front the way design §3.6 sketches ("admission
//! for the first part's bytes"). It claims one byte — enough to say "this upload will
//! write something", which is what the map's `NothingReserved` guards — and takes the
//! real claim at every part, where the bytes are known. A caller that wants an
//! object-sized claim has to widen the storage contract; until then the honest guarantee
//! is "never more than one part over", not "never over".
//!
//! For the same reason the map row records no part-size layout: a ceiling derived from
//! an invented part size would refuse parts that would have fit. The ceiling is the
//! member's own declared `max_parts` (and the recorded layout, should one ever be there),
//! and the engine's `part_size × MAX_PART_NUMBER` bound keeps the object side.
//!
//! ## The object row a complete writes
//!
//! `objects.checksum` stays empty on purpose: the checksum a multipart complete carries
//! is S3's *composite* sha256 (a digest over the part digests), and the catalog's
//! checksum is the whole object's — storing the composite there would make every read of
//! a multipart object fail its own integrity check. The composite goes back to the
//! caller, which is where the fs engine expects it.
//!
//! ## A dead member is not a broken pool
//!
//! - an upload the member no longer knows (`NoSuchUpload`) is the *resume* answer: the
//!   map row stays until the caller creates a replacement, and the caller restarts from
//!   its staged bytes;
//! - `abort` never fails the pool: the row is what "this upload is over" means, and a
//!   member that cannot be reached is reported in the log, not to the caller;
//! - a complete the member refused (`412`/`409`/`BadDigest`) ends the row and hands the
//!   bytes back — the upload is spent, and keeping the claim would hold room for an
//!   object nobody will write. A complete that failed *without a verdict* (unreachable,
//!   cancelled) keeps the row, so the recovery pass can still find the bytes.

mod listing;
mod place;

use std::time::{SystemTime, UNIX_EPOCH};

use s3drive_catalog::federation::objects::{self, CommittedLocation, CommittedPut};
use s3drive_catalog::federation::{
    FederationError, LocationRole, LocationState, MultipartRow, ObjectOrigin, ObjectRow,
    multipart as map,
};
use s3drive_core::{ObjectKey, UploadId, WriteCondition};
use s3drive_pool::MemberId;
use s3drive_storage::{
    AbortMultipartRequest, CompleteMultipartOutcome, CompleteMultipartRequest,
    CreateMultipartOutcome, CreateMultipartRequest, HeadRequest, StorageError, UploadPartOutcome,
    UploadPartRequest, ensure_not_cancelled,
};
use tokio_util::sync::CancellationToken;

use crate::{FederatedStore, MemberStore, StoreError};

pub use listing::{list_parts, list_uploads};
use place::place;

/// The claim a fresh upload takes before any part exists.
///
/// One byte, because the seam does not carry the object's size at create: it is enough to
/// say "this upload will write something" (the map refuses a claim of nothing) and small
/// enough to be true. Every accepted part takes its real bytes on top.
const FIRST_CLAIM_BYTES: u64 = 1;

// ---------------------------------------------------------------------------
// create
// ---------------------------------------------------------------------------

/// Start a multipart upload: one member, one physical key, one map row.
///
/// The member comes from placement for a key the pool does not hold, and is the current
/// primary for an overwrite — a rewrite is not a placement decision (§5.6). The id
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

    let target = place(store, &key, now).await?;
    let member = store
        .member(&target.member)
        .ok_or_else(|| unavailable(&target.member, "the pool has no store for it"))?;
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

// ---------------------------------------------------------------------------
// one part
// ---------------------------------------------------------------------------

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

    let ceiling = ceiling_of(&row, member);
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

// ---------------------------------------------------------------------------
// complete
// ---------------------------------------------------------------------------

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
        None => head_size(member, physical, cancel).await?,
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
        .write(move |tx| {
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

/// End the upload's claim in its own transaction: what an abort and a refused complete
/// both end with.
async fn end_upload(store: &FederatedStore, upload_key: &str) -> Result<(), StorageError> {
    let key = upload_key.to_owned();
    store
        .catalog()
        .write(move |tx| {
            map::multipart_end(tx, &key)
                .map(|_gone| ())
                .map_err(StoreError::from)
        })
        .await
        .map_err(storage_from_store)
}

// ---------------------------------------------------------------------------
// abort
// ---------------------------------------------------------------------------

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
            abort_quietly(member, abort, cancel).await;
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
async fn abort_quietly(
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
async fn abort_row_at_member(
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
        member,
        AbortMultipartRequest {
            key: physical,
            upload_id,
        },
        cancel,
    )
    .await;
}

// ---------------------------------------------------------------------------
// the seam's small print
// ---------------------------------------------------------------------------

/// Decode an upload id into the member that holds it and the member's own id.
fn decode(upload_id_text: &str) -> Result<(MemberId, String), StorageError> {
    let (member, raw) = map::decode_upload_id(upload_id_text).map_err(|error| {
        StorageError::InvalidRequest(format!(
            "{upload_id_text:?} is not an upload id this pool handed out: {error}"
        ))
    })?;
    let member = MemberId::new(member).map_err(|error| {
        StorageError::InvalidRequest(format!(
            "{upload_id_text:?} names a member this pool cannot hold: {error}"
        ))
    })?;
    Ok((member, raw))
}

/// Encode one, refusing a member the pool cannot spell.
fn encode(member: &str, raw: &str) -> Result<String, StorageError> {
    map::encode_upload_id(member, raw).map_err(|error| {
        StorageError::InvalidRequest(format!(
            "the member's upload id cannot travel through the pool: {error}"
        ))
    })
}

/// The map row for an upload, or `None` when the pool does not hold it.
async fn load_row(
    store: &FederatedStore,
    upload_key: &str,
) -> Result<Option<MultipartRow>, StorageError> {
    let key = upload_key.to_owned();
    store
        .catalog()
        .read(move |catalog| catalog.read(|conn| map::multipart_get(conn, &key)))
        .await
        .map_err(storage_from_store)
}

/// A row that names another object or another member than the id names is not ours to use.
fn ensure_row_matches(
    row: &MultipartRow,
    key: &ObjectKey,
    member: &MemberId,
) -> Result<(), StorageError> {
    if row.member_id != member.as_str() {
        return Err(StorageError::InvalidRequest(format!(
            "upload {} is recorded on member {}, not {}",
            row.upload_key, row.member_id, member
        )));
    }
    if row.object_key != key.as_str() {
        return Err(StorageError::InvalidRequest(format!(
            "upload {} belongs to {}, not {}",
            row.upload_key, row.object_key, key
        )));
    }
    Ok(())
}

/// The refusal for an upload this pool does not hold.
///
/// A rewritten id that names a member the upload is not on gets a named refusal — the
/// honest answer when the raw id matches another member's row for the same object. An id
/// nothing here remembers is "no such upload", which is the caller's restart signal.
async fn refuse_unknown(
    store: &FederatedStore,
    key: &ObjectKey,
    upload_key: &str,
    member: &MemberId,
) -> StorageError {
    let Some(raw) = upload_key.splitn(3, ':').nth(2) else {
        return StorageError::NoSuchUpload(upload_key.to_owned());
    };
    let key_owned = key.as_str().to_owned();
    let rows = store
        .catalog()
        .read(move |catalog| catalog.read(|conn| map::open_uploads_for_key(conn, &key_owned)))
        .await
        .unwrap_or_default();
    let suffix = format!(":{raw}");
    if let Some(row) = rows
        .into_iter()
        .find(|row| row.upload_key.ends_with(&suffix))
    {
        return StorageError::InvalidRequest(format!(
            "upload {upload_key} names member {member}, but this object's upload lives on \
             member {}",
            row.member_id
        ));
    }
    StorageError::NoSuchUpload(upload_key.to_owned())
}

/// The object row as the catalog holds it, if it holds one at all.
async fn object_row(
    store: &FederatedStore,
    key: &ObjectKey,
) -> Result<Option<ObjectRow>, StorageError> {
    let key = key.as_str().to_owned();
    store
        .catalog()
        .read(move |catalog| catalog.read(|conn| objects::object_get(conn, &key)))
        .await
        .map_err(storage_from_store)
}

/// The object's current version, `0` when there is no row yet.
async fn current_version(store: &FederatedStore, key: &ObjectKey) -> Result<u64, StorageError> {
    Ok(object_row(store, key).await?.map_or(0, |row| row.version))
}

/// The etag the catalog recorded for this member's copy, when it recorded one.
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

fn physical_key(raw: &str) -> Result<ObjectKey, StorageError> {
    ObjectKey::new(raw).map_err(|error| {
        StorageError::InvalidRequest(format!(
            "the catalog records a physical key this build cannot use: {error}"
        ))
    })
}

fn upload_id(raw: String) -> Result<UploadId, StorageError> {
    UploadId::new(raw).map_err(|error| {
        StorageError::InvalidRequest(format!(
            "a member's upload id this build cannot hold: {error}"
        ))
    })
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

fn unavailable(member: &MemberId, why: &str) -> StorageError {
    StorageError::Unavailable {
        member: member.as_str().to_owned(),
        reason: why.to_owned(),
    }
}

fn corrupt_member(raw: &str, error: s3drive_pool::IdError) -> StorageError {
    StorageError::Provider {
        code: Some("catalog".to_owned()),
        message: format!("the catalog records member {raw}, which this pool cannot hold: {error}"),
    }
}

fn capacity_error(error: &s3drive_capacity::CapacityError) -> StorageError {
    StorageError::Provider {
        code: Some("capacity".to_owned()),
        message: error.to_string(),
    }
}

/// A catalog failure, in the provider class with the code saying where it came from — the
/// same shape the read path uses, and not a member's fault.
fn storage_from_store(error: StoreError) -> StorageError {
    StorageError::Provider {
        code: Some("catalog".to_owned()),
        message: error.to_string(),
    }
}

/// The upload map's refusals inside a catalog transaction.
///
/// A variant that is not the catalog itself is a state the caller's own checks should have
/// made impossible (a duplicate upload key, an unknown member): it is carried out verbatim
/// as a failed task so the message survives, because [`StoreError`] has no "the map said
/// no" variant and inventing one is not this module's call.
fn bookkeeping(error: map::MultipartError) -> StoreError {
    match error {
        map::MultipartError::Catalog(inner) => StoreError::Catalog(inner),
        other => StoreError::CatalogTask(other.to_string()),
    }
}

/// The one clock read on this path.
///
/// The seam's multipart calls carry no timestamp and the store owns no clock, so the map
/// rows are stamped from the wall clock here. Tests that need to *decide* what time it is
/// go through the catalog, whose entry points take `now_ms`.
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}
