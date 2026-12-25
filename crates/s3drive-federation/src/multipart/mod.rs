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
//! Each verb has its own file — `create.rs`, `part.rs`, `complete.rs`, `abort.rs` — beside
//! the placement decision in `place.rs` and the two listing calls in `listing.rs`. What is
//! left here is the upload-id codec and the small print all of them share.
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
//! pool cannot claim the whole object up front, because admission is decided per part
//! ("admission for the first part's bytes" was the sketched alternative, and the seam
//! cannot carry it). It claims one byte — enough to say "this upload will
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

mod abort;
mod complete;
mod create;
mod listing;
mod part;
mod place;

pub use abort::abort_multipart;
pub use complete::complete_multipart;
pub use create::create_multipart;
pub use listing::{list_parts, list_uploads};
pub use part::upload_part;

use std::time::{SystemTime, UNIX_EPOCH};

use s3drive_catalog::federation::objects;
use s3drive_catalog::federation::{MultipartRow, ObjectRow, multipart as map};
use s3drive_core::{ObjectKey, UploadId};
use s3drive_pool::MemberId;
use s3drive_storage::StorageError;

use crate::{FederatedStore, StoreError};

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
