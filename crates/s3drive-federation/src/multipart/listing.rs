//! The pool's two listing calls: one upload's parts, and every member's open uploads.
//!
//! Neither is a read path. The parts page is the fs engine's resume query (the member is
//! the only one that knows which parts actually arrived), and the uploads page belongs to
//! orphan sweeps and recovery. The merge is what makes the second one a pool call: the
//! pool's namespace of open uploads is the union of its members', and one page is a prefix
//! of that union in a fixed order.

use std::collections::BTreeSet;

use s3drive_pool::MemberId;
use s3drive_storage::{
    ListPartsOutcome, ListPartsRequest, ListUploadsOutcome, ListUploadsRequest, ListedUpload,
    StorageError, ensure_not_cancelled,
};
use tokio_util::sync::CancellationToken;

use super::{
    decode, encode, ensure_row_matches, load_row, physical_key, refuse_unknown, unavailable,
    upload_id,
};
use crate::FederatedStore;

/// The prefix of the pool's own `list_uploads` continuation token.
///
/// A member's markers are its own business, so the pool wraps them:
/// `fedm1:<member>:<that member's key marker>`, with the member's upload-id marker
/// travelling beside it in [`ListUploadsOutcome::next_upload_id_marker`]. Only this module
/// ever parses one, and a token nothing here wrote is refused rather than guessed at.
const MARKER_PREFIX: &str = "fedm1:";

/// Where a walk continues: the member, and that member's own markers (its key marker and
/// upload id marker) — `None` means "from the start of that member".
type Continuation = (MemberId, Option<(String, String)>);

/// The parts a member holds for one upload, forwarded under the pool's id.
///
/// # Errors
///
/// [`StorageError::NoSuchUpload`] when the pool's map does not hold the upload (the
/// caller's restart signal), [`StorageError::InvalidRequest`] for a malformed or doctored
/// id, or whatever the member answered.
pub async fn list_parts(
    store: &FederatedStore,
    request: ListPartsRequest,
    cancel: CancellationToken,
) -> Result<ListPartsOutcome, StorageError> {
    ensure_not_cancelled(&cancel)?;
    request.validate()?;
    let (member_id, raw) = decode(request.upload_id.as_str())?;
    let upload_key = request.upload_id.as_str().to_owned();

    let Some(row) = load_row(store, &upload_key).await? else {
        return Err(refuse_unknown(store, &request.key, &upload_key, &member_id).await);
    };
    ensure_row_matches(&row, &request.key, &member_id)?;
    let member = store
        .member(&member_id)
        .ok_or_else(|| unavailable(&member_id, "the pool has no store for it"))?;

    member
        .object_store()
        .list_parts(
            ListPartsRequest {
                key: physical_key(&row.physical_key)?,
                upload_id: upload_id(raw)?,
                max_parts: request.max_parts,
                part_number_marker: request.part_number_marker,
            },
            cancel,
        )
        .await
}

/// Every upload in flight under a prefix, across every member, as one page.
///
/// The pool's namespace of uploads is a union, so one page is a prefix of the merged order:
/// members in id order, each member's own order inside. The continuation token says which
/// member to continue in and where inside it, so a sweep that stops between pages resumes
/// exactly. A member that hands back the markers it was given (the fake fleet does it on
/// purpose) is treated as finished rather than followed forever, and an upload at or before
/// the marker is skipped even if the member replays it.
///
/// # Errors
///
/// [`StorageError::InvalidRequest`] for a token this build did not write, and the members'
/// own refusals as they arrive: a sweep must know that one member could not be listed, or
/// the leftovers it looks for would look like none.
pub async fn list_uploads(
    store: &FederatedStore,
    request: ListUploadsRequest,
    cancel: CancellationToken,
) -> Result<ListUploadsOutcome, StorageError> {
    ensure_not_cancelled(&cancel)?;
    request.validate()?;
    let start = parse_marker(
        request.key_marker.as_deref(),
        request.upload_id_marker.as_deref(),
    )?;

    let mut budget = request.max_uploads as usize;
    let mut uploads: Vec<ListedUpload> = Vec::new();
    let mut prefixes: BTreeSet<String> = BTreeSet::new();
    let mut token: Option<Continuation> = None;

    'members: for member in store.members() {
        if budget == 0 {
            token = Some((member.id().clone(), None));
            break;
        }
        // the walk starts at the member the caller's token names and skips the ones before
        // it: the merged order is (member, that member's order)
        let markers = match &start {
            Some((start_member, markers)) if start_member == member.id() => markers.clone(),
            Some((start_member, _)) if member.id() < start_member => continue,
            _ => None,
        };
        let asked_key = markers.as_ref().map(|(key, _)| key.clone());
        let asked_id = markers.as_ref().map(|(_, id)| id.clone());
        let page = member
            .object_store()
            .list_uploads(
                ListUploadsRequest {
                    prefix: request.prefix.clone(),
                    delimiter: request.delimiter.clone(),
                    max_uploads: u32::try_from(budget).unwrap_or(u32::MAX),
                    key_marker: asked_key.clone(),
                    upload_id_marker: asked_id.clone(),
                },
                cancel.clone(),
            )
            .await?;

        let mut last: Option<(String, String)> = markers.clone();
        for upload in page.uploads {
            let seen = (upload.key.as_str(), upload.upload_id.as_str());
            if let Some((key, id)) = &markers
                && seen <= (key.as_str(), id.as_str())
            {
                // a member that ignores the marker replays its first page; walking it again
                // would visit the same upload twice
                continue;
            }
            if budget == 0 {
                token = Some((member.id().clone(), last.clone()));
                break 'members;
            }
            uploads.push(ListedUpload {
                key: upload.key.clone(),
                upload_id: upload_id(encode(member.id().as_str(), upload.upload_id.as_str())?)?,
                initiated: upload.initiated,
            });
            budget -= 1;
            last = Some((
                upload.key.as_str().to_owned(),
                upload.upload_id.as_str().to_owned(),
            ));
        }
        prefixes.extend(page.common_prefixes);

        if page.is_truncated {
            match next_marker(
                page.next_key_marker,
                page.next_upload_id_marker,
                asked_key.as_deref(),
                asked_id.as_deref(),
            ) {
                Some(marker) => {
                    token = Some((member.id().clone(), Some(marker)));
                    break;
                }
                // truncated but with nothing to continue from: this member is done
                None => continue,
            }
        }
    }

    let (next_key_marker, next_upload_id_marker) = match token {
        Some((member, markers)) => {
            let key = markers.as_ref().map_or("", |(key, _)| key.as_str());
            (
                Some(marker_of(member.as_str(), key)),
                markers.map(|(_, id)| id),
            )
        }
        None => (None, None),
    };

    Ok(ListUploadsOutcome {
        uploads,
        common_prefixes: prefixes.into_iter().collect(),
        is_truncated: next_key_marker.is_some(),
        next_key_marker,
        next_upload_id_marker,
    })
}

/// The pool's token for "continue at this member, from this key marker".
fn marker_of(member: &str, key_marker: &str) -> String {
    format!("{MARKER_PREFIX}{member}:{key_marker}")
}

/// Read a continuation token this pool wrote.
fn parse_marker(
    key_marker: Option<&str>,
    upload_id_marker: Option<&str>,
) -> Result<Option<Continuation>, StorageError> {
    let Some(raw) = key_marker else {
        if upload_id_marker.is_some() {
            return Err(StorageError::InvalidRequest(
                "a continuation token carries an upload id marker without a key marker".to_owned(),
            ));
        }
        return Ok(None);
    };
    let body = raw.strip_prefix(MARKER_PREFIX).ok_or_else(|| {
        StorageError::InvalidRequest(format!("{raw:?} is not a pool upload token"))
    })?;
    let (member, key) = body
        .split_once(':')
        .ok_or_else(|| StorageError::InvalidRequest(format!("{raw:?} does not name a member")))?;
    let member = MemberId::new(member).map_err(|error| {
        StorageError::InvalidRequest(format!("{raw:?} names no member: {error}"))
    })?;
    let markers = match (key.is_empty(), upload_id_marker) {
        (true, None) => None,
        (false, Some(id)) => Some((key.to_owned(), id.to_owned())),
        (true, Some(_)) => {
            return Err(StorageError::InvalidRequest(format!(
                "{raw:?} names no key marker but carries an upload id marker"
            )));
        }
        (false, None) => {
            return Err(StorageError::InvalidRequest(format!(
                "{raw:?} names a key marker but no upload id marker"
            )));
        }
    };
    Ok(Some((member, markers)))
}

/// A member's next page, or `None` when it is repeating the one it just sent.
fn next_marker(
    key: Option<String>,
    id: Option<String>,
    asked_key: Option<&str>,
    asked_id: Option<&str>,
) -> Option<(String, String)> {
    let (key, id) = (key?, id?);
    if asked_key == Some(key.as_str()) && asked_id == Some(id.as_str()) {
        // the same marker we asked with: this member has nothing more to say
        return None;
    }
    Some((key, id))
}
