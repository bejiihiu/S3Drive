//! The two sweeps: keys no row names, and multipart uploads nobody finished.
//!
//! Neither is allowed to delete a byte the pass did not itself write, with one exception:
//! an upload the catalog owns and the member has already forgotten cannot be completed,
//! and its parts are ours. Everything else is counted and named for the CLI to decide.

use std::collections::BTreeSet;
use std::time::Instant;

use rusqlite::params;
use s3drive_catalog::federation::multipart;
use s3drive_catalog::federation::objects::{self, CommittedLocation, CommittedPut};
use s3drive_catalog::federation::{LocationRole, LocationState, ObjectOrigin};
use s3drive_core::{ObjectKey, UploadId, WriteCondition};
use s3drive_storage::{
    HeadRequest, ListPartsRequest, ListRequest, ListUploadsRequest, StorageError,
};
use tokio_util::sync::CancellationToken;

use crate::health::observe_call;
use crate::{FederatedStore, MemberStore, StoreError};

use super::{OrphanKey, RecoveryReport, UploadItem, UploadOutcome, member_store};

/// A listing page is never bigger than the provider allows.
const LIST_PAGE: u32 = 1000;

/// How many pages one sweep will read before it stops. A member whose listing never
/// ends (a provider that repeats its token) must not hang a recovery pass.
const MAX_LIST_PAGES: usize = 1024;

pub(super) async fn sweep_orphans(
    store: &FederatedStore,
    claimed: &BTreeSet<(String, String)>,
    now_ms: u64,
    report: &mut RecoveryReport,
    cancel: &CancellationToken,
) -> Result<(), StoreError> {
    for member in store.members() {
        if cancel.is_cancelled() {
            report.cancelled = true;
            return Ok(());
        }
        if !member.serves_reads() {
            continue;
        }
        let member_id = member.id().as_str().to_owned();
        let named = named_physical(store, &member_id).await?;
        let prefix = member.spec().prefix.clone();
        let listed = match list_keys(store, &member, &prefix, now_ms, cancel).await {
            Ok(listed) => listed,
            Err(SweepStop::Cancelled) => {
                report.cancelled = true;
                return Ok(());
            }
            // a member that cannot list cannot be swept; report nothing rather than
            // invent an empty listing
            Err(SweepStop::Unavailable) => continue,
        };
        for (key, size) in listed {
            if store.pool().is_reserved(&key) {
                continue;
            }
            if named.contains(&key) {
                continue;
            }
            if claimed.contains(&(member_id.clone(), key.clone())) {
                continue;
            }
            report.orphans += 1;
            report.orphan_keys.push(OrphanKey {
                member: member_id.clone(),
                physical_key: key,
                size,
            });
        }
    }
    Ok(())
}

async fn named_physical(
    store: &FederatedStore,
    member_id: &str,
) -> Result<BTreeSet<String>, StoreError> {
    let member_id = member_id.to_owned();
    store
        .catalog()
        .read(move |catalog| {
            catalog.read(|conn| {
                let mut statement =
                    conn.prepare("SELECT physical_key FROM locations WHERE member_id = ?1")?;
                let rows =
                    statement.query_map(params![member_id], |row| row.get::<_, String>(0))?;
                let mut keys = BTreeSet::new();
                for row in rows {
                    keys.insert(row?);
                }
                Ok(keys)
            })
        })
        .await
}

enum SweepStop {
    Cancelled,
    Unavailable,
}

async fn list_keys(
    store: &FederatedStore,
    member: &MemberStore,
    prefix: &str,
    now_ms: u64,
    cancel: &CancellationToken,
) -> Result<Vec<(String, u64)>, SweepStop> {
    let mut keys = Vec::new();
    let mut token: Option<String> = None;
    for _page in 0..MAX_LIST_PAGES {
        if cancel.is_cancelled() {
            return Err(SweepStop::Cancelled);
        }
        let mut request = ListRequest::new(prefix.to_owned());
        request.max_keys = LIST_PAGE;
        request.continuation_token = token.clone();
        let started = Instant::now();
        let answer = member
            .object_store()
            .list_page(request, cancel.clone())
            .await;
        observe_call(store, member.id(), started.elapsed(), &answer, now_ms).await;
        let page = match answer {
            Ok(page) => page,
            Err(StorageError::Cancelled) => return Err(SweepStop::Cancelled),
            Err(_) => return Err(SweepStop::Unavailable),
        };
        for entry in page.entries {
            keys.push((entry.key.as_str().to_owned(), entry.size));
        }
        match page.next_continuation_token {
            Some(next) if !next.is_empty() && Some(next.clone()) != token => token = Some(next),
            _ => break,
        }
    }
    Ok(keys)
}

pub(super) async fn sweep_uploads(
    store: &FederatedStore,
    stale_before_ms: u64,
    now_ms: u64,
    report: &mut RecoveryReport,
    cancel: &CancellationToken,
) -> Result<(), StoreError> {
    for row in stale_uploads(store, stale_before_ms, now_ms).await? {
        if cancel.is_cancelled() {
            report.cancelled = true;
            return Ok(());
        }
        let Some(member) = member_store(store, &row.member_id) else {
            continue;
        };
        if !member.serves_reads() {
            // cannot ask, so cannot tell; the upload stays for a pass that can
            continue;
        }
        let Ok((_member, raw)) = multipart::decode_upload_id(&row.upload_key) else {
            continue;
        };
        let (Ok(upload_id), Ok(physical)) =
            (UploadId::new(raw), ObjectKey::new(row.physical_key.clone()))
        else {
            continue;
        };
        let request = ListPartsRequest::new(physical, upload_id);
        let started = Instant::now();
        let answer = member
            .object_store()
            .list_parts(request, cancel.clone())
            .await;
        observe_call(store, member.id(), started.elapsed(), &answer, now_ms).await;
        match answer {
            Ok(_) => {
                report.uploads_reported += 1;
                report.uploads.push(UploadItem {
                    member: row.member_id.clone(),
                    upload_key: row.upload_key.clone(),
                    outcome: UploadOutcome::Reported,
                    reason: "the member still knows this upload; it may be resumed".to_owned(),
                });
            }
            Err(StorageError::Cancelled) => {
                report.cancelled = true;
                return Ok(());
            }
            Err(StorageError::NoSuchUpload(_)) => {
                // the member forgot the upload. That is not the same as "nothing landed":
                // a complete that reached the member ends the upload there and leaves the
                // object behind, so ending the row without looking is how a user's
                // finished file becomes an orphan that only a report names. Ask the
                // destination first.
                match settle_forgotten(store, &row, member.as_ref(), now_ms, cancel).await? {
                    Forgotten::Landed => {
                        report.uploads_ended += 1;
                        report.uploads.push(UploadItem {
                            member: row.member_id.clone(),
                            upload_key: row.upload_key.clone(),
                            outcome: UploadOutcome::Ended,
                            reason: "the member had already completed this upload; the object it \
                                     assembled is committed and the row is gone"
                                .to_owned(),
                        });
                    }
                    Forgotten::Nothing => {
                        report.uploads_ended += 1;
                        report.uploads.push(UploadItem {
                            member: row.member_id.clone(),
                            upload_key: row.upload_key.clone(),
                            outcome: UploadOutcome::Ended,
                            reason: "the catalog knew the upload and the member does not; the row \
                                     and its claim are gone"
                                .to_owned(),
                        });
                    }
                    Forgotten::Unknown(reason) => {
                        report.uploads_reported += 1;
                        report.uploads.push(UploadItem {
                            member: row.member_id.clone(),
                            upload_key: row.upload_key.clone(),
                            outcome: UploadOutcome::Reported,
                            reason,
                        });
                    }
                }
            }
            Err(error) => {
                report.uploads_reported += 1;
                report.uploads.push(UploadItem {
                    member: row.member_id.clone(),
                    upload_key: row.upload_key.clone(),
                    outcome: UploadOutcome::Reported,
                    reason: format!("the member answered {error}; the upload is left"),
                });
            }
        }
    }

    // the other direction: a member's upload the catalog does not know. Reported, never
    // aborted — it may be a live upload from a process this pass never saw.
    for member in store.members() {
        if cancel.is_cancelled() {
            report.cancelled = true;
            return Ok(());
        }
        if !member.serves_reads() {
            continue;
        }
        let member_id = member.id().as_str().to_owned();
        let known = known_uploads(store, &member_id).await?;
        let prefix = member.spec().prefix.clone();
        let uploads = match list_uploads(store, &member, &prefix, now_ms, cancel).await {
            Ok(uploads) => uploads,
            Err(SweepStop::Cancelled) => {
                report.cancelled = true;
                return Ok(());
            }
            Err(SweepStop::Unavailable) => continue,
        };
        for (key, raw) in uploads {
            if store.pool().is_reserved(&key) {
                continue;
            }
            let Ok(encoded) = multipart::encode_upload_id(&member_id, &raw) else {
                continue;
            };
            if known.contains(&encoded) {
                continue;
            }
            report.uploads_reported += 1;
            report.uploads.push(UploadItem {
                member: member_id.clone(),
                upload_key: encoded,
                outcome: UploadOutcome::Reported,
                reason: "the member holds an upload the catalog does not know; never aborted \
                         blindly"
                    .to_owned(),
            });
        }
    }
    Ok(())
}

async fn stale_uploads(
    store: &FederatedStore,
    stale_before_ms: u64,
    now_ms: u64,
) -> Result<Vec<s3drive_catalog::federation::MultipartRow>, StoreError> {
    store
        .catalog()
        .read(move |catalog| {
            catalog.read(|conn| multipart::stale_uploads(conn, stale_before_ms, now_ms))
        })
        .await
}

async fn known_uploads(
    store: &FederatedStore,
    member_id: &str,
) -> Result<BTreeSet<String>, StoreError> {
    let member_id = member_id.to_owned();
    store
        .catalog()
        .read(move |catalog| {
            catalog.read(|conn| {
                let mut statement =
                    conn.prepare("SELECT upload_key FROM multipart WHERE member_id = ?1")?;
                let rows =
                    statement.query_map(params![member_id], |row| row.get::<_, String>(0))?;
                let mut keys = BTreeSet::new();
                for row in rows {
                    keys.insert(row?);
                }
                Ok(keys)
            })
        })
        .await
}

async fn end_upload(
    store: &FederatedStore,
    upload_key: &str,
    object_key: &str,
) -> Result<(), StoreError> {
    let upload_key = upload_key.to_owned();
    let object_key = object_key.to_owned();
    store
        .catalog()
        .write(move |tx| {
            multipart::multipart_end(tx, &upload_key).map_err(StoreError::from)?;
            tx.execute(
                "DELETE FROM reservations WHERE object_key = ?1 AND seq IS NULL",
                params![object_key],
            )?;
            Ok(())
        })
        .await
}

/// What a forgotten upload turned out to be.
enum Forgotten {
    /// The member had completed it: the object is committed and the row is gone.
    Landed,
    /// Nothing landed (or another write won the revision): the row is gone.
    Nothing,
    /// The destination could not be asked; the row stays.
    Unknown(String),
}

/// Did the upload the member forgot actually land?
///
/// An upload is "forgotten" for two very different reasons: its parts were never assembled
/// (nothing to keep), or a `complete` reached the member and assembled the object there
/// while the catalog never recorded it (a kill between the member's answer and the commit).
/// The second case is a user's finished file, and ending the row without looking is how it
/// becomes an orphan nobody ever names. So: ask the destination, and commit what is there.
///
/// The `multipart` row is the record of that attempt — it names the member, the physical
/// key and the revision the upload started over — which is why this needs no journal row of
/// its own: the adoption is the same `commit_put` a live complete runs, under the same
/// condition.
async fn settle_forgotten(
    store: &FederatedStore,
    row: &s3drive_catalog::federation::MultipartRow,
    member: &MemberStore,
    now_ms: u64,
    cancel: &CancellationToken,
) -> Result<Forgotten, StoreError> {
    let Ok(physical) = ObjectKey::new(row.physical_key.clone()) else {
        return Ok(Forgotten::Unknown(
            "the catalog records a physical key this build cannot use; the rows stay".to_owned(),
        ));
    };
    let started = Instant::now();
    let answer = member
        .object_store()
        .head(HeadRequest::new(physical.clone()), cancel.clone())
        .await;
    observe_call(store, member.id(), started.elapsed(), &answer, now_ms).await;
    let head = match answer {
        Ok(head) => head,
        Err(StorageError::Cancelled) => return Ok(Forgotten::Unknown("cancelled".to_owned())),
        Err(StorageError::NotFound { .. }) => {
            return match end_upload(store, &row.upload_key, &row.object_key).await {
                Ok(()) => Ok(Forgotten::Nothing),
                Err(error) => Ok(Forgotten::Unknown(error.to_string())),
            };
        }
        Err(error) => {
            return Ok(Forgotten::Unknown(format!(
                "the member answered {error} when asked what it holds; the upload is left"
            )));
        }
    };

    let copies = store
        .pool()
        .resolve_replication(store.path_of(&physical).as_deref())
        .copies;
    let adoption = Adoption {
        upload_key: row.upload_key.clone(),
        key: row.object_key.clone(),
        member: row.member_id.clone(),
        physical_key: row.physical_key.clone(),
        size: head.size,
        copies,
        expected_version: row.expected_version,
        now_ms,
    };
    store.catalog().write(move |tx| adopt(tx, &adoption)).await
}

/// One adoption, owned so it can cross to the blocking pool.
struct Adoption {
    upload_key: String,
    key: String,
    member: String,
    physical_key: String,
    size: u64,
    copies: u8,
    expected_version: Option<u64>,
    now_ms: u64,
}

/// Commit the object a completed upload left, and end the upload, in one transaction.
fn adopt(tx: &mut rusqlite::Transaction<'_>, adoption: &Adoption) -> Result<Forgotten, StoreError> {
    let Some(_upload) =
        multipart::multipart_get(tx, &adoption.upload_key).map_err(StoreError::from)?
    else {
        // another pass or a live complete got here first: the desired end state either way
        return Ok(Forgotten::Nothing);
    };
    let version = objects::object_get(tx, &adoption.key)
        .map_err(StoreError::from)?
        .filter(|row| !row.is_deleted())
        .map_or(0, |row| row.version);
    // the upload started over a revision the object has left: another write published the
    // key since, so these bytes have no place in the catalog and are left as an orphan
    if adoption
        .expected_version
        .is_some_and(|expected| expected != version)
    {
        multipart::multipart_end(tx, &adoption.upload_key).map_err(StoreError::from)?;
        release_part_claims(tx, &adoption.key)?;
        return Ok(Forgotten::Nothing);
    }

    let mut put = CommittedPut::new(
        &adoption.key,
        adoption.size,
        ObjectOrigin::Created,
        adoption.now_ms,
    );
    put.copies_expected = adoption.copies.max(1);
    put.condition = match adoption.expected_version {
        Some(expected) => match super::match_etag(expected) {
            Some(etag) => WriteCondition::MatchEtag(etag),
            None => {
                return Ok(Forgotten::Unknown(
                    "the upload names a revision this build cannot spell; the rows stay".to_owned(),
                ));
            }
        },
        None => WriteCondition::CreateNew,
    };
    let mut location = CommittedLocation::new(
        &adoption.member,
        &adoption.physical_key,
        LocationRole::Primary,
    );
    location.member_size = Some(adoption.size);
    // an adopted object is recorded as unverified: nobody read these bytes back
    location.state = LocationState::Unverified;
    put.locations = vec![location];

    match objects::commit_put(tx, put) {
        Ok(_) => {
            multipart::multipart_end(tx, &adoption.upload_key).map_err(StoreError::from)?;
            release_part_claims(tx, &adoption.key)?;
            Ok(Forgotten::Landed)
        }
        // the revision moved under the pass: the upload is spent, and whatever is at the
        // destination is named by the orphan sweep instead
        Err(error) if error.is_conflict() => {
            multipart::multipart_end(tx, &adoption.upload_key).map_err(StoreError::from)?;
            release_part_claims(tx, &adoption.key)?;
            Ok(Forgotten::Nothing)
        }
        Err(error) => Err(StoreError::Object(error)),
    }
}

/// The parts of an upload claimed their bytes with `seq IS NULL`; ending the upload ends
/// them, so a commit and an abort hand back the same thing.
fn release_part_claims(tx: &rusqlite::Transaction<'_>, object_key: &str) -> Result<(), StoreError> {
    tx.execute(
        "DELETE FROM reservations WHERE object_key = ?1 AND seq IS NULL",
        params![object_key],
    )?;
    Ok(())
}

async fn list_uploads(
    store: &FederatedStore,
    member: &MemberStore,
    prefix: &str,
    now_ms: u64,
    cancel: &CancellationToken,
) -> Result<Vec<(String, String)>, SweepStop> {
    let mut uploads = Vec::new();
    let mut key_marker: Option<String> = None;
    let mut upload_marker: Option<String> = None;
    for _page in 0..MAX_LIST_PAGES {
        if cancel.is_cancelled() {
            return Err(SweepStop::Cancelled);
        }
        let mut request = ListUploadsRequest {
            prefix: Some(prefix.to_owned()),
            ..ListUploadsRequest::default()
        };
        request.key_marker = key_marker.clone();
        request.upload_id_marker = upload_marker.clone();
        let started = Instant::now();
        let answer = member
            .object_store()
            .list_uploads(request, cancel.clone())
            .await;
        observe_call(store, member.id(), started.elapsed(), &answer, now_ms).await;
        let page = match answer {
            Ok(page) => page,
            Err(StorageError::Cancelled) => return Err(SweepStop::Cancelled),
            Err(_) => return Err(SweepStop::Unavailable),
        };
        for upload in &page.uploads {
            uploads.push((
                upload.key.as_str().to_owned(),
                upload.upload_id.as_str().to_owned(),
            ));
        }
        let next = (
            page.next_key_marker.clone(),
            page.next_upload_id_marker.clone(),
        );
        if !page.is_truncated || (next.0.is_none() && next.1.is_none()) {
            break;
        }
        if next.0 == key_marker && next.1 == upload_marker {
            break;
        }
        key_marker = next.0;
        upload_marker = next.1;
    }
    Ok(uploads)
}
