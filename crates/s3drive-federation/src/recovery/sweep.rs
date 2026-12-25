//! The two sweeps: keys no row names, and multipart uploads nobody finished.
//!
//! Neither is allowed to delete a byte the pass did not itself write, with one exception:
//! an upload the catalog owns and the member has already forgotten cannot be completed,
//! and its parts are ours. Everything else is counted and named for the CLI to decide.

use std::collections::BTreeSet;

use rusqlite::params;
use s3drive_catalog::federation::multipart;
use s3drive_core::{ObjectKey, UploadId};
use s3drive_storage::{ListPartsRequest, ListRequest, ListUploadsRequest, StorageError};
use tokio_util::sync::CancellationToken;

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
        let listed = match list_keys(member, &prefix, cancel).await {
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
    member: &MemberStore,
    prefix: &str,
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
        let page = match member
            .object_store()
            .list_page(request, cancel.clone())
            .await
        {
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
        match member
            .object_store()
            .list_parts(request, cancel.clone())
            .await
        {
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
                end_upload(store, &row.upload_key, &row.object_key).await?;
                report.uploads_ended += 1;
                report.uploads.push(UploadItem {
                    member: row.member_id.clone(),
                    upload_key: row.upload_key.clone(),
                    outcome: UploadOutcome::Ended,
                    reason: "the catalog knew the upload and the member does not; the row and \
                             its claim are gone"
                        .to_owned(),
                });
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
        let uploads = match list_uploads(member, &prefix, cancel).await {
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

async fn list_uploads(
    member: &MemberStore,
    prefix: &str,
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
        let page = match member
            .object_store()
            .list_uploads(request, cancel.clone())
            .await
        {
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
