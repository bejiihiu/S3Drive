//! `list_parts` and `list_uploads`: the seam's multipart listings.
//!
//! `list_parts` pages `chunk_upload_parts` by part number (`part_page`), with
//! the synthetic etag and SHA-256 checksum the fs resume compares, and an
//! honest truncation flag whose marker always advances.
//!
//! `list_uploads` reads the open `chunk_uploads` rows (`upload_page`), turns
//! the catalog's `initiated` stamp into the seam's RFC 3339 string, groups by
//! delimiter on the logical key and applies the key/upload-id markers. The
//! catalog pages by upload id; this module merges the pages (bounded) and
//! orders the entries by `(key, upload_id)` — the S3 list-uploads shape fs
//! consistency expects. Closed (completed/aborted) uploads are never listed.

use std::collections::BTreeSet;

use s3drive_catalog::pool::UploadState;
use s3drive_catalog::pool::uploads::{
    MAX_UPLOAD_PAGE, UploadListRequest, UploadSummary, part_page, upload_page,
};
use s3drive_core::{Etag, ObjectKey, PartInfo, PartNumber, UploadId};
use s3drive_storage::{
    ListPartsOutcome, ListPartsRequest, ListUploadsOutcome, ListUploadsRequest, ListedUpload,
    StorageError, ensure_not_cancelled,
};
use tokio_util::sync::CancellationToken;

use super::super::ChunkStore;
use super::{catalog_error, require_upload, upload_error, validate_upload_id};

/// How many catalog pages one `list_uploads` call may walk while collecting
/// open uploads; beyond this the listing refuses rather than loop forever.
const MAX_UPLOAD_SCAN_PAGES: u32 = 64;

/// One page of an upload's parts.
pub(crate) async fn list_parts(
    store: &ChunkStore,
    request: ListPartsRequest,
    cancel: CancellationToken,
) -> Result<ListPartsOutcome, StorageError> {
    ensure_not_cancelled(&cancel)?;
    request.validate()?;
    let upload_id = request.upload_id.as_str().to_owned();
    validate_upload_id(&upload_id)?;
    let row = require_upload(store, &upload_id, &request.key)?;
    if row.state != UploadState::Open {
        return Err(StorageError::NoSuchUpload(upload_id));
    }
    let marker = request.part_number_marker.map(PartNumber::get);
    let page = store
        .catalog_read(|conn| part_page(conn, &upload_id, marker, request.max_parts))
        .map_err(upload_error)?;
    let mut parts = Vec::with_capacity(page.parts.len());
    for part in page.parts {
        let part_number = PartNumber::new(part.part_number)
            .map_err(|error| StorageError::InvalidRequest(error.to_string()))?;
        let etag = Etag::new(part.etag.clone())
            .map_err(|error| StorageError::InvalidRequest(error.to_string()))?;
        let checksum = part
            .checksum
            .to_core()
            .map_err(|error| StorageError::InvalidRequest(error.to_string()))?;
        parts.push(PartInfo {
            part_number,
            etag: Some(etag),
            size: part.size,
            checksum: Some(checksum),
        });
    }
    let next_part_number_marker = match (page.is_truncated, page.next_marker) {
        (true, Some(number)) => Some(
            PartNumber::new(number)
                .map_err(|error| StorageError::InvalidRequest(error.to_string()))?,
        ),
        _ => None,
    };
    Ok(ListPartsOutcome {
        parts,
        is_truncated: page.is_truncated,
        next_part_number_marker,
    })
}

/// One page of the open uploads matching the request.
pub(crate) async fn list_uploads(
    store: &ChunkStore,
    request: ListUploadsRequest,
    cancel: CancellationToken,
) -> Result<ListUploadsOutcome, StorageError> {
    ensure_not_cancelled(&cancel)?;
    request.validate()?;
    let prefix = request.prefix.clone().unwrap_or_default();
    check_prefix(&prefix)?;
    if let Some(delimiter) = request.delimiter.as_deref()
        && (delimiter.is_empty() || delimiter.chars().any(char::is_control))
    {
        return Err(StorageError::InvalidRequest(
            "the upload listing delimiter is empty or carries a control character".to_owned(),
        ));
    }
    if let Some(marker) = request.key_marker.as_deref() {
        check_marker(marker)?;
    }
    if let Some(marker) = request.upload_id_marker.as_deref() {
        s3drive_catalog::pool::validate_key("upload id marker", marker).map_err(catalog_error)?;
    }

    // collect one page of open uploads per catalog call (bounded)
    let mut all: Vec<UploadSummary> = Vec::new();
    let mut after: Option<String> = None;
    let mut pages = 0_u32;
    loop {
        if cancel.is_cancelled() {
            return Err(StorageError::Cancelled);
        }
        let page_prefix = prefix.clone();
        let page_after = after.clone();
        let page = store
            .catalog_read(|conn| {
                upload_page(
                    conn,
                    UploadListRequest {
                        prefix: &page_prefix,
                        after_upload_id: page_after.as_deref(),
                        max_uploads: MAX_UPLOAD_PAGE,
                    },
                )
            })
            .map_err(upload_error)?;
        all.extend(page.uploads);
        pages = pages.saturating_add(1);
        match (page.is_truncated, page.next_marker) {
            (true, Some(next)) if pages < MAX_UPLOAD_SCAN_PAGES => {
                if after.as_deref() == Some(next.as_str()) {
                    break;
                }
                after = Some(next);
            }
            (true, Some(_)) => {
                return Err(StorageError::provider(
                    Some("chunk".to_owned()),
                    "too many open uploads to list in one call".to_owned(),
                ));
            }
            _ => break,
        }
    }

    // delimiter grouping and (key, upload_id) ordering
    let delimiter = request.delimiter.as_deref();
    let mut entries: Vec<Entry> = Vec::new();
    let mut groups: BTreeSet<String> = BTreeSet::new();
    for summary in all {
        let key = summary.upload.file_key.clone();
        if let Some(delim) = delimiter
            && let Some(rest) = key.strip_prefix(&prefix)
            && let Some(index) = rest.find(delim)
        {
            let group = format!("{}{}", prefix, &rest[..index + delim.len()]);
            if groups.insert(group.clone()) {
                entries.push(Entry {
                    sort_key: group.clone(),
                    upload_id: String::new(),
                    upload: None,
                    common_prefix: Some(group),
                });
            }
            continue;
        }
        let upload_id = summary.upload.upload_id.clone();
        entries.push(Entry {
            sort_key: key,
            upload_id,
            upload: Some(summary),
            common_prefix: None,
        });
    }
    entries.sort_by(|left, right| {
        (left.sort_key.as_str(), left.upload_id.as_str())
            .cmp(&(right.sort_key.as_str(), right.upload_id.as_str()))
    });

    let key_marker = request.key_marker.as_deref();
    let upload_marker = request.upload_id_marker.as_deref();
    let candidates: Vec<Entry> = entries
        .into_iter()
        .filter(|entry| after_marker(entry, key_marker, upload_marker))
        .collect();
    let max_uploads = request.max_uploads as usize;
    let is_truncated = candidates.len() > max_uploads;
    let page_entries: &[Entry] = if is_truncated {
        &candidates[..max_uploads]
    } else {
        &candidates[..]
    };
    let mut uploads = Vec::new();
    let mut common_prefixes = Vec::new();
    for entry in page_entries {
        if let Some(prefix) = &entry.common_prefix {
            common_prefixes.push(prefix.clone());
        } else if let Some(summary) = &entry.upload {
            let key = ObjectKey::new(summary.upload.file_key.clone()).map_err(|error| {
                StorageError::provider(Some("catalog".to_owned()), error.to_string())
            })?;
            let upload_id = UploadId::new(summary.upload.upload_id.clone()).map_err(|error| {
                StorageError::provider(Some("catalog".to_owned()), error.to_string())
            })?;
            uploads.push(ListedUpload {
                key,
                upload_id,
                initiated: Some(summary.initiated.clone()),
            });
        }
    }
    let (next_key_marker, next_upload_id_marker) = if is_truncated {
        match page_entries.last() {
            Some(last) => (
                Some(last.sort_key.clone()),
                if last.upload.is_some() {
                    Some(last.upload_id.clone())
                } else {
                    None
                },
            ),
            None => (None, None),
        }
    } else {
        (None, None)
    };
    Ok(ListUploadsOutcome {
        uploads,
        common_prefixes,
        is_truncated,
        next_key_marker,
        next_upload_id_marker,
    })
}

struct Entry {
    sort_key: String,
    upload_id: String,
    upload: Option<UploadSummary>,
    common_prefix: Option<String>,
}

/// Does `entry` come after the (key, upload-id) marker?
fn after_marker(entry: &Entry, key_marker: Option<&str>, upload_marker: Option<&str>) -> bool {
    let Some(key_marker) = key_marker else {
        return true;
    };
    match entry.sort_key.as_str().cmp(key_marker) {
        std::cmp::Ordering::Greater => true,
        std::cmp::Ordering::Less => false,
        std::cmp::Ordering::Equal => match upload_marker {
            None => false,
            Some(marker) => entry.upload.is_some() && entry.upload_id.as_str() > marker,
        },
    }
}

fn check_prefix(prefix: &str) -> Result<(), StorageError> {
    if prefix.contains('\0') {
        return Err(StorageError::InvalidRequest(
            "the upload listing prefix contains a NUL byte".to_owned(),
        ));
    }
    if prefix.starts_with('/') || prefix.starts_with('\\') {
        return Err(StorageError::InvalidRequest(format!(
            "the upload listing prefix {prefix:?} must be relative"
        )));
    }
    if prefix.len() > s3drive_catalog::pool::MAX_KEY_BYTES || prefix.chars().any(char::is_control) {
        return Err(StorageError::InvalidRequest(
            "the upload listing prefix is too long or carries a control character".to_owned(),
        ));
    }
    Ok(())
}

fn check_marker(marker: &str) -> Result<(), StorageError> {
    if marker.len() > s3drive_catalog::pool::MAX_KEY_BYTES || marker.chars().any(char::is_control) {
        return Err(StorageError::InvalidRequest(
            "the upload key marker is too long or carries a control character".to_owned(),
        ));
    }
    Ok(())
}
