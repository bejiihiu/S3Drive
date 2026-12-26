//! `list_page`: keyset pages over the live `chunk_files` rows.
//!
//! One indexed read of the catalog, no member is asked. Continuation tokens are
//! `chk1:<last group key>`; a token minted elsewhere or a malformed one is
//! refused with `InvalidRequest` (a cursor is resumed or refused, never read as
//! "start over").

use s3drive_catalog::pool::{FederationError, FileListQuery, MAX_KEY_BYTES, list_live_files};
use s3drive_core::{ObjectKey, ObjectMetadata};
use s3drive_storage::{ListPageOutcome, ListRequest, StorageError, ensure_not_cancelled};
use tokio_util::sync::CancellationToken;

use super::ChunkStore;
use super::conditions;
use super::convert;

/// What every continuation token this store issues starts with.
pub const TOKEN_PREFIX: &str = "chk1:";

/// One page of live chunk files.
pub(super) async fn list_page(
    store: &ChunkStore,
    request: ListRequest,
    cancel: CancellationToken,
) -> Result<ListPageOutcome, StorageError> {
    ensure_not_cancelled(&cancel)?;
    request.validate()?;
    let after = decode_token(request.continuation_token.as_deref())?;

    let query = FileListQuery {
        prefix: &request.prefix,
        delimiter: request.delimiter.as_deref(),
        after_key: after.as_deref(),
        max_keys: request.max_keys as usize,
    };
    let page = store
        .catalog_read(|conn| list_live_files(conn, &query))
        .map_err(catalog_failed)?;

    let mut entries = Vec::with_capacity(page.entries.len());
    for row in &page.entries {
        let Ok(key) = ObjectKey::new(row.file_key.clone()) else {
            // a catalog row the object vocabulary cannot address is not a
            // listing entry the filesystem could open
            continue;
        };
        let Ok(Some(revision)) = conditions::revision_of(row) else {
            continue;
        };
        let mut metadata = ObjectMetadata::new(key, row.size, revision);
        metadata.checksum = None;
        metadata.last_modified = convert::system_time(row.modified_at_ms);
        entries.push(metadata);
    }

    let next_continuation_token = page
        .next_after
        .as_deref()
        .map(|key| format!("{TOKEN_PREFIX}{key}"));
    Ok(ListPageOutcome {
        entries,
        common_prefixes: page.common_prefixes,
        is_truncated: page.is_truncated,
        next_continuation_token,
    })
}

/// Decode one continuation token. Only tokens this store minted, non-empty and
/// within the catalog's key length, are accepted.
fn decode_token(raw: Option<&str>) -> Result<Option<String>, StorageError> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let Some(rest) = raw.strip_prefix(TOKEN_PREFIX) else {
        return Err(StorageError::InvalidRequest(format!(
            "the continuation token {raw:?} was not issued by this store"
        )));
    };
    if rest.is_empty() || rest.len() > MAX_KEY_BYTES || rest.chars().any(char::is_control) {
        return Err(StorageError::InvalidRequest(
            "the continuation token does not name a usable key".to_owned(),
        ));
    }
    Ok(Some(rest.to_owned()))
}

/// A listing request the catalog refuses for its shape is the caller's bad
/// request; anything else is the catalog's own trouble.
fn catalog_failed(error: FederationError) -> StorageError {
    match error {
        FederationError::InvalidKey { .. } => StorageError::InvalidRequest(error.to_string()),
        other => convert::catalog(other),
    }
}
