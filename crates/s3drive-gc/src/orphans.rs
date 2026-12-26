//! Orphan metadata sweep: control-plane manifests and heads that no catalog
//! row owns any more.
//!
//! A crash between a manifest/head write and the local commit (or a rolled back
//! transaction whose control object was written first) leaves objects under
//! `<cp>/manifests/` and `<cp>/heads/` that nothing local points at. This pass
//! lists those two prefixes with the control plane's bounded listing, keeps
//! anything a catalog row still needs, reads the rest back for its age and
//! etag, and deletes only objects that are
//!
//! - **unowned**: no `chunk_generations` row names the manifest key and no
//!   non-terminal `chunk_transactions` row names it either; no `chunk_files`
//!   row (live or tombstone) carries the file ref and no non-terminal
//!   transaction does either — the transaction guard is what keeps a crashed
//!   commit's head alive for roll-forward recovery;
//! - **old**: the member's `Last-Modified` is at least `grace_ms` behind
//!   `now_ms`. An answer without a time is never old enough;
//! - **conditional**: the delete carries the etag the `HEAD` returned. A
//!   changed etag (412/409) or a vanished object (404) is not an error and
//!   nothing is removed; an object without an etag is skipped.
//!
//! Keys that do not parse as this build's manifest/head layout are skipped, not
//! deleted: the listing is hostile input, not truth. No other control prefix
//! (journal, snapshots, transactions, catalog snapshot) is ever touched here.
//! The delete path removes the manifest key, while the head key is skipped
//! unless the head is orphaned; snapshots pin generations, and a generation row
//! plus its `chunk_files` row is exactly what the guards look for.

use std::time::UNIX_EPOCH;

use s3drive_catalog::pool::gc::{head_is_referenced, manifest_is_referenced};
use s3drive_catalog::pool::model::FileRef;
use s3drive_core::{ObjectKey, ReadCondition};
use s3drive_storage::{DeleteRequest, HeadRequest, StorageError};
use s3drive_transaction::ControlError;
use tokio_util::sync::CancellationToken;

use crate::{GcCtx, GcError};

/// What removing one control object did.
enum Evicted {
    /// The conditional delete went through.
    Removed,
    /// Not old enough, not ours to parse, changed under us or already gone.
    Skipped,
    /// The token fired during the call.
    Cancelled,
}

/// Sweep orphan manifests and heads under the control plane prefix and answer
/// `(manifests removed, heads removed)`.
///
/// Both prefixes are listed through
/// [`s3drive_transaction::ChunkControlPlane::list_prefix`], so the
/// walk is bounded by the control plane's page/key caps and stops on `cancel`.
/// The grace is `now_ms - grace_ms`: an object whose member time is after that
/// cutoff stays. On cancellation the pass stops and answers
/// [`GcError::Cancelled`]; objects already removed stay removed (the pass is
/// idempotent, a rerun picks up where it stopped).
///
/// # Errors
///
/// [`GcError::Cancelled`], control-plane listing refusals
/// ([`GcError::Control`], including a listing over the plane's bound), and
/// member failures while reading or deleting a control object
/// ([`GcError::Storage`]).
pub async fn sweep_orphan_metadata(
    ctx: &GcCtx<'_>,
    now_ms: u64,
    grace_ms: u64,
    cancel: &CancellationToken,
) -> Result<(u64, u64), GcError> {
    if cancel.is_cancelled() {
        return Err(GcError::Cancelled);
    }
    let cutoff_ms = now_ms.saturating_sub(grace_ms);
    let base = ctx.control.base_prefix();
    let manifests_prefix = format!("{base}/manifests/");
    let heads_prefix = format!("{base}/heads/");

    let mut manifests_removed = 0u64;
    let manifest_keys = ctx
        .control
        .list_prefix(&manifests_prefix, cancel.clone())
        .await
        .map_err(map_control)?;
    for key in manifest_keys {
        if cancel.is_cancelled() {
            return Err(GcError::Cancelled);
        }
        if parse_manifest_key(&manifests_prefix, &key).is_none() {
            continue;
        }
        let referenced = {
            let guard = ctx
                .catalog
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.read(|conn| manifest_is_referenced(conn, &key))?
        };
        if referenced {
            continue;
        }
        match evict_control_object(ctx, &key, cutoff_ms, cancel).await? {
            Evicted::Removed => manifests_removed += 1,
            Evicted::Skipped => {}
            Evicted::Cancelled => return Err(GcError::Cancelled),
        }
    }

    let mut heads_removed = 0u64;
    let head_keys = ctx
        .control
        .list_prefix(&heads_prefix, cancel.clone())
        .await
        .map_err(map_control)?;
    for key in head_keys {
        if cancel.is_cancelled() {
            return Err(GcError::Cancelled);
        }
        let Some(file_ref) = parse_head_key(&heads_prefix, &key) else {
            continue;
        };
        let referenced = {
            let guard = ctx
                .catalog
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.read(|conn| head_is_referenced(conn, file_ref.as_str()))?
        };
        if referenced {
            continue;
        }
        match evict_control_object(ctx, &key, cutoff_ms, cancel).await? {
            Evicted::Removed => heads_removed += 1,
            Evicted::Skipped => {}
            Evicted::Cancelled => return Err(GcError::Cancelled),
        }
    }

    Ok((manifests_removed, heads_removed))
}

/// `<cp>/manifests/<file_ref>/<gen:020>.cbor` → the file ref, when the key has
/// exactly this build's shape (20 digits, generation ≥ 1).
fn parse_manifest_key(prefix: &str, key: &str) -> Option<FileRef> {
    let rest = key.strip_prefix(prefix)?;
    let (file_ref, name) = rest.split_once('/')?;
    let generation = name.strip_suffix(".cbor")?;
    if generation.len() != 20 || !generation.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    if generation.parse::<u64>().ok()? == 0 {
        return None;
    }
    FileRef::parse(file_ref).ok()
}

/// `<cp>/heads/<file_ref>.json` → the file ref, when the key has exactly this
/// build's shape.
fn parse_head_key(prefix: &str, key: &str) -> Option<FileRef> {
    let rest = key.strip_prefix(prefix)?;
    let file_ref = rest.strip_suffix(".json")?;
    FileRef::parse(file_ref).ok()
}

/// HEAD the object for its age and etag, then delete it under that etag.
async fn evict_control_object(
    ctx: &GcCtx<'_>,
    key: &str,
    cutoff_ms: u64,
    cancel: &CancellationToken,
) -> Result<Evicted, GcError> {
    let Ok(object_key) = ObjectKey::new(key.to_owned()) else {
        // a key the core refuses is not one this build wrote; never delete it
        return Ok(Evicted::Skipped);
    };
    if !ctx.control_store.conditional_delete().is_confirmed() {
        // the control member cannot delete under If-Match: skip, never fall
        // back to an unconditional delete
        return Ok(Evicted::Skipped);
    }
    let head = match ctx
        .control_store
        .head(HeadRequest::new(object_key.clone()), cancel.clone())
        .await
    {
        Ok(meta) => meta,
        Err(StorageError::NotFound { .. }) => return Ok(Evicted::Skipped),
        Err(StorageError::Cancelled) => return Ok(Evicted::Cancelled),
        Err(error) => return Err(error.into()),
    };
    let Some(last_modified) = head.last_modified else {
        // no time from the member: cannot prove the grace passed
        return Ok(Evicted::Skipped);
    };
    let Ok(age) = last_modified.duration_since(UNIX_EPOCH) else {
        return Ok(Evicted::Skipped);
    };
    let modified_ms = u64::try_from(age.as_millis()).unwrap_or(u64::MAX);
    if modified_ms > cutoff_ms {
        return Ok(Evicted::Skipped);
    }
    let Some(etag) = head.revision.etag else {
        // never delete a control object without a condition
        return Ok(Evicted::Skipped);
    };
    let mut request = DeleteRequest::new(object_key);
    request.condition = ReadCondition::new(Some(etag), None);
    match ctx.control_store.delete(request, cancel.clone()).await {
        Ok(()) => Ok(Evicted::Removed),
        Err(
            StorageError::NotFound { .. }
            | StorageError::PreconditionFailed
            | StorageError::ConditionalConflict,
        ) => Ok(Evicted::Skipped),
        Err(StorageError::Cancelled) => Ok(Evicted::Cancelled),
        Err(error) => Err(error.into()),
    }
}

/// Keep a control-plane listing's cancellation typed as ours.
fn map_control(error: ControlError) -> GcError {
    match error {
        ControlError::Cancelled => GcError::Cancelled,
        other => other.into(),
    }
}
