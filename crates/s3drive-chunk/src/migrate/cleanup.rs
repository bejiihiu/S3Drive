//! Removing the old v2 copies after the chunked generation is committed.
//!
//! Per location: HEAD the old key — absent means done — and, when it is still
//! there, DELETE it under the etag the v2 catalog recorded. Never an
//! unconditional delete: a copy whose etag changed since v2, a row without an
//! etag, an unreachable member or a member that no longer exists in the pool
//! leaves the copy in place and reports why; the next run retries. A
//! reserved-prefix key (control or chunk data) is never deleted at all.

use s3drive_catalog::legacy_v2::LegacyLocation;
use s3drive_core::{Etag, ObjectKey, ReadCondition};
use s3drive_fleet::Fleet;
use s3drive_pool::{MemberId, Pool};
use s3drive_storage::{DeleteRequest, HeadRequest, StorageError};
use tokio_util::sync::CancellationToken;

use super::read::reserved_key;

/// What the cleanup did for one v2 object's old copies.
#[derive(Debug, Default)]
pub(super) struct CleanupOutcome {
    /// Copies this run actually deleted.
    pub deleted: u64,
    /// Copies that are still on a member (or could not be proven gone).
    pub left: u64,
    /// Distinct reasons for the copies that were left.
    pub reasons: Vec<String>,
}

enum CopyOutcome {
    Deleted,
    Absent,
    Left(String),
}

/// Check and delete every old copy of one migrated object.
pub(super) async fn cleanup_old_copies(
    fleet: &Fleet,
    pool: &Pool,
    locations: &[LegacyLocation],
    cancel: &CancellationToken,
) -> CleanupOutcome {
    let mut outcome = CleanupOutcome::default();
    for location in locations {
        if cancel.is_cancelled() {
            outcome.left += 1;
            push_reason(&mut outcome.reasons, "cancelled".to_owned());
            continue;
        }
        match cleanup_one(fleet, pool, location, cancel).await {
            CopyOutcome::Deleted => outcome.deleted += 1,
            CopyOutcome::Absent => {}
            CopyOutcome::Left(reason) => {
                outcome.left += 1;
                push_reason(&mut outcome.reasons, reason);
            }
        }
    }
    outcome
}

fn push_reason(reasons: &mut Vec<String>, reason: String) {
    if !reasons.contains(&reason) {
        reasons.push(reason);
    }
}

async fn cleanup_one(
    fleet: &Fleet,
    pool: &Pool,
    location: &LegacyLocation,
    cancel: &CancellationToken,
) -> CopyOutcome {
    if reserved_key(pool, &location.physical_key) {
        return CopyOutcome::Left("a physical key is under a reserved prefix".to_owned());
    }
    let Ok(member_id) = MemberId::new(&location.member_id) else {
        return CopyOutcome::Left(format!("member id {:?} is not usable", location.member_id));
    };
    let Some(member) = fleet.member(&member_id) else {
        return CopyOutcome::Left(format!("member {} is not in this pool", location.member_id));
    };
    if !member.serves_reads() {
        return CopyOutcome::Left(format!("member {} is detached", location.member_id));
    }
    let Ok(key) = ObjectKey::new(location.physical_key.clone()) else {
        return CopyOutcome::Left(format!(
            "member {}: physical key is not a valid object key",
            location.member_id
        ));
    };
    let head = tokio::select! {
        biased;
        _ = cancel.cancelled() => return CopyOutcome::Left("cancelled".to_owned()),
        outcome = member.raw_store().head(HeadRequest::new(key.clone()), cancel.clone()) => outcome,
    };
    let meta = match head {
        Ok(meta) => meta,
        Err(StorageError::NotFound { .. }) => return CopyOutcome::Absent,
        Err(StorageError::Cancelled) => return CopyOutcome::Left("cancelled".to_owned()),
        Err(error) => {
            return CopyOutcome::Left(format!(
                "member {}: head failed: {error}",
                location.member_id
            ));
        }
    };
    let Some(recorded) = &location.member_etag else {
        return CopyOutcome::Left(format!(
            "member {}: no etag recorded for the old copy; left in place",
            location.member_id
        ));
    };
    if let Some(current) = &meta.revision.etag
        && current.as_str() != recorded.as_str()
    {
        return CopyOutcome::Left(format!(
            "member {}: the old copy changed (etag {current}, recorded {recorded}); left in place",
            location.member_id
        ));
    }
    let Ok(etag) = Etag::new(recorded.clone()) else {
        return CopyOutcome::Left(format!(
            "member {}: recorded etag is not usable",
            location.member_id
        ));
    };
    let request = DeleteRequest {
        key: key.clone(),
        condition: ReadCondition::new(Some(etag), None),
    };
    let deleted = tokio::select! {
        biased;
        _ = cancel.cancelled() => return CopyOutcome::Left("cancelled".to_owned()),
        outcome = member.raw_store().delete(request, cancel.clone()) => outcome,
    };
    match deleted {
        Ok(()) => CopyOutcome::Deleted,
        Err(StorageError::NotFound { .. }) => CopyOutcome::Absent,
        Err(StorageError::PreconditionFailed) | Err(StorageError::ConditionalConflict) => {
            CopyOutcome::Left(format!(
                "member {}: delete condition failed; the old copy changed and was left in place",
                location.member_id
            ))
        }
        Err(StorageError::Cancelled) => CopyOutcome::Left("cancelled".to_owned()),
        Err(error) => CopyOutcome::Left(format!(
            "member {}: delete failed: {error}",
            location.member_id
        )),
    }
}
