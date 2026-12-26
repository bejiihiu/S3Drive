//! The pool's exclusive writer lock on the control member, as the migration
//! takes it (design §4.7 precondition "no live mount").
//!
//! Same object the mount takes: `<bucket>/.s3drive/locks/exclusive.json`,
//! written with `CreateNew` and removed under its etag. The record is the same
//! JSON shape the CLI's mount lock reads (`mount`, `host`, `pid`, `taken_at`,
//! `ttl_secs`), so a running mount sees a migration as a plain busy lock and a
//! migration sees a running mount the same way.
//!
//! Two takeover rules, matching the mount lock's own honesty:
//! - a record past the 24 h TTL (or stamped in the future) is a dead holder's
//!   leftover and is taken over with `If-Match`;
//! - a record left by a *previous migration on this host* is taken over too:
//!   a crashed `pool migrate` must be resumable right away, not after a day,
//!   and two migrations of one pool do not run side by side.
//!
//! A dry run never writes: it only checks (HEAD + a bounded read of an
//! existing record) whether a live mount holds the lock.

use std::sync::Arc;

use bytes::Bytes;
use s3drive_core::{ByteRange, Etag, ObjectKey, ReadCondition, WriteCondition};
use s3drive_storage::{
    DeleteRequest, GetRangeRequest, HeadRequest, ObjectStore, PutRequest, StorageError,
};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use super::MigrateError;

/// The lock object under the bucket root (the reserved `.s3drive` prefix).
const LOCK_KEY: &str = ".s3drive/locks/exclusive.json";
/// Same TTL the mount lock uses; a dead holder's lock expires after a day.
const LOCK_TTL_SECS: u64 = 24 * 60 * 60;
/// A lock record is a handful of fields; anything bigger is not one.
const LOCK_BODY_CAP: u64 = 4 * 1024;

/// What a lock object holds; same shape as `s3drive_cli::exclusive::Record`.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct LockRecord {
    mount: String,
    host: String,
    pid: u32,
    taken_at: u64,
    ttl_secs: u64,
}

/// A lock this migration holds; `release` is the only way out.
pub(super) struct HeldLock {
    store: Arc<dyn ObjectStore>,
    key: ObjectKey,
    etag: Option<Etag>,
}

impl HeldLock {
    /// Remove our lock under the etag we wrote it with; `false` when the
    /// delete failed or the lock had changed hands.
    pub(super) async fn release(self, cancel: &CancellationToken) -> bool {
        let condition = match self.etag {
            Some(etag) => ReadCondition::new(Some(etag), None),
            None => ReadCondition::unconditional(),
        };
        let request = DeleteRequest {
            key: self.key,
            condition,
        };
        match self.store.delete(request, cancel.clone()).await {
            Ok(()) | Err(StorageError::NotFound { .. }) => true,
            Err(_) => false,
        }
    }
}

fn lock_key() -> Result<ObjectKey, MigrateError> {
    ObjectKey::new(LOCK_KEY.to_owned()).map_err(|error| {
        MigrateError::Precondition(format!("the pool lock key is not usable: {error}"))
    })
}

fn host_name() -> String {
    std::env::var("COMPUTERNAME")
        .ok()
        .map(|host| host.trim().to_owned())
        .filter(|host| !host.is_empty())
        .unwrap_or_else(|| "an unnamed host".to_owned())
}

fn now_secs(now_ms: u64) -> u64 {
    now_ms / 1_000
}

/// HEAD + a bounded GET of the lock object: `None` when it is not there, a
/// record with `record: None` when the object is there but not a lock record.
async fn read_existing(
    store: &Arc<dyn ObjectStore>,
    key: &ObjectKey,
    cancel: &CancellationToken,
) -> Result<Option<(Option<LockRecord>, Option<Etag>)>, MigrateError> {
    let head = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err(MigrateError::Cancelled),
        outcome = store.head(HeadRequest::new(key.clone()), cancel.clone()) => outcome,
    };
    let meta = match head {
        Ok(meta) => meta,
        Err(StorageError::NotFound { .. }) => return Ok(None),
        Err(StorageError::Cancelled) => return Err(MigrateError::Cancelled),
        Err(error) => return Err(MigrateError::Storage(error)),
    };
    let etag = meta.revision.etag;
    let range = ByteRange::from_start_len(0, LOCK_BODY_CAP + 1).map_err(|error| {
        MigrateError::Precondition(format!("the pool lock read range is unusable: {error}"))
    })?;
    let request = GetRangeRequest::new(key.clone(), range);
    let body = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err(MigrateError::Cancelled),
        outcome = store.get_range(request, cancel.clone()) => outcome,
    };
    let record = match body {
        Ok(outcome) if outcome.data.len() as u64 <= LOCK_BODY_CAP => {
            serde_json::from_slice::<LockRecord>(&outcome.data).ok()
        }
        Ok(_) => None,
        Err(StorageError::NotFound { .. }) => return Ok(None),
        Err(StorageError::Cancelled) => return Err(MigrateError::Cancelled),
        Err(error) => return Err(MigrateError::Storage(error)),
    };
    Ok(Some((record, etag)))
}

/// May this lock record be taken over by a migration at `now`, on this host?
fn takeoverable(record: &LockRecord, now: u64) -> bool {
    // fixed TTL, like the mount lock: an old record cannot make itself eternal
    let stale = record.taken_at > now || now.saturating_sub(record.taken_at) >= LOCK_TTL_SECS;
    let previous_migration = record.mount.starts_with("pool migrate") && record.host == host_name();
    stale || previous_migration
}

fn busy(record: &LockRecord, now: u64) -> String {
    format!(
        "the pool lock {LOCK_KEY} is held by {:?} on host {:?} (taken {} s ago); unmount it, \
         or delete the lock object if that host is gone",
        record.mount,
        record.host,
        now.saturating_sub(record.taken_at)
    )
}

/// Dry-run check: refuse only when a live holder (not a dead migration of this
/// host) owns the lock. Never writes.
pub(super) async fn check(
    store: &Arc<dyn ObjectStore>,
    now_ms: u64,
    cancel: &CancellationToken,
) -> Result<(), MigrateError> {
    let key = lock_key()?;
    match read_existing(store, &key, cancel).await? {
        None => Ok(()),
        Some((Some(record), _)) if takeoverable(&record, now_secs(now_ms)) => Ok(()),
        Some((Some(record), _)) => Err(MigrateError::Locked(busy(&record, now_secs(now_ms)))),
        Some((None, _)) => Err(MigrateError::Locked(format!(
            "{LOCK_KEY} exists in the bucket but does not hold a lock record; delete it if no \
             mount is running"
        ))),
    }
}

/// Take the pool lock for this migration.
///
/// # Errors
///
/// [`MigrateError::Locked`] when a live holder owns it, [`MigrateError::Storage`]
/// when the control member refuses the calls, [`MigrateError::Cancelled`] when
/// the token fired first.
pub(super) async fn acquire(
    store: &Arc<dyn ObjectStore>,
    pool_name: &str,
    now_ms: u64,
    cancel: &CancellationToken,
) -> Result<HeldLock, MigrateError> {
    let key = lock_key()?;
    let now = now_secs(now_ms);
    let record = LockRecord {
        mount: format!("pool migrate {pool_name}"),
        host: host_name(),
        pid: std::process::id(),
        taken_at: now,
        ttl_secs: LOCK_TTL_SECS,
    };
    let body = serde_json::to_vec(&record)
        .map_err(|error| MigrateError::Precondition(format!("cannot encode the lock: {error}")))?;
    let condition = match read_existing(store, &key, cancel).await? {
        None => WriteCondition::CreateNew,
        Some((Some(record), Some(etag))) if takeoverable(&record, now) => {
            WriteCondition::MatchEtag(etag)
        }
        Some((Some(record), None)) if takeoverable(&record, now) => {
            return Err(MigrateError::Locked(format!(
                "{LOCK_KEY} exists without an etag; refusing an unconditional overwrite"
            )));
        }
        Some((Some(record), _)) => return Err(MigrateError::Locked(busy(&record, now))),
        Some((None, _)) => {
            return Err(MigrateError::Locked(format!(
                "{LOCK_KEY} exists in the bucket but does not hold a lock record; delete it if \
                 no mount is running"
            )));
        }
    };
    let request = PutRequest {
        key: key.clone(),
        data: Bytes::from(body),
        condition,
        checksum: None,
        content_type: None,
    };
    let outcome = tokio::select! {
        biased;
        _ = cancel.cancelled() => return Err(MigrateError::Cancelled),
        outcome = store.put(request, cancel.clone()) => outcome,
    };
    match outcome {
        Ok(outcome) => Ok(HeldLock {
            store: Arc::clone(store),
            key,
            etag: outcome.revision.etag,
        }),
        Err(StorageError::PreconditionFailed) | Err(StorageError::ConditionalConflict) => {
            Err(MigrateError::Locked(format!(
                "another process took the pool lock {LOCK_KEY} first"
            )))
        }
        Err(StorageError::Cancelled) => Err(MigrateError::Cancelled),
        Err(error) => Err(MigrateError::Storage(error)),
    }
}
