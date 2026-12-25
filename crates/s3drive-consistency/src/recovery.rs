//! Recovery: one pass over the journal, leaving a crashed writer's mess
//! settled.
//!
//! The journal is the source of truth for "what remote work was promised".
//! Anything not `cleaned` is a promise that may or may not have been kept,
//! and a crash means nobody knows which. So the pass asks the bucket when it
//! can (an interrupted multipart upload is visible through `list_uploads`)
//! and settles everything else by policy:
//!
//! - `pending` — nothing was ever uploaded, so there is nothing to save.
//!   abandoned.
//! - `staged` / `uploading` — local bytes may still owe the bucket. dirty
//!   bytes are resumed (and pinned, so eviction cannot eat them before the
//!   caller retries), everything else is discarded. `uploading` first gets the
//!   bucket asked: an object that no longer matches the operation's base
//!   revision means the upload may have landed, and dropping the local copy
//!   then would hide a landed write, so a discarding policy is refused there
//!   instead of applied.
//! - `uploading` also gets the bucket half: abandoned multipart uploads for
//!   that key past the grace are aborted; fresh or undated ones are left.
//! - `committed` — the bucket has the bytes, only the local cleanup died.
//!   release the staging file and close the operation.
//!
//! freshness is [`RecoveryPolicy::min_age`]: only operations untouched for
//! that long are considered. that is what keeps a pass from yanking an
//! upload a live writer is still holding.

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use s3drive_core::ObjectKey;
use s3drive_metadata::{JournalOperation, JournalState, JournalStore, MetadataDb, StagingStore};
use s3drive_namespace::EntryId;
use s3drive_storage::{
    AbortMultipartRequest, HeadRequest, ListUploadsRequest, ObjectStore, StorageError,
};
use s3drive_utils::time::parse_rfc3339;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::error::{ConsistencyError, Result};

/// What a pass does with staged bytes it finds after a crash.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StagedPolicy {
    /// Keep the bytes and hand the operation back for another upload. The
    /// bytes are pinned first, so they are still there when the caller
    /// retries.
    Resume,
    /// Give up on the write: the staged bytes are deleted and the journal
    /// operation abandoned. For callers that would rather lose the edit
    /// than resurrect it after a reboot.
    ///
    /// Only sound where the bytes never left the machine. Recovery refuses it
    /// for an `uploading` operation whose object may have landed (the base
    /// revision no longer matches the bucket) — there the local copy is the
    /// last thing that knows about the write, and
    /// [`ConsistencyError::DiscardForbidden`](crate::ConsistencyError::DiscardForbidden)
    /// sends the caller back with [`StagedPolicy::Resume`].
    Discard,
}

/// Tuning for one recovery pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecoveryPolicy {
    /// Only operations untouched for at least this long are considered.
    pub min_age: Duration,
    /// Resumed or discarded staged bytes.
    pub staged: StagedPolicy,
    /// Multipart uploads at least this old are aborted when nothing else
    /// owns them.
    pub upload_grace: Duration,
}

impl Default for RecoveryPolicy {
    fn default() -> Self {
        Self {
            // an upload younger than a minute is far more likely to be a
            // live write with a slow part than a corpse
            min_age: Duration::from_secs(60),
            staged: StagedPolicy::Resume,
            upload_grace: Duration::from_secs(24 * 60 * 60),
        }
    }
}

/// What the pass did with one thing it found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecoveryAction {
    /// A `pending` operation that never had bytes on disk. Closed.
    AbandonedPending {
        /// Operation id.
        op: Uuid,
        /// Entry the operation belonged to.
        entry: EntryId,
    },
    /// Dirty staged bytes survived the crash. Pinned; upload them again and
    /// the operation finishes through the normal commit path.
    ResumedUpload {
        /// Operation id.
        op: Uuid,
        /// Entry to write.
        entry: EntryId,
        /// Object key the operation was uploading to.
        object_key: String,
        /// Staged bytes to upload.
        staging_path: PathBuf,
    },
    /// A staged or in-flight operation whose local bytes were dropped.
    DiscardedStaged {
        /// Operation id.
        op: Uuid,
        /// Entry the operation belonged to.
        entry: EntryId,
        /// Staging path recorded on the operation, if any.
        staging_path: Option<PathBuf>,
        /// True when a file was actually deleted.
        bytes_removed: bool,
    },
    /// A committed operation that never reached cleanup. Now `cleaned`.
    CleanedCommitted {
        /// Operation id.
        op: Uuid,
        /// Entry that was written.
        entry: EntryId,
        /// Staging path recorded on the operation, if any.
        staging_path: Option<PathBuf>,
        /// True when a file was actually deleted.
        bytes_removed: bool,
    },
    /// A multipart upload for this operation was old enough and got aborted.
    AbortedStaleUpload {
        /// Operation id.
        op: Uuid,
        /// Key the upload belonged to.
        object_key: String,
        /// Provider upload id.
        upload_id: String,
    },
    /// A multipart upload still inside its grace. Left alone; a later pass
    /// picks it up.
    RetainedFreshUpload {
        /// Operation id.
        op: Uuid,
        /// Key the upload belonged to.
        object_key: String,
        /// Provider upload id.
        upload_id: String,
    },
    /// A multipart upload whose timestamp the provider did not give in a
    /// form we can read. Left alone: an upload we cannot date is not an
    /// upload we get to abort.
    RetainedUndatedUpload {
        /// Operation id.
        op: Uuid,
        /// Key the upload belonged to.
        object_key: String,
        /// Provider upload id.
        upload_id: String,
    },
}

/// Everything one pass did, in the order it did it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RecoveryReport {
    actions: Vec<RecoveryAction>,
}

impl RecoveryReport {
    /// Every action taken, oldest first. Recovery walks operations oldest
    /// first, so this order is stable across runs.
    #[must_use]
    pub fn actions(&self) -> &[RecoveryAction] {
        &self.actions
    }

    /// True when the journal had nothing unfinished.
    #[must_use]
    pub fn is_clean(&self) -> bool {
        self.actions.is_empty()
    }

    /// Number of actions.
    #[must_use]
    pub fn len(&self) -> usize {
        self.actions.len()
    }

    /// True when nothing happened.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.actions.is_empty()
    }
}

/// The recovery pass.
///
/// Cheap and stateless apart from its policy: construct one, call
/// [`RecoveryManager::recover`] whenever the caller wants a sweep. No timer,
/// no thread, no interval.
#[derive(Clone, Debug)]
pub struct RecoveryManager {
    policy: RecoveryPolicy,
}

impl RecoveryManager {
    /// Build a manager for the given policy.
    #[must_use]
    pub fn new(policy: RecoveryPolicy) -> Self {
        Self { policy }
    }

    /// The policy this manager applies.
    #[must_use]
    pub fn policy(&self) -> &RecoveryPolicy {
        &self.policy
    }

    /// Walk every unfinished journal operation and settle it.
    ///
    /// `store` is optional on purpose: recovery after a network drop has to
    /// work offline too, and everything except aborting abandoned multipart
    /// uploads is local work. With `none`, the journal and staging registry
    /// are settled and remote uploads are left for a pass that has a bucket.
    ///
    /// # Errors
    ///
    /// metadata failures, bucket failures, and cancellation. Each settled
    /// operation is atomic on its own (a journal write or a file delete), so
    /// a pass that dies halfway leaves a strictly smaller mess for the next
    /// one — never a half-settled operation.
    pub async fn recover(
        &self,
        db: &mut MetadataDb,
        store: Option<&dyn ObjectStore>,
        now: SystemTime,
        cancel: &CancellationToken,
    ) -> Result<RecoveryReport> {
        let result = self.pass(db, store, now, cancel).await;
        crate::observe::recovery(&result);
        result
    }

    /// The pass itself. Broken out so [`RecoveryManager::recover`] can report
    /// what it did (or that it failed) on every exit path without threading a
    /// counter through the body.
    async fn pass(
        &self,
        db: &mut MetadataDb,
        store: Option<&dyn ObjectStore>,
        now: SystemTime,
        cancel: &CancellationToken,
    ) -> Result<RecoveryReport> {
        let stale_before = now
            .checked_sub(self.policy.min_age)
            .unwrap_or(SystemTime::UNIX_EPOCH);
        let unfinished = db.recover_journal(now, stale_before)?;
        let mut actions = Vec::with_capacity(unfinished.len());
        for op in unfinished {
            if cancel.is_cancelled() {
                return Err(ConsistencyError::Cancelled);
            }
            match op.state {
                JournalState::Committed => {
                    let action = self.settle_committed(db, &op, now).await?;
                    actions.push(action);
                }
                JournalState::Uploading => {
                    if self.policy.staged == StagedPolicy::Discard
                        && self.upload_may_have_landed(store, &op, cancel).await?
                    {
                        // the local copy may be the only thing that still
                        // knows about a landed write. refusing is the one
                        // answer that cannot make the bucket and the index
                        // disagree.
                        return Err(ConsistencyError::DiscardForbidden {
                            id: op.id,
                            state: op.state,
                        });
                    }
                    if let Some(store) = store {
                        self.settle_remote_uploads(store, &op, now, cancel, &mut actions)
                            .await?;
                    }
                    let action = self.settle_local(db, &op, now).await?;
                    actions.push(action);
                }
                JournalState::Pending | JournalState::Staged => {
                    let action = self.settle_local(db, &op, now).await?;
                    actions.push(action);
                }
                // recover_journal never hands these back, and silently
                // treating one as settled would hide a state machine bug
                JournalState::Cleaned => {
                    return Err(ConsistencyError::UnexpectedState {
                        id: op.id,
                        state: op.state,
                    });
                }
            }
        }
        Ok(RecoveryReport { actions })
    }

    /// Whether the bucket may already hold this operation's upload. the base
    /// revision is the only thing that can tell us: an object that still
    /// matches it did not move, so nothing of ours landed. an object that moved
    /// took our bytes with it (or somebody else's -- either way, guessing
    /// "abandoned" is wrong). without a store we cannot tell at all, and
    /// "cannot tell" counts as yes.
    async fn upload_may_have_landed(
        &self,
        store: Option<&dyn ObjectStore>,
        op: &JournalOperation,
        cancel: &CancellationToken,
    ) -> Result<bool> {
        let Some(store) = store else {
            return Ok(true);
        };
        let key = ObjectKey::new(op.object_key.clone())?;
        let base = op.base_revision.etag.as_deref().map(etag_text);
        match store.head(HeadRequest::new(key), cancel.clone()).await {
            Ok(metadata) => {
                let current = metadata
                    .revision
                    .etag
                    .as_ref()
                    .map(|etag| etag_text(etag.as_str()));
                Ok(base != current)
            }
            // a first upload has no base to have moved from, so a missing
            // object means "nothing landed"; otherwise it was deleted under us
            Err(StorageError::NotFound { .. }) => Ok(base.is_some()),
            Err(error) => Err(error.into()),
        }
    }

    /// Local half: what happens to the bytes on this disk.
    async fn settle_local(
        &self,
        db: &mut MetadataDb,
        op: &JournalOperation,
        now: SystemTime,
    ) -> Result<RecoveryAction> {
        let entry = op.entry_id;
        let Some(path) = op.staging_path.clone() else {
            // no staging path: nothing was ever handed to the cache, so
            // there is no local truth to lose. close it.
            db.abandon_journal(op.id, now)?;
            return Ok(match op.state {
                JournalState::Pending => RecoveryAction::AbandonedPending { op: op.id, entry },
                _ => RecoveryAction::DiscardedStaged {
                    op: op.id,
                    entry,
                    staging_path: None,
                    bytes_removed: false,
                },
            });
        };

        let row = db.get_staging(&path)?;
        let on_disk = exists(&path).await;
        let discarded = |bytes_removed: bool| RecoveryAction::DiscardedStaged {
            op: op.id,
            entry,
            staging_path: Some(path.clone()),
            bytes_removed,
        };

        if !on_disk {
            // the registry row outlived its file: forget the row, close the
            // op, nothing to preserve (there are no bytes anywhere)
            if row.is_some() {
                db.remove_staging(&path)?;
            }
            db.abandon_journal(op.id, now)?;
            return Ok(discarded(false));
        }

        // unregistered bytes count as owed: we cannot prove they were
        // uploaded, and guessing "probably fine" is how edits disappear
        let owed = row.as_ref().is_none_or(|r| r.dirty);
        if owed && self.policy.staged == StagedPolicy::Resume {
            if row.as_ref().is_some_and(|r| !r.pinned) {
                db.pin_staging(&path, now)?;
            }
            return Ok(RecoveryAction::ResumedUpload {
                op: op.id,
                entry,
                object_key: op.object_key.clone(),
                staging_path: path,
            });
        }

        // discarding: drop the flags first so nothing claims these bytes are
        // still owed, then the bytes, then the row, then the operation
        if let Some(r) = &row {
            if r.dirty {
                db.mark_staging_clean(&path, now)?;
            }
            if r.pinned {
                db.unpin_staging(&path, now)?;
            }
        }
        let bytes_removed = remove_file(&path).await?;
        if row.is_some() && (bytes_removed || !exists(&path).await) {
            db.remove_staging(&path)?;
        }
        db.abandon_journal(op.id, now)?;
        Ok(discarded(bytes_removed))
    }

    /// Committed-but-uncleaned: the bucket already has the bytes, so the
    /// local copy is cache. Release it and close the operation.
    async fn settle_committed(
        &self,
        db: &mut MetadataDb,
        op: &JournalOperation,
        now: SystemTime,
    ) -> Result<RecoveryAction> {
        let mut bytes_removed = false;
        if let Some(path) = op.staging_path.clone() {
            let row = db.get_staging(&path)?;
            if let Some(r) = &row {
                if r.dirty {
                    db.mark_staging_clean(&path, now)?;
                }
                if r.pinned {
                    db.unpin_staging(&path, now)?;
                }
            }
            bytes_removed = remove_file(&path).await?;
            if row.is_some() && (bytes_removed || !exists(&path).await) {
                db.remove_staging(&path)?;
            }
        }
        db.transition_journal(op.id, JournalState::Cleaned, now)?;
        Ok(RecoveryAction::CleanedCommitted {
            op: op.id,
            entry: op.entry_id,
            staging_path: op.staging_path.clone(),
            bytes_removed,
        })
    }

    /// Bucket half: abandoned multipart uploads for an interrupted put.
    async fn settle_remote_uploads(
        &self,
        store: &dyn ObjectStore,
        op: &JournalOperation,
        now: SystemTime,
        cancel: &CancellationToken,
        actions: &mut Vec<RecoveryAction>,
    ) -> Result<()> {
        let mut previous: Option<(Option<String>, Option<String>)> = None;
        loop {
            let mut request = ListUploadsRequest::new();
            request.prefix = Some(op.object_key.clone());
            if let Some((key_marker, upload_marker)) = &previous {
                request.key_marker = key_marker.clone();
                request.upload_id_marker = upload_marker.clone();
            }
            let page = store.list_uploads(request, cancel.clone()).await?;
            for upload in &page.uploads {
                if upload.key.as_str() != op.object_key {
                    // prefix listings can be wider than the exact key
                    continue;
                }
                let object_key = upload.key.as_str().to_owned();
                let upload_id = upload.upload_id.as_str().to_owned();
                let age = upload
                    .initiated
                    .as_deref()
                    .and_then(parse_rfc3339)
                    .and_then(|initiated| now.duration_since(initiated).ok());
                match age {
                    None => actions.push(RecoveryAction::RetainedUndatedUpload {
                        op: op.id,
                        object_key,
                        upload_id,
                    }),
                    Some(age) if age < self.policy.upload_grace => {
                        actions.push(RecoveryAction::RetainedFreshUpload {
                            op: op.id,
                            object_key,
                            upload_id,
                        });
                    }
                    Some(_) => {
                        let request = AbortMultipartRequest {
                            key: upload.key.clone(),
                            upload_id: upload.upload_id.clone(),
                        };
                        match store.abort_multipart(request, cancel.clone()).await {
                            Ok(()) | Err(StorageError::NoSuchUpload(_)) => {
                                // already gone is as good as aborted
                                actions.push(RecoveryAction::AbortedStaleUpload {
                                    op: op.id,
                                    object_key,
                                    upload_id,
                                });
                            }
                            Err(error) => return Err(error.into()),
                        }
                    }
                }
            }
            if !page.is_truncated {
                break;
            }
            let next = (
                page.next_key_marker.clone(),
                page.next_upload_id_marker.clone(),
            );
            // a provider that truncates without moving the markers would
            // loop forever; one repeated page means we've seen it all
            if next.0.is_none() && next.1.is_none() {
                break;
            }
            if previous.as_ref() == Some(&next) {
                break;
            }
            previous = Some(next);
        }
        Ok(())
    }
}

async fn exists(path: &Path) -> bool {
    tokio::fs::metadata(path).await.is_ok()
}

/// Provider etags arrive quoted; the index keeps them bare. compare the bare
/// form so a journal's base revision and a head answer can meet.
fn etag_text(raw: &str) -> &str {
    raw.trim().trim_matches('"')
}

/// Delete a file, reporting whether it was there. A missing file is not a
/// failure: recovery runs repeatedly and "already gone" is the goal state.
/// A locked file is a failure — swallowing it would leave a registry row
/// pointing at bytes nobody will look at again.
async fn remove_file(path: &Path) -> Result<bool> {
    match tokio::fs::remove_file(path).await {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(source) => Err(ConsistencyError::Cleanup {
            path: path.to_path_buf(),
            source,
        }),
    }
}
