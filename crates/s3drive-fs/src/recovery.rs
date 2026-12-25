//! The startup scan: whatever the journal still has open gets finished.
//!
//! the hard case is a put that reached `uploading` and then the process
//! died. `complete` may already have landed (the object carries our bytes
//! and a new etag) or it may not (the object still sits at the base
//! revision). the journal cannot tell those apart, and guessing is how you
//! either lose a user's write or commit somebody else's content as ours.
//! so recovery asks the bucket: same revision as the base means the upload
//! never landed and we redo it; a different revision means we compare the
//! remote bytes against the content we can still assemble locally -- equal
//! means our upload landed (commit it with the remote revision), different
//! means somebody else wrote and the operation stays open as a conflict the
//! user has to resolve.
//!
//! a redo is where the journal's multipart record pays off: the operation
//! remembers its upload id and the parts the provider accepted, so the retry
//! sends only the parts that are missing instead of the whole object. An
//! upload the provider no longer knows (expired, aborted) is started over, and
//! the staged bytes are the copy that makes that possible.
//!
//! an operation whose staging bytes are gone rolls back instead: the journal
//! is advanced to `committed` with the entry's *unchanged* revision, which
//! closes it without inventing content. that is the safe direction -- the
//! remote object and the index keep agreeing, and the lost bytes were bytes
//! nobody was told were durable.
//!
//! a `committed` operation needs neither: `commit_file` landed the entry's new
//! revision in the same transaction, so only the staging release and the last
//! journal step are left. recovery finishes those and leaves the entry exactly
//! as the commit wrote it.
//!
//! deletes run before puts (a delete decides the entry's fate), and the scan
//! ends by purging delete-pending entries whose journal is already finished,
//! which is the crash-after-cleanup case.

use std::time::SystemTime;

use s3drive_core::{ByteRange, ObjectKey};
use s3drive_metadata::{JournalOpType, JournalOperation, JournalState};
use s3drive_namespace::{EntryId, EntryKind, EntryRecord, Revision};
use s3drive_storage::{GetRangeRequest, HeadRequest, StorageError};

use crate::engine::{FileEngine, Inner};
use crate::error::{FsError, Result};
use crate::staging::Staging;

/// One entry recovery could not finish and would not guess about.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecoveryFailure {
    /// The entry involved.
    pub entry: EntryId,
    /// Why it was left alone.
    pub reason: String,
}

/// What a recovery pass did. empty vectors mean a clean journal.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RecoveryReport {
    /// Journal operations the scan looked at.
    pub examined: usize,
    /// Puts that were uploaded (or found already uploaded) and committed.
    pub resumed: Vec<EntryId>,
    /// Puts whose staged bytes were gone and whose journal was closed
    /// without touching content.
    pub rolled_back: Vec<EntryId>,
    /// Entries whose remote object moved and whose local bytes were kept.
    pub conflicts: Vec<EntryId>,
    /// Entries left alone because a pending delete owns them.
    pub deferred: Vec<EntryId>,
    /// Delete-pending entries purged because their journal was already done.
    pub purged: Vec<EntryId>,
    /// Operations the bucket had already accepted: only the local cleanup was
    /// missing, so there was nothing to resume and nothing to roll back.
    pub cleaned: Vec<EntryId>,
    /// Operations that failed for another reason.
    pub failed: Vec<RecoveryFailure>,
}

impl RecoveryReport {
    /// True when nothing needed doing.
    #[must_use]
    pub fn is_clean(&self) -> bool {
        self.resumed.is_empty()
            && self.rolled_back.is_empty()
            && self.conflicts.is_empty()
            && self.deferred.is_empty()
            && self.purged.is_empty()
            && self.cleaned.is_empty()
            && self.failed.is_empty()
    }
}

impl FileEngine {
    /// Scan the journal and finish whatever a crash left open. idempotent:
    /// running it twice leaves the second run with nothing to do.
    ///
    /// # Errors
    ///
    /// only when the journal itself cannot be read. per-entry failures are
    /// collected into the report instead of aborting the scan -- one bad
    /// entry must not keep the volume from mounting.
    pub async fn recover(&self) -> Result<RecoveryReport> {
        let report = match self.inner.recover().await {
            Ok(report) => report,
            Err(error) => {
                crate::observe::error(&error);
                return Err(error);
            }
        };
        crate::observe::recovery(&report);
        Ok(report)
    }
}

impl Inner {
    pub(crate) async fn recover(&self) -> Result<RecoveryReport> {
        let operations = {
            let index = self.index.lock().await;
            index.list_pending_journal()?
        };
        let mut report = RecoveryReport {
            examined: operations.len(),
            ..RecoveryReport::default()
        };

        for operation in operations
            .iter()
            .filter(|operation| operation.op_type == JournalOpType::Delete)
        {
            match self.recover_delete(operation).await {
                Ok(()) => report.purged.push(operation.entry_id),
                Err(FsError::Conflict { entry, .. }) => report.conflicts.push(entry),
                Err(error) => report.failed.push(RecoveryFailure {
                    entry: operation.entry_id,
                    reason: error.to_string(),
                }),
            }
        }
        for operation in operations
            .iter()
            .filter(|operation| operation.op_type == JournalOpType::Put)
        {
            match self.recover_put(operation).await {
                Ok(Recovered::Resumed) => report.resumed.push(operation.entry_id),
                Ok(Recovered::RolledBack) => report.rolled_back.push(operation.entry_id),
                Ok(Recovered::Cleaned) => report.cleaned.push(operation.entry_id),
                Ok(Recovered::Deferred) => report.deferred.push(operation.entry_id),
                Ok(Recovered::Nothing) => {}
                Err(FsError::Conflict { entry, .. }) => report.conflicts.push(entry),
                Err(error) => report.failed.push(RecoveryFailure {
                    entry: operation.entry_id,
                    reason: error.to_string(),
                }),
            }
        }

        for entry in self.collect_delete_pending().await? {
            if operations
                .iter()
                .any(|operation| operation.entry_id == entry)
            {
                continue;
            }
            match self.finish_pending_delete(entry).await {
                Ok(()) => report.purged.push(entry),
                Err(FsError::Conflict { entry, .. }) => report.conflicts.push(entry),
                Err(error) => report.failed.push(RecoveryFailure {
                    entry,
                    reason: error.to_string(),
                }),
            }
        }
        Ok(report)
    }

    async fn recover_delete(&self, operation: &JournalOperation) -> Result<()> {
        if operation.state == JournalState::Committed {
            // the bucket already let the object go: only the index entry and
            // the journal row outlived it, and walking the row back to
            // `uploading` is not a transition the journal allows.
            self.advance_journal(operation.id, JournalState::Cleaned)
                .await?;
            return self.purge_deleted(operation.entry_id).await;
        }
        self.run_delete(
            operation.id,
            operation.entry_id,
            operation.base_revision.clone(),
        )
        .await
    }

    async fn recover_put(&self, operation: &JournalOperation) -> Result<Recovered> {
        if operation.state == JournalState::Committed {
            // commit_file landed the entry's size and revision before the
            // crash, so the bucket owns the bytes: release the local copy and
            // close the operation. nothing here is a decision to guess at.
            self.cleanup_local(operation.entry_id).await;
            self.advance_journal(operation.id, JournalState::Cleaned)
                .await?;
            return Ok(Recovered::Cleaned);
        }
        let Some(entry) = self.entry_opt(operation.entry_id).await? else {
            self.cleanup_local(operation.entry_id).await;
            return Ok(Recovered::Nothing);
        };
        if entry.kind != EntryKind::File {
            return Ok(Recovered::Nothing);
        }
        if entry.is_delete_pending() {
            // the delete path owns the entry and will purge it; a commit here
            // would be rejected anyway.
            return Ok(Recovered::Deferred);
        }
        let Some(path) = operation.staging_path.clone() else {
            return self.roll_back(operation, &entry).await;
        };
        let row = {
            let index = self.index.lock().await;
            index.get_staging(&path)?
        };
        let Some(row) = row else {
            return self.roll_back(operation, &entry).await;
        };
        if row.dirty_ranges.is_empty() && row.size == entry.size {
            return self.roll_back(operation, &entry).await;
        }
        if tokio::fs::metadata(&path).await.is_err() {
            return self.roll_back(operation, &entry).await;
        }
        let mut staging = Staging::adopt(path, row.size, row.dirty_ranges).await?;

        if operation.state == JournalState::Uploading
            && self
                .remote_moved_since(&entry, &operation.base_revision)
                .await?
        {
            // the upload may have landed. only bytes can settle it.
            if self.remote_matches(&entry, &mut staging).await? {
                let head = self
                    .store
                    .head(
                        HeadRequest::new(ObjectKey::new(entry.object_key.clone())?),
                        self.cancel.clone(),
                    )
                    .await?;
                {
                    let mut index = self.index.lock().await;
                    index.commit_file(
                        operation.id,
                        staging.size,
                        crate::metadata::entry_revision(&head.revision),
                        SystemTime::now(),
                    )?;
                }
                self.advance_journal(operation.id, JournalState::Cleaned)
                    .await?;
                self.cleanup_local(entry.id).await;
                return Ok(Recovered::Resumed);
            }
            // the object holds bytes that are not ours, so the operation's
            // base revision is superseded. the same policy the commit path
            // uses applies here: preserve first, then decide or park
            let settled = self
                .settle_commit_conflict(&entry, &mut staging, &operation.base_revision)
                .await?;
            drop(staging);
            self.cleanup_local(entry.id).await;
            return Ok(match settled {
                crate::conflict::Settled::Committed(_) => Recovered::Resumed,
                crate::conflict::Settled::Adopted(_) => Recovered::Cleaned,
            });
        }

        self.advance_journal(operation.id, JournalState::Uploading)
            .await?;
        let revision = match self
            .upload_content(
                &entry,
                &mut staging,
                &operation.base_revision,
                operation.id,
                &operation.multipart,
            )
            .await
        {
            Ok(revision) => revision,
            Err(FsError::Storage(error)) => {
                return Err(crate::error::classify_commit(
                    entry.id,
                    operation.base_revision.clone(),
                    error,
                ));
            }
            Err(other) => return Err(other),
        };
        {
            let mut index = self.index.lock().await;
            index.commit_file(
                operation.id,
                staging.size,
                crate::metadata::entry_revision(&revision),
                SystemTime::now(),
            )?;
        }
        self.advance_journal(operation.id, JournalState::Cleaned)
            .await?;
        self.cleanup_local(entry.id).await;
        Ok(Recovered::Resumed)
    }

    /// Close an operation whose bytes are gone without touching content.
    async fn roll_back(
        &self,
        operation: &JournalOperation,
        entry: &EntryRecord,
    ) -> Result<Recovered> {
        self.advance_journal(operation.id, JournalState::Uploading)
            .await?;
        {
            let mut index = self.index.lock().await;
            index.commit_file(
                operation.id,
                entry.size,
                entry.revision.clone(),
                SystemTime::now(),
            )?;
        }
        self.advance_journal(operation.id, JournalState::Cleaned)
            .await?;
        self.cleanup_local(entry.id).await;
        Ok(Recovered::RolledBack)
    }

    /// Whether the bucket no longer holds the revision the operation started
    /// from. a missing object counts as moved only when the operation had a
    /// base to move from -- for a first upload the object legitimately does
    /// not exist yet, and that means "nothing landed", not "somebody moved it".
    async fn remote_moved_since(&self, entry: &EntryRecord, base: &Revision) -> Result<bool> {
        let key = ObjectKey::new(entry.object_key.clone())?;
        let base_etag = crate::metadata::storage_revision(base)?
            .etag
            .map(|etag| etag.as_str().trim().trim_matches('"').to_owned());
        match self
            .store
            .head(HeadRequest::new(key), self.cancel.clone())
            .await
        {
            Ok(metadata) => {
                let current = metadata
                    .revision
                    .etag
                    .as_ref()
                    .map(|etag| etag.as_str().trim().trim_matches('"').to_owned());
                Ok(base_etag != current)
            }
            Err(StorageError::NotFound { .. }) => Ok(base_etag.is_some()),
            Err(error) => Err(FsError::Storage(error)),
        }
    }

    /// Byte-for-byte comparison of the remote object with the content we can
    /// still assemble locally. bounded memory: one part at a time. a missing
    /// object cannot match what we hold.
    async fn remote_matches(&self, entry: &EntryRecord, staging: &mut Staging) -> Result<bool> {
        let key = ObjectKey::new(entry.object_key.clone())?;
        let size = staging.size;
        let metadata = match self
            .store
            .head(HeadRequest::new(key.clone()), self.cancel.clone())
            .await
        {
            Ok(metadata) => metadata,
            Err(StorageError::NotFound { .. }) => return Ok(false),
            Err(error) => return Err(FsError::Storage(error)),
        };
        if metadata.size != size {
            return Ok(false);
        }
        let mut offset = 0u64;
        while offset < size {
            let len = (size - offset).min(self.config.part_size);
            let chunk_len = usize::try_from(len)
                .map_err(|_| FsError::InvalidConfig("part does not fit usize".to_owned()))?;
            let range = ByteRange::from_start_len(offset, len)?;
            let remote = self
                .store
                .get_range(
                    GetRangeRequest::new(key.clone(), range),
                    self.cancel.clone(),
                )
                .await?;
            if remote.data.len() != chunk_len {
                return Ok(false);
            }
            let local = self
                .read_range(entry, Some(&mut *staging), offset, chunk_len)
                .await?;
            if local != remote.data {
                return Ok(false);
            }
            offset += len;
        }
        Ok(true)
    }

    /// Every delete-pending entry in the tree, root down.
    ///
    /// breadth-first so a directory that is itself delete-pending is seen
    /// before anything under it (it cannot have children, but the order keeps
    /// the purge list parent-first anyway). the whole walk runs under one
    /// index lock: it is a handful of b-tree reads, not a network call.
    async fn collect_delete_pending(&self) -> Result<Vec<EntryId>> {
        let index = self.index.lock().await;
        let mut queue = vec![index.root_id()];
        let mut found = Vec::new();
        while let Some(parent) = queue.pop() {
            let children = index.list_children(parent)?;
            for child in children {
                if child.is_delete_pending() {
                    found.push(child.id);
                    // a delete-pending directory's children (if any survived
                    // a bug) still need finding, so keep descending.
                }
                if child.kind == EntryKind::Directory {
                    queue.push(child.id);
                }
            }
        }
        Ok(found)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Recovered {
    /// Uploaded and committed.
    Resumed,
    /// Journal closed with the entry unchanged.
    RolledBack,
    /// Already committed: the local cleanup was all that was left.
    Cleaned,
    /// Left for the delete path.
    Deferred,
    /// Nothing to do (entry gone).
    Nothing,
}
