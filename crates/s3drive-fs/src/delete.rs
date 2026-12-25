//! The delete-pending lifecycle.
//!
//! Windows deletes in two steps: `SetDisposition` marks the file (it keeps
//! its name, keeps serving the handles that already have it open, accepts no
//! new opens), and `Cleanup` on the last handle actually removes it. the
//! index already models both steps (`delete` / `purge`); this module owns
//! the ordering that makes it crash-safe:
//!
//! 1. journal a `delete` operation *before* marking the entry, so a crash
//!    between the two cannot leave a delete-pending entry with no record of
//!    the object that still has to go;
//! 2. mark the entry delete-pending;
//! 3. if no handle is open, finish right away: delete the object under the
//!    base etag, advance the journal, purge the index entry, drop staging.
//!
//! the last close of a delete-pending entry runs step 3, and so does
//! recovery for anything a crash left behind.
//!
//! cancelling a marking (`set_disposition(false)`) has to drop the journal
//! row *before* it unfreezes the entry. the other order would let a crash
//! land between the two, and recovery would then finish a delete the caller
//! took back — which is the one direction this file must never go.

use std::sync::Arc;
use std::time::SystemTime;

use s3drive_core::ObjectKey;
use s3drive_metadata::{JournalOpType, JournalState};
use s3drive_namespace::{EntryId, EntryKind, EntryRecord, EntryState, IndexError};
use s3drive_storage::DeleteRequest;
use uuid::Uuid;

use crate::engine::{Inner, OpenEntry};
use crate::error::{FsError, Result};

/// What [`crate::FileEngine::finish_defer`] ended up doing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeleteOutcome {
    /// The object (when it had one) and the index entry are gone.
    Purged,
    /// The entry is delete-pending and a handle is still open; the last
    /// close purges it, exactly like a finished `remove`.
    Deferred,
}

impl Inner {
    /// Last-close work for one handle set: publish a writer's bytes, or finish
    /// a delete that was waiting for the handles to go away.
    ///
    /// `publish` is the closing handle's last-writer flag. staged bytes are the
    /// writer's, so only the close of the last writer commits them; a read-only
    /// close passes `false` and commits nothing at all. a delete that was
    /// already marked is finished either way -- the handle count is all it was
    /// waiting for.
    pub(crate) async fn finalize(&self, open: &Arc<OpenEntry>, publish: bool) -> Result<()> {
        let Some(entry) = self.entry_opt(open.id).await? else {
            self.cleanup_local(open.id).await;
            return Ok(());
        };
        if entry.kind != EntryKind::File {
            return Ok(());
        }
        if entry.is_delete_pending() {
            return self.finish_pending_delete(open.id).await;
        }
        if !publish {
            return Ok(());
        }
        self.commit_open(open, &entry).await
    }

    /// Publish the staged bytes of an entry whose last writer is closing while
    /// other handles (readers, usually) still hold it. no last-close
    /// bookkeeping: a delete-pending entry still waits for every handle.
    pub(crate) async fn publish_staged(&self, open: &Arc<OpenEntry>) -> Result<()> {
        let Some(entry) = self.entry_opt(open.id).await? else {
            return Ok(());
        };
        if entry.kind != EntryKind::File || entry.is_delete_pending() {
            return Ok(());
        }
        self.commit_open(open, &entry).await
    }

    /// Commit under the entry's state lock, for a caller that already decided
    /// these bytes should land.
    async fn commit_open(&self, open: &Arc<OpenEntry>, entry: &EntryRecord) -> Result<()> {
        let mut state = open.state.lock().await;
        self.commit_locked(entry, &mut state).await.map(|_| ())
    }

    /// Delete a path: mark it, then finish. files go through the journal,
    /// directories are index-only (an empty directory has no object of its
    /// own), and an open handle defers the finish to the last close.
    ///
    /// # Errors
    ///
    /// [`FsError::Index`] for a missing entry, a non-empty directory or a
    /// second delete; [`FsError::Conflict`] when the object moved.
    pub(crate) async fn delete_entry(&self, entry: EntryRecord) -> Result<()> {
        let id = entry.id;
        self.mark_delete(entry).await?;
        self.finish_defer(id).await?;
        Ok(())
    }

    /// Phase one of a windows delete: journal the operation, then freeze the
    /// entry. nothing is sent to the bucket here.
    ///
    /// # Errors
    ///
    /// [`FsError::Index`] for a missing entry, the root, a non-empty
    /// directory, or an entry that is already delete-pending.
    pub(crate) async fn mark_delete(&self, entry: EntryRecord) -> Result<EntryRecord> {
        let mut index = self.index.lock().await;
        let stored = index.get(entry.id)?;
        if stored.state != EntryState::Active {
            // said before the journal row is opened: a refused marking must
            // not leave a delete operation behind for recovery to find.
            return Err(FsError::Index(IndexError::InvalidState {
                id: stored.id,
                state: stored.state,
                expected: "an active entry".to_owned(),
            }));
        }
        let now = SystemTime::now();
        if stored.kind == EntryKind::File {
            index.begin_journal(
                stored.id,
                JournalOpType::Delete,
                stored.revision.clone(),
                None,
                now,
            )?;
        }
        Ok(index.delete(stored.id, now)?)
    }

    /// Phase two: purge the entry and its object, unless a handle still has
    /// it open — then the last close does it. idempotent: finishing a delete
    /// that is already done reports [`DeleteOutcome::Purged`].
    ///
    /// # Errors
    ///
    /// [`FsError::Index`] for an entry that is not delete-pending,
    /// [`FsError::Conflict`] when the object moved under the base revision.
    pub(crate) async fn finish_defer(&self, entry: EntryId) -> Result<DeleteOutcome> {
        let Some(record) = self.entry_opt(entry).await? else {
            self.cleanup_local(entry).await;
            return Ok(DeleteOutcome::Purged);
        };
        if !record.is_delete_pending() {
            return Err(FsError::Index(IndexError::InvalidState {
                id: entry,
                state: record.state,
                expected: "a delete-pending entry".to_owned(),
            }));
        }
        if record.kind == EntryKind::Directory {
            {
                let mut index = self.index.lock().await;
                index.purge(entry)?;
            }
            self.mirror_forget(entry).await;
            return Ok(DeleteOutcome::Purged);
        }
        let open_handles = {
            let map = self.entries.lock().await;
            map.get(&entry).map_or(0, |open| open.handle_count())
        };
        if open_handles > 0 {
            return Ok(DeleteOutcome::Deferred);
        }
        self.finish_pending_delete(entry).await?;
        Ok(DeleteOutcome::Purged)
    }

    /// Take a delete marking back: the entry is active again and its name is
    /// usable. the journal row the marking opened is dropped first (see the
    /// module docs for why that order is the safe one).
    ///
    /// # Errors
    ///
    /// [`FsError::Index`] when the entry is not delete-pending,
    /// [`FsError::Metadata`] when the delete operation already reached the
    /// bucket and cannot be forgotten any more.
    pub(crate) async fn cancel_delete(&self, entry: EntryId) -> Result<EntryRecord> {
        let mut index = self.index.lock().await;
        if let Some(operation) = index
            .list_pending_journal()?
            .into_iter()
            .rfind(|operation| {
                operation.entry_id == entry && operation.op_type == JournalOpType::Delete
            })
        {
            index.discard_journal(operation.id)?;
        }
        Ok(index.cancel_delete(entry, SystemTime::now())?)
    }

    /// Finish a delete that was waiting for handles to close.
    pub(crate) async fn finish_pending_delete(&self, entry: EntryId) -> Result<()> {
        let operation = {
            let index = self.index.lock().await;
            index
                .list_pending_journal()?
                .into_iter()
                .rfind(|operation| {
                    operation.entry_id == entry && operation.op_type == JournalOpType::Delete
                })
        };
        match operation {
            Some(operation) => {
                self.run_delete(operation.id, entry, operation.base_revision)
                    .await
            }
            None => {
                // delete-pending with no journal row: the marking survived
                // but the object was already removed. purge, do not guess.
                let mut index = self.index.lock().await;
                if index
                    .get_entry(entry)?
                    .is_some_and(|stored| stored.is_delete_pending())
                {
                    index.purge(entry)?;
                }
                drop(index);
                self.mirror_forget(entry).await;
                self.cleanup_local(entry).await;
                Ok(())
            }
        }
    }

    /// The remote half of a delete: object first, then journal, then purge.
    pub(crate) async fn run_delete(
        &self,
        operation: Uuid,
        entry: EntryId,
        base: s3drive_namespace::Revision,
    ) -> Result<()> {
        let Some(record) = self.entry_opt(entry).await? else {
            self.cleanup_local(entry).await;
            return Ok(());
        };
        self.advance_journal(operation, JournalState::Uploading)
            .await?;
        if base.etag.is_some() {
            let condition = self.delete_condition(&base)?;
            let key = ObjectKey::new(record.object_key.clone())?;
            let request = DeleteRequest { key, condition };
            match self
                .bounded("delete", |cancel| self.store.delete(request, cancel))
                .await
            {
                Ok(()) => {}
                Err(FsError::Storage(error)) => self.classify_delete(entry, &base, error)?,
                Err(other) => return Err(other),
            }
        }
        self.advance_journal(operation, JournalState::Committed)
            .await?;
        self.advance_journal(operation, JournalState::Cleaned)
            .await?;
        self.purge_deleted(entry).await
    }

    /// Forget an entry the bucket no longer holds: drop the index row while it
    /// is still delete-pending, then every local trace of it. the delete path
    /// and recovery both end here.
    pub(crate) async fn purge_deleted(&self, entry: EntryId) -> Result<()> {
        {
            let mut index = self.index.lock().await;
            if index
                .get_entry(entry)?
                .is_some_and(|stored| stored.is_delete_pending())
            {
                index.purge(entry)?;
            }
        }
        self.mirror_forget(entry).await;
        self.cleanup_local(entry).await;
        Ok(())
    }
}
