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

use std::sync::Arc;
use std::time::SystemTime;

use s3drive_core::ObjectKey;
use s3drive_metadata::{JournalOpType, JournalState};
use s3drive_namespace::{EntryId, EntryKind, EntryRecord};
use s3drive_storage::DeleteRequest;
use uuid::Uuid;

use crate::engine::{Inner, OpenEntry};
use crate::error::Result;

impl Inner {
    /// Last-close work for one handle set: commit pending bytes, or finish a
    /// delete that was waiting for the handles to go away.
    pub(crate) async fn finalize(&self, open: &Arc<OpenEntry>) -> Result<()> {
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
        let mut state = open.state.lock().await;
        self.commit_locked(&entry, &mut state).await?;
        Ok(())
    }

    /// Delete a path: files go through the journal, directories are
    /// index-only (an empty directory has no object of its own).
    ///
    /// # Errors
    ///
    /// [`FsError::Index`] for a missing entry, a non-empty directory or a
    /// second delete; [`FsError::Conflict`] when the object moved.
    pub(crate) async fn delete_entry(&self, entry: EntryRecord) -> Result<()> {
        if entry.kind == EntryKind::Directory {
            let mut index = self.index.lock().await;
            let now = SystemTime::now();
            index.delete(entry.id, now)?;
            index.purge(entry.id)?;
            return Ok(());
        }
        let operation = {
            let mut index = self.index.lock().await;
            let now = SystemTime::now();
            let operation = index.begin_journal(
                entry.id,
                JournalOpType::Delete,
                entry.revision.clone(),
                None,
                now,
            )?;
            index.delete(entry.id, now)?;
            operation
        };
        let open = {
            let map = self.entries.lock().await;
            map.get(&entry.id).cloned()
        };
        if let Some(open) = open
            && open.handle_count() > 0
        {
            // the entry keeps serving open handles; the last close finishes.
            return Ok(());
        }
        self.run_delete(operation.id, entry.id, operation.base_revision)
            .await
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
            if let Err(error) = self.store.delete(request, self.cancel.clone()).await {
                self.classify_delete(entry, &base, error)?;
            }
        }
        self.advance_journal(operation, JournalState::Committed)
            .await?;
        self.advance_journal(operation, JournalState::Cleaned)
            .await?;
        {
            let mut index = self.index.lock().await;
            if index
                .get_entry(entry)?
                .is_some_and(|stored| stored.is_delete_pending())
            {
                index.purge(entry)?;
            }
        }
        self.cleanup_local(entry).await;
        Ok(())
    }
}
