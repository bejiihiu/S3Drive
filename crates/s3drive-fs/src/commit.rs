//! Turning staged bytes into a committed revision.
//!
//! the order is the contract:
//!
//! 1. journal `pending -> staged -> uploading` (with the staging path), so a
//!    crash from here on leaves a resumable record;
//! 2. stream the logical content into a multipart upload and complete it
//!    under the *base* revision's write condition -- the base captured when
//!    the operation began, not whatever the entry says now;
//! 3. `commit_file`, which lands the journal's `committed` state and the
//!    entry's new size/revision in one sqlite transaction;
//! 4. journal `cleaned`, staging file removed.
//!
//! a conflict at step 2 aborts the upload and stops: staging keeps the user's
//! bytes, the journal keeps the operation open, and the caller gets a typed
//! conflict. nothing is retried against a fresh base behind the user's back.

use std::path::Path;
use std::sync::Arc;
use std::time::SystemTime;

use futures_util::stream::{FuturesUnordered, StreamExt};
use s3drive_core::{
    CompletedPart, ObjectKey, PartNumber, Revision as StorageRevision, UploadId, WriteCondition,
};
use s3drive_metadata::{JournalOpType, JournalState};
use s3drive_namespace::{EntryId, EntryKind, EntryRecord, Revision};
use s3drive_storage::{
    AbortMultipartRequest, CompleteMultipartRequest, CreateMultipartRequest, StorageError,
    UploadPartRequest,
};
use tokio::sync::Semaphore;
use uuid::Uuid;

use crate::engine::{Inner, OpenState};
use crate::error::{FsError, Result, classify_commit};
use crate::metadata::entry_revision;

/// One upload that is ready to be committed.
struct StagedUpload {
    journal: Uuid,
    revision: StorageRevision,
    size: u64,
}

impl Inner {
    /// Commit whatever the entry has staged for a caller that holds no handle.
    /// the entry is registered for the duration of the commit and dropped
    /// again, because nothing will ever close a handle that was never opened.
    ///
    /// # Errors
    ///
    /// as [`Inner::commit_locked`]: a conflict, a metadata failure, a storage
    /// failure. a delete-pending entry commits nothing and is returned as is.
    pub(crate) async fn flush_entry(&self, id: EntryId) -> Result<EntryRecord> {
        let entry = self.entry(id).await?;
        if entry.kind != EntryKind::File || entry.is_delete_pending() {
            return Ok(entry);
        }
        let open = self.open_entry(id, true).await?;
        let committed = {
            let mut state = open.state.lock().await;
            self.commit_locked(&entry, &mut state).await
        };
        // no handle was ever created, so no close will do this for us
        self.forget_entry(id).await;
        committed
    }

    /// Commit whatever the entry has staged. a pristine staging (nothing
    /// dirty, same size) commits nothing -- there is no new revision.
    ///
    /// # Errors
    ///
    /// [`FsError::Conflict`] when the object moved, storage failures,
    /// metadata failures.
    pub(crate) async fn commit_locked(
        &self,
        entry: &EntryRecord,
        state: &mut OpenState,
    ) -> Result<EntryRecord> {
        if entry.kind != EntryKind::File || entry.is_delete_pending() {
            return Ok(entry.clone());
        }
        // a flush of a clean file is not a commit: counting it would make the
        // commit rate read like the flush rate, which is a different number
        let has_work = state
            .staging
            .as_ref()
            .is_some_and(|staging| !staging.is_pristine(entry.size));
        if !has_work {
            return Ok(entry.clone());
        }
        // the entry is now queued for upload: the gauge stays up until the
        // bytes are gone from staging, or the commit gives up and keeps them
        let _queued = crate::observe::upload_queued();
        let started = std::time::Instant::now();
        let result = self.commit_staged(entry, state).await;
        crate::observe::commit(started, result)
    }

    /// The commit itself, for a caller that already knows there is staged work.
    async fn commit_staged(
        &self,
        entry: &EntryRecord,
        state: &mut OpenState,
    ) -> Result<EntryRecord> {
        let upload = {
            let Some(staging) = state.staging.as_mut() else {
                return Ok(entry.clone());
            };
            self.stage_upload(entry, staging).await?
        };

        let committed = {
            let mut index = self.index.lock().await;
            index.commit_file(
                upload.journal,
                upload.size,
                entry_revision(&upload.revision),
                SystemTime::now(),
            )?
        };
        self.advance_journal(upload.journal, JournalState::Cleaned)
            .await?;
        self.discard_staging(state).await?;
        Ok(committed.0)
    }

    /// Journal the operation, upload the content, leave the journal at
    /// `uploading`. failures keep staging and journal exactly as they are.
    async fn stage_upload(
        &self,
        entry: &EntryRecord,
        staging: &mut crate::staging::Staging,
    ) -> Result<StagedUpload> {
        let (journal, base) = self.journal_for_put(entry, &staging.path).await?;
        self.advance_journal(journal, JournalState::Uploading)
            .await?;
        let size = staging.size;
        let revision = match self.upload_content(entry, staging, &base).await {
            Ok(revision) => revision,
            Err(FsError::Storage(error)) => return Err(classify_commit(entry.id, base, error)),
            Err(other) => return Err(other),
        };
        Ok(StagedUpload {
            journal,
            revision,
            size,
        })
    }

    /// Reuse the open put operation for this entry, or begin one. reusing
    /// matters: a second operation would carry a fresher base revision and
    /// quietly defeat the conflict check the first one was founded on.
    async fn journal_for_put(&self, entry: &EntryRecord, path: &Path) -> Result<(Uuid, Revision)> {
        let mut index = self.index.lock().await;
        let pending = index.list_pending_journal()?;
        if let Some(operation) = pending.into_iter().rfind(|operation| {
            operation.entry_id == entry.id && operation.op_type == JournalOpType::Put
        }) {
            return Ok((operation.id, operation.base_revision));
        }
        let operation = index.begin_journal(
            entry.id,
            JournalOpType::Put,
            entry.revision.clone(),
            Some(path.to_path_buf()),
            SystemTime::now(),
        )?;
        Ok((operation.id, operation.base_revision))
    }

    /// Walk an operation forward to `target`, one legal step at a time.
    /// `committed` for a put is reached through `commit_file` instead -- that
    /// is where the entry update rides along.
    pub(crate) async fn advance_journal(&self, id: Uuid, target: JournalState) -> Result<()> {
        let mut index = self.index.lock().await;
        loop {
            let Some(operation) = index.get_journal(id)? else {
                // a purged entry takes its journal rows with it; nothing to
                // advance, and nothing to complain about.
                return Ok(());
            };
            if operation.state == target {
                return Ok(());
            }
            let Some(next) = operation.state.next() else {
                return Err(FsError::Unsupported(format!(
                    "journal operation {id} is {} and cannot move to {target}",
                    operation.state
                )));
            };
            index.transition_journal(id, next, SystemTime::now())?;
        }
    }

    /// Stream the file's logical content into the bucket and return the new
    /// revision. A file at or below the single-put threshold (and every empty
    /// file -- providers reject a multipart upload with no parts) goes out as
    /// one conditional put; anything larger takes the multipart lifecycle.
    pub(crate) async fn upload_content(
        &self,
        entry: &EntryRecord,
        staging: &mut crate::staging::Staging,
        base: &Revision,
    ) -> Result<StorageRevision> {
        let condition = self.commit_condition(base, "commit")?;
        let key = ObjectKey::new(entry.object_key.clone())?;
        let size = staging.size;
        if self.fits_one_put(size) {
            return self
                .upload_single(entry, staging, key, condition, size)
                .await;
        }

        // past the threshold only the multipart lifecycle can carry the bytes,
        // so an endpoint that never confirmed one is refused here -- before it
        // is asked to start an upload it cannot finish. sending the whole file
        // first and translating the provider's refusal afterwards is the same
        // answer, charged to the operator.
        self.require_multipart(size)?;

        // refuse before a single part is uploaded: a complete that would drop
        // the condition makes the whole transfer a last-writer-wins overwrite,
        // and finding that out after the bytes went up costs the operator a
        // slow upload for nothing
        let condition = self.resolve_complete_condition(condition, "complete_multipart")?;
        let upload_id = self
            .bounded("create_multipart", |cancel| {
                self.store
                    .create_multipart(CreateMultipartRequest::new(key.clone()), cancel)
            })
            .await?
            .upload_id;

        let mut parts: Vec<CompletedPart> = Vec::new();
        let mut offset = 0u64;
        let mut number = 1u32;
        // every failure after `create_multipart` owns the upload: the loop
        // that feeds it, the part count, and the complete below. a multipart
        // that is neither completed nor aborted keeps invisible parts alive
        // until the provider's own orphan sweep, which is up to a day.
        let parts_result = async {
            // the window is the semaphore: a part is read out of staging only
            // with a permit in hand, so `part_concurrency` bounds both the
            // calls on the wire and the bytes in flight
            let permits = Arc::new(Semaphore::new(self.config.part_concurrency.max(1)));
            let limit = self.config.part_concurrency.max(1);
            let mut uploading: FuturesUnordered<_> = FuturesUnordered::new();
            loop {
                while offset < size && uploading.len() < limit {
                    let len = (size - offset).min(self.config.part_size);
                    let chunk_len = usize::try_from(len).map_err(|_| {
                        FsError::InvalidConfig("part does not fit usize".to_owned())
                    })?;
                    let data = self
                        .read_range(entry, Some(&mut *staging), offset, chunk_len)
                        .await?;
                    if data.len() != chunk_len {
                        return Err(FsError::Unsupported(format!(
                            "assembled {} bytes for a {chunk_len}-byte part",
                            data.len()
                        )));
                    }
                    let part_number = PartNumber::new(number)?;
                    let permit = Arc::clone(&permits).acquire_owned().await.map_err(|_| {
                        FsError::Unsupported("the part semaphore was closed".to_owned())
                    })?;
                    let part_key = key.clone();
                    let part_upload = upload_id.clone();
                    uploading.push(async move {
                        let _active = crate::observe::upload_active();
                        let result = self
                            .bounded("upload_part", |cancel| {
                                self.store.upload_part(
                                    UploadPartRequest::new(
                                        part_key,
                                        part_upload,
                                        part_number,
                                        data,
                                    ),
                                    cancel,
                                )
                            })
                            .await;
                        drop(permit);
                        result.map(|uploaded| CompletedPart::new(part_number, uploaded.etag))
                    });
                    offset += len;
                    number += 1;
                }
                match uploading.next().await {
                    // parts come back in whatever order the provider answered;
                    // `complete` wants part order, so it is restored below
                    Some(uploaded) => parts.push(uploaded?),
                    None => break,
                }
            }
            parts.sort_by_key(|part| part.part_number.get());
            Ok::<_, FsError>(parts)
        }
        .await;
        let parts = match parts_result {
            Ok(parts) => parts,
            Err(error) => {
                self.abort_upload(&key, &upload_id).await;
                return Err(error);
            }
        };

        let complete = CompleteMultipartRequest {
            key: key.clone(),
            upload_id: upload_id.clone(),
            parts,
            condition,
            checksum: None,
        };
        match self
            .bounded("complete_multipart", |cancel| {
                self.store.complete_multipart(complete, cancel)
            })
            .await
        {
            Ok(outcome) => Ok(outcome.revision),
            Err(error) => {
                // the upload is dead either way; aborting keeps the bucket
                // from collecting invisible parts. a conflict is not fixed by
                // a retry of the same upload, see the storage trait docs.
                self.abort_upload(&key, &upload_id).await;
                Err(error)
            }
        }
    }

    /// Best-effort abort of a multipart upload nothing will complete. the
    /// failure that brought us here is the one the caller gets, so an abort
    /// that also fails is a warning and never a replacement error.
    async fn abort_upload(&self, key: &ObjectKey, upload_id: &UploadId) {
        if let Err(abort) = self
            .bounded("abort_multipart", |cancel| {
                self.store.abort_multipart(
                    AbortMultipartRequest {
                        key: key.clone(),
                        upload_id: upload_id.clone(),
                    },
                    cancel,
                )
            })
            .await
        {
            tracing::warn!(error = %abort, "aborting a multipart upload failed");
        }
    }

    /// Whether the endpoint may be asked for a multipart upload at all. A
    /// provider that never confirmed one gets no upload: the bytes stay in
    /// staging and the operator is told which limit this volume really has.
    fn require_multipart(&self, size: u64) -> Result<()> {
        if self.store.capabilities().multipart {
            return Ok(());
        }
        Err(FsError::MultipartUnavailable {
            size,
            threshold: self.config.put_threshold,
        })
    }

    /// The write condition a commit will use, after resolving whether the
    /// provider can honour one at all.
    pub(crate) fn commit_condition(
        &self,
        base: &Revision,
        operation: &'static str,
    ) -> Result<WriteCondition> {
        let condition = match base.etag {
            Some(_) => WriteCondition::match_revision(crate::metadata::storage_revision(base)?)?,
            None => WriteCondition::CreateNew,
        };
        self.resolve_condition(condition, operation)
    }

    /// Send `condition` when the provider confirmed it; otherwise fall back
    /// to unconditional *only* when the config explicitly allows it.
    pub(crate) fn resolve_condition(
        &self,
        condition: WriteCondition,
        operation: &'static str,
    ) -> Result<WriteCondition> {
        if self.store.capabilities().supports_condition(&condition) {
            return Ok(condition);
        }
        if self.config.unconditional_commits {
            tracing::warn!(
                operation,
                "writing unconditionally: the provider never confirmed conditional writes"
            );
            return Ok(WriteCondition::Unconditional);
        }
        Err(FsError::ConditionalWritesUnavailable { operation })
    }

    /// The same decision for a multipart complete, which the endpoint may
    /// answer differently from a put (see
    /// [`Capabilities::conditional_complete`]). A condition the complete would
    /// drop is worse than none: the transfer looks guarded and is not.
    ///
    /// [`Capabilities::conditional_complete`]: s3drive_storage::Capabilities
    pub(crate) fn resolve_complete_condition(
        &self,
        condition: WriteCondition,
        operation: &'static str,
    ) -> Result<WriteCondition> {
        if self
            .store
            .capabilities()
            .supports_complete_condition(&condition)
        {
            return Ok(condition);
        }
        if self.config.unconditional_commits {
            tracing::warn!(
                operation,
                "completing unconditionally: the provider never confirmed conditional completes"
            );
            return Ok(WriteCondition::Unconditional);
        }
        Err(FsError::ConditionalWritesUnavailable { operation })
    }

    /// Drop the staging file and its registry row. the file is closed (and
    /// only then removed -- Windows will not delete an open file) and the row
    /// is best-effort: a missing row means somebody already cleaned up.
    pub(crate) async fn discard_staging(&self, state: &mut OpenState) -> Result<()> {
        let Some(staging) = state.staging.take() else {
            return Ok(());
        };
        let path = staging.path.clone();
        drop(staging);
        if let Err(error) = tokio::fs::remove_file(&path).await
            && error.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(path = %path.display(), error = %error, "staging file could not be removed");
        }
        let mut index = self.index.lock().await;
        match index.remove_staging(&path) {
            Ok(()) => Ok(()),
            Err(s3drive_metadata::MetadataError::StagingNotFound { .. }) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    /// Remove every local trace of an entry (used after a purge).
    pub(crate) async fn cleanup_local(&self, entry: EntryId) {
        let open = {
            let map = self.entries.lock().await;
            map.get(&entry).cloned()
        };
        if let Some(open) = open
            && open.handle_count() == 0
        {
            let mut state = open.state.lock().await;
            if let Err(error) = self.discard_staging(&mut state).await {
                tracing::warn!(entry = %entry, error = %error, "staging cleanup failed");
            }
            drop(state);
            self.forget_entry(entry).await;
            return;
        }
        let path = self.staging_path(entry);
        if let Err(error) = tokio::fs::remove_file(&path).await
            && error.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(path = %path.display(), error = %error, "staging file could not be removed");
        }
        let mut index = self.index.lock().await;
        match index.remove_staging(&path) {
            Ok(()) => {}
            Err(s3drive_metadata::MetadataError::StagingNotFound { .. }) => {}
            Err(error) => {
                tracing::warn!(entry = %entry, error = %error, "staging registry cleanup failed")
            }
        }
    }

    /// A delete's read guard: the same etag, expressed as `If-Match`.
    pub(crate) fn delete_condition(&self, base: &Revision) -> Result<s3drive_core::ReadCondition> {
        let Some(etag) = crate::metadata::storage_revision(base)?.etag else {
            return Ok(s3drive_core::ReadCondition::unconditional());
        };
        let condition = WriteCondition::MatchEtag(etag.clone());
        if self.store.capabilities().supports_condition(&condition)
            || self.config.unconditional_commits
        {
            return Ok(s3drive_core::ReadCondition::new(Some(etag), None));
        }
        Err(FsError::ConditionalWritesUnavailable {
            operation: "delete",
        })
    }

    /// Classify a delete's storage failure: a moved object is a conflict,
    /// a missing one is already what we wanted.
    pub(crate) fn classify_delete(
        &self,
        entry: EntryId,
        base: &Revision,
        error: StorageError,
    ) -> Result<()> {
        match error {
            StorageError::NotFound { .. } => Ok(()),
            StorageError::PreconditionFailed | StorageError::ConditionalConflict => {
                Err(FsError::Conflict {
                    entry,
                    base: base.clone(),
                })
            }
            other => Err(FsError::Storage(other)),
        }
    }
}
