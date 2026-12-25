//! What a commit does when the bucket says somebody else got there first.
//!
//! A conditional commit fails with 412/409 exactly when the object moved since
//! the base revision was taken. Before this module existed that was a dead end
//! for the user: the engine kept the staging bytes and returned a typed
//! conflict, but nothing on disk said what happened, and the volume's
//! `conflicts` area stayed empty while `status` and `doctor` reported "no open
//! conflicts" forever.
//!
//! The rule here is the one [`s3drive_consistency::conflict`] is built around:
//! a copy of the local bytes lands in the conflict area *before* anything else
//! happens. Then the configured [`ConflictPolicy`] decides:
//!
//! - `manual` — the record is parked and the caller gets the paths, so a person
//!   can see the file and `s3drive conflicts resolve` it;
//! - `local` — the bucket's version is downloaded into the area as `<id>.remote`
//!   first, then the local bytes overwrite the object under the revision we
//!   just read (a fresh `If-Match`, never an unconditional write);
//! - `remote` — the local bytes go to the area and the entry adopts what the
//!   object holds now; the staging copy is released.
//!
//! When the bucket cannot say what it holds (the endpoint is down, or the
//! object is gone), an automatic policy would be a guess: the conflict is
//! parked instead, and `status` says so.
//!
//! A parked conflict can also be decided later, by a person, through
//! [`FileEngine::resolve_conflict`]. That path works on a cold engine: it never
//! needs an open handle, and it never assumes the staging file is still there.

use std::path::Path;
use std::time::SystemTime;

use s3drive_consistency::conflict::{
    Conflict, ConflictOutcome, ConflictPolicy, ConflictRecord, ConflictResolver, Resolution,
};
use s3drive_core::{ByteRange, ObjectKey, Revision as StorageRevision};
use s3drive_metadata::{JournalOpType, JournalState};
use s3drive_namespace::{EntryId, EntryKind, EntryRecord, Revision};
use s3drive_storage::{GetRangeRequest, HeadRequest, StorageError};
use tokio::io::AsyncWriteExt;

use crate::engine::{FileEngine, Inner};
use crate::error::{FsError, Result};
use crate::metadata::entry_revision;
use crate::staging::Staging;

/// Most bytes one ranged read of the bucket's version asks for. A conflict is
/// a rare event, but a copy of a multi-gigabyte object must not be one buffer.
const DOWNLOAD_CHUNK: u64 = 8 * 1024 * 1024;

/// Which side of a parked conflict a person decided to keep.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConflictSide {
    /// Keep the local edit: upload it over whatever the object holds now.
    Local,
    /// Keep the bucket's version: adopt its revision and size, drop staging.
    Remote,
}

/// What settling a conflict did, for a caller that reports outcomes.
pub(crate) enum Settled {
    /// The local bytes were re-uploaded and committed (`local` won).
    Committed(EntryRecord),
    /// The bucket's revision was adopted (`remote` won). The local bytes are
    /// in the conflict area, not in the index.
    Adopted(EntryRecord),
}

/// One look at the object's metadata, as a conflict compares it.
struct RemoteObject {
    revision: StorageRevision,
    size: u64,
    modified: SystemTime,
}

impl FileEngine {
    /// Apply a person's decision to a parked conflict.
    ///
    /// `keep = local` uploads the preserved copy over the object under the
    /// revision the bucket reports now, and settles the entry to it. `keep =
    /// remote` adopts the bucket's current revision and size and releases the
    /// staging bytes. Either way the `.local` copy in the conflict area stays:
    /// deciding a conflict is not a licence to delete history.
    ///
    /// The engine may be cold (no handle is needed), so a resolve works after
    /// a restart and after the mount that parked the conflict is gone.
    ///
    /// # Errors
    ///
    /// [`FsError::NotFound`] when the object the entry names is gone,
    /// [`FsError::NotAFile`] for a directory, [`FsError::DeletePending`] when
    /// the entry is being deleted, plus the storage/index failures of the
    /// upload or adoption they perform.
    pub async fn resolve_conflict(
        &self,
        record: &ConflictRecord,
        keep: ConflictSide,
    ) -> Result<EntryRecord> {
        self.inner.resolve_record(record, keep).await
    }
}

impl Inner {
    /// The conflict handler for the commit path: preserve, then let the
    /// configured policy decide. Never discards staging — that is the caller's
    /// job once the bytes are accounted for.
    pub(crate) async fn settle_commit_conflict(
        &self,
        entry: &EntryRecord,
        staging: &mut Staging,
        base: &Revision,
    ) -> Result<Settled> {
        let Some(resolver) = self.conflict_resolver() else {
            return Err(bare_conflict(entry.id, base));
        };
        let now = SystemTime::now();

        let remote = match self.remote_object(&entry.object_key).await {
            Ok(Some(remote)) => remote,
            // the object is gone, or the bucket did not answer. either way the
            // other side of the decision is unknown, so the conflict is
            // parked instead of guessed at
            Ok(None) | Err(_) => return self.park_unknown(entry, staging, base).await,
        };

        let outcome = self
            .preserve(&resolver, entry, staging, base, &remote)
            .await?;
        match outcome.resolution {
            Resolution::Parked => Err(parked_conflict(entry.id, base, &outcome)),
            Resolution::RemoteWins => match self.adopt_remote(entry, &remote, now).await {
                Ok(adopted) => Ok(Settled::Adopted(adopted)),
                Err(error) => {
                    // the record says the bucket won, but the entry did not
                    // move: make the file visible again instead of leaving a
                    // decided record for a change that did not land
                    self.reopen(&resolver, &outcome).await;
                    Err(error)
                }
            },
            Resolution::LocalWins => {
                self.overwrite_with_local(entry, staging, base, &resolver, &outcome, &remote, now)
                    .await
            }
        }
    }

    /// Apply a decision to a parked record, on a cold engine.
    pub(crate) async fn resolve_record(
        &self,
        record: &ConflictRecord,
        keep: ConflictSide,
    ) -> Result<EntryRecord> {
        let entry = self.entry(record.entry_id()).await?;
        if entry.kind != EntryKind::File {
            return Err(FsError::NotAFile { id: entry.id });
        }
        if entry.is_delete_pending() {
            return Err(FsError::DeletePending { id: entry.id });
        }
        let Some(remote) = self.remote_object(&entry.object_key).await? else {
            return Err(FsError::NotFound { id: entry.id });
        };
        let now = SystemTime::now();

        match keep {
            ConflictSide::Remote => {
                let adopted = self.adopt_remote(&entry, &remote, now).await?;
                self.cleanup_local(entry.id).await;
                Ok(adopted)
            }
            ConflictSide::Local => {
                // the bucket's version is about to be replaced: keep a copy of
                // it unless the conflict already carries one
                let sidecar = record.preserved.with_extension("remote");
                if !sidecar.exists() {
                    self.download_remote(&entry.object_key, &remote, &sidecar)
                        .await?;
                }
                self.commit_preserved(&entry, record, &remote, now).await
            }
        }
    }

    /// Upload the preserved local copy over the object, guarded by the
    /// revision the bucket reports now, and land it as the entry's revision.
    async fn commit_preserved(
        &self,
        entry: &EntryRecord,
        record: &ConflictRecord,
        remote: &RemoteObject,
        now: SystemTime,
    ) -> Result<EntryRecord> {
        let size = tokio::fs::metadata(&record.preserved)
            .await
            .map(|meta| meta.len())
            .map_err(|source| FsError::Staging {
                path: record.preserved.clone(),
                source,
            })?;
        let path = self.staging_path(entry.id);
        let mut staging = Staging::create(path.clone(), size).await?;
        copy_into(&record.preserved, &mut staging).await?;
        // every byte was just written here, so every block is local: without
        // this the read path looks for the committed revision in the cache
        if size > 0 {
            let last = (size - 1) / self.block_size;
            staging.mark_dirty(0, last, self.block_size);
        }
        staging.sync().await?;

        let operation = self.journal_for_put(entry, &path).await?;
        self.advance_journal(operation.id, JournalState::Uploading)
            .await?;
        let base = entry_revision(&remote.revision);
        let revision = self
            .upload_content(
                entry,
                &mut staging,
                &base,
                operation.id,
                &operation.multipart,
            )
            .await?;
        let committed = {
            let mut index = self.index.lock().await;
            index.commit_file(operation.id, size, entry_revision(&revision), now)?
        };
        self.advance_journal(operation.id, JournalState::Cleaned)
            .await?;
        drop(staging);
        self.cleanup_local(entry.id).await;
        Ok(committed.0)
    }

    /// The `local` branch on the commit path: the bucket's bytes are copied
    /// first, then the staged bytes overwrite the object.
    #[allow(clippy::too_many_arguments)]
    async fn overwrite_with_local(
        &self,
        entry: &EntryRecord,
        staging: &mut Staging,
        base: &Revision,
        resolver: &ConflictResolver,
        outcome: &ConflictOutcome,
        remote: &RemoteObject,
        now: SystemTime,
    ) -> Result<Settled> {
        let sidecar = resolver.remote_copy(outcome.id);
        if let Err(error) = self
            .download_remote(&entry.object_key, remote, &sidecar)
            .await
        {
            // the bucket's version is not on disk yet, so overwriting it would
            // lose it: park instead and report why
            tracing::warn!(
                entry = %entry.id,
                error = %error,
                "the bucket's version could not be copied; parking the conflict"
            );
            self.reopen(resolver, outcome).await;
            return Err(parked_conflict(entry.id, base, outcome));
        }

        let operation = self.journal_for_put(entry, &staging.path).await?;
        self.advance_journal(operation.id, JournalState::Uploading)
            .await?;
        let remote_base = entry_revision(&remote.revision);
        let revision = match self
            .upload_content(
                entry,
                staging,
                &remote_base,
                operation.id,
                &operation.multipart,
            )
            .await
        {
            Ok(revision) => revision,
            Err(error) => {
                // both versions are already on disk. a retry that lost its
                // condition is a fresh conflict for a person; anything else is
                // reported as it came
                self.reopen(resolver, outcome).await;
                return if matches!(
                    error,
                    FsError::Conflict { .. }
                        | FsError::Storage(
                            StorageError::PreconditionFailed | StorageError::ConditionalConflict
                        )
                ) {
                    Err(parked_conflict(entry.id, base, outcome))
                } else {
                    Err(error)
                };
            }
        };

        let committed = {
            let mut index = self.index.lock().await;
            index.commit_file(operation.id, staging.size, entry_revision(&revision), now)?
        };
        self.advance_journal(operation.id, JournalState::Cleaned)
            .await?;
        Ok(Settled::Committed(committed.0))
    }

    /// Preserve the local bytes and write the record the policy implies.
    async fn preserve(
        &self,
        resolver: &ConflictResolver,
        entry: &EntryRecord,
        staging: &Staging,
        base: &Revision,
        remote: &RemoteObject,
    ) -> Result<ConflictOutcome> {
        let remote_revision = entry_revision(&remote.revision);
        resolver
            .resolve(
                Conflict {
                    entry: entry.id,
                    local: &staging.path,
                    local_revision: base,
                    remote_revision: &remote_revision,
                    object_key: &entry.object_key,
                },
                SystemTime::now(),
            )
            .await
            .map_err(FsError::from)
    }

    /// Keep the local copy and wait for a person, when the other side cannot
    /// be named. The record is written as parked, with an empty remote
    /// revision: there is nothing honest to put there.
    async fn park_unknown(
        &self,
        entry: &EntryRecord,
        staging: &mut Staging,
        base: &Revision,
    ) -> Result<Settled> {
        let area = self
            .config
            .conflict_area
            .clone()
            .ok_or_else(|| bare_conflict(entry.id, base))?;
        let resolver = ConflictResolver::new(area, ConflictPolicy::Manual);
        let unknown = RemoteObject {
            revision: StorageRevision {
                etag: None,
                version_id: None,
            },
            size: 0,
            modified: SystemTime::now(),
        };
        let outcome = self
            .preserve(&resolver, entry, staging, base, &unknown)
            .await?;
        Err(parked_conflict(entry.id, base, &outcome))
    }

    /// Take the bucket's revision: close the put operation, adopt size and
    /// revision. The caller releases the staging bytes.
    async fn adopt_remote(
        &self,
        entry: &EntryRecord,
        remote: &RemoteObject,
        now: SystemTime,
    ) -> Result<EntryRecord> {
        {
            let mut index = self.index.lock().await;
            let operations = index.list_pending_journal()?;
            for operation in operations.into_iter().filter(|operation| {
                operation.entry_id == entry.id && operation.op_type == JournalOpType::Put
            }) {
                // nothing is owed to the bucket any more; abandoning is the
                // journal's own exit for work being thrown away
                index.abandon_journal(operation.id, now)?;
            }
        }
        let mut index = self.index.lock().await;
        Ok(index.update_file(
            entry.id,
            remote.size,
            entry_revision(&remote.revision),
            remote.modified,
        )?)
    }

    /// Put a record back to parked, after a decision that could not land.
    async fn reopen(&self, resolver: &ConflictResolver, outcome: &ConflictOutcome) {
        if let Err(error) = resolver
            .mark_decided(&outcome.record, Resolution::Parked)
            .await
        {
            tracing::warn!(
                record = %outcome.record.display(),
                error = %error,
                "a conflict record could not be reopened"
            );
        }
    }

    fn conflict_resolver(&self) -> Option<ConflictResolver> {
        let area = self.config.conflict_area.as_ref()?;
        Some(ConflictResolver::new(
            area.clone(),
            self.config.conflict_policy,
        ))
    }

    /// One head of the object, `None` when the object is gone. Any other
    /// failure is the caller's to classify.
    async fn remote_object(&self, object_key: &str) -> Result<Option<RemoteObject>> {
        let key = ObjectKey::new(object_key.to_owned())?;
        let head = self
            .bounded("conflict_head", |token| {
                self.store.head(HeadRequest::new(key), token)
            })
            .await;
        match head {
            Ok(meta) => Ok(Some(RemoteObject {
                revision: meta.revision,
                size: meta.size,
                modified: meta.last_modified.unwrap_or_else(SystemTime::now),
            })),
            Err(FsError::Storage(StorageError::NotFound { .. })) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Copy the bucket's version into the conflict area, chunk by chunk. The
    /// local copy is the only thing standing between a `local` policy and a
    /// lost remote edit, so a failure here is returned, not logged.
    async fn download_remote(
        &self,
        object_key: &str,
        remote: &RemoteObject,
        to: &Path,
    ) -> Result<()> {
        if let Some(parent) = to.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|source| FsError::Staging {
                    path: parent.to_path_buf(),
                    source,
                })?;
        }
        let key = ObjectKey::new(object_key.to_owned())?;
        let mut file = tokio::fs::File::create(to)
            .await
            .map_err(|source| FsError::Staging {
                path: to.to_path_buf(),
                source,
            })?;
        let mut written = 0u64;
        while written < remote.size {
            let end = (written + DOWNLOAD_CHUNK).min(remote.size) - 1;
            let range = ByteRange::new(written, end)?;
            let chunk = self
                .bounded("conflict_download", |token| {
                    self.store
                        .get_range(GetRangeRequest::new(key.clone(), range), token)
                })
                .await?;
            if chunk.data.is_empty() {
                break;
            }
            file.write_all(&chunk.data)
                .await
                .map_err(|source| FsError::Staging {
                    path: to.to_path_buf(),
                    source,
                })?;
            written += chunk.data.len() as u64;
        }
        file.sync_data().await.map_err(|source| FsError::Staging {
            path: to.to_path_buf(),
            source,
        })?;
        Ok(())
    }
}

/// A conflict with no area to record it in: the old shape, staging kept.
fn bare_conflict(entry: EntryId, base: &Revision) -> FsError {
    FsError::Conflict {
        entry,
        base: base.clone(),
        copies: None,
    }
}

/// A conflict that was catalogued: the caller gets both paths.
fn parked_conflict(entry: EntryId, base: &Revision, outcome: &ConflictOutcome) -> FsError {
    FsError::Conflict {
        entry,
        base: base.clone(),
        copies: Some(Box::new(crate::error::ConflictCopies {
            record: outcome.record.clone(),
            preserved: outcome.preserved.clone(),
        })),
    }
}

/// Copy a preserved file into the staging file of a resolved entry.
async fn copy_into(from: &Path, staging: &mut Staging) -> Result<()> {
    let mut source = tokio::fs::File::open(from)
        .await
        .map_err(|source| FsError::Staging {
            path: from.to_path_buf(),
            source,
        })?;
    tokio::io::copy(&mut source, &mut staging.file)
        .await
        .map_err(|source| FsError::Staging {
            path: staging.path.clone(),
            source,
        })?;
    Ok(())
}
