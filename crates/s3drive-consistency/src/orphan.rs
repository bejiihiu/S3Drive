//! Orphans: bytes and uploads nothing claims any more.
//!
//! Two kinds of leftovers pile up behind repeated crashes:
//!
//! - staging files under the staging root that no registry row and no open
//!   journal operation points at, or that are registered but clean and
//!   unpinned (the upload finished, the row was never swept).
//! - multipart uploads in the bucket that no open journal operation owns and
//!   that have been sitting past their grace. Recovery only aborts uploads
//!   belonging to an operation it just settled; this catches the rest.
//!
//! [`OrphanCollector::scan`] reports and touches nothing. [`collect`] does
//! the same sweep and then removes. Between the report and the removal a
//! writer can appear, so every deletion re-reads the registry row immediately
//! before it acts: dirty (bytes still owed) or pinned (in use) wins over the
//! report, every time. Same for uploads — an upload whose key an open
//! operation now owns is left alone.
//!
//! Undated uploads are never aborted. Same rule as recovery: an upload we
//! cannot date is not an upload we get to abort.
//!
//! [`collect`]: OrphanCollector::collect

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use s3drive_metadata::{JournalStore, MetadataDb, StagingStore};
use s3drive_storage::{
    AbortMultipartRequest, ListUploadsRequest, ListedUpload, ObjectStore, StorageError,
};
use s3drive_utils::time::parse_rfc3339;
use tokio_util::sync::CancellationToken;

use crate::error::{ConsistencyError, Result};

/// Something a sweep found that nothing claims.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Orphan {
    /// Staged bytes with no owner: no journal operation references them and
    /// either no registry row exists or the row is clean and unpinned.
    StagedBytes {
        /// The file.
        path: PathBuf,
        /// Its size in bytes.
        size: u64,
    },
    /// A multipart upload past its grace that no open operation owns.
    MultipartUpload {
        /// Key it would have written.
        key: String,
        /// Provider upload id.
        upload_id: String,
    },
}

/// What one sweep found, and (for [`OrphanCollector::collect`]) what it
/// actually removed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OrphanReport {
    orphans: Vec<Orphan>,
    removed: Vec<Orphan>,
}

impl OrphanReport {
    /// Everything the sweep considered an orphan, in discovery order.
    #[must_use]
    pub fn orphans(&self) -> &[Orphan] {
        &self.orphans
    }

    /// The subset that was actually deleted/aborted. Always empty for a
    /// [`OrphanCollector::scan`].
    #[must_use]
    pub fn removed(&self) -> &[Orphan] {
        &self.removed
    }

    /// True when the sweep found nothing.
    #[must_use]
    pub fn is_clean(&self) -> bool {
        self.orphans.is_empty()
    }

    /// True when nothing was found.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.orphans.is_empty()
    }

    /// How many orphans were found.
    #[must_use]
    pub fn len(&self) -> usize {
        self.orphans.len()
    }
}

/// Sweeps a staging root and (optionally) the bucket. Cheap, explicit, no
/// timers: you call it, or nothing happens.
///
/// The root must be the staging directory and nothing else. This sweeps
/// files it cannot identify as yours, so pointing it at a directory that
/// also holds the metadata db (or anything else you like) will get those
/// files deleted. One directory, one job.
#[derive(Clone, Debug)]
pub struct OrphanCollector {
    staging_root: PathBuf,
    staging_min_age: Duration,
    upload_min_age: Duration,
}

impl OrphanCollector {
    /// A collector for `staging_root` with the default graces: an hour for
    /// local bytes, a day for multipart uploads.
    pub fn new(staging_root: impl Into<PathBuf>) -> Self {
        Self {
            staging_root: staging_root.into(),
            // a file written seconds ago may be a write that has not
            // registered itself yet
            staging_min_age: Duration::from_secs(60 * 60),
            upload_min_age: Duration::from_secs(24 * 60 * 60),
        }
    }

    /// Override both graces (tests, or a volume whose writes are slower).
    #[must_use]
    pub fn with_min_ages(mut self, staging: Duration, upload: Duration) -> Self {
        self.staging_min_age = staging;
        self.upload_min_age = upload;
        self
    }

    /// The root this collector walks.
    #[must_use]
    pub fn staging_root(&self) -> &Path {
        &self.staging_root
    }

    /// Report only. Nothing is deleted, nothing is aborted.
    ///
    /// # Errors
    ///
    /// metadata failures, bucket failures while listing uploads, cancellation.
    pub async fn scan(
        &self,
        db: &MetadataDb,
        store: Option<&dyn ObjectStore>,
        now: SystemTime,
        cancel: &CancellationToken,
    ) -> Result<OrphanReport> {
        let orphans = self.find(db, store, now, cancel).await?;
        Ok(OrphanReport {
            orphans,
            removed: Vec::new(),
        })
    }

    /// Report and remove. Each removal re-checks ownership first, so a file
    /// that got pinned (or an upload that got an owner) since the scan is
    /// left where it is.
    ///
    /// # Errors
    ///
    /// as [`OrphanCollector::scan`], plus [`ConsistencyError::Cleanup`] when
    /// a file cannot be deleted.
    pub async fn collect(
        &self,
        db: &mut MetadataDb,
        store: Option<&dyn ObjectStore>,
        now: SystemTime,
        cancel: &CancellationToken,
    ) -> Result<OrphanReport> {
        let orphans = self.find(db, store, now, cancel).await?;
        let mut removed = Vec::with_capacity(orphans.len());
        for orphan in &orphans {
            if cancel.is_cancelled() {
                return Err(ConsistencyError::Cancelled);
            }
            let done = match orphan {
                Orphan::StagedBytes { path, .. } => self.remove_staged(db, path).await?,
                Orphan::MultipartUpload { key, upload_id } => match store {
                    // no bucket this pass: leave the upload for a pass that
                    // has one, exactly like recovery does
                    None => false,
                    Some(store) => self.abort_upload(store, key, upload_id, db, cancel).await?,
                },
            };
            if done {
                removed.push(orphan.clone());
            }
        }
        let report = OrphanReport { orphans, removed };
        crate::observe::orphans(&report);
        Ok(report)
    }

    async fn find(
        &self,
        db: &MetadataDb,
        store: Option<&dyn ObjectStore>,
        now: SystemTime,
        cancel: &CancellationToken,
    ) -> Result<Vec<Orphan>> {
        let mut orphans = self.find_staged(db, now, cancel).await?;
        if let Some(store) = store {
            orphans.extend(self.find_uploads(db, store, now, cancel).await?);
        }
        Ok(orphans)
    }

    /// Walk the staging root. A file is an orphan when it is old enough, no
    /// open operation references it, and its registry row (if any) is
    /// evictable.
    async fn find_staged(
        &self,
        db: &MetadataDb,
        now: SystemTime,
        cancel: &CancellationToken,
    ) -> Result<Vec<Orphan>> {
        let mut dir = match tokio::fs::read_dir(&self.staging_root).await {
            Ok(dir) => dir,
            // never created, or the volume is fresh: nothing to sweep
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(source) => {
                return Err(ConsistencyError::Sweep {
                    path: self.staging_root.clone(),
                    source,
                });
            }
        };

        let protected = protected_paths(db)?;
        let mut orphans = Vec::new();
        loop {
            if cancel.is_cancelled() {
                return Err(ConsistencyError::Cancelled);
            }
            let Some(entry) = dir
                .next_entry()
                .await
                .map_err(|source| ConsistencyError::Sweep {
                    path: self.staging_root.clone(),
                    source,
                })?
            else {
                break;
            };
            let path = entry.path();
            let metadata = match entry.metadata().await {
                Ok(metadata) if metadata.is_file() => metadata,
                // gone between listing and stat, or a directory: not ours
                _ => continue,
            };
            if !old_enough(metadata.modified().ok(), now, self.staging_min_age) {
                continue;
            }
            if protected.contains(&path_key(&path)) {
                continue;
            }
            orphans.push(Orphan::StagedBytes {
                path,
                size: metadata.len(),
            });
        }
        Ok(orphans)
    }

    /// List uploads and keep the ones past their grace with no owner.
    async fn find_uploads(
        &self,
        db: &MetadataDb,
        store: &dyn ObjectStore,
        now: SystemTime,
        cancel: &CancellationToken,
    ) -> Result<Vec<Orphan>> {
        let owned_keys = owned_object_keys(db)?;
        let mut orphans = Vec::new();
        for upload in list_all_uploads(store, cancel).await? {
            let age = upload
                .initiated
                .as_deref()
                .and_then(parse_rfc3339)
                .and_then(|initiated| now.duration_since(initiated).ok());
            // undated is never abortable, and a young upload is probably a
            // live write with a slow part
            if !matches!(age, Some(age) if age >= self.upload_min_age) {
                continue;
            }
            let key = upload.key.as_str().to_owned();
            if owned_keys.iter().any(|owned| owned == &key) {
                continue;
            }
            orphans.push(Orphan::MultipartUpload {
                key,
                upload_id: upload.upload_id.as_str().to_owned(),
            });
        }
        Ok(orphans)
    }

    /// Delete staged bytes and their row. Returns false when the file turned
    /// out to be owed or in use after all.
    async fn remove_staged(&self, db: &mut MetadataDb, path: &Path) -> Result<bool> {
        // the report may be minutes old: re-read the registry right before
        // the delete, and let anything that got claimed win
        if protected_paths(db)?.contains(&path_key(path)) {
            return Ok(false);
        }
        match tokio::fs::remove_file(path).await {
            Ok(()) => {}
            // already gone is the goal state, not a failure
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(source) => {
                return Err(ConsistencyError::Cleanup {
                    path: path.to_path_buf(),
                    source,
                });
            }
        }
        // drop the row too, in whatever spelling its path was stored
        if db.get_staging(path)?.is_some() {
            db.remove_staging(path)?;
        }
        Ok(true)
    }

    /// Abort one upload, unless an open operation claimed its key meanwhile.
    async fn abort_upload(
        &self,
        store: &dyn ObjectStore,
        key: &str,
        upload_id: &str,
        db: &MetadataDb,
        cancel: &CancellationToken,
    ) -> Result<bool> {
        if owned_object_keys(db)?.iter().any(|owned| owned == key) {
            return Ok(false);
        }
        let request = AbortMultipartRequest {
            key: s3drive_core::ObjectKey::new(key).map_err(|error| {
                ConsistencyError::InvalidProviderValue {
                    what: "object key",
                    value: key.to_owned(),
                    reason: error.to_string(),
                }
            })?,
            upload_id: s3drive_core::UploadId::new(upload_id).map_err(|error| {
                ConsistencyError::InvalidProviderValue {
                    what: "upload id",
                    value: upload_id.to_owned(),
                    reason: error.to_string(),
                }
            })?,
        };
        match store.abort_multipart(request, cancel.clone()).await {
            Ok(()) | Err(StorageError::NoSuchUpload(_)) => Ok(true),
            Err(error) => Err(error.into()),
        }
    }
}

/// Paths the sweep must leave alone: dirty (bytes still owed), pinned (in
/// use by an upload or recovery), or promised to an unfinished journal
/// operation. Compared by [`path_key`], because a path somebody built by
/// hand and a path the filesystem hands back are the same file in different
/// spelling.
fn protected_paths(db: &MetadataDb) -> Result<Vec<String>> {
    let mut protected: Vec<String> = Vec::new();
    protected.extend(
        db.list_dirty_staging()?
            .iter()
            .map(|file| path_key(&file.path)),
    );
    protected.extend(
        db.list_pinned_staging()?
            .iter()
            .map(|file| path_key(&file.path)),
    );
    protected.extend(
        db.list_pending_journal()?
            .into_iter()
            .filter_map(|op| op.staging_path)
            .map(|path| path_key(&path)),
    );
    Ok(protected)
}

/// One spelling for one file: forward slashes. on windows `dir/a.tmp` and
/// `dir\a.tmp` are the same path and sqlite has no idea that is true.
fn path_key(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

/// Object keys an unfinished journal operation still needs.
fn owned_object_keys(db: &MetadataDb) -> Result<Vec<String>> {
    Ok(db
        .list_pending_journal()?
        .into_iter()
        .map(|op| op.object_key)
        .collect())
}

/// Every upload the bucket lists, following markers page by page.
async fn list_all_uploads(
    store: &dyn ObjectStore,
    cancel: &CancellationToken,
) -> Result<Vec<ListedUpload>> {
    let mut uploads = Vec::new();
    let mut previous: Option<(Option<String>, Option<String>)> = None;
    loop {
        if cancel.is_cancelled() {
            return Err(ConsistencyError::Cancelled);
        }
        let mut request = ListUploadsRequest::new();
        if let Some((key_marker, upload_marker)) = &previous {
            request.key_marker = key_marker.clone();
            request.upload_id_marker = upload_marker.clone();
        }
        let page = store.list_uploads(request, cancel.clone()).await?;
        uploads.extend(page.uploads);
        if !page.is_truncated {
            break;
        }
        let next = (
            page.next_key_marker.clone(),
            page.next_upload_id_marker.clone(),
        );
        // a provider that truncates without moving the markers would loop
        // forever; one repeated page means we have seen it all
        if next.0.is_none() && next.1.is_none() {
            break;
        }
        if previous.as_ref() == Some(&next) {
            break;
        }
        previous = Some(next);
    }
    Ok(uploads)
}

/// A file with no known mtime counts as old: we cannot prove it is fresh,
/// and the registry check still protects anything registered. A file whose
/// mtime is in the future (clock skew, a copy in progress) counts as fresh —
/// staying away is always the safe answer.
fn old_enough(modified: Option<SystemTime>, now: SystemTime, min_age: Duration) -> bool {
    modified.is_none_or(|modified| now.duration_since(modified).is_ok_and(|age| age >= min_age))
}
