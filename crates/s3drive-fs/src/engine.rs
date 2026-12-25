//! The engine itself: configuration, the shared state, and the namespace
//! facing operations (open/getattr/lookup/list/create/delete).
//!
//! ## lock ordering, the one rule
//!
//! `entries` -> `OpenEntry::state` -> `index`. never the other way around.
//! the index mutex is a leaf: nothing inside it takes another lock. that is
//! what makes it safe to hold an entry lock across a network fetch (the
//! fetch needs the index to resolve a key) without inventing a deadlock.
//!
//! ## what is deliberately not here
//!
//! renames, moves, and directory listings that merge the index with a
//! bucket listing. the bucket side of a move is a multi-object copy with no
//! atomic story, and pretending otherwise here would be the lie the managed
//! mode exists to avoid. the engine exposes what the WinFsp adapter can
//! serve honestly today.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use s3drive_cache::CacheEngine;
use s3drive_namespace::{EntryId, EntryKind, EntryRecord, Revision};
use s3drive_storage::{BoxFuture, ObjectStore, StorageError};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use crate::delete::DeleteOutcome;
use crate::error::{FsError, Result};
use crate::handle::{Access, FileHandle};
use crate::metadata::{SharedIndex, shared_index};
use crate::staging::Staging;
use s3drive_consistency::conflict::ConflictPolicy;

/// Smallest part a provider accepts for everything but the final part of a
/// multipart upload.
pub const MIN_PART_SIZE: u64 = 5 * 1024 * 1024;

/// Default part size for a bare [`EngineConfig`]: big enough to keep the part
/// count sane on large files, small enough to keep memory bounded while
/// streaming. The mount document's own default is larger (128 MiB, see
/// `s3drive_config::mount`), because the volume it advertises is 1 TiB and a
/// provider stops at 10 000 parts; this is the value a caller who wires the
/// engine by hand gets.
pub const DEFAULT_PART_SIZE: u64 = 8 * 1024 * 1024;

/// Largest commit that goes out as one conditional `PutObject` unless the
/// configuration says otherwise. A multipart round trip is three calls
/// (create, part, complete) and an in-progress upload to sweep if it dies; a
/// file a person would call "small" does not deserve that.
pub const DEFAULT_PUT_THRESHOLD: u64 = 8 * 1024 * 1024;

/// Most parts of one commit that may be on the wire at once. A part is read
/// into memory before it is sent, so this number times the part size is the
/// commit's RAM bill: sixteen parts of the document's 128 MiB default would be
/// two gigabytes of buffers, which is why that document asks for two in flight
/// and not sixteen.
pub const MAX_PART_CONCURRENCY: usize = 16;

/// How long one look at an object's metadata stands by default. Five seconds
/// is shorter than a person notices and longer than a burst of opens during
/// one program start, which is the traffic this check exists for.
pub const DEFAULT_REVALIDATE_TTL: Duration = Duration::from_secs(5);

/// How the engine is wired.
#[derive(Clone, Debug)]
pub struct EngineConfig {
    /// Where staging files live. One file per entry, created on first write.
    pub staging_dir: PathBuf,
    /// Bytes per multipart part. must be at least [`MIN_PART_SIZE`].
    pub part_size: u64,
    /// How many parts of one commit may be on the wire at once. This is also
    /// the RAM bound on a commit's in-flight parts (`part_concurrency *
    /// part_size`), because a part is read from staging only when a permit is
    /// in hand.
    pub part_concurrency: usize,
    /// Largest file that commits as a single conditional put; `0` sends every
    /// commit through multipart (an empty file still takes one put: providers
    /// reject an upload with no parts). Above the threshold the whole file is
    /// read into memory, so this number is a RAM bound as well as a shape.
    pub put_threshold: u64,
    /// Write without a condition when the provider never confirmed
    /// conditional writes. off by default: an unconfirmed `If-Match` that
    /// the provider ignores is exactly the silent overwrite the condition
    /// exists to prevent.
    pub unconditional_commits: bool,
    /// Cap on one object-store call. `None` (the default) waits for as long
    /// as the provider takes — a mount that wants a ceiling sets one, and
    /// then a call that outlives it fails with [`crate::FsError::Timeout`]
    /// instead of parking a dispatcher thread forever. nothing local is
    /// rolled back on expiry: staging and journal stay put and recovery can
    /// pick the operation up.
    pub store_timeout: Option<Duration>,
    /// Ask the bucket what an object looks like the first time a file is
    /// opened or asked about, and adopt a size/revision that moved. On by
    /// default: without it a stale index hands out a size and an etag that
    /// only the next commit would find out about.
    pub revalidate_on_open: bool,
    /// How long one such answer stands before the next look asks again.
    /// [`Duration::ZERO`] asks on every open (and on every `getattr`), which
    /// is one `head` per call — the honest cost, not the default.
    pub revalidate_ttl: Duration,
    /// Where a conflict's copies and records are written. `None` keeps the
    /// bare-engine shape: a conflict is typed and staging keeps the bytes, but
    /// nothing is catalogued anywhere.
    pub conflict_area: Option<PathBuf>,
    /// Who wins a commit conflict once an area is configured. Meaningless
    /// without one.
    pub conflict_policy: ConflictPolicy,
}

impl EngineConfig {
    /// Defaults for a staging directory.
    #[must_use]
    pub fn new(staging_dir: impl Into<PathBuf>) -> Self {
        Self {
            staging_dir: staging_dir.into(),
            part_size: DEFAULT_PART_SIZE,
            part_concurrency: 4,
            put_threshold: DEFAULT_PUT_THRESHOLD,
            unconditional_commits: false,
            store_timeout: None,
            revalidate_on_open: true,
            revalidate_ttl: DEFAULT_REVALIDATE_TTL,
            conflict_area: None,
            conflict_policy: ConflictPolicy::Manual,
        }
    }

    /// Turn the look-at-open on or off. Off is the cheap mode: the index is
    /// the only answer, and an external change is found out at the next
    /// commit (as a conflict) instead of at the next open.
    #[must_use]
    pub fn with_revalidate_on_open(mut self, check: bool) -> Self {
        self.revalidate_on_open = check;
        self
    }

    /// How long one look stands. [`Duration::ZERO`] looks every time.
    #[must_use]
    pub fn with_revalidate_ttl(mut self, ttl: Duration) -> Self {
        self.revalidate_ttl = ttl;
        self
    }

    /// Cap every store call at `limit`.
    #[must_use]
    pub fn with_store_timeout(mut self, limit: Duration) -> Self {
        self.store_timeout = Some(limit);
        self
    }

    /// Override the multipart part size.
    #[must_use]
    pub fn with_part_size(mut self, part_size: u64) -> Self {
        self.part_size = part_size;
        self
    }

    /// Override how many parts of one commit may be in flight.
    #[must_use]
    pub fn with_part_concurrency(mut self, concurrency: usize) -> Self {
        self.part_concurrency = concurrency;
        self
    }

    /// Override the single-put threshold (`0` = always multipart).
    #[must_use]
    pub fn with_put_threshold(mut self, bytes: u64) -> Self {
        self.put_threshold = bytes;
        self
    }

    /// Opt into unconditional commits (see the field docs).
    #[must_use]
    pub fn with_unconditional_commits(mut self, allow: bool) -> Self {
        self.unconditional_commits = allow;
        self
    }

    /// Catalogue commit conflicts in `area`, deciding by `policy`.
    #[must_use]
    pub fn with_conflicts(mut self, area: impl Into<PathBuf>, policy: ConflictPolicy) -> Self {
        self.conflict_area = Some(area.into());
        self.conflict_policy = policy;
        self
    }

    fn validate(&self) -> Result<()> {
        if self.part_size < MIN_PART_SIZE {
            return Err(FsError::InvalidConfig(format!(
                "part_size {} is below the {MIN_PART_SIZE}-byte provider minimum for non-final parts",
                self.part_size
            )));
        }
        if self.part_concurrency == 0 {
            return Err(FsError::InvalidConfig(
                "part_concurrency must be at least 1".to_owned(),
            ));
        }
        if self.part_concurrency > MAX_PART_CONCURRENCY {
            return Err(FsError::InvalidConfig(format!(
                "part_concurrency {} exceeds the sane maximum of {MAX_PART_CONCURRENCY} parts in flight",
                self.part_concurrency
            )));
        }
        Ok(())
    }
}

/// Which timestamps a caller wants written. every field is optional: `None`
/// leaves that timestamp as it is, so `SetTimes::default()` is a no-op and a
/// caller only says what actually changed.
#[derive(Clone, Copy, Debug, Default)]
pub struct SetTimes {
    /// Creation time.
    pub created: Option<SystemTime>,
    /// Last access time.
    pub accessed: Option<SystemTime>,
    /// Last write time (also what the adapter reports as change time).
    pub modified: Option<SystemTime>,
}

impl SetTimes {
    /// A change that touches one timestamp.
    #[must_use]
    pub fn modified(at: SystemTime) -> Self {
        Self {
            modified: Some(at),
            ..Self::default()
        }
    }
}

/// Pending local state for one entry, shared by every handle on it.
pub(crate) struct OpenEntry {
    pub(crate) id: EntryId,
    /// Handles currently open on this entry (synchronous decrement so a
    /// dropped handle can still do its bookkeeping).
    pub(crate) handles: AtomicUsize,
    /// How many of those may write. the staged bytes of an entry belong to
    /// them: the close of the *last* writer is the only close that publishes.
    pub(crate) writers: AtomicUsize,
    /// Closes in flight. an entry with one stays in the map even once its last
    /// handle is gone, so a fresh open cannot mint a second staging for a file
    /// whose bytes are being published right now.
    closing: AtomicUsize,
    /// Staging + the lock that serialises io for this file.
    pub(crate) state: Mutex<OpenState>,
}

impl OpenEntry {
    fn new(id: EntryId) -> Self {
        Self {
            id,
            handles: AtomicUsize::new(0),
            writers: AtomicUsize::new(0),
            closing: AtomicUsize::new(0),
            state: Mutex::new(OpenState { staging: None }),
        }
    }

    pub(crate) fn handle_count(&self) -> usize {
        self.handles.load(Ordering::SeqCst)
    }

    /// How many handles on this entry may write.
    pub(crate) fn writer_count(&self) -> usize {
        self.writers.load(Ordering::SeqCst)
    }

    /// Whether a close of this entry's work is still running.
    pub(crate) fn is_closing(&self) -> bool {
        self.closing.load(Ordering::SeqCst) > 0
    }

    /// Note that one close started, so no fresh open may take the entry over.
    pub(crate) fn close_started(&self) {
        self.closing.fetch_add(1, Ordering::SeqCst);
    }

    /// Note that one close finished.
    pub(crate) fn close_finished(&self) {
        self.closing.fetch_sub(1, Ordering::SeqCst);
    }

    /// Whether a handle opened with `access` may read this entry's staged
    /// bytes.
    ///
    /// staging is the writer's copy of the file: a handle that may write is
    /// (or may still become) that writer, and everybody else sees it only
    /// while a writer of *this* engine still holds the entry. a read-only
    /// handle on its own never sees it -- the bytes in a leftover staging file
    /// are the ones a dead run never confirmed.
    pub(crate) fn staging_visible_to(&self, access: Access) -> bool {
        access.can_write() || self.writer_count() > 0
    }
}

/// What an open entry holds locally.
pub(crate) struct OpenState {
    pub(crate) staging: Option<Staging>,
}

/// Everything the operations share.
pub(crate) struct Inner {
    pub(crate) index: SharedIndex,
    pub(crate) store: Arc<dyn ObjectStore>,
    pub(crate) cache: Arc<CacheEngine>,
    pub(crate) config: EngineConfig,
    pub(crate) block_size: u64,
    pub(crate) entries: Mutex<HashMap<EntryId, Arc<OpenEntry>>>,
    /// When each entry was last checked against the bucket (see
    /// [`crate::revalidate`]).
    pub(crate) revalidated: Mutex<crate::revalidate::Stamps>,
    /// The namespace catalog this mount mirrors into, when it has one. Managed
    /// mounts wire it; a native mount leaves it out (its keys are its paths).
    pub(crate) catalog: Option<Arc<s3drive_catalog::CatalogMirror>>,
    pub(crate) cancel: CancellationToken,
}

/// The file engine. Cheap to clone (`Arc` inside); share one per mount.
#[derive(Clone)]
pub struct FileEngine {
    pub(crate) inner: Arc<Inner>,
}

impl FileEngine {
    /// Wire the engine over an existing metadata store, object store and
    /// cache. the cache must have been built with
    /// [`crate::fetcher::block_fetcher`] over the *same* index and store, or
    /// reads would resolve keys against a different namespace.
    ///
    /// # Errors
    ///
    /// [`FsError::InvalidConfig`] for a part size below the provider
    /// minimum, io errors creating the staging directory.
    pub async fn new(
        index: impl crate::metadata::MetadataStore + Send + 'static,
        store: Arc<dyn ObjectStore>,
        cache: Arc<CacheEngine>,
        config: EngineConfig,
        cancel: CancellationToken,
    ) -> Result<Self> {
        config.validate()?;
        tokio::fs::create_dir_all(&config.staging_dir).await?;
        let block_size = cache.config().block_size;
        Ok(Self {
            inner: Arc::new(Inner {
                index: shared_index(index),
                store,
                cache,
                config,
                block_size,
                entries: Mutex::new(HashMap::new()),
                revalidated: Mutex::new(crate::revalidate::Stamps::default()),
                catalog: None,
                cancel,
            }),
        })
    }

    /// Wrap an already shared index (the usual case: the cache fetcher holds
    /// the same handle).
    ///
    /// # Errors
    ///
    /// as [`FileEngine::new`].
    pub async fn with_shared_index(
        index: SharedIndex,
        store: Arc<dyn ObjectStore>,
        cache: Arc<CacheEngine>,
        config: EngineConfig,
        cancel: CancellationToken,
    ) -> Result<Self> {
        config.validate()?;
        tokio::fs::create_dir_all(&config.staging_dir).await?;
        let block_size = cache.config().block_size;
        Ok(Self {
            inner: Arc::new(Inner {
                index,
                store,
                cache,
                config,
                block_size,
                entries: Mutex::new(HashMap::new()),
                revalidated: Mutex::new(crate::revalidate::Stamps::default()),
                catalog: None,
                cancel,
            }),
        })
    }
    /// The shared metadata handle this engine drives.
    #[must_use]
    pub fn index(&self) -> SharedIndex {
        Arc::clone(&self.inner.index)
    }

    /// Mirror namespace mutations into the bucket's catalog.
    ///
    /// Managed mounts wire this in; a native mount has nothing to mirror (its
    /// keys *are* its paths) and leaves it out. Call it on a fresh engine,
    /// before it is shared: the inner state is moved into an `Arc` at
    /// construction.
    ///
    /// # Errors
    ///
    /// [`FsError::InvalidConfig`] when the engine was already shared, which
    /// means the catalog would be silently dropped.
    pub fn with_catalog(mut self, catalog: Arc<s3drive_catalog::CatalogMirror>) -> Result<Self> {
        let inner = Arc::get_mut(&mut self.inner).ok_or_else(|| {
            FsError::InvalidConfig(
                "the catalog has to be wired in before the engine is shared".to_owned(),
            )
        })?;
        inner.catalog = Some(catalog);
        Ok(self)
    }

    /// The catalog this engine mirrors into, if any.
    #[must_use]
    pub fn catalog(&self) -> Option<&Arc<s3drive_catalog::CatalogMirror>> {
        self.inner.catalog.as_ref()
    }

    /// Write the whole tree to the bucket's catalog snapshot.
    ///
    /// The clean-close half of the catalog: one object a restore can read the
    /// whole namespace from. Returns how many entries the snapshot holds.
    ///
    /// # Errors
    ///
    /// [`s3drive_catalog::CatalogError::NotWired`] when this engine has no
    /// catalog, index failures while walking the tree, storage failures.
    pub async fn catalog_snapshot(
        &self,
    ) -> std::result::Result<usize, s3drive_catalog::CatalogError> {
        let Some(catalog) = self.inner.catalog.as_ref() else {
            return Err(s3drive_catalog::CatalogError::NotWired);
        };
        let entries = self
            .inner
            .catalog_entries()
            .await
            .map_err(|error| match error {
                FsError::Index(error) => s3drive_catalog::CatalogError::Metadata(
                    s3drive_metadata::MetadataError::Index(error),
                ),
                other => s3drive_catalog::CatalogError::Worker(other.to_string()),
            })?;
        let count = entries.len();
        catalog.write_snapshot(entries, SystemTime::now()).await?;
        Ok(count)
    }
    /// Engine configuration.
    #[must_use]
    pub fn config(&self) -> &EngineConfig {
        &self.inner.config
    }

    /// Bytes per cached block. Everything the engine reads, writes and
    /// localises is a whole number of these, and the number comes from the
    /// cache it was wired over.
    #[must_use]
    pub fn block_size(&self) -> u64 {
        self.inner.block_size
    }

    /// Open a file by logical path.
    ///
    /// The entry is checked against the bucket before the handle exists (see
    /// [`FileEngine::config`]'s `revalidate_on_open`): a size or revision
    /// another client moved is adopted here, so the caller is not handed the
    /// state of a file that nobody has looked at since.
    ///
    /// # Errors
    ///
    /// [`FsError::Index`] when the path does not resolve or names a
    /// directory, [`FsError::DeletePending`] when the entry is marked for
    /// deletion, [`FsError::NotFound`] when the object is gone from the
    /// bucket, io errors adopting a leftover staging file.
    pub async fn open(&self, path: &str, access: Access) -> Result<FileHandle> {
        let entry = self
            .inner
            .revalidate(self.inner.resolve(path).await?)
            .await?;
        self.attach(entry, access).await
    }

    /// Open a file by entry id (the WinFsp adapter's usual entry point).
    ///
    /// # Errors
    ///
    /// [`FsError::NotAFile`] for directories, [`FsError::DeletePending`] when
    /// the entry is marked for deletion, [`FsError::NotFound`] when the
    /// object is gone from the bucket.
    pub async fn open_entry(&self, entry: EntryRecord, access: Access) -> Result<FileHandle> {
        let entry = self.inner.revalidate(entry).await?;
        self.attach(entry, access).await
    }

    /// Turn a resolved (and now revalidated) entry into a handle.
    async fn attach(&self, entry: EntryRecord, access: Access) -> Result<FileHandle> {
        if entry.kind != EntryKind::File {
            return crate::observe::open(Err(FsError::NotAFile { id: entry.id }));
        }
        let open = crate::observe::open(self.inner.open_entry(entry.id, access.can_write()).await)?;
        Ok(FileHandle::new(
            Arc::clone(&self.inner),
            open,
            entry.id,
            access,
        ))
    }

    /// Metadata for one path, with the local (uncommitted) size overlaid so
    /// a pending write is visible to the API that asked for it.
    ///
    /// # Errors
    ///
    /// [`FsError::Index`] when the path does not resolve, [`FsError::NotFound`]
    /// when the object behind a committed entry is gone from the bucket.
    pub async fn getattr(&self, path: &str) -> Result<EntryRecord> {
        let entry = self
            .inner
            .revalidate(self.inner.resolve(path).await?)
            .await?;
        Ok(self.inner.with_pending_size(entry).await)
    }

    /// Metadata for one entry id, pending size overlaid.
    ///
    /// # Errors
    ///
    /// [`FsError::Index`] when the id is gone, [`FsError::NotFound`] when the
    /// object behind it is gone from the bucket.
    pub async fn getattr_by_id(&self, id: EntryId) -> Result<EntryRecord> {
        let entry = self.inner.revalidate(self.inner.entry(id).await?).await?;
        Ok(self.inner.with_pending_size(entry).await)
    }

    /// Look up one child name in a directory.
    ///
    /// # Errors
    ///
    /// [`FsError::Index`] for a bad name, a missing parent, or a file as
    /// parent.
    pub async fn lookup(&self, parent_path: &str, name: &str) -> Result<Option<EntryRecord>> {
        let parent = self.inner.resolve(parent_path).await?;
        if parent.kind != EntryKind::Directory {
            return Err(FsError::NotADirectory { id: parent.id });
        }
        let child = {
            let index = self.inner.index.lock().await;
            index.lookup_child(parent.id, name)?
        };
        match child {
            Some(child) => Ok(Some(self.inner.with_pending_size(child).await)),
            None => Ok(None),
        }
    }

    /// Direct children of a directory, pending sizes overlaid.
    ///
    /// # Errors
    ///
    /// [`FsError::Index`] for a missing entry or a file.
    pub async fn list(&self, path: &str) -> Result<Vec<EntryRecord>> {
        let dir = self.inner.resolve(path).await?;
        let children = {
            let index = self.inner.index.lock().await;
            index.list_children(dir.id)?
        };
        let mut out = Vec::with_capacity(children.len());
        for child in children {
            out.push(self.inner.with_pending_size(child).await);
        }
        Ok(out)
    }

    /// Create an empty file. it has no committed revision until a write is
    /// flushed, which is why the entry starts as `Revision::none()`.
    ///
    /// # Errors
    ///
    /// [`FsError::Index`] for collisions or a bad parent.
    pub async fn create_file(&self, parent_path: &str, name: &str) -> Result<EntryRecord> {
        let parent = self.inner.resolve(parent_path).await?;
        let created = {
            let mut index = self.inner.index.lock().await;
            index.create_file(parent.id, name, 0, Revision::none(), SystemTime::now())?
        };
        self.inner.mirror_entry(created.id).await;
        Ok(created)
    }

    /// Create a directory.
    ///
    /// # Errors
    ///
    /// [`FsError::Index`] for collisions or a bad parent.
    pub async fn create_dir(&self, parent_path: &str, name: &str) -> Result<EntryRecord> {
        let parent = self.inner.resolve(parent_path).await?;
        let created = {
            let mut index = self.inner.index.lock().await;
            index.create_dir(parent.id, name, SystemTime::now())?
        };
        self.inner.mirror_entry(created.id).await;
        Ok(created)
    }

    /// Delete a path. files are marked delete-pending, then finished right
    /// away unless a handle is open; directories must be empty.
    ///
    /// # Errors
    ///
    /// [`FsError::Index`] for a missing entry, a non-empty directory, or a
    /// second delete; conflict errors as the commit classifier
    /// (`error::classify_commit`) maps them.
    pub async fn remove(&self, path: &str) -> Result<()> {
        let entry = self.inner.resolve(path).await?;
        crate::observe::write(self.inner.delete_entry(entry).await)
    }

    /// Mark an entry delete-pending (windows `set_delete`): the name stays
    /// taken, the handles that already have it keep working, no new open is
    /// accepted, and nothing is removed from the bucket yet.
    ///
    /// # Errors
    ///
    /// [`FsError::Index`] for a missing entry, the root, a non-empty
    /// directory, or an entry that is already marked.
    pub async fn mark_delete(&self, id: EntryId) -> Result<EntryRecord> {
        let entry = self.inner.entry(id).await?;
        self.inner.mark_delete(entry).await
    }

    /// Finish a marking from [`FileEngine::mark_delete`] (windows
    /// `cleanup`). while a handle is still open the delete stays
    /// [`DeleteOutcome::Deferred`] and the last close purges it; repeated
    /// calls are idempotent.
    ///
    /// # Errors
    ///
    /// [`FsError::Index`] when the entry is not delete-pending,
    /// [`FsError::Conflict`] when the object moved under the base revision.
    pub async fn finish_defer(&self, id: EntryId) -> Result<DeleteOutcome> {
        crate::observe::write(self.inner.finish_defer(id).await)
    }

    /// Take a delete marking back: the entry is active and its name usable
    /// again. refused once the delete reached the bucket.
    ///
    /// # Errors
    ///
    /// [`FsError::Index`] when the entry is not delete-pending,
    /// [`FsError::Metadata`] when the delete operation is past the point of
    /// no return.
    pub async fn cancel_delete(&self, id: EntryId) -> Result<EntryRecord> {
        self.inner.cancel_delete(id).await
    }

    /// Write the entry's timestamps (windows `set_basic_info`). the index is
    /// the only place times live: nothing is sent to the bucket, and the
    /// revision does not move, because a timestamp is not file content.
    ///
    /// # Errors
    ///
    /// [`FsError::Index`] for an unknown id, [`FsError::Metadata`] for a
    /// value outside the storable range.
    pub async fn set_times(&self, id: EntryId, times: SetTimes) -> Result<EntryRecord> {
        let mut index = self.inner.index.lock().await;
        Ok(index.set_times(id, times.created, times.accessed, times.modified)?)
    }

    /// Rename an entry, or move it to another directory, or both (windows
    /// `rename`). index-only in managed mode: the object key is id-shaped,
    /// so the bucket is not touched and the whole change is one index
    /// transaction.
    ///
    /// # Errors
    ///
    /// [`FsError::Unsupported`] on a native mount, [`FsError::Index`] for the
    /// root, a cyclic move, a name/case collision or a delete-pending entry.
    pub async fn rename(
        &self,
        id: EntryId,
        new_parent: EntryId,
        new_name: &str,
    ) -> Result<EntryRecord> {
        self.inner.rename_entry(id, new_parent, new_name).await
    }

    /// Force a commit of whatever the entry has staged, without closing a
    /// handle. also the manual entry point after a conflict was resolved.
    ///
    /// # Errors
    ///
    /// conflicts and storage failures, see [`FileHandle::flush`].
    pub async fn flush_entry(&self, id: EntryId) -> Result<EntryRecord> {
        self.inner.flush_entry(id).await
    }

    /// How many entries currently hold local open state. a mount reports this
    /// as a gauge; nothing may leave an entry behind here without a handle.
    pub async fn local_state_count(&self) -> usize {
        self.inner.entries.lock().await.len()
    }

    /// Cancel every in-flight store/cache call of this engine.
    pub fn cancel(&self) {
        self.inner.cancel.cancel();
    }
}

impl Inner {
    /// Run one object-store call under the configured per-call deadline.
    ///
    /// the store gets a child token, so cancelling the mount still reaches
    /// it. when the deadline expires the child token trips first — that is
    /// the safe point an adapter checks between retries — and the future is
    /// dropped after it, because "stop waiting" has to actually stop. the
    /// caller sees [`FsError::Timeout`] and nothing local moves: whoever
    /// called has already journaled the operation, so recovery resumes it.
    ///
    /// # Errors
    ///
    /// [`FsError::Timeout`] on expiry, [`FsError::Cancelled`] when the mount
    /// token did the cancelling, the store's own failure otherwise.
    pub(crate) async fn bounded<'a, T, F>(&'a self, operation: &'static str, call: F) -> Result<T>
    where
        F: FnOnce(CancellationToken) -> BoxFuture<'a, std::result::Result<T, StorageError>>,
    {
        if self.cancel.is_cancelled() {
            return Err(FsError::Cancelled);
        }
        let token = self.cancel.child_token();
        let future = call(token.clone());
        let outcome = match self.config.store_timeout {
            Some(limit) => match tokio::time::timeout(limit, future).await {
                Ok(outcome) => outcome,
                Err(_) => {
                    token.cancel();
                    return Err(FsError::Timeout { operation, limit });
                }
            },
            None => future.await,
        };
        match outcome {
            Ok(value) => Ok(value),
            Err(StorageError::Cancelled) if self.cancel.is_cancelled() => Err(FsError::Cancelled),
            Err(error) => Err(error.into()),
        }
    }

    /// Where this entry's staging file lives.
    pub(crate) fn staging_path(&self, id: EntryId) -> PathBuf {
        self.config.staging_dir.join(format!("{id}.stage"))
    }

    /// Fetch an entry, cloning out of the index lock.
    pub(crate) async fn entry(&self, id: EntryId) -> Result<EntryRecord> {
        let started = std::time::Instant::now();
        let index = self.index.lock().await;
        let result = index.get(id).map_err(FsError::from);
        crate::observe::metadata(started);
        result
    }

    /// Fetch an entry, `None` if it is gone.
    pub(crate) async fn entry_opt(&self, id: EntryId) -> Result<Option<EntryRecord>> {
        let started = std::time::Instant::now();
        let index = self.index.lock().await;
        let result = index.get_entry(id).map_err(FsError::from);
        crate::observe::metadata(started);
        result
    }

    /// Resolve a logical path from the root.
    pub(crate) async fn resolve(&self, path: &str) -> Result<EntryRecord> {
        let started = std::time::Instant::now();
        let index = self.index.lock().await;
        let result = index.resolve_path_str(path).map_err(FsError::from);
        crate::observe::metadata(started);
        result
    }

    /// Overlay the pending local size, if any, onto an entry record. a file
    /// being written reports the size it will have, not the size it had.
    ///
    /// a writer that is *closing* counts too: its bytes are confirmed and the
    /// commit that publishes them is already running, so the size the file will
    /// have is the staged one. without that, the window between `close` and the
    /// commit -- milliseconds against a bucket in memory, seconds against a real
    /// one -- reports the size from before the write, and an application that
    /// writes a file and immediately maps or stats it gets a stale length.
    ///
    /// without a live writer or a close in flight, whatever staging is around is
    /// a leftover nobody has confirmed (a crash, a dropped handle, a commit that
    /// failed), and the committed size is the honest answer.
    pub(crate) async fn with_pending_size(&self, mut entry: EntryRecord) -> EntryRecord {
        if entry.kind != EntryKind::File {
            return entry;
        }
        let open = {
            let map = self.entries.lock().await;
            map.get(&entry.id).cloned()
        };
        let Some(open) = open else { return entry };
        if open.writer_count() == 0 && !open.is_closing() {
            return entry;
        }
        let state = open.state.lock().await;
        if let Some(staging) = state.staging.as_ref()
            && !staging.is_pristine(entry.size)
        {
            entry.size = staging.size;
        }
        entry
    }

    /// Get or create the shared open state for an entry, adopting any staging
    /// left behind by an earlier run when the caller may write. a delete-
    /// pending entry is refused here, which is the one door both `open` and
    /// the adapter's entry-by-id open come through.
    ///
    /// `admit_staging` is the caller's write access. a leftover staging file
    /// holds bytes a *writer* staged and never confirmed, so only a handle
    /// that could have written them -- and could still commit them -- takes
    /// them over. a read-only open leaves them on disk and reads the committed
    /// revision instead, which is what keeps a read from being a write.
    ///
    /// the entry is registered before its staging is adopted: adoption then
    /// runs under that entry's own state lock, not under the map's, so a slow
    /// staging file for one file does not park an open on another.
    pub(crate) async fn open_entry(
        &self,
        id: EntryId,
        admit_staging: bool,
    ) -> Result<Arc<OpenEntry>> {
        // the stored state, not the caller's record: a marking that landed
        // after the caller resolved the path still has to keep it out.
        if self.entry(id).await?.is_delete_pending() {
            return Err(FsError::DeletePending { id });
        }
        let existing = {
            let map = self.entries.lock().await;
            map.get(&id).cloned()
        };
        let open = match existing {
            Some(open) => open,
            None => {
                let open = Arc::new(OpenEntry::new(id));
                self.entries.lock().await.insert(id, Arc::clone(&open));
                open
            }
        };
        if admit_staging {
            let mut state = open.state.lock().await;
            self.adopt_staging(id, &mut state).await?;
        }
        Ok(open)
    }

    /// Drop an entry's open state once its last use is over.
    pub(crate) async fn forget_entry(&self, id: EntryId) {
        let mut map = self.entries.lock().await;
        if map
            .get(&id)
            .is_some_and(|open| open.handle_count() == 0 && !open.is_closing())
        {
            map.remove(&id);
        }
    }

    /// Take over a staging file that survived a restart into `state`. callers
    /// hold the entry's state lock: adoption is per entry, and a second caller
    /// finds the staging already in place instead of opening it twice.
    ///
    /// only a handle that may write asks for this (see
    /// [`Inner::open_entry`]): the bytes were staged by a writer, and reading
    /// them is the writer's privilege until they are committed.
    async fn adopt_staging(&self, id: EntryId, state: &mut OpenState) -> Result<()> {
        if state.staging.is_some() {
            return Ok(());
        }
        let path = self.staging_path(id);
        let row = {
            let index = self.index.lock().await;
            index.get_staging(&path)?
        };
        let Some(row) = row else { return Ok(()) };
        if !row.dirty && row.dirty_ranges.is_empty() {
            return Ok(());
        }
        if tokio::fs::metadata(&path).await.is_err() {
            return Ok(());
        }
        state.staging = Some(Staging::adopt(path, row.size, row.dirty_ranges).await?);
        Ok(())
    }
}
