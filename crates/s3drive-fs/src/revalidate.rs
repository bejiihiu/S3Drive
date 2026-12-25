//! Catching up with the bucket: what an open (or a `getattr`) does before it
//! trusts the index.
//!
//! The index is a *cache* of the bucket that only the mount itself writes:
//! a commit lands a new etag here, and nothing else does. Another client, a
//! lifecycle rule or a console click moves the object while this mount is
//! running, and until somebody looks, the entry still claims the size and the
//! revision it had. So the first look at a file — not every read, that would
//! be a `head` per block — re-reads the object's metadata and, if the
//! revision moved, adopts it: size, revision, modified time. The adopted
//! revision is also the base of the *next* commit, which is what keeps the
//! first write after somebody else's change from bouncing off a base nobody
//! holds any more.
//!
//! Three rules keep it honest:
//!
//! - **a live writer owns the file.** an entry with a writer holding staged
//!   bytes is not revalidated: the writer committed to a base, and adopting a
//!   fresher one behind its back would turn its commit into a silent
//!   overwrite instead of a conflict;
//! - **an uncommitted entry has nothing to compare.** a file created here and
//!   never committed has no etag; there is no object to ask about;
//! - **the bucket is a hint, the index is the answer.** a `head` that fails
//!   for any reason other than "it is gone" leaves the entry as it was: a
//!   dead endpoint must not cost an open. a `head` that says the object is
//!   gone is a typed [`FsError::NotFound`], never an empty file.
//!
//! No timers: the ttl is checked against the time of the *last* head when an
//! access asks, so a volume nobody touches asks nothing.

use std::collections::HashMap;
use std::time::{Duration, Instant, SystemTime};

use s3drive_core::ObjectKey;
use s3drive_namespace::{EntryKind, EntryRecord};
use s3drive_storage::{HeadRequest, StorageError};

use crate::engine::Inner;
use crate::error::{FsError, Result};
use crate::metadata::entry_revision;

/// How many entries keep a "when did we last look" stamp. Past this the map
/// is dropped whole: it is a shortcut, and losing it costs one `head`.
const STAMP_CAPACITY: usize = 8_192;

/// When each entry was last checked against the bucket. In memory only: a
/// restart re-checks everything once, which is the safe direction.
#[derive(Default)]
pub(crate) struct Stamps(HashMap<s3drive_namespace::EntryId, Instant>);

impl Stamps {
    /// Whether this entry is due for a check under `ttl`, recording the
    /// attempt. `ttl` of zero means "every time".
    fn due(&mut self, id: s3drive_namespace::EntryId, ttl: Duration) -> bool {
        let now = Instant::now();
        if let Some(last) = self.0.get(&id).copied()
            && now.duration_since(last) < ttl
        {
            return false;
        }
        if self.0.len() >= STAMP_CAPACITY {
            self.0.clear();
        }
        self.0.insert(id, now);
        true
    }
}

impl Inner {
    /// Bring one entry up to date with the bucket, if the policy and the ttl
    /// say this look is the one that asks.
    ///
    /// Returns the entry to use from here on: the adopted one when the object
    /// moved, the given one otherwise. Failures other than "the object is
    /// gone" are logged and swallowed — see the module docs.
    ///
    /// # Errors
    ///
    /// [`FsError::NotFound`] when the object the entry names is no longer in
    /// the bucket, plus the index/storage failures that updating an entry can
    /// produce.
    pub(crate) async fn revalidate(&self, entry: EntryRecord) -> Result<EntryRecord> {
        if !self.config.revalidate_on_open
            || entry.kind != EntryKind::File
            || entry.is_delete_pending()
            || entry.revision.etag.is_none()
        {
            return Ok(entry);
        }
        if self.locally_written(entry.id).await {
            return Ok(entry);
        }
        if !self
            .revalidated
            .lock()
            .await
            .due(entry.id, self.config.revalidate_ttl)
        {
            return Ok(entry);
        }
        let key = ObjectKey::new(entry.object_key.clone())?;
        let head = self
            .bounded("revalidate", |token| {
                self.store.head(HeadRequest::new(key), token)
            })
            .await;
        match head {
            Ok(meta) => {
                let revision = entry_revision(&meta.revision);
                if revision == entry.revision && meta.size == entry.size {
                    return Ok(entry);
                }
                // the object's own time, not ours: somebody else wrote it, and
                // reporting the moment we noticed would make every external
                // change look like it happened while the user was watching
                let at = meta.last_modified.unwrap_or_else(SystemTime::now);
                let mut index = self.index.lock().await;
                Ok(index.update_file(entry.id, meta.size, revision, at)?)
            }
            Err(FsError::Storage(StorageError::NotFound { .. })) => {
                Err(FsError::NotFound { id: entry.id })
            }
            Err(error) => {
                tracing::warn!(
                    entry = %entry.id,
                    error = %error,
                    "revalidation could not reach the bucket; the index stands"
                );
                Ok(entry)
            }
        }
    }

    /// Whether a writer of this engine holds uncommitted bytes for the entry.
    /// Such a write keeps the base it started from.
    async fn locally_written(&self, id: s3drive_namespace::EntryId) -> bool {
        let map = self.entries.lock().await;
        map.get(&id)
            .is_some_and(|open| open.writer_count() > 0 || open.is_closing())
    }
}
