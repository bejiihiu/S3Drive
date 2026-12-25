//! The catalog side of the engine: what a managed mount tells the bucket.
//!
//! Managed data objects are named by entry id, so the tree only exists where
//! the index says it does. This module is the half that keeps a copy of that
//! tree in the bucket: one record per namespace mutation, one snapshot when
//! the volume lets go.
//!
//! ## why the write happens inline
//!
//! [`Inner::mirror_entry`] runs inside the operation that changed the entry,
//! and it is awaited. The alternative — a queue drained later — trades one
//! small object write per mutation for a catalog that lags by a session, and a
//! mount that is killed never gets its queue drained at all. Deletes and
//! commits already talk to the store on the same path, so a directory create
//! is the only operation that pays a new round trip.
//!
//! ## best effort, counted
//!
//! A failed catalog write never fails the filesystem operation: the create
//! already happened locally, and turning it into a Windows error because a
//! mirror object did not land would be the worse lie. The mirror counts the
//! failure and remembers the last one, and the mount prints it — a stale
//! catalog is visible, not silent.

use s3drive_catalog::CatalogEntry;
use s3drive_namespace::{EntryId, EntryRecord, IndexError, LogicalPath};

use crate::engine::Inner;
use crate::error::{FsError, Result};

impl Inner {
    /// Mirror one entry into the bucket's catalog, if this mount has one.
    ///
    /// Called after a mutation succeeded locally. A missing entry (a purge
    /// that raced this call) is nothing to mirror; a failed write is counted
    /// by the mirror.
    pub(crate) async fn mirror_entry(&self, id: EntryId) {
        let Some(catalog) = self.catalog.as_ref() else {
            return;
        };
        let loaded = self.entry_with_path(id).await;
        if let Some((record, path)) = loaded {
            let _ = catalog.record(&record, &path).await;
        }
    }

    /// Drop one entry's catalog record after a purge.
    pub(crate) async fn mirror_forget(&self, id: EntryId) {
        let Some(catalog) = self.catalog.as_ref() else {
            return;
        };
        let _ = catalog.forget(id).await;
    }

    /// Every entry of the tree, parents before children, with the path each
    /// one has now.
    ///
    /// # Errors
    ///
    /// index failures while walking, or a name that cannot join its parent
    /// path (a name the index would have refused in the first place).
    pub(crate) async fn catalog_entries(&self) -> Result<Vec<CatalogEntry>> {
        let root = {
            let index = self.index.lock().await;
            index.root_id()
        };
        let mut out = Vec::new();
        let mut stack = vec![(root, LogicalPath::root())];
        while let Some((dir_id, path)) = stack.pop() {
            let children = {
                let index = self.index.lock().await;
                index.list_children(dir_id).map_err(FsError::from)?
            };
            for child in children.into_iter().rev() {
                let child_path = joined(&path, &child.name)?;
                out.push(CatalogEntry::of(&child, &child_path));
                if child.is_directory() {
                    stack.push((child.id, child_path));
                }
            }
        }
        Ok(out)
    }

    /// One entry and its path, or nothing when it is gone.
    async fn entry_with_path(&self, id: EntryId) -> Option<(EntryRecord, LogicalPath)> {
        let index = self.index.lock().await;
        let record = index.get_entry(id).ok().flatten()?;
        let path = index.path_of(id).ok()?;
        Some((record, path))
    }
}

/// `parent/name`, with a name the index would have refused reported as the
/// index error it is.
fn joined(parent: &LogicalPath, name: &str) -> Result<LogicalPath> {
    parent
        .join(name)
        .map_err(|error| FsError::Index(IndexError::from(error)))
}
