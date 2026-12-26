//! Where the pool learns an object's logical path: the mount's own index.
//!
//! The chunk store is built before the index is shared (the recovery pass owns
//! the raw handle until the journal is settled), so this carries a slot that is
//! filled once, right after `shared_index`. Before that the answer is `None` --
//! the trait's own "no path known, so no rule matches" -- and no store call can
//! happen before the volume exists.

use std::sync::OnceLock;

use s3drive_chunk::LogicalPathResolver;
use s3drive_core::ObjectKey;
use s3drive_fs::SharedIndex;
use s3drive_namespace::{EntryId, ManagedConfig};

/// Resolves a managed `s3drive/data/<entry id>` key to its logical path.
pub(crate) struct IndexPaths {
    data_prefix: String,
    index: OnceLock<SharedIndex>,
}

impl IndexPaths {
    /// The resolver for a managed namespace.
    pub(crate) fn new(managed: &ManagedConfig) -> Self {
        Self {
            data_prefix: managed.data_prefix(),
            index: OnceLock::new(),
        }
    }

    /// Give it the index. Called once, after the journal is settled.
    pub(crate) fn attach(&self, index: SharedIndex) {
        let _ = self.index.set(index);
    }
}

impl LogicalPathResolver for IndexPaths {
    fn path_of(&self, key: &ObjectKey) -> Option<String> {
        // only data objects have a path: a directory-index record or a control
        // key matches no directory rule, and pretending otherwise would put
        // policy decisions on keys that are not files
        let id = key.as_str().strip_prefix(self.data_prefix.as_str())?;
        let id: EntryId = id.parse().ok()?;
        let index = self.index.get()?;
        // `try_lock`, never `lock`: this runs on a store call, which on a live
        // mount is a dispatcher thread. A busy index answers "no path known" --
        // the one honest answer that does not park a thread that Windows is
        // waiting on.
        let guard = index.try_lock().ok()?;
        let path = guard.path_of(id).ok()?;
        let posix = path.to_posix();
        (!posix.is_empty()).then_some(posix)
    }
}
