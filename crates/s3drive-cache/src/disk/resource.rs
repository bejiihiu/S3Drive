//! The cachegirl seam: the manager that owns the instance directory, the
//! namespace block files are created in, and the mapping of its errors onto
//! the cache error type.
//!
//! Registration lives here because it is the only place that asks cachegirl
//! to mint a resource handle; everything that merely holds or releases one
//! uses what this module hands out.

use std::path::PathBuf;
use std::sync::Arc;

use cachegirl::{
    AsyncNamespace, AsyncTempManager, CreateOptions, FileResource, Ownership, RecoveryPolicy,
    Registry,
};

use crate::error::CacheError;
use crate::key::BlockKey;

use super::{DiskCache, INSTANCE_ID, NAMESPACE};

/// Map a cachegirl error onto the cache error type. Registration, lease and
/// backend failures are bookkeeping problems, not fetch failures, so they
/// land in the internal variant with the crate's message preserved.
pub(super) fn internal(e: cachegirl::Error) -> CacheError {
    CacheError::Internal(e.to_string())
}

/// Build the manager for `root` with startup recovery on.
pub(super) async fn open_manager(root: PathBuf) -> Result<AsyncTempManager, CacheError> {
    AsyncTempManager::builder()
        .root(root)
        .create_if_missing(true)
        .instance_id(INSTANCE_ID)
        .recovery_policy(RecoveryPolicy::OnStartup)
        .cleanup_on_start(true)
        .build()
        .await
        .map_err(internal)
}

/// The namespace block files live in, plus the registry that tracks them.
pub(super) async fn open_namespace(
    manager: &AsyncTempManager,
) -> Result<(AsyncNamespace, Arc<Registry>), CacheError> {
    let namespace = manager.namespace(NAMESPACE).await.map_err(internal)?;
    Ok((namespace, manager.registry()))
}

impl DiskCache {
    /// Create (and register) the block's data file, checking that cachegirl
    /// really put it where the rest of this module looks for it.
    pub(super) async fn register(&self, key: &BlockKey) -> Result<FileResource, CacheError> {
        let resource = self
            .namespace
            .create_file_with(
                &Self::resource_name(key),
                CreateOptions::new().ownership(Ownership::Leased),
            )
            .await
            .map_err(internal)?;
        let expected = self.data_path(key);
        if resource.path() != expected {
            let placed = resource.path().to_path_buf();
            let _ = self.namespace.release(resource.id()).await;
            return Err(CacheError::Internal(format!(
                "cachegirl placed the block at {} where the cache expects {}",
                placed.display(),
                expected.display()
            )));
        }
        Ok(resource)
    }
}
