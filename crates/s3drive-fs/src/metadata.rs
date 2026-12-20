//! The metadata seam and the two revision spellings.
//!
//! the engine drives three traits from `s3drive-metadata` (namespace index,
//! journal, staging registry) and they are always the same object: one
//! sqlite connection, one transactional view. so it takes *one* trait that
//! is their union, behind one async mutex -- and the rule that keeps the
//! lock ordering sane is that nothing takes this mutex and then an entry
//! lock (see `engine::Inner`).
//!
//! the revision conversion lives here because namespace and storage spell
//! an etag differently on purpose: the index stores it unquoted (one
//! canonical form for comparisons), the object store keeps the provider's
//! bytes verbatim, quotes included, because `If-Match` must echo them. the
//! two helpers below are the only places that cross that line.

use std::sync::Arc;

use s3drive_core::{Etag, Revision as StorageRevision};
use s3drive_metadata::{JournalStore, NamespaceStore, StagingStore};
use s3drive_namespace::Revision as EntryRevision;
use tokio::sync::Mutex;

use crate::error::Result;

/// The three metadata contracts the engine needs from one object.
pub trait MetadataStore: NamespaceStore + JournalStore + StagingStore {}

impl<T> MetadataStore for T where T: NamespaceStore + JournalStore + StagingStore {}

/// Shared metadata handle: one connection behind one async mutex.
///
/// `Box<dyn ...>` rather than `dyn ...` because a struct does not unsize
/// itself -- `Mutex<T>` has no `CoerceUnsized` impl, so the object has to be
/// boxed before it goes in.
pub type SharedIndex = Arc<Mutex<Box<dyn MetadataStore + Send>>>;

/// Wrap a concrete metadata store for sharing.
pub fn shared_index(index: impl MetadataStore + Send + 'static) -> SharedIndex {
    Arc::new(Mutex::new(Box::new(index)))
}

/// Entry revision (unquoted etag) -> storage revision (provider-verbatim
/// etag). quotes are re-added here and nowhere else.
///
/// # Errors
///
/// [`crate::FsError::Core`] if the etag cannot be a valid [`Etag`] (control
/// characters, spaces).
pub fn storage_revision(revision: &EntryRevision) -> Result<StorageRevision> {
    let etag = match &revision.etag {
        Some(raw) => Some(Etag::new(format!("\"{}\"", raw.trim().trim_matches('"')))?),
        None => None,
    };
    Ok(StorageRevision {
        etag,
        version_id: revision.version_id.clone(),
    })
}

/// Storage revision -> entry revision, dropping the provider quotes so the
/// index keeps one canonical spelling.
#[must_use]
pub fn entry_revision(revision: &StorageRevision) -> EntryRevision {
    EntryRevision {
        etag: revision
            .etag
            .as_ref()
            .map(|etag| etag.as_str().trim().trim_matches('"').to_owned())
            .filter(|etag| !etag.is_empty()),
        version_id: revision.version_id.clone(),
    }
}
