//! Namespace core for S3Drive: turning S3 bucket keys into a windows-safe
//! tree, and back.
//!
//! S3 is not a filesystem. keys like `projects/game/src/main.rs` imply
//! directories that do not really exist, there are no empty directories, no
//! atomic rename, and windows rejects names S3 happily stores (`CON.txt`,
//! trailing dots, `<>:"|?*`, ...). this crate is the layer that makes those
//! translations *predictable* instead of surprising:
//!
//! - [`path`] — windows name validation and [`LogicalPath`]. every bad name
//!   is a typed [`ValidationError`]; nothing is ever silently renamed,
//!   truncated, or "fixed up".
//! - [`case`] — [`CasePolicy`]: case-insensitive comparison (the windows
//!   default, with collision detection) or exact comparison (native mode).
//! - [`mapping`] — the two modes. **native**: bucket key <-> path under a
//!   configurable prefix, 1:1. **managed**: the index is authoritative,
//!   file data lives at `.s3drive/data/<entry-id>` and paths live in index
//!   entries, so directory rename is an index-only operation.
//! - [`index`] — the metadata model ([`EntryRecord`]: stable id, parent,
//!   name, kind, size, creation/access/write times, etag/version-id
//!   revision, object key, lifecycle state) plus [`NamespaceIndex`] and its
//!   full in-memory implementation [`InMemoryIndex`] (BTreeMap-backed).
//!   delete is two-phase windows-style: [`NamespaceIndex::delete`] marks
//!   delete-pending, [`NamespaceIndex::purge`] actually removes.
//!
//! scope: one bucket, one mount. chunking and multi-bucket federation are
//! other crates' problems and intentionally absent here.

#![warn(missing_docs)]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

pub mod case;
pub mod error;
pub mod index;
pub mod mapping;
pub mod path;

pub use case::CasePolicy;
pub use error::{
    EntryIdParseError, IndexError, MappingError, NamespaceError, Result, ValidationError,
};
pub use index::{
    EntryId, EntryKind, EntryRecord, EntryState, InMemoryIndex, NamespaceIndex, Revision,
};
pub use mapping::{
    DEFAULT_SERVICE_PREFIX, MAX_KEY_BYTES, ManagedConfig, ManagedMapper, NamespaceMapper,
    NamespaceMode, NativeConfig, NativeMapper, SERVICE_DATA_DIR, SERVICE_INDEX_DIR,
};
pub use path::{
    LogicalPath, MAX_PATH_CHARS, MAX_SEGMENT_CHARS, is_reserved_device_name, validate_segment,
};
