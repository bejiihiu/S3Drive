//! Typed errors for path validation, key mapping, and index operations.
//!
//! every failure here is explicit. nothing silently renames, truncates, or
//! "fixes" a bad name for you — if you hand us `CON.txt` you get an error
//! naming the reserved device, not a surprise `CON_.txt` on disk.

use crate::index::{EntryId, EntryState};

/// Something is wrong with a user-visible path or a single path segment.
///
/// these errors only describe *shape* problems (bad chars, too long,
/// traversal, ...). "not found" and "already exists" live in [`IndexError`].
#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub enum ValidationError {
    /// A segment between separators was empty (`a//b`, a trailing slash, ...).
    #[error("empty path segment")]
    EmptySegment,
    /// The path `"."` refers to the current directory; it is not a name.
    #[error("segment {segment:?} is \".\", which is not a file name")]
    DotSegment {
        /// The offending segment, verbatim.
        segment: String,
    },
    /// The path `".."` would escape the volume root.
    #[error("segment {segment:?} is \"..\" (parent traversal is not allowed)")]
    ParentTraversal {
        /// The offending segment, verbatim.
        segment: String,
    },
    /// A character Windows forbids in a name: `< > : " | ? *` or a separator.
    #[error("segment {segment:?} contains invalid character {character:?}")]
    InvalidCharacter {
        /// The offending segment, verbatim.
        segment: String,
        /// The first invalid character found.
        character: char,
    },
    /// A control character (U+0000..=U+001F, or DEL) inside a name.
    #[error("segment {segment:?} contains control character U+{codepoint:04X}")]
    ControlCharacter {
        /// The offending segment, verbatim.
        segment: String,
        /// Codepoint of the first control character found.
        codepoint: u32,
    },
    /// Windows strips and/or rejects a trailing dot or space in a name.
    #[error("segment {segment:?} ends with {character:?}, which Windows forbids")]
    TrailingCharacter {
        /// The offending segment, verbatim.
        segment: String,
        /// The trailing character (`.` or `' '`).
        character: char,
    },
    /// `CON`, `PRN`, `AUX`, `NUL`, `COM1`..=`COM9`, `LPT1`..=`LPT9`, with any
    /// extension — e.g. `CON.txt` is reserved too.
    #[error("segment {segment:?} is a reserved Windows device name")]
    ReservedDeviceName {
        /// The offending segment, verbatim.
        segment: String,
    },
    /// A single segment is longer than the NTFS component limit.
    #[error("segment is {len} characters, over the {max}-character limit")]
    SegmentTooLong {
        /// Length of the segment in characters.
        len: usize,
        /// Maximum allowed length in characters.
        max: usize,
    },
    /// The whole relative path is longer than the long-path ceiling.
    #[error("path is {len} characters, over the {max}-character limit")]
    PathTooLong {
        /// Length of the path in characters (including separators).
        len: usize,
        /// Maximum allowed length in characters.
        max: usize,
    },
    /// Absolute paths (`/a`, `\a`, `C:\a`, `C:a`, UNC) are not volume-relative.
    #[error("path {path:?} is absolute; only volume-relative paths are accepted")]
    AbsolutePath {
        /// The offending path, verbatim.
        path: String,
    },
    /// A file path was required but the (legitimate) root path was given.
    #[error("empty path: a non-root path was required")]
    EmptyPath,
}

/// Something is wrong with the translation between logical paths and S3 keys.
#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub enum MappingError {
    /// The path itself is invalid; see [`ValidationError`].
    #[error(transparent)]
    Validation(#[from] ValidationError),
    /// The bucket key would exceed the 1024-byte S3 key limit.
    #[error("object key is {len} bytes, over the {max}-byte S3 key limit")]
    KeyTooLong {
        /// Length of the would-be key in UTF-8 bytes.
        len: usize,
        /// Maximum allowed key length in bytes.
        max: usize,
    },
    /// A bucket key that does not sit under the configured native prefix.
    #[error("key {key:?} is outside the configured prefix {prefix:?}")]
    KeyOutsidePrefix {
        /// The offending bucket key, verbatim.
        key: String,
        /// The configured prefix (normalized, with trailing `/` unless empty).
        prefix: String,
    },
    /// An empty key; S3 keys are non-empty strings on every real provider.
    #[error("empty object key")]
    EmptyKey,
    /// A managed-mode service key was passed where a user path was expected.
    /// Service keys resolve to entries by id via the index, not by parsing.
    #[error("key {key:?} is a managed service key, not a user path")]
    ServiceKey {
        /// The offending bucket key, verbatim.
        key: String,
    },
    /// A non-service key in a managed bucket. Managed buckets are dedicated:
    /// plain keys there are foreign objects, not namespace entries.
    #[error("key {key:?} is not a managed namespace object (service prefix {service_prefix:?})")]
    NotManagedKey {
        /// The offending bucket key, verbatim.
        key: String,
        /// The managed service prefix in effect.
        service_prefix: String,
    },
    /// A user path whose first segments collide with the service prefix
    /// (e.g. `.s3drive/evil.txt` in managed mode) would shadow service data.
    #[error("user path {path:?} collides with the managed service prefix {service_prefix:?}")]
    ReservedServicePath {
        /// The offending user path, rendered with `/` separators.
        path: String,
        /// The service prefix it collides with.
        service_prefix: String,
    },
    /// A service key that does not have the expected `<prefix>/<kind>/<id>` shape.
    #[error("invalid service key {key:?}: {reason}")]
    InvalidServiceKey {
        /// The offending bucket key, verbatim.
        key: String,
        /// Why it is not a valid service key.
        reason: String,
    },
}

/// Something went wrong inside the namespace index itself.
#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub enum IndexError {
    /// The path or name is invalid; see [`ValidationError`].
    #[error(transparent)]
    Validation(#[from] ValidationError),
    /// The path cannot be mapped to a legal bucket key; see [`MappingError`].
    #[error(transparent)]
    Mapping(#[from] MappingError),
    /// No entry with this id exists (never created, or already purged).
    #[error("entry {id} not found")]
    EntryNotFound {
        /// The missing entry id.
        id: EntryId,
    },
    /// The parent id does not name an existing entry.
    #[error("parent entry {id} not found")]
    ParentNotFound {
        /// The missing parent id.
        id: EntryId,
    },
    /// Path resolution stopped at this segment: no such child.
    #[error("path {path:?} not found at segment {segment:?}")]
    NotFound {
        /// The full path that was being resolved, rendered with `/`.
        path: String,
        /// The first segment that did not resolve.
        segment: String,
    },
    /// An operation that needs a directory was handed a file (or vice versa
    /// in the message payload `expected`).
    #[error("entry {id} is not a directory")]
    NotDirectory {
        /// The offending entry id.
        id: EntryId,
    },
    /// A sibling with exactly this name already exists (case-sensitive mode).
    #[error("an entry named {name:?} already exists (entry {existing_id})")]
    AlreadyExists {
        /// The colliding name, as requested.
        name: String,
        /// The existing entry that owns the name.
        existing_id: EntryId,
    },
    /// A sibling whose name differs only in case already exists
    /// (case-insensitive mode: `File.txt` vs `file.txt`).
    #[error(
        "name {name:?} collides case-insensitively with existing {existing_name:?} (entry {existing_id})"
    )]
    CaseCollision {
        /// The requested name, as given.
        name: String,
        /// The existing sibling name it collides with.
        existing_name: String,
        /// The existing entry that owns the colliding name.
        existing_id: EntryId,
    },
    /// The entry is in the wrong state for this operation — typically
    /// delete-pending entries reject renames, moves, and new children.
    #[error("entry {id} is {state:?}; the operation requires {expected}")]
    InvalidState {
        /// The offending entry id.
        id: EntryId,
        /// Its current state.
        state: EntryState,
        /// What state/shape the operation required, in plain words.
        expected: String,
    },
    /// The directory still has children (active or delete-pending).
    #[error("directory {id} is not empty")]
    DirectoryNotEmpty {
        /// The non-empty directory id.
        id: EntryId,
    },
    /// The volume root has no parent and no name; it cannot be renamed,
    /// moved, deleted, or purged.
    #[error("entry {id} is the volume root and cannot be modified this way")]
    CannotModifyRoot {
        /// The root entry id.
        id: EntryId,
    },
    /// Moving a directory into itself or one of its own descendants.
    #[error("cannot move entry {id} into entry {new_parent_id}: it is its own descendant")]
    CyclicMove {
        /// The entry being moved.
        id: EntryId,
        /// The requested new parent, inside the moved subtree.
        new_parent_id: EntryId,
    },
}

/// A string that is not a valid [`EntryId`] UUID.
#[derive(Debug, thiserror::Error)]
#[error("invalid entry id {input:?}: {reason}")]
pub struct EntryIdParseError {
    /// The offending input, verbatim.
    pub input: String,
    /// Why parsing failed (usually the underlying uuid error).
    pub reason: String,
}

/// Convenience alias: most fallible namespace operations return this.
pub type Result<T> = std::result::Result<T, NamespaceError>;

/// Umbrella error for callers that do not care which layer complained.
#[derive(Debug, thiserror::Error)]
pub enum NamespaceError {
    /// Path validation failed.
    #[error(transparent)]
    Validation(#[from] ValidationError),
    /// Path/key mapping failed.
    #[error(transparent)]
    Mapping(#[from] MappingError),
    /// Index operation failed.
    #[error(transparent)]
    Index(#[from] IndexError),
}
