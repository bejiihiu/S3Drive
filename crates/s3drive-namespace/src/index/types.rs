//! The entry model: stable ids, the record shape, lifecycle state and the
//! remote revision token.

use std::str::FromStr;
use std::time::SystemTime;

use serde::{Deserialize, Serialize};

use crate::error::EntryIdParseError;

/// Stable identity of one index entry. Independent of the path on purpose:
/// rename changes names, never ids (and in managed mode, never object keys).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct EntryId(uuid::Uuid);

impl EntryId {
    /// A fresh time-ordered UUIDv7.
    #[must_use]
    pub fn new() -> Self {
        Self(uuid::Uuid::now_v7())
    }

    /// The well-known id of the volume root entry (the nil UUID).
    #[must_use]
    pub fn root() -> Self {
        Self(uuid::Uuid::nil())
    }

    /// Wrap a raw UUID.
    #[must_use]
    pub fn from_uuid(id: uuid::Uuid) -> Self {
        Self(id)
    }

    /// The raw UUID.
    #[must_use]
    pub fn as_uuid(&self) -> uuid::Uuid {
        self.0
    }

    /// True for the volume root id.
    #[must_use]
    pub fn is_root(&self) -> bool {
        self.0 == uuid::Uuid::nil()
    }
}

impl Default for EntryId {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for EntryId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl From<uuid::Uuid> for EntryId {
    fn from(id: uuid::Uuid) -> Self {
        Self(id)
    }
}

impl FromStr for EntryId {
    type Err = EntryIdParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        uuid::Uuid::parse_str(s)
            .map(Self)
            .map_err(|e| EntryIdParseError {
                input: s.to_owned(),
                reason: e.to_string(),
            })
    }
}

/// File or directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum EntryKind {
    /// A regular file (has data, size, revision).
    File,
    /// A directory (children by parent id; may be empty).
    Directory,
}

impl EntryKind {
    /// True for directories.
    #[must_use]
    pub fn is_directory(&self) -> bool {
        matches!(self, Self::Directory)
    }

    /// True for files.
    #[must_use]
    pub fn is_file(&self) -> bool {
        matches!(self, Self::File)
    }
}

/// Lifecycle state of an entry, mirroring windows delete semantics.
///
/// `Active` is normal. `DeletePending` is what windows calls it after
/// `SetDispositionInfo`-style delete marking: the entry still exists (open
/// handles keep working against it), but it is frozen — no rename, no move,
/// no new children, and its name stays occupied — until the last handle
/// closes and the filesystem purges it. see [`NamespaceIndex::delete`].
///
/// [`NamespaceIndex::delete`]: crate::index::NamespaceIndex::delete
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum EntryState {
    /// Normal, fully usable entry.
    #[default]
    Active,
    /// Marked for deletion; awaiting purge. still resolvable by id and path.
    DeletePending,
}

impl std::fmt::Display for EntryState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Active => f.write_str("active"),
            Self::DeletePending => f.write_str("delete-pending"),
        }
    }
}

/// The remote revision a file entry was last known to match: the S3 etag
/// and, where the bucket has versioning, the version id. this is the token
/// conditional writes compare against (`If-Match`), so it is stored with
/// the entry and only moves when the io engine commits new content.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Revision {
    /// S3 etag, stored *without* the surrounding quotes S3 adds around it.
    pub etag: Option<String>,
    /// S3 version id, when the bucket versions objects.
    pub version_id: Option<String>,
}

impl Revision {
    /// Build a revision from raw provider values.
    ///
    /// etags arrive quoted (`"abc123"`); the quotes are stripped here so the
    /// whole codebase compares one canonical form. empty strings become
    /// `None` — a provider that hands back `""` did not hand back a revision.
    #[must_use]
    pub fn new(etag: Option<&str>, version_id: Option<&str>) -> Self {
        let clean = |v: Option<&str>| -> Option<String> {
            let v = v?.trim().trim_matches('"');
            if v.is_empty() {
                None
            } else {
                Some(v.to_owned())
            }
        };
        Self {
            etag: clean(etag),
            version_id: clean(version_id).filter(|s| !s.trim().is_empty()),
        }
    }

    /// No known revision (freshly created local file, unversioned bucket...).
    #[must_use]
    pub fn none() -> Self {
        Self::default()
    }
}

/// One node of the namespace tree.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntryRecord {
    /// Stable id. survives renames and moves.
    pub id: EntryId,
    /// Parent directory id; `None` only for the root.
    pub parent_id: Option<EntryId>,
    /// Single-segment name, case preserved as created. empty only for root.
    pub name: String,
    /// File or directory.
    pub kind: EntryKind,
    /// Size in bytes. always 0 for directories.
    pub size: u64,
    /// Creation time (first create; rewritten only by an explicit
    /// `set_times`).
    #[serde(with = "time_serde")]
    pub created_at: SystemTime,
    /// Last access time as tracked by the caller (index ops that read
    /// metadata do not touch this; the filesystem layer owns atime policy).
    #[serde(with = "time_serde")]
    pub accessed_at: SystemTime,
    /// Last content/name change (create, rename, move, revision update,
    /// delete marking).
    #[serde(with = "time_serde")]
    pub modified_at: SystemTime,
    /// Last committed remote revision (files). directories carry `none()`.
    pub revision: Revision,
    /// Bucket key for this entry per the active mapper.
    ///
    /// native: the path-shaped key (directories end in `/`), so it *changes*
    /// on rename — the signal that objects must be copied in S3. managed:
    /// the id-shaped service key, invariant under rename/move. the root's
    /// native key is the bare prefix (`""` when prefix-less): no object.
    pub object_key: String,
    /// Lifecycle state (see [`EntryState`]).
    pub state: EntryState,
}

impl EntryRecord {
    /// True for directories.
    #[must_use]
    pub fn is_directory(&self) -> bool {
        self.kind.is_directory()
    }

    /// True once delete has been requested but purge has not happened yet.
    #[must_use]
    pub fn is_delete_pending(&self) -> bool {
        self.state == EntryState::DeletePending
    }
}

// ---------------------------------------------------------------------------
// SystemTime serde (i128 nanos since epoch; serde's own impl is fine too,
// but pinning the shape keeps stored JSON stable and obvious)
// ---------------------------------------------------------------------------

mod time_serde {
    use std::time::{Duration, SystemTime};

    use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

    pub fn serialize<S>(value: &SystemTime, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let nanos: i128 = match value.duration_since(SystemTime::UNIX_EPOCH) {
            Ok(d) => d.as_nanos() as i128,
            Err(e) => -(e.duration().as_nanos() as i128),
        };
        nanos.serialize(serializer)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<SystemTime, D::Error>
    where
        D: Deserializer<'de>,
    {
        let nanos = i128::deserialize(deserializer)?;
        if nanos >= 0 {
            let secs = (nanos / 1_000_000_000) as u64;
            let sub = (nanos % 1_000_000_000) as u32;
            Ok(SystemTime::UNIX_EPOCH + Duration::new(secs, sub))
        } else {
            let positive = (-nanos) as u128;
            let secs = (positive / 1_000_000_000) as u64;
            let sub = (positive % 1_000_000_000) as u32;
            SystemTime::UNIX_EPOCH
                .checked_sub(Duration::new(secs, sub))
                .ok_or_else(|| de::Error::custom("timestamp out of range"))
        }
    }
}
