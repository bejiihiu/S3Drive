//! The catalog record: one entry as JSON, and the whole-tree snapshot.
//!
//! A record carries what a restore needs to rebuild an index row — id,
//! parent, name, kind, size, revision, times — plus the path it had when it
//! was written. The path is for people and for reports; restoration rebuilds
//! paths from the parent links, so renaming a directory does not have to
//! rewrite every descendant's record.

use std::time::SystemTime;

use s3drive_namespace::{EntryId, EntryKind, EntryRecord, LogicalPath, Revision};
use serde::{Deserialize, Serialize};

/// Shape version of a per-entry record. Bumped only when a reader would have
/// to interpret the same fields differently.
pub const CATALOG_FORMAT_VERSION: u32 = 1;

/// Shape version of the whole-tree snapshot.
pub const SNAPSHOT_FORMAT_VERSION: u32 = 1;

/// One entry, as stored under `<service>/catalog/entries/<id>.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogEntry {
    /// Record format this was written with.
    #[serde(default = "catalog_format_version")]
    pub version: u32,
    /// Stable entry id. A restore keeps it: managed data objects are keyed by
    /// it.
    pub id: EntryId,
    /// Parent directory id; `None` only for the volume root, which is not
    /// part of the catalog.
    pub parent_id: Option<EntryId>,
    /// Single-segment name.
    pub name: String,
    /// File or directory.
    pub kind: EntryKind,
    /// Bytes; always 0 for directories.
    pub size: u64,
    /// Last committed remote revision, for optimistic concurrency.
    #[serde(default)]
    pub revision: Revision,
    /// Creation time.
    #[serde(with = "time_serde")]
    pub created_at: SystemTime,
    /// Last access time as the volume tracked it.
    #[serde(with = "time_serde")]
    pub accessed_at: SystemTime,
    /// Last content/name change.
    #[serde(with = "time_serde")]
    pub modified_at: SystemTime,
    /// The path this entry had when the record was written, `/`-separated.
    ///
    /// Informational: a directory rename makes descendants' paths stale, and
    /// restoration rebuilds them from `parent_id` + `name` instead of trusting
    /// this field.
    #[serde(default)]
    pub path: String,
}

const fn catalog_format_version() -> u32 {
    CATALOG_FORMAT_VERSION
}

impl CatalogEntry {
    /// The record for one index entry at `path`.
    #[must_use]
    pub fn of(record: &EntryRecord, path: &LogicalPath) -> Self {
        Self {
            version: CATALOG_FORMAT_VERSION,
            id: record.id,
            parent_id: record.parent_id,
            name: record.name.clone(),
            kind: record.kind,
            size: record.size,
            revision: record.revision.clone(),
            created_at: record.created_at,
            accessed_at: record.accessed_at,
            modified_at: record.modified_at,
            path: path.to_posix(),
        }
    }

    /// Back into an index record. `object_key` is the caller's business (it
    /// comes from the active mapper), and the entry comes back `Active`:
    /// a delete marking has no journal row behind it after a restore.
    #[must_use]
    pub fn into_record(self, object_key: String) -> EntryRecord {
        EntryRecord {
            id: self.id,
            parent_id: self.parent_id,
            name: self.name,
            kind: self.kind,
            size: if self.kind == EntryKind::Directory {
                0
            } else {
                self.size
            },
            created_at: self.created_at,
            accessed_at: self.accessed_at,
            modified_at: self.modified_at,
            revision: if self.kind == EntryKind::Directory {
                Revision::none()
            } else {
                self.revision
            },
            object_key,
            state: s3drive_namespace::EntryState::Active,
        }
    }

    /// The path to store next to a record, when the caller only has a parent
    /// path and a name.
    #[must_use]
    pub fn join_path(parent: &LogicalPath, name: &str) -> String {
        parent.join(name).map_or_else(
            |_| {
                // a name that cannot join is a name the index already
                // rejected; keep the parent path rather than inventing one
                parent.to_posix()
            },
            |path| path.to_posix(),
        )
    }
}

/// The whole tree, as stored under `<service>/catalog/snapshot.json` when a
/// mount lets go cleanly.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogSnapshot {
    /// Snapshot format.
    pub version: u32,
    /// The service prefix the tree was written under. A restore into a mount
    /// configured with a different prefix refuses to mix the two.
    pub service_prefix: String,
    /// When the snapshot was taken.
    #[serde(with = "time_serde")]
    pub written_at: SystemTime,
    /// Every entry except the root.
    pub entries: Vec<CatalogEntry>,
}

impl CatalogSnapshot {
    /// A snapshot of `entries` under `service_prefix`, taken at `now`.
    #[must_use]
    pub fn new(service_prefix: &str, entries: Vec<CatalogEntry>, now: SystemTime) -> Self {
        Self {
            version: SNAPSHOT_FORMAT_VERSION,
            service_prefix: service_prefix.to_owned(),
            written_at: now,
            entries,
        }
    }
}

/// Timestamps as i128 nanoseconds since the epoch: stable in JSON, obvious to
/// a person reading a record, and the same shape the index itself stores.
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

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use s3drive_namespace::{EntryState, LogicalPath};

    fn record() -> EntryRecord {
        let at = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
        EntryRecord {
            id: EntryId::new(),
            parent_id: Some(EntryId::root()),
            name: "a.txt".to_owned(),
            kind: EntryKind::File,
            size: 12,
            created_at: at,
            accessed_at: at,
            modified_at: at,
            revision: Revision::new(Some("\"e1\""), None),
            object_key: ".s3drive/data/x".to_owned(),
            state: EntryState::Active,
        }
    }

    #[test]
    fn a_record_round_trips_through_json() {
        let rec = record();
        let entry = CatalogEntry::of(&rec, &LogicalPath::parse("a.txt").unwrap());
        let json = serde_json::to_vec(&entry).unwrap();
        let back: CatalogEntry = serde_json::from_slice(&json).unwrap();
        assert_eq!(back, entry);
        let restored = back.into_record(".s3drive/data/x".to_owned());
        assert_eq!(restored, rec, "everything a create would have written");
    }

    /// Json written before a field existed has to keep loading: the version
    /// stamp and the revision are the two that arrive later.
    #[test]
    fn an_older_record_still_loads() {
        let old = r#"{"id":"00000000-0000-0000-0000-000000000001",
            "parent_id":"00000000-0000-0000-0000-000000000000","name":"d",
            "kind":"Directory","size":0,"created_at":0,"accessed_at":0,"modified_at":0}"#;
        let back: CatalogEntry = serde_json::from_str(old).unwrap();
        assert_eq!(back.version, CATALOG_FORMAT_VERSION);
        assert_eq!(back.revision, Revision::none());
        assert_eq!(back.path, "");
    }

    #[test]
    fn a_directory_record_has_no_revision_and_no_size() {
        let mut rec = record();
        rec.kind = EntryKind::Directory;
        rec.size = 99;
        let entry = CatalogEntry::of(&rec, &LogicalPath::parse("d").unwrap())
            .into_record(".s3drive/directory-index/x".to_owned());
        assert_eq!(entry.size, 0);
        assert_eq!(entry.revision, Revision::none());
    }
}
