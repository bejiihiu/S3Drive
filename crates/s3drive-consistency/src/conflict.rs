//! Conflicts: what happens after the bucket says "no, someone else got there
//! first" (a 412 or 409 on a conditional write).
//!
//! The rule this module bends everything around: the local revision is copied
//! into the conflict area *before* any decision is reported. The branch may
//! then throw the local bytes away (remote wins) or park the file for a human
//! (manual), but by then a copy already exists on disk, so no resolution is
//! the exact moment an edit disappears.
//!
//! The decision itself is small: [`ConflictPolicy`] says who wins, and the
//! caller acts on the answer. This layer does not upload, does not delete the
//! caller's staging bytes, and does not guess — it preserves, records, and
//! tells you which way it went.
//!
//! Records are one JSON file per conflict plus a sibling `.local` copy of the
//! bytes. [`ConflictResolver::open_conflicts`] lists the ones still waiting
//! for a human (policy [`ConflictPolicy::Manual`] and nothing since).

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use s3drive_namespace::{EntryId, Revision};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::{ConsistencyError, Result};

/// Who gets to keep their bytes when both sides changed the object.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ConflictPolicy {
    /// The local edit is authoritative: the caller retries the write with a
    /// forced (unconditional) put. Bytes are preserved anyway, as a backup.
    #[default]
    LocalWins,
    /// The bucket is authoritative: the caller drops the local edit and takes
    /// the remote revision. The local bytes stay in the conflict area,
    /// because "dropped" and "unrecoverable" are not the same thing.
    RemoteWins,
    /// Nobody decides automatically: the record is parked in the conflict
    /// area and shows up in [`ConflictResolver::open_conflicts`] until a
    /// human picks a side.
    Manual,
}

/// What actually happened, from the caller's point of view.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Resolution {
    /// Retry the write as local-wins.
    LocalWins,
    /// Take the remote revision, drop the local edit.
    RemoteWins,
    /// Parked for a human; still open.
    Parked,
}

/// A revision as it gets written into a conflict record.
///
/// Same two fields as [`Revision`], spelled out here so the on-disk format is
/// this crate's own and does not change when the namespace type does.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RevisionRecord {
    /// Provider etag, quotes already stripped.
    pub etag: Option<String>,
    /// Provider version id, when the bucket versions objects.
    pub version_id: Option<String>,
}

impl RevisionRecord {
    /// Snapshot a namespace revision.
    #[must_use]
    pub fn from_revision(revision: &Revision) -> Self {
        Self {
            etag: revision.etag.clone(),
            version_id: revision.version_id.clone(),
        }
    }

    /// Back to a namespace revision.
    #[must_use]
    pub fn to_revision(&self) -> Revision {
        Revision::new(self.etag.as_deref(), self.version_id.as_deref())
    }
}

/// One conflict on disk, as `open_conflicts` and `records` hand it back.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConflictRecord {
    /// Identity of this record; also names its files.
    pub id: Uuid,
    /// Entry the two revisions belong to.
    pub entry: Uuid,
    /// Object key the write targeted.
    pub object_key: String,
    /// Revision the local edit was based on / produced.
    pub local_revision: RevisionRecord,
    /// Revision the bucket holds.
    pub remote_revision: RevisionRecord,
    /// Bytes of the preserved local copy.
    ///
    /// Missing in records written before the field existed: a reader treats
    /// that as "not recorded", never as zero bytes.
    #[serde(default)]
    pub size: u64,
    /// Copy of the local bytes, inside the conflict area.
    pub preserved: PathBuf,
    /// Which way the resolver decided.
    pub resolution: Resolution,
    /// When the record was written, ms since the unix epoch.
    pub created_ms: u64,
}

impl ConflictRecord {
    /// The entry, as a typed id.
    #[must_use]
    pub fn entry_id(&self) -> EntryId {
        EntryId::from_uuid(self.entry)
    }

    /// True while it is waiting for a decision.
    #[must_use]
    pub fn is_open(&self) -> bool {
        self.resolution == Resolution::Parked
    }

    /// When the record was written.
    #[must_use]
    pub fn created(&self) -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_millis(self.created_ms)
    }
}

/// The conflict being resolved.
#[derive(Clone, Copy, Debug)]
pub struct Conflict<'a> {
    /// Entry that was being written.
    pub entry: EntryId,
    /// Staged bytes holding the local revision.
    pub local: &'a Path,
    /// Revision the local bytes are based on.
    pub local_revision: &'a Revision,
    /// Revision the bucket handed back with the rejection.
    pub remote_revision: &'a Revision,
    /// Key the write targeted.
    pub object_key: &'a str,
}

/// What [`ConflictResolver::resolve`] did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConflictOutcome {
    /// Record id.
    pub id: Uuid,
    /// Entry that was written.
    pub entry: EntryId,
    /// Which branch won.
    pub resolution: Resolution,
    /// Copy of the local bytes inside the conflict area.
    pub preserved: PathBuf,
    /// The JSON record describing it.
    pub record: PathBuf,
}

/// Preserves the local revision, then decides. Stateless apart from its area
/// and policy, so one of these can live as long as the volume.
#[derive(Clone, Debug)]
pub struct ConflictResolver {
    area: PathBuf,
    policy: ConflictPolicy,
}

impl ConflictResolver {
    /// A resolver writing into `area` under `policy`. The directory is
    /// created on the first resolution, not here.
    pub fn new(area: impl Into<PathBuf>, policy: ConflictPolicy) -> Self {
        Self {
            area: area.into(),
            policy,
        }
    }

    /// Where conflict bytes and records live.
    #[must_use]
    pub fn area(&self) -> &Path {
        &self.area
    }

    /// The policy this resolver applies.
    #[must_use]
    pub fn policy(&self) -> ConflictPolicy {
        self.policy
    }

    /// Preserve the local revision, write its record, and report the branch.
    ///
    /// The copy lands in the conflict area before the JSON does, so a record
    /// never points at bytes that are not there yet. A crash between the two
    /// leaves an unreferenced `.local` file (the collector's problem), never
    /// a record with a dangling path.
    ///
    /// # Errors
    ///
    /// [`ConsistencyError::Preserve`] when the local bytes cannot be copied
    /// (missing staging file, no permissions), [`ConsistencyError::ConflictArea`]
    /// when the area cannot be created or written.
    pub async fn resolve(
        &self,
        conflict: Conflict<'_>,
        now: SystemTime,
    ) -> Result<ConflictOutcome> {
        self.ensure_area().await?;

        let id = Uuid::now_v7();
        let preserved = self.area.join(format!("{id}.local"));
        copy_bytes(conflict.local, &preserved).await?;
        let size = tokio::fs::metadata(&preserved)
            .await
            .map(|meta| meta.len())
            .map_err(|source| ConsistencyError::Preserve {
                path: preserved.clone(),
                source,
            })?;

        let resolution = match self.policy {
            ConflictPolicy::LocalWins => Resolution::LocalWins,
            ConflictPolicy::RemoteWins => Resolution::RemoteWins,
            ConflictPolicy::Manual => Resolution::Parked,
        };
        let record = ConflictRecord {
            id,
            entry: conflict.entry.as_uuid(),
            object_key: conflict.object_key.to_owned(),
            local_revision: RevisionRecord::from_revision(conflict.local_revision),
            remote_revision: RevisionRecord::from_revision(conflict.remote_revision),
            size,
            preserved: preserved.clone(),
            resolution,
            created_ms: millis(now),
        };
        let record_path = self.record_path(id);
        write_record(&record_path, &record).await?;

        Ok(ConflictOutcome {
            id,
            entry: conflict.entry,
            resolution,
            preserved,
            record: record_path,
        })
    }

    /// Every conflict record in the area, newest first. Missing area is not
    /// an error — nobody has conflicted yet.
    ///
    /// # Errors
    ///
    /// [`ConsistencyError::ConflictArea`] on io failures,
    /// [`ConsistencyError::CorruptConflict`] when a record does not parse.
    pub async fn records(&self) -> Result<Vec<ConflictRecord>> {
        let mut dir = match tokio::fs::read_dir(&self.area).await {
            Ok(dir) => dir,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(source) => {
                return Err(ConsistencyError::ConflictArea {
                    path: self.area.clone(),
                    source,
                });
            }
        };

        let mut records = Vec::new();
        while let Some(entry) =
            dir.next_entry()
                .await
                .map_err(|source| ConsistencyError::ConflictArea {
                    path: self.area.clone(),
                    source,
                })?
        {
            let path = entry.path();
            if path.extension().is_none_or(|ext| ext != "json") {
                // .local bytes, and the .json.tmp of a record mid-write
                continue;
            }
            let text = tokio::fs::read_to_string(&path).await.map_err(|source| {
                ConsistencyError::ConflictArea {
                    path: path.clone(),
                    source,
                }
            })?;
            let record: ConflictRecord =
                serde_json::from_str(&text).map_err(|error| ConsistencyError::CorruptConflict {
                    path: path.clone(),
                    reason: error.to_string(),
                })?;
            records.push(record);
        }
        // newest first; ids are uuidv7 so they break ties in write order
        records.sort_by(|a, b| {
            b.created_ms
                .cmp(&a.created_ms)
                .then_with(|| b.id.cmp(&a.id))
        });
        Ok(records)
    }

    /// The conflicts still waiting for a human, newest first.
    ///
    /// # Errors
    ///
    /// same as [`ConflictResolver::records`].
    pub async fn open_conflicts(&self) -> Result<Vec<ConflictRecord>> {
        let mut records = self.records().await?;
        records.retain(ConflictRecord::is_open);
        Ok(records)
    }

    /// Where the JSON record for `id` lives. Also names the file the record
    /// was written to, so a caller can hand it to
    /// [`ConflictResolver::mark_decided`].
    #[must_use]
    pub fn record_path(&self, id: Uuid) -> PathBuf {
        self.area.join(format!("{id}.json"))
    }

    /// Where the copy of the bucket's version of conflict `id` belongs, for a
    /// policy that overwrites the object (`local`). It is a sibling of the
    /// `.local` copy: same id, `.remote` extension, written before anything
    /// is replaced.
    #[must_use]
    pub fn remote_copy(&self, id: Uuid) -> PathBuf {
        self.area.join(format!("{id}.remote"))
    }

    /// Rewrite a record to show which side won, keeping its bytes and its
    /// history. Used when a decision is applied after the fact (`s3drive
    /// conflicts resolve`) or when a policy that meant to decide had to fall
    /// back to parking the file.
    ///
    /// # Errors
    ///
    /// [`ConsistencyError::ConflictArea`] on io failures,
    /// [`ConsistencyError::CorruptConflict`] when the file does not parse.
    pub async fn mark_decided(
        &self,
        record_path: &Path,
        resolution: Resolution,
    ) -> Result<ConflictRecord> {
        let text = tokio::fs::read_to_string(record_path)
            .await
            .map_err(|source| ConsistencyError::ConflictArea {
                path: record_path.to_path_buf(),
                source,
            })?;
        let mut record: ConflictRecord =
            serde_json::from_str(&text).map_err(|error| ConsistencyError::CorruptConflict {
                path: record_path.to_path_buf(),
                reason: error.to_string(),
            })?;
        record.resolution = resolution;
        write_record(record_path, &record).await?;
        Ok(record)
    }

    async fn ensure_area(&self) -> Result<()> {
        tokio::fs::create_dir_all(&self.area)
            .await
            .map_err(|source| ConsistencyError::ConflictArea {
                path: self.area.clone(),
                source,
            })
    }
}

/// Copy the local revision into the area. A missing source is a preserve
/// failure with its path attached — that path is the whole message.
async fn copy_bytes(from: &Path, to: &Path) -> Result<()> {
    tokio::fs::copy(from, to)
        .await
        .map(|_| ())
        .map_err(|source| ConsistencyError::Preserve {
            path: from.to_path_buf(),
            source,
        })
}

/// Write the record via a temp file + rename, so a reader never sees half a
/// JSON object.
async fn write_record(path: &Path, record: &ConflictRecord) -> Result<()> {
    let text = serde_json::to_string_pretty(record).map_err(|error| {
        ConsistencyError::CorruptConflict {
            path: path.to_path_buf(),
            reason: error.to_string(),
        }
    })?;
    let temp = path.with_extension("json.tmp");
    tokio::fs::write(&temp, text)
        .await
        .map_err(|source| ConsistencyError::ConflictArea {
            path: temp.clone(),
            source,
        })?;
    tokio::fs::rename(&temp, path)
        .await
        .map_err(|source| ConsistencyError::ConflictArea {
            path: path.to_path_buf(),
            source,
        })
}

fn millis(now: SystemTime) -> u64 {
    now.duration_since(SystemTime::UNIX_EPOCH)
        .map(|age| u64::try_from(age.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}
