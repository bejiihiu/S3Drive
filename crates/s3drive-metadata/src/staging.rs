//! Staging file registry: what is on local disk, how dirty it is, and
//! whether eviction may touch it.
//!
//! the rule this exists to enforce: a staging file that is dirty
//! (written locally, not yet confirmed uploaded) or pinned (mid-upload,
//! mid-recovery) is never evictable. `dirty_ranges` records which byte
//! ranges still owe the remote copy, so a resumed upload knows what to
//! send without re-reading the whole file.

use std::path::{Path, PathBuf};
use std::time::SystemTime;

use rusqlite::{Connection, OptionalExtension, params};
use s3drive_core::ByteRange;
use s3drive_namespace::EntryId;

use crate::db::{MetadataDb, ts_from_i64, ts_to_i64};
use crate::error::{MetadataError, Result};

/// One registered staging file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StagingFile {
    /// Local path (the primary key — one row per staged file).
    pub path: PathBuf,
    /// Entry whose content this stages, if known.
    pub entry_id: Option<EntryId>,
    /// Size in bytes as last registered.
    pub size: u64,
    /// True while local bytes are not yet confirmed remotely.
    pub dirty: bool,
    /// Byte ranges still owing upload (empty when clean, or when the
    /// whole file is dirty and ranges were never narrowed down).
    pub dirty_ranges: Vec<ByteRange>,
    /// True while an upload/recovery is using this file: untouchable.
    pub pinned: bool,
    /// Last registry change.
    pub updated_at: SystemTime,
}

impl StagingFile {
    /// Eviction may remove this file only when it is neither dirty nor
    /// pinned. everything else is data loss waiting for a crash to
    /// introduce it.
    #[must_use]
    pub fn can_evict(&self) -> bool {
        !self.dirty && !self.pinned
    }
}

/// Staging registry contract.
pub trait StagingStore {
    /// Register a staging file (upsert by path). a fresh registration
    /// starts dirty and unpinned; re-registering an existing path updates
    /// size/entry/updated_at but preserves its dirty and pinned flags —
    /// re-announcing a file mid-write must not silently unprotect it.
    ///
    /// # Errors
    ///
    /// [`MetadataError::InvalidStagingPath`] for non-UTF-8 paths, sqlite
    /// failures (including a dangling `entry_id` foreign key).
    fn register_staging(
        &mut self,
        path: &Path,
        entry_id: Option<EntryId>,
        size: u64,
        now: SystemTime,
    ) -> Result<StagingFile>;
    /// Fetch one staging file by path.
    ///
    /// # Errors
    ///
    /// [`MetadataError::InvalidStagingPath`], sqlite failures.
    fn get_staging(&self, path: &Path) -> Result<Option<StagingFile>>;
    /// Mark a file dirty with the byte ranges that still owe upload.
    ///
    /// # Errors
    ///
    /// [`MetadataError::StagingNotFound`] if never registered.
    fn mark_staging_dirty(
        &mut self,
        path: &Path,
        dirty_ranges: Vec<ByteRange>,
        now: SystemTime,
    ) -> Result<StagingFile>;
    /// Mark a file clean (upload confirmed) and drop its dirty ranges.
    /// pin state is untouched — becoming clean is not the same as
    /// becoming unused.
    ///
    /// # Errors
    ///
    /// [`MetadataError::StagingNotFound`].
    fn mark_staging_clean(&mut self, path: &Path, now: SystemTime) -> Result<StagingFile>;
    /// Pin a file against eviction (upload or recovery is using it).
    ///
    /// # Errors
    ///
    /// [`MetadataError::StagingNotFound`].
    fn pin_staging(&mut self, path: &Path, now: SystemTime) -> Result<StagingFile>;
    /// Release a pin. eviction still needs the file clean on top.
    ///
    /// # Errors
    ///
    /// [`MetadataError::StagingNotFound`].
    fn unpin_staging(&mut self, path: &Path, now: SystemTime) -> Result<StagingFile>;
    /// Forget a staging file entirely (after its journal op is cleaned
    /// and the bytes are gone). usually behind `can_evict`, but the
    /// caller owns the final call.
    ///
    /// # Errors
    ///
    /// [`MetadataError::StagingNotFound`].
    fn remove_staging(&mut self, path: &Path) -> Result<()>;
    /// Every dirty staging file — the eviction protection list.
    ///
    /// # Errors
    ///
    /// sqlite failures / corrupt rows.
    fn list_dirty_staging(&self) -> Result<Vec<StagingFile>>;
    /// Every pinned staging file.
    ///
    /// # Errors
    ///
    /// sqlite failures / corrupt rows.
    fn list_pinned_staging(&self) -> Result<Vec<StagingFile>>;
    /// May eviction remove this file right now? (registered, clean, and
    /// unpinned).
    ///
    /// # Errors
    ///
    /// [`MetadataError::StagingNotFound`] for unknown paths — asking
    /// about a file we never registered is a caller bug, not a "no".
    fn staging_can_evict(&self, path: &Path) -> Result<bool>;
}

const STAGING_COLUMNS: &str = "path, entry_id, size, dirty, dirty_ranges, pinned, updated_at";

#[derive(Debug)]
struct RawStaging {
    path: String,
    entry_id: Option<String>,
    size: i64,
    dirty: i64,
    dirty_ranges: String,
    pinned: i64,
    updated_at: i64,
}

fn raw_staging(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawStaging> {
    Ok(RawStaging {
        path: row.get("path")?,
        entry_id: row.get("entry_id")?,
        size: row.get("size")?,
        dirty: row.get("dirty")?,
        dirty_ranges: row.get("dirty_ranges")?,
        pinned: row.get("pinned")?,
        updated_at: row.get("updated_at")?,
    })
}

fn staging_from_raw(raw: RawStaging) -> Result<StagingFile> {
    let corrupt = |reason: String| MetadataError::CorruptRow {
        table: "staging_files",
        id: raw.path.clone(),
        reason,
    };
    let entry_id = raw
        .entry_id
        .as_deref()
        .map(|s| s.parse::<EntryId>().map_err(|e| corrupt(e.to_string())))
        .transpose()?;
    let size = u64::try_from(raw.size).map_err(|_| corrupt("negative size".to_owned()))?;
    let dirty_ranges: Vec<ByteRange> = serde_json::from_str(&raw.dirty_ranges)
        .map_err(|e| corrupt(format!("bad dirty_ranges json: {e}")))?;
    Ok(StagingFile {
        path: PathBuf::from(raw.path),
        entry_id,
        size,
        dirty: raw.dirty != 0,
        dirty_ranges,
        pinned: raw.pinned != 0,
        updated_at: ts_from_i64(raw.updated_at),
    })
}

pub(crate) fn staging_path_text(path: &Path) -> Result<String> {
    path.to_str()
        .map(str::to_owned)
        .ok_or_else(|| MetadataError::InvalidStagingPath {
            path: path.to_path_buf(),
        })
}

fn fetch_staging_on(conn: &Connection, path_text: &str) -> Result<Option<StagingFile>> {
    let sql = format!("SELECT {STAGING_COLUMNS} FROM staging_files WHERE path = ?1");
    let raw = conn
        .query_row(&sql, params![path_text], raw_staging)
        .optional()?;
    raw.map(staging_from_raw).transpose()
}

fn fetch_required_on(conn: &Connection, path: &Path) -> Result<StagingFile> {
    let text = staging_path_text(path)?;
    fetch_staging_on(conn, &text)?.ok_or_else(|| MetadataError::StagingNotFound {
        path: path.to_path_buf(),
    })
}

fn list_staging_where(conn: &Connection, where_clause: &str) -> Result<Vec<StagingFile>> {
    let sql = format!(
        "SELECT {STAGING_COLUMNS} FROM staging_files WHERE {where_clause} ORDER BY path ASC"
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map([], raw_staging)?;
    let mut out = Vec::new();
    for row in rows {
        out.push(staging_from_raw(row?)?);
    }
    Ok(out)
}

impl StagingStore for MetadataDb {
    fn register_staging(
        &mut self,
        path: &Path,
        entry_id: Option<EntryId>,
        size: u64,
        now: SystemTime,
    ) -> Result<StagingFile> {
        let text = staging_path_text(path)?;
        let size_i64 = i64::try_from(size).map_err(|_| MetadataError::CorruptRow {
            table: "staging_files",
            id: text.clone(),
            reason: "size does not fit i64".to_owned(),
        })?;
        self.conn_mut().execute(
            "INSERT INTO staging_files(path, entry_id, size, dirty, dirty_ranges, pinned, updated_at) \
             VALUES (?1, ?2, ?3, 1, '[]', 0, ?4) \
             ON CONFLICT(path) DO UPDATE SET entry_id = excluded.entry_id, \
                 size = excluded.size, updated_at = excluded.updated_at",
            params![text, entry_id.map(|e| e.to_string()), size_i64, ts_to_i64(now)?],
        )?;
        fetch_required_on(self.conn(), path)
    }

    fn get_staging(&self, path: &Path) -> Result<Option<StagingFile>> {
        let text = staging_path_text(path)?;
        fetch_staging_on(self.conn(), &text)
    }

    fn mark_staging_dirty(
        &mut self,
        path: &Path,
        dirty_ranges: Vec<ByteRange>,
        now: SystemTime,
    ) -> Result<StagingFile> {
        let _ = fetch_required_on(self.conn(), path)?;
        let text = staging_path_text(path)?;
        let ranges_json = serde_json::to_string(&dirty_ranges)?;
        self.conn_mut().execute(
            "UPDATE staging_files SET dirty = 1, dirty_ranges = ?2, updated_at = ?3 \
             WHERE path = ?1",
            params![text, ranges_json, ts_to_i64(now)?],
        )?;
        fetch_required_on(self.conn(), path)
    }

    fn mark_staging_clean(&mut self, path: &Path, now: SystemTime) -> Result<StagingFile> {
        let _ = fetch_required_on(self.conn(), path)?;
        let text = staging_path_text(path)?;
        self.conn_mut().execute(
            "UPDATE staging_files SET dirty = 0, dirty_ranges = '[]', updated_at = ?2 \
             WHERE path = ?1",
            params![text, ts_to_i64(now)?],
        )?;
        fetch_required_on(self.conn(), path)
    }

    fn pin_staging(&mut self, path: &Path, now: SystemTime) -> Result<StagingFile> {
        self.set_pinned(path, true, now)
    }

    fn unpin_staging(&mut self, path: &Path, now: SystemTime) -> Result<StagingFile> {
        self.set_pinned(path, false, now)
    }

    fn remove_staging(&mut self, path: &Path) -> Result<()> {
        let _ = fetch_required_on(self.conn(), path)?;
        let text = staging_path_text(path)?;
        self.conn_mut()
            .execute("DELETE FROM staging_files WHERE path = ?1", params![text])?;
        Ok(())
    }

    fn list_dirty_staging(&self) -> Result<Vec<StagingFile>> {
        list_staging_where(self.conn(), "dirty = 1")
    }

    fn list_pinned_staging(&self) -> Result<Vec<StagingFile>> {
        list_staging_where(self.conn(), "pinned = 1")
    }

    fn staging_can_evict(&self, path: &Path) -> Result<bool> {
        Ok(fetch_required_on(self.conn(), path)?.can_evict())
    }
}

impl MetadataDb {
    fn set_pinned(&mut self, path: &Path, pinned: bool, now: SystemTime) -> Result<StagingFile> {
        let _ = fetch_required_on(self.conn(), path)?;
        let text = staging_path_text(path)?;
        self.conn_mut().execute(
            "UPDATE staging_files SET pinned = ?2, updated_at = ?3 WHERE path = ?1",
            params![text, i64::from(pinned), ts_to_i64(now)?],
        )?;
        fetch_required_on(self.conn(), path)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::db::MetadataDb;
    use s3drive_namespace::NamespaceMode;

    fn ts(secs: u64) -> SystemTime {
        SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(secs)
    }

    fn test_db(tag: &str) -> (MetadataDb, std::path::PathBuf) {
        let nanos = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let path = std::env::temp_dir().join(format!(
            "s3drive-metadata-test-staging-{tag}-{}-{nanos}.db",
            std::process::id()
        ));
        let db = MetadataDb::open(
            &path,
            NamespaceMode::Managed(Default::default()),
            ts(1_000_000_000),
        )
        .unwrap();
        (db, path)
    }

    fn cleanup(path: &std::path::Path) {
        let _ = std::fs::remove_file(path);
        let _ = std::fs::remove_file(path.with_extension("db-wal"));
        let _ = std::fs::remove_file(path.with_extension("db-shm"));
    }

    #[test]
    fn fresh_staging_is_dirty_and_unpinned() {
        let (mut db, path) = test_db("fresh");
        let staging = std::path::Path::new("/staging/part1.tmp");
        let file = db.register_staging(staging, None, 1024, ts(1)).unwrap();
        assert!(file.dirty, "a fresh registration starts dirty");
        assert!(!file.pinned, "and unpinned");
        assert!(!file.can_evict(), "dirty files are not evictable");
        cleanup(&path);
    }

    #[test]
    fn clean_and_unpinned_is_evictable() {
        let (mut db, path) = test_db("evict");
        let staging = std::path::Path::new("/staging/part2.tmp");
        db.register_staging(staging, None, 1024, ts(1)).unwrap();
        db.mark_staging_clean(staging, ts(2)).unwrap();
        assert!(
            db.staging_can_evict(staging).unwrap(),
            "clean + unpinned = evictable"
        );
        cleanup(&path);
    }

    #[test]
    fn clean_but_still_pinned_is_not_evictable() {
        let (mut db, path) = test_db("pinned");
        let staging = std::path::Path::new("/staging/part3.tmp");
        db.register_staging(staging, None, 1024, ts(1)).unwrap();
        db.mark_staging_clean(staging, ts(2)).unwrap();
        db.pin_staging(staging, ts(3)).unwrap();
        assert!(
            !db.staging_can_evict(staging).unwrap(),
            "pinned blocks eviction"
        );
        db.unpin_staging(staging, ts(4)).unwrap();
        assert!(
            db.staging_can_evict(staging).unwrap(),
            "unpinned + clean = evictable"
        );
        cleanup(&path);
    }

    #[test]
    fn dirty_stays_protected_after_clean_then_dirty_again() {
        let (mut db, path) = test_db("redirty");
        let staging = std::path::Path::new("/staging/part4.tmp");
        db.register_staging(staging, None, 1024, ts(1)).unwrap();
        db.mark_staging_clean(staging, ts(2)).unwrap();
        db.mark_staging_dirty(staging, vec![], ts(3)).unwrap();
        assert!(
            !db.staging_can_evict(staging).unwrap(),
            "dirty again is protected"
        );
        cleanup(&path);
    }

    #[test]
    fn re_registering_preserves_dirty_and_pinned() {
        let (mut db, path) = test_db("reregister");
        let staging = std::path::Path::new("/staging/part5.tmp");
        db.register_staging(staging, None, 1024, ts(1)).unwrap();
        db.pin_staging(staging, ts(2)).unwrap();
        // re-announcing the same path must not silently unprotect it
        let file = db.register_staging(staging, None, 2048, ts(3)).unwrap();
        assert!(file.pinned, "pin survives re-registration");
        assert!(file.dirty, "dirty survives re-registration");
        assert_eq!(file.size, 2048, "size is updated");
        assert!(!file.can_evict());
        cleanup(&path);
    }

    #[test]
    fn unknown_path_cannot_be_evicted() {
        let (db, path) = test_db("unknown");
        let staging = std::path::Path::new("/staging/does-not-exist.tmp");
        let err = db.staging_can_evict(staging).unwrap_err();
        assert!(
            matches!(err, crate::error::MetadataError::StagingNotFound { .. }),
            "got {err:?}"
        );
        cleanup(&path);
    }
}
