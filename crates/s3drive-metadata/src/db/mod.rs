//! Database opening, pragmas, migrations, and row mapping.
//!
//! opening a database is the caller's job, on the caller's thread: this
//! crate spawns nothing and owns no pool. one [`MetadataDb`] = one sqlite
//! connection, `Send` but deliberately not `Sync` (rusqlite's own stance):
//! hand the whole store to your single dedicated db thread, and let extra
//! readers open their own read-only connections (WAL lets them read while
//! the writer works). that matches the workspace resource budget: zero
//! idle threads, bounded page cache, no connection pool machinery.

use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::{Duration, SystemTime};

use rusqlite::{Connection, OptionalExtension, params};
use s3drive_namespace::{
    EntryId, EntryKind, EntryRecord, EntryState, NamespaceMapper, NamespaceMode, Revision,
};

use crate::error::{MetadataError, Result};

/// Highest schema version this build understands.
pub const SCHEMA_VERSION: i64 = 2;

// v1: the whole schema. entries mirrors the namespace crate's EntryRecord
// field for field (plus the case-fold key the unique index needs), journal
// is the crash-recovery source of truth, staging tracks pin/dirty state so
// eviction can never eat un-uploaded bytes. file *contents* never land
// here — no blobs, metadata only.
const MIGRATION_V1: &str = "
CREATE TABLE entries (
    id          TEXT PRIMARY KEY,
    parent_id   TEXT REFERENCES entries(id) ON DELETE RESTRICT,
    name        TEXT NOT NULL,
    name_fold   TEXT NOT NULL,
    kind        TEXT NOT NULL CHECK (kind IN ('file', 'directory')),
    size        INTEGER NOT NULL CHECK (size >= 0),
    created_at  INTEGER NOT NULL,
    accessed_at INTEGER NOT NULL,
    modified_at INTEGER NOT NULL,
    etag        TEXT,
    version_id  TEXT,
    object_key  TEXT NOT NULL,
    state       TEXT NOT NULL CHECK (state IN ('active', 'delete-pending'))
);
CREATE INDEX idx_entries_parent_name_fold ON entries(parent_id, name_fold);
CREATE UNIQUE INDEX idx_entries_surrogate
    ON entries(parent_id, name_fold) WHERE parent_id IS NOT NULL;
CREATE INDEX idx_entries_state ON entries(state);
CREATE INDEX idx_entries_parent ON entries(parent_id);

CREATE TABLE journal_operations (
    id            TEXT PRIMARY KEY,
    entry_id      TEXT NOT NULL REFERENCES entries(id) ON DELETE CASCADE,
    object_key    TEXT NOT NULL,
    op_type       TEXT NOT NULL CHECK (op_type IN ('put', 'delete')),
    base_etag     TEXT,
    base_version_id TEXT,
    local_etag    TEXT,
    local_version_id TEXT,
    staging_path  TEXT,
    state         TEXT NOT NULL CHECK (state IN ('pending', 'staged', 'uploading', 'committed', 'cleaned')),
    retry_count   INTEGER NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    created_at    INTEGER NOT NULL,
    updated_at    INTEGER NOT NULL
);
CREATE INDEX idx_journal_state ON journal_operations(state);
CREATE INDEX idx_journal_entry ON journal_operations(entry_id);
CREATE INDEX idx_journal_state_updated ON journal_operations(state, updated_at);

CREATE TABLE staging_files (
    path         TEXT PRIMARY KEY,
    entry_id     TEXT REFERENCES entries(id) ON DELETE SET NULL,
    size         INTEGER NOT NULL CHECK (size >= 0),
    dirty        INTEGER NOT NULL DEFAULT 1 CHECK (dirty IN (0, 1)),
    dirty_ranges TEXT NOT NULL DEFAULT '[]',
    pinned       INTEGER NOT NULL DEFAULT 0 CHECK (pinned IN (0, 1)),
    updated_at   INTEGER NOT NULL
);
CREATE INDEX idx_staging_dirty ON staging_files(dirty);
CREATE INDEX idx_staging_pinned ON staging_files(pinned);
CREATE INDEX idx_staging_entry ON staging_files(entry_id);

CREATE TABLE meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
";

// v2: journal lookups by age (recovery scans) got their own index. small,
// boring, and exactly the kind of step the runner exists to prove works.
const MIGRATION_V2: &str = "
CREATE INDEX idx_journal_created ON journal_operations(created_at);
";

const MIGRATIONS: &[&str] = &[MIGRATION_V1, MIGRATION_V2];

/// How eagerly sqlite flushes commits to disk. see the crate-level doc for
/// why `FULL` is the default for a crash-recovery journal.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Synchronous {
    /// Flush at checkpoint boundaries. a power loss can drop the last
    /// commits (the db stays consistent, the journal just forgets).
    Normal,
    /// Fsync on every commit. journal writes survive an OS crash, at a
    /// per-commit fsync the metadata workload happily pays.
    #[default]
    Full,
}

impl Synchronous {
    fn as_str(self) -> &'static str {
        match self {
            Self::Normal => "NORMAL",
            Self::Full => "FULL",
        }
    }
}

/// Knobs for [`MetadataDb::open_with_options`]. defaults are the
/// production shape; tests reach for `Normal` only to assert the pragma.
#[derive(Clone, Debug)]
pub struct OpenOptions {
    /// Commit flushing policy.
    pub synchronous: Synchronous,
    /// How long a locked table is retried before `SQLITE_BUSY` surfaces.
    pub busy_timeout: Duration,
}

impl Default for OpenOptions {
    fn default() -> Self {
        Self {
            synchronous: Synchronous::Full,
            busy_timeout: Duration::from_secs(5),
        }
    }
}

/// The sqlite-backed metadata store: namespace index mirror + journal +
/// staging registry, all on one connection.
#[derive(Debug)]
pub struct MetadataDb {
    conn: Connection,
    mode: NamespaceMode,
    mapper: NamespaceMapper,
    root_id: EntryId,
    path: Option<PathBuf>,
}

impl MetadataDb {
    /// Open (creating if needed) the database at `path`, run any pending
    /// migrations, and ensure the volume root entry exists.
    ///
    /// # Errors
    ///
    /// sqlite failures, [`MetadataError::SchemaTooNew`] if the file is
    /// from a newer build, [`MetadataError::ModeMismatch`] if it was
    /// created for a different namespace mode.
    pub fn open(path: &Path, mode: NamespaceMode, now: SystemTime) -> Result<Self> {
        Self::open_with_options(path, mode, now, OpenOptions::default())
    }

    /// [`MetadataDb::open`] with explicit pragma options.
    ///
    /// # Errors
    ///
    /// as [`MetadataDb::open`].
    pub fn open_with_options(
        path: &Path,
        mode: NamespaceMode,
        now: SystemTime,
        options: OpenOptions,
    ) -> Result<Self> {
        let mut conn = Connection::open(path)?;
        Self::apply_pragmas(&conn, &options)?;
        set_wal_mode(&conn)?;
        migrate(&mut conn)?;
        let mapper = NamespaceMapper::from_mode(&mode);
        let db = Self {
            conn,
            mode,
            mapper,
            root_id: EntryId::root(),
            path: Some(path.to_path_buf()),
        };
        db.ensure_root(now)?;
        Ok(db)
    }

    /// Open an in-memory database (tests, throwaway indexes). same schema,
    /// same code paths, no file to survive anything.
    ///
    /// # Errors
    ///
    /// as [`MetadataDb::open`] (minus the file).
    pub fn open_in_memory(mode: NamespaceMode, now: SystemTime) -> Result<Self> {
        let mut conn = Connection::open_in_memory()?;
        Self::apply_pragmas(&conn, &OpenOptions::default())?;
        migrate(&mut conn)?;
        let mapper = NamespaceMapper::from_mode(&mode);
        let db = Self {
            conn,
            mode,
            mapper,
            root_id: EntryId::root(),
            path: None,
        };
        db.ensure_root(now)?;
        Ok(db)
    }

    /// Open an existing database read-only: no migrations, no root
    /// creation, no writes at all. this is the extra-reader shape for WAL
    /// (the writer owns the file, readers just look).
    ///
    /// # Errors
    ///
    /// sqlite failures, [`MetadataError::SchemaTooNew`], or
    /// [`MetadataError::ModeMismatch`] if the stored mode differs.
    pub fn open_read_only(path: &Path, mode: NamespaceMode) -> Result<Self> {
        let conn = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        Self::apply_pragmas(&conn, &OpenOptions::default())?;
        let version = user_version(&conn)?;
        if version > SCHEMA_VERSION {
            return Err(MetadataError::SchemaTooNew {
                found: version,
                supported: SCHEMA_VERSION,
            });
        }
        if version < SCHEMA_VERSION {
            // a reader has no business migrating, and the tables below would
            // be a shape this build does not know
            return Err(MetadataError::SchemaTooOld {
                found: version,
                supported: SCHEMA_VERSION,
            });
        }
        let mapper = NamespaceMapper::from_mode(&mode);
        let db = Self {
            conn,
            mode,
            mapper,
            root_id: EntryId::root(),
            path: Some(path.to_path_buf()),
        };
        db.check_stored_mode()?;
        Ok(db)
    }

    fn apply_pragmas(conn: &Connection, options: &OpenOptions) -> Result<()> {
        conn.busy_timeout(options.busy_timeout)?;
        // foreign_keys is per-connection and off by default — without it
        // the journal's entry references are just decoration.
        conn.execute_batch(
            "PRAGMA foreign_keys = ON;
             PRAGMA cache_size = -2048;
             PRAGMA mmap_size = 0;",
        )?;
        conn.pragma_update(None, "synchronous", options.synchronous.as_str())?;
        Ok(())
    }

    /// The file this store is backed by, if any (in-memory stores: `None`).
    #[must_use]
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// Id of the volume root entry.
    #[must_use]
    pub fn root_id(&self) -> EntryId {
        self.root_id
    }

    /// The namespace mode this store was opened with.
    #[must_use]
    pub fn mode(&self) -> &NamespaceMode {
        &self.mode
    }

    /// The mapper derived from the mode (object-key translation, case
    /// policy).
    #[must_use]
    pub fn mapper(&self) -> &NamespaceMapper {
        &self.mapper
    }

    /// Current `PRAGMA user_version` — the schema version on disk.
    ///
    /// # Errors
    ///
    /// sqlite failures.
    pub fn user_version(&self) -> Result<i64> {
        user_version(&self.conn)
    }

    /// Current `PRAGMA journal_mode` value (`wal` for file-backed stores).
    ///
    /// # Errors
    ///
    /// sqlite failures.
    pub fn journal_mode(&self) -> Result<String> {
        let mode: String = self
            .conn
            .query_row("PRAGMA journal_mode", [], |row| row.get(0))?;
        Ok(mode)
    }

    /// Current `PRAGMA synchronous` numeric value (1 = NORMAL, 2 = FULL).
    ///
    /// # Errors
    ///
    /// sqlite failures.
    pub fn synchronous(&self) -> Result<i64> {
        let value: i64 = self
            .conn
            .query_row("PRAGMA synchronous", [], |row| row.get(0))?;
        Ok(value)
    }

    /// `PRAGMA foreign_keys` state for this connection (1 = on).
    ///
    /// # Errors
    ///
    /// sqlite failures.
    pub fn foreign_keys_enabled(&self) -> Result<i64> {
        let value: i64 = self
            .conn
            .query_row("PRAGMA foreign_keys", [], |row| row.get(0))?;
        Ok(value)
    }

    pub(crate) fn conn(&self) -> &Connection {
        &self.conn
    }

    pub(crate) fn conn_mut(&mut self) -> &mut Connection {
        &mut self.conn
    }

    fn check_stored_mode(&self) -> Result<()> {
        let stored = stored_mode(&self.conn)?;
        let requested = serde_json::to_string(&self.mode)?;
        match stored {
            None => Err(MetadataError::ModeMismatch {
                stored: String::new(),
                requested,
            }),
            Some(stored_json) if stored_json != requested => Err(MetadataError::ModeMismatch {
                stored: stored_json,
                requested,
            }),
            Some(_) => Ok(()),
        }
    }

    fn ensure_root(&self, now: SystemTime) -> Result<()> {
        let requested = serde_json::to_string(&self.mode)?;
        let stored = stored_mode(&self.conn)?;
        match &stored {
            Some(json) if *json != requested => {
                return Err(MetadataError::ModeMismatch {
                    stored: json.clone(),
                    requested,
                });
            }
            _ => {}
        }
        if fetch_entry_on(&self.conn, self.root_id)?.is_some() {
            if stored.is_none() {
                self.conn.execute(
                    "INSERT INTO meta(key, value) VALUES ('namespace_mode', ?1)",
                    params![requested],
                )?;
            }
            return Ok(());
        }
        let object_key = self
            .mapper
            .entry_key(
                &s3drive_namespace::LogicalPath::root(),
                EntryKind::Directory,
                self.root_id,
            )
            .map_err(s3drive_namespace::IndexError::from)?;
        let root = EntryRecord {
            id: self.root_id,
            parent_id: None,
            name: String::new(),
            kind: EntryKind::Directory,
            size: 0,
            created_at: now,
            accessed_at: now,
            modified_at: now,
            revision: Revision::none(),
            object_key,
            state: EntryState::Active,
        };
        self.conn.execute(
            "INSERT INTO meta(key, value) VALUES ('namespace_mode', ?1)
             ON CONFLICT(key) DO NOTHING",
            params![requested],
        )?;
        insert_entry_on(&self.conn, &root, "")?;
        Ok(())
    }
}

fn set_wal_mode(conn: &Connection) -> Result<()> {
    // PRAGMA journal_mode=WAL returns the resulting mode. in-memory dbs
    // report "memory" and cannot do WAL — that's fine, they don't crash.
    let mode: String = conn.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
    let _ = mode;
    Ok(())
}

fn user_version(conn: &Connection) -> Result<i64> {
    Ok(conn.query_row("PRAGMA user_version", [], |row| row.get(0))?)
}

fn stored_mode(conn: &Connection) -> Result<Option<String>> {
    Ok(conn
        .query_row(
            "SELECT value FROM meta WHERE key = 'namespace_mode'",
            [],
            |row| row.get(0),
        )
        .optional()?)
}

/// Run pending migrations, one transaction per step, gated by
/// `PRAGMA user_version`. idempotent: a db already at the current version
/// is left untouched, and re-running sees nothing to do.
fn migrate(conn: &mut Connection) -> Result<()> {
    let mut version = user_version(conn)?;
    if version > SCHEMA_VERSION {
        return Err(MetadataError::SchemaTooNew {
            found: version,
            supported: SCHEMA_VERSION,
        });
    }
    if version < 0 {
        // a negative user_version is hand-corrupted state, not a schema
        // this build knows how to walk down from. fail loud instead of
        // indexing the migration slice with a wrapped-around cast.
        return Err(MetadataError::CorruptRow {
            table: "meta",
            id: "user_version".to_owned(),
            reason: format!("negative schema version {version}"),
        });
    }
    while version < SCHEMA_VERSION {
        let sql = MIGRATIONS[version as usize];
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        tx.execute_batch(sql)?;
        tx.pragma_update(None, "user_version", version + 1)?;
        tx.commit()?;
        version += 1;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// timestamps: i64 nanoseconds since the unix epoch (1677..2262 fits)
// ---------------------------------------------------------------------------

pub(crate) fn ts_to_i64(value: SystemTime) -> Result<i64> {
    let nanos: i128 = match value.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(d) => d.as_nanos() as i128,
        Err(e) => -(e.duration().as_nanos() as i128),
    };
    i64::try_from(nanos).map_err(|_| MetadataError::TimestampOutOfRange { value })
}

pub(crate) fn ts_from_i64(value: i64) -> SystemTime {
    if value >= 0 {
        SystemTime::UNIX_EPOCH + Duration::from_nanos(value as u64)
    } else {
        SystemTime::UNIX_EPOCH - Duration::from_nanos(value.unsigned_abs())
    }
}

// ---------------------------------------------------------------------------
// entries row mapping
// ---------------------------------------------------------------------------

pub(crate) const ENTRY_COLUMNS: &str = "id, parent_id, name, name_fold, kind, size, \
    created_at, accessed_at, modified_at, etag, version_id, object_key, state";

#[derive(Debug)]
pub(crate) struct RawEntry {
    pub id: String,
    pub parent_id: Option<String>,
    pub name: String,
    pub kind: String,
    pub size: i64,
    pub created_at: i64,
    pub accessed_at: i64,
    pub modified_at: i64,
    pub etag: Option<String>,
    pub version_id: Option<String>,
    pub object_key: String,
    pub state: String,
}

pub(crate) fn raw_entry(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawEntry> {
    Ok(RawEntry {
        id: row.get("id")?,
        parent_id: row.get("parent_id")?,
        name: row.get("name")?,
        kind: row.get("kind")?,
        size: row.get("size")?,
        created_at: row.get("created_at")?,
        accessed_at: row.get("accessed_at")?,
        modified_at: row.get("modified_at")?,
        etag: row.get("etag")?,
        version_id: row.get("version_id")?,
        object_key: row.get("object_key")?,
        state: row.get("state")?,
    })
}

pub(crate) fn entry_from_raw(raw: RawEntry) -> Result<EntryRecord> {
    let corrupt = |reason: String| MetadataError::CorruptRow {
        table: "entries",
        id: raw.id.clone(),
        reason,
    };
    let id = EntryId::from_str(&raw.id).map_err(|e| corrupt(e.to_string()))?;
    let parent_id = raw
        .parent_id
        .as_deref()
        .map(|s| EntryId::from_str(s).map_err(|e| corrupt(e.to_string())))
        .transpose()?;
    let kind = match raw.kind.as_str() {
        "file" => EntryKind::File,
        "directory" => EntryKind::Directory,
        other => return Err(corrupt(format!("unknown kind {other:?}"))),
    };
    let state = match raw.state.as_str() {
        "active" => EntryState::Active,
        "delete-pending" => EntryState::DeletePending,
        other => return Err(corrupt(format!("unknown state {other:?}"))),
    };
    let size = u64::try_from(raw.size).map_err(|_| corrupt("negative size".to_owned()))?;
    Ok(EntryRecord {
        id,
        parent_id,
        name: raw.name,
        kind,
        size,
        created_at: ts_from_i64(raw.created_at),
        accessed_at: ts_from_i64(raw.accessed_at),
        modified_at: ts_from_i64(raw.modified_at),
        revision: Revision {
            etag: raw.etag,
            version_id: raw.version_id,
        },
        object_key: raw.object_key,
        state,
    })
}

pub(crate) fn fetch_entry_on(conn: &Connection, id: EntryId) -> Result<Option<EntryRecord>> {
    let sql = format!("SELECT {ENTRY_COLUMNS} FROM entries WHERE id = ?1");
    let raw = conn
        .query_row(&sql, params![id.to_string()], raw_entry)
        .optional()?;
    raw.map(entry_from_raw).transpose()
}

pub(crate) fn insert_entry_on(
    conn: &Connection,
    record: &EntryRecord,
    name_fold: &str,
) -> Result<()> {
    conn.execute(
        "INSERT INTO entries(id, parent_id, name, name_fold, kind, size, created_at, \
         accessed_at, modified_at, etag, version_id, object_key, state) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
        params![
            record.id.to_string(),
            record.parent_id.map(|p| p.to_string()),
            record.name,
            name_fold,
            match record.kind {
                EntryKind::File => "file",
                EntryKind::Directory => "directory",
            },
            i64::try_from(record.size).map_err(|_| MetadataError::CorruptRow {
                table: "entries",
                id: record.id.to_string(),
                reason: "size does not fit i64".to_owned(),
            })?,
            ts_to_i64(record.created_at)?,
            ts_to_i64(record.accessed_at)?,
            ts_to_i64(record.modified_at)?,
            record.revision.etag,
            record.revision.version_id,
            record.object_key,
            record.state.to_string(),
        ],
    )?;
    Ok(())
}

pub(crate) fn update_entry_on(
    conn: &Connection,
    record: &EntryRecord,
    name_fold: &str,
) -> Result<()> {
    let affected = conn.execute(
        "UPDATE entries SET parent_id = ?2, name = ?3, name_fold = ?4, kind = ?5, \
         size = ?6, created_at = ?7, accessed_at = ?8, modified_at = ?9, \
         etag = ?10, version_id = ?11, object_key = ?12, state = ?13 WHERE id = ?1",
        params![
            record.id.to_string(),
            record.parent_id.map(|p| p.to_string()),
            record.name,
            name_fold,
            match record.kind {
                EntryKind::File => "file",
                EntryKind::Directory => "directory",
            },
            i64::try_from(record.size).map_err(|_| MetadataError::CorruptRow {
                table: "entries",
                id: record.id.to_string(),
                reason: "size does not fit i64".to_owned(),
            })?,
            ts_to_i64(record.created_at)?,
            ts_to_i64(record.accessed_at)?,
            ts_to_i64(record.modified_at)?,
            record.revision.etag,
            record.revision.version_id,
            record.object_key,
            record.state.to_string(),
        ],
    )?;
    debug_assert_eq!(affected, 1, "entry vanished mid-update");
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::namespace_store::NamespaceStore;

    fn unique_temp_db(tag: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        std::env::temp_dir().join(format!(
            "s3drive-metadata-test-{tag}-{}-{nanos}.db",
            std::process::id()
        ))
    }

    fn cleanup(path: &Path) {
        let _ = std::fs::remove_file(path);
        let _ = std::fs::remove_file(path.with_extension("db-wal"));
        let _ = std::fs::remove_file(path.with_extension("db-shm"));
    }

    #[test]
    fn migrations_are_idempotent_on_reopen() {
        let path = unique_temp_db("idem");
        let now = ts_from_i64(1_000_000_000);
        let mode = NamespaceMode::Managed(Default::default());
        {
            let db = MetadataDb::open(&path, mode.clone(), now).unwrap();
            assert_eq!(db.user_version().unwrap(), SCHEMA_VERSION);
            assert_eq!(db.journal_mode().unwrap(), "wal");
            assert_eq!(db.synchronous().unwrap(), 2, "FULL by default");
            assert_eq!(db.foreign_keys_enabled().unwrap(), 1);
        }
        {
            let db = MetadataDb::open(&path, mode.clone(), now).unwrap();
            assert_eq!(db.user_version().unwrap(), SCHEMA_VERSION);
            assert_eq!(db.entry_count().unwrap(), 1, "just the root");
        }
        cleanup(&path);
    }

    #[test]
    fn schema_upgrades_from_v1_to_v2_preserving_rows() {
        let path = unique_temp_db("v1tov2");
        let now = ts_from_i64(2_000_000_000);
        {
            // hand-build a v1 database the way an older binary would have
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(MIGRATION_V1).unwrap();
            conn.pragma_update(None, "user_version", 1).unwrap();
            conn.execute(
                "INSERT INTO entries(id, parent_id, name, name_fold, kind, size, \
                 created_at, accessed_at, modified_at, etag, version_id, object_key, state) \
                 VALUES (?1, NULL, '', '', 'directory', 0, ?2, ?2, ?2, NULL, NULL, 'root-key', 'active')",
                params![EntryId::root().to_string(), ts_to_i64(now).unwrap()],
            )
            .unwrap();
        }
        let mode = NamespaceMode::Managed(Default::default());
        {
            let db = MetadataDb::open(&path, mode.clone(), now).unwrap();
            assert_eq!(db.user_version().unwrap(), 2);
            assert_eq!(db.entry_count().unwrap(), 1, "v1 root row survived");
            let root = db.get_entry(db.root_id()).unwrap().unwrap();
            assert_eq!(root.object_key, "root-key");
        }
        {
            let db = MetadataDb::open(&path, mode, now).unwrap();
            assert_eq!(db.user_version().unwrap(), 2, "second open is a no-op");
        }
        cleanup(&path);
    }

    #[test]
    fn too_new_schema_is_refused() {
        let path = unique_temp_db("toonew");
        {
            let conn = Connection::open(&path).unwrap();
            conn.pragma_update(None, "user_version", SCHEMA_VERSION + 1)
                .unwrap();
        }
        let err = MetadataDb::open(
            &path,
            NamespaceMode::Managed(Default::default()),
            ts_from_i64(0),
        )
        .unwrap_err();
        assert!(
            matches!(err, MetadataError::SchemaTooNew { .. }),
            "got {err:?}"
        );
        cleanup(&path);
    }

    #[test]
    fn read_only_open_refuses_an_old_schema() {
        let path = unique_temp_db("readonly-old");
        let now = ts_from_i64(4_000_000_000);
        let mode = NamespaceMode::Managed(Default::default());
        {
            let db = MetadataDb::open(&path, mode.clone(), now).unwrap();
            assert_eq!(db.user_version().unwrap(), SCHEMA_VERSION);
        }
        {
            // a database a previous build left behind: one migration short
            let conn = Connection::open(&path).unwrap();
            conn.pragma_update(None, "user_version", SCHEMA_VERSION - 1)
                .unwrap();
        }
        let err = MetadataDb::open_read_only(&path, mode.clone()).unwrap_err();
        assert!(
            matches!(
                err,
                MetadataError::SchemaTooOld { found, supported }
                    if found == SCHEMA_VERSION - 1 && supported == SCHEMA_VERSION
            ),
            "a reader cannot migrate, so it says so instead of tripping over a \
             table it does not know: got {err:?}"
        );
        cleanup(&path);
    }

    #[test]
    fn created_entries_survive_reopen() {
        let path = unique_temp_db("reopen");
        let now = ts_from_i64(3_000_000_000);
        let mode = NamespaceMode::Managed(Default::default());
        {
            let mut db = MetadataDb::open(&path, mode.clone(), now).unwrap();
            let root = db.root_id();
            let rec = db
                .create_file(root, "hello.txt", 123, Revision::none(), now)
                .unwrap();
            assert_eq!(rec.name, "hello.txt");
            assert_eq!(rec.size, 123);
            drop(db);
        }
        {
            let db = MetadataDb::open(&path, mode.clone(), now).unwrap();
            assert_eq!(db.entry_count().unwrap(), 2, "root + hello.txt");
            let found = db.get_entry(db.root_id()).unwrap().unwrap();
            let child = db.lookup_child(db.root_id(), "hello.txt").unwrap().unwrap();
            assert_ne!(child.id, found.id);
            assert_eq!(child.name, "hello.txt");
            assert_eq!(child.size, 123);
        }
        cleanup(&path);
    }

    #[test]
    fn normal_synchronous_is_selectable() {
        let db = MetadataDb::open_with_options(
            Path::new(":memory:"),
            NamespaceMode::Managed(Default::default()),
            ts_from_i64(0),
            OpenOptions {
                synchronous: Synchronous::Normal,
                ..OpenOptions::default()
            },
        )
        .unwrap();
        assert_eq!(db.synchronous().unwrap(), 1);
    }
}
