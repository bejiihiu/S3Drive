//! Database opening, pragmas, and the store facade.
//!
//! the pieces live in `schema` (the DDL and the version it adds up to),
//! `migrations` (the `user_version` runner) and `rows` (timestamps, row
//! mapping, and the entry statements); this module opens the connection,
//! sets the pragmas every connection needs, and is the facade.
//!
//! opening a database is the caller's job, on the caller's thread: this
//! crate spawns nothing and owns no pool. one [`MetadataDb`] = one sqlite
//! connection, `Send` but deliberately not `Sync` (rusqlite's own stance):
//! hand the whole store to your single dedicated db thread, and let extra
//! readers open their own read-only connections (WAL lets them read while
//! the writer works). that matches the workspace resource budget: zero
//! idle threads, bounded page cache, no connection pool machinery.

mod migrations;
mod rows;
mod schema;

pub use schema::SCHEMA_VERSION;

use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use rusqlite::{Connection, params};
use s3drive_namespace::{
    EntryId, EntryKind, EntryRecord, EntryState, NamespaceMapper, NamespaceMode, Revision,
};

use self::migrations::{migrate, user_version};
use self::rows::stored_mode;
use crate::error::{MetadataError, Result};

pub(crate) use self::rows::{
    ENTRY_COLUMNS, entry_from_raw, fetch_entry_on, insert_entry_on, raw_entry, ts_from_i64,
    ts_to_i64, update_entry_on,
};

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

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::db::schema::{MIGRATION_V1, MIGRATION_V2, MIGRATION_V3};
    use crate::journal::JournalStore;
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
    fn schema_upgrades_from_v1_preserving_rows() {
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
            assert_eq!(db.user_version().unwrap(), SCHEMA_VERSION);
            assert_eq!(db.entry_count().unwrap(), 1, "v1 root row survived");
            let root = db.get_entry(db.root_id()).unwrap().unwrap();
            assert_eq!(root.object_key, "root-key");
        }
        {
            let db = MetadataDb::open(&path, mode, now).unwrap();
            assert_eq!(
                db.user_version().unwrap(),
                SCHEMA_VERSION,
                "second open is a no-op"
            );
        }
        cleanup(&path);
    }

    /// The multipart columns arrived in v3. A database written by the previous
    /// build has an open journal row with no multipart state, and it has to
    /// open as a row that is simply not resumable — not as a migration error
    /// and not as a row pretending to remember an upload.
    #[test]
    fn schema_upgrades_from_v2_with_the_multipart_columns() {
        let path = unique_temp_db("v2tov3");
        let now = ts_from_i64(5_000_000_000);
        let entry_id = EntryId::root();
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(MIGRATION_V1).unwrap();
            conn.execute_batch(MIGRATION_V2).unwrap();
            conn.pragma_update(None, "user_version", 2).unwrap();
            let stamp = ts_to_i64(now).unwrap();
            conn.execute(
                "INSERT INTO entries(id, parent_id, name, name_fold, kind, size, \
                 created_at, accessed_at, modified_at, etag, version_id, object_key, state) \
                 VALUES (?1, NULL, '', '', 'directory', 0, ?2, ?2, ?2, NULL, NULL, 'root-key', 'active')",
                params![entry_id.to_string(), stamp],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO journal_operations(id, entry_id, object_key, op_type, base_etag, \
                 base_version_id, local_etag, local_version_id, staging_path, state, retry_count, \
                 created_at, updated_at) \
                 VALUES (?1, ?2, 'root-key', 'put', NULL, NULL, NULL, NULL, NULL, 'uploading', 3, ?3, ?3)",
                params![uuid::Uuid::nil().to_string(), entry_id.to_string(), stamp],
            )
            .unwrap();
        }

        let db = MetadataDb::open(&path, NamespaceMode::Managed(Default::default()), now).unwrap();
        assert_eq!(db.user_version().unwrap(), SCHEMA_VERSION);
        let ops = db.list_pending_journal().unwrap();
        assert_eq!(ops.len(), 1, "the v2 operation is still open work");
        assert_eq!(ops[0].retry_count, 3, "its own columns survived the step");
        assert!(
            !ops[0].multipart.is_resumable(),
            "a row written before the columns existed has nothing to resume"
        );
        assert!(ops[0].multipart.parts.is_empty());
        cleanup(&path);
    }

    /// The parts moved from a JSON column on the operation row (v3) to a row
    /// each (v4). A database written by the previous build carries them in
    /// `parts_done`, and the upgrade has to land them in the new table — a
    /// resumed upload that forgot the parts it already sent would re-send the
    /// whole object.
    #[test]
    fn schema_upgrades_from_v3_and_moves_the_parts() {
        let path = unique_temp_db("v3tov4");
        let now = ts_from_i64(6_000_000_000);
        let entry_id = EntryId::root();
        let op_id = uuid::Uuid::nil();
        let stamp = ts_to_i64(now).unwrap();
        let parts = r#"[{"part_number":2,"etag":"\"b\"","size":4},
                        {"part_number":1,"etag":"\"a\"","size":5,"checksum":"c1"}]"#;
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(MIGRATION_V1).unwrap();
            conn.execute_batch(MIGRATION_V2).unwrap();
            conn.execute_batch(MIGRATION_V3).unwrap();
            conn.pragma_update(None, "user_version", 3).unwrap();
            conn.execute(
                "INSERT INTO entries(id, parent_id, name, name_fold, kind, size, \
                 created_at, accessed_at, modified_at, etag, version_id, object_key, state) \
                 VALUES (?1, NULL, '', '', 'directory', 0, ?2, ?2, ?2, NULL, NULL, 'root-key', 'active')",
                params![entry_id.to_string(), stamp],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO journal_operations(id, entry_id, object_key, op_type, base_etag, \
                 base_version_id, local_etag, local_version_id, staging_path, state, retry_count, \
                 created_at, updated_at, upload_id, parts_done, object_size, part_size) \
                 VALUES (?1, ?2, 'root-key', 'put', NULL, NULL, NULL, NULL, NULL, 'uploading', 0, \
                 ?3, ?3, 'u1', ?4, 9, 5)",
                params![op_id.to_string(), entry_id.to_string(), stamp, parts],
            )
            .unwrap();
        }

        let db = MetadataDb::open(&path, NamespaceMode::Managed(Default::default()), now).unwrap();
        assert_eq!(db.user_version().unwrap(), SCHEMA_VERSION);
        let op = db.get_journal(op_id).unwrap().unwrap();
        assert!(
            op.multipart.matches_layout(9, 5),
            "the layout columns were already there and survive"
        );
        assert_eq!(
            op.multipart
                .parts
                .iter()
                .map(|record| record.part_number)
                .collect::<Vec<_>>(),
            vec![1, 2],
            "the stored order does not matter, the read order does"
        );
        assert_eq!(op.multipart.part(1).unwrap().etag, "\"a\"");
        assert_eq!(
            op.multipart.part(1).unwrap().checksum.as_deref(),
            Some("c1"),
            "a checksum a part was sent with is part of the record"
        );
        assert_eq!(op.multipart.part(2).unwrap().checksum, None);

        let legacy: String = db
            .conn()
            .query_row(
                "SELECT parts_done FROM journal_operations WHERE id = ?1",
                params![op_id.to_string()],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            legacy, "[]",
            "the legacy list is emptied, so nothing can read it against the new table"
        );
        cleanup(&path);
    }

    /// A `parts_done` blob that is not JSON used to make the whole row a typed
    /// corrupt-row error. It is now ignored by the upgrade instead: bricking
    /// the mount over one unreadable list would cost every *other* operation,
    /// and the parts are a hint — a resume re-checks them against the provider
    /// and re-sends whatever does not match.
    #[test]
    fn a_corrupt_legacy_part_list_does_not_block_the_upgrade() {
        let path = unique_temp_db("v3garbage");
        let now = ts_from_i64(7_000_000_000);
        let entry_id = EntryId::root();
        let op_id = uuid::Uuid::nil();
        let stamp = ts_to_i64(now).unwrap();
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(MIGRATION_V1).unwrap();
            conn.execute_batch(MIGRATION_V2).unwrap();
            conn.execute_batch(MIGRATION_V3).unwrap();
            conn.pragma_update(None, "user_version", 3).unwrap();
            conn.execute(
                "INSERT INTO entries(id, parent_id, name, name_fold, kind, size, \
                 created_at, accessed_at, modified_at, etag, version_id, object_key, state) \
                 VALUES (?1, NULL, '', '', 'directory', 0, ?2, ?2, ?2, NULL, NULL, 'root-key', 'active')",
                params![entry_id.to_string(), stamp],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO journal_operations(id, entry_id, object_key, op_type, base_etag, \
                 base_version_id, local_etag, local_version_id, staging_path, state, retry_count, \
                 created_at, updated_at, upload_id, parts_done, object_size, part_size) \
                 VALUES (?1, ?2, 'root-key', 'put', NULL, NULL, NULL, NULL, NULL, 'uploading', 0, \
                 ?3, ?3, 'u1', 'not json', 9, 5)",
                params![op_id.to_string(), entry_id.to_string(), stamp],
            )
            .unwrap();
        }

        let db = MetadataDb::open(&path, NamespaceMode::Managed(Default::default()), now).unwrap();
        assert_eq!(db.user_version().unwrap(), SCHEMA_VERSION);
        let op = db.get_journal(op_id).unwrap().unwrap();
        assert!(op.multipart.is_resumable(), "the upload id is still known");
        assert!(
            op.multipart.parts.is_empty(),
            "the unreadable list contributes no parts"
        );
        cleanup(&path);
    }

    /// Bumping `SCHEMA_VERSION` without appending its step is a compile error
    /// (const assertion in `schema`); this is the same invariant as a test, so
    /// a drift also fails a named test with a sentence instead of an
    /// out-of-bounds index at open.
    #[test]
    fn migration_table_matches_the_schema_version() {
        assert_eq!(
            crate::db::schema::MIGRATIONS.len() as i64,
            SCHEMA_VERSION,
            "every schema version needs exactly one migration step"
        );
    }

    /// And if a table ever reaches the runner one step short, the run answers
    /// with a typed error instead of indexing past the end.
    #[test]
    fn a_version_past_the_table_is_a_typed_error() {
        let error = crate::db::migrations::migration_step(SCHEMA_VERSION)
            .expect_err("SCHEMA_VERSION is one past the last step");
        assert!(
            matches!(
                error,
                MetadataError::MissingMigration {
                    version,
                    steps,
                    supported,
                } if version == SCHEMA_VERSION
                    && steps == crate::db::schema::MIGRATIONS.len()
                    && supported == SCHEMA_VERSION
            ),
            "got {error:?}"
        );
        assert!(
            crate::db::migrations::migration_step(SCHEMA_VERSION - 1).is_ok(),
            "the last real step is still served"
        );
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
