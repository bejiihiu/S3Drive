//! The chunk catalog handle: opening the file, the pragmas every connection
//! needs, the one row of `pool_state` and the write doors.
//!
//! One [`PoolCatalog`] = one sqlite connection, `Send` but deliberately not
//! `Sync` (rusqlite's own stance). A pool is single-writer by design; a CLI
//! process opens its own connection and WAL lets it read while the writer works.
//!
//! Opening a *fresh* path creates the file and runs [`super::schema::MIGRATION_V3`].
//! Opening a file that **already existed** and claims no schema is refused with
//! [`CatalogError::SchemaTooOld`]: a zero-byte file, or some other sqlite
//! database sitting at our path, is not a pool catalog. A whole-object catalog
//! (schema v1 or v2) is refused with [`CatalogError::NeedsChunkMigration`];
//! `s3drive pool migrate` converts it. A newer schema is refused with
//! [`CatalogError::SchemaTooNew`]; this build never downgrades or guesses at
//! unknown columns.

use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use uuid::Uuid;

use super::error::{CatalogError, Result};
use super::model::{MAX_POOL_NAME_CHARS, PoolStateRow, validate_text_key};
use super::schema::{FORMAT_VERSION, MIGRATION_V3, SCHEMA_VERSION};

/// How long a locked database is retried before `SQLITE_BUSY` surfaces.
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// What the caller knows about the pool when the catalog is opened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolMeta {
    /// Pool name. The catalog stores it and refuses to open for another one.
    pub name: String,
    /// Format stamp to require. [`FORMAT_VERSION`] unless a newer build says
    /// otherwise.
    pub format_version: u32,
}

impl PoolMeta {
    /// A pool with this name, at the format this build writes.
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            format_version: FORMAT_VERSION,
        }
    }

    /// Refuse a name this catalog cannot hold: empty, over
    /// [`MAX_POOL_NAME_CHARS`], or carrying a control character.
    ///
    /// # Errors
    ///
    /// [`CatalogError::InvalidKey`] naming the value.
    pub fn validate(&self) -> Result<()> {
        validate_text_key("pool name", &self.name)?;
        if self.name.chars().count() > MAX_POOL_NAME_CHARS {
            return Err(CatalogError::InvalidKey {
                field: "pool name",
                value: super::model::shown(&self.name),
                reason: "it is longer than 64 characters",
            });
        }
        Ok(())
    }
}

/// The pool's authoritative chunk catalog: one file per pool, shared by every
/// mount of that pool.
#[derive(Debug)]
pub struct PoolCatalog {
    conn: Connection,
    path: Option<PathBuf>,
    schema_version: u32,
    epoch: String,
}

impl PoolCatalog {
    /// Open (creating if needed) the catalog at `path`.
    ///
    /// A fresh path is created at schema v3 with the chunk format stamp; an
    /// existing v3 file is checked for pool name and format. A whole-object file
    /// (schema v1/v2) answers [`CatalogError::NeedsChunkMigration`].
    ///
    /// `now_ms` stamps a freshly created `pool_state` row; an existing catalog
    /// keeps the timestamps it already has.
    ///
    /// # Errors
    ///
    /// [`CatalogError::NeedsChunkMigration`] for a schema v1/v2 file,
    /// [`CatalogError::SchemaTooNew`] for a newer schema,
    /// [`CatalogError::SchemaTooOld`] for an existing file that holds no pool
    /// catalog, [`CatalogError::PoolNameMismatch`] for another pool's file,
    /// [`CatalogError::FormatTooNew`] for a newer format stamp, and sqlite
    /// failures (a missing parent directory is one of them).
    pub fn open(path: &Path, meta: PoolMeta, now_ms: u64) -> Result<Self> {
        meta.validate()?;
        let existed = path.exists();
        let conn = Connection::open(path)?;
        let version = read_user_version(&conn)?;
        refuse_schema(version, existed)?;
        apply_pragmas(&conn)?;
        let mut catalog = Self {
            conn,
            path: Some(path.to_path_buf()),
            schema_version: SCHEMA_VERSION,
            epoch: String::new(),
        };
        catalog.init_fresh(version)?;
        catalog.epoch = stamp_pool_state(catalog.conn(), &meta, now_ms)?;
        Ok(catalog)
    }

    /// Open a throwaway catalog in memory: same schema, same code paths, nothing
    /// to survive a restart. For tests and for a dry run that only needs to
    /// validate, never for a real pool.
    ///
    /// # Errors
    ///
    /// as [`PoolCatalog::open`], minus the file checks.
    pub fn open_in_memory(meta: PoolMeta, now_ms: u64) -> Result<Self> {
        meta.validate()?;
        let conn = Connection::open_in_memory()?;
        apply_pragmas(&conn)?;
        let version = read_user_version(&conn)?;
        let mut catalog = Self {
            conn,
            path: None,
            schema_version: SCHEMA_VERSION,
            epoch: String::new(),
        };
        catalog.init_fresh(version)?;
        catalog.epoch = stamp_pool_state(catalog.conn(), &meta, now_ms)?;
        Ok(catalog)
    }

    /// The file this catalog lives in, if it is file-backed.
    #[must_use]
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// `PRAGMA user_version` the file is at. Always [`SCHEMA_VERSION`] after a
    /// successful open.
    #[must_use]
    pub fn schema_version(&self) -> u32 {
        self.schema_version
    }

    /// The catalog's identity, stable for the life of the file. A snapshot from
    /// another epoch belongs to another catalog and must be refused rather than
    /// merged.
    #[must_use]
    pub fn epoch(&self) -> &str {
        &self.epoch
    }

    /// The highest committed control journal seq — the snapshot watermark.
    ///
    /// # Errors
    ///
    /// sqlite failures, or [`CatalogError::CorruptRow`] for a sign error.
    pub fn seq(&self) -> Result<u64> {
        Ok(self.pool_state()?.seq)
    }

    /// The one row of `pool_state`, read fresh (a commit elsewhere in this
    /// process moves `seq`).
    ///
    /// # Errors
    ///
    /// sqlite failures, or [`CatalogError::CorruptRow`] for an unusable row.
    pub fn pool_state(&self) -> Result<PoolStateRow> {
        let mut statement = self.conn.prepare("SELECT * FROM pool_state WHERE id = 1")?;
        let mut rows = statement.query([])?;
        match rows.next()? {
            Some(row) => PoolStateRow::from_row(row),
            None => Err(CatalogError::CorruptRow {
                table: "pool_state",
                id: "1".to_owned(),
                reason: "the row is missing".to_owned(),
            }),
        }
    }

    /// Bump the membership epoch and return the new value.
    ///
    /// Called when the member set changes (add, drain, detach) or when the
    /// placement policy changes — not on any ordinary write. This is *not* the
    /// uuid [`PoolCatalog::epoch`]: that names the catalog and never moves.
    ///
    /// # Errors
    ///
    /// sqlite failures, [`CatalogError::TimestampOutOfRange`] for a `now_ms`
    /// that does not fit sqlite's integer, or [`CatalogError::CorruptRow`] if
    /// the stored counter is not a `u64`.
    pub fn bump_membership_epoch(&mut self, now_ms: u64) -> Result<u64> {
        let now_ms = ms_to_i64(now_ms)?;
        let tx = self
            .conn_mut()
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE pool_state SET membership_epoch = membership_epoch + 1, updated_at_ms = ?1
             WHERE id = 1",
            params![now_ms],
        )?;
        let stored: i64 = tx.query_row(
            "SELECT membership_epoch FROM pool_state WHERE id = 1",
            [],
            |row| row.get(0),
        )?;
        let epoch = u64::try_from(stored).map_err(|_| CatalogError::CorruptRow {
            table: "pool_state",
            id: "1".to_owned(),
            reason: format!("membership_epoch does not fit u64: {stored}"),
        })?;
        tx.commit()?;
        Ok(epoch)
    }

    /// Stamp the catalog identity and watermark after a restore replay.
    ///
    /// The restored file is fresh (stamped by the restore with the pool name);
    /// the snapshot carries the epoch and seq the replay has to continue from.
    ///
    /// # Errors
    ///
    /// sqlite failures, [`CatalogError::TimestampOutOfRange`], or
    /// [`CatalogError::CorruptRow`] when the fresh file has no `pool_state` row.
    pub fn set_restore_state(&mut self, epoch: &str, seq: u64, now_ms: u64) -> Result<()> {
        let seq = i64::try_from(seq).map_err(|_| CatalogError::CounterOutOfRange {
            column: "seq",
            value: seq,
        })?;
        let now = ms_to_i64(now_ms)?;
        let tx = self
            .conn_mut()
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let changed = tx.execute(
            "UPDATE pool_state SET epoch = ?1, seq = ?2, updated_at_ms = ?3 WHERE id = 1",
            params![epoch, seq, now],
        )?;
        if changed != 1 {
            return Err(CatalogError::CorruptRow {
                table: "pool_state",
                id: "1".to_owned(),
                reason: "the fresh catalog has no pool_state row".to_owned(),
            });
        }
        tx.commit()?;
        self.epoch = epoch.to_owned();
        Ok(())
    }

    /// The connection, for the sibling modules that own the statements.
    pub(crate) fn conn(&self) -> &Connection {
        &self.conn
    }

    /// The connection, mutable, so a sibling can open a transaction on it.
    pub(crate) fn conn_mut(&mut self) -> &mut Connection {
        &mut self.conn
    }

    /// Run one read against the connection.
    ///
    /// # Errors
    ///
    /// whatever `f` answers; the connection itself hands out nothing new.
    pub fn read<T>(&self, f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        f(self.conn())
    }

    /// Run one read and keep the caller's own error type.
    ///
    /// # Errors
    ///
    /// whatever `f` answers; the connection itself hands out nothing new.
    pub fn read_with<T, E>(
        &self,
        f: impl FnOnce(&Connection) -> std::result::Result<T, E>,
    ) -> std::result::Result<T, E> {
        f(self.conn())
    }

    /// Open one transaction, run `f`, and commit it when `f` answers `Ok`.
    ///
    /// `E: From<rusqlite::Error>` so the caller keeps its own error type.
    ///
    /// # Errors
    ///
    /// `f`'s refusal, or a sqlite failure opening or committing the transaction.
    pub fn write<T, E>(
        &mut self,
        f: impl FnOnce(&mut rusqlite::Transaction<'_>) -> std::result::Result<T, E>,
    ) -> std::result::Result<T, E>
    where
        E: From<rusqlite::Error>,
    {
        self.write_with(TransactionBehavior::Deferred, f)
    }

    /// Open one `BEGIN IMMEDIATE` transaction, run `f`, and commit it when `f`
    /// answers `Ok`.
    ///
    /// A commit that validates a version takes the write lock at `BEGIN`, so
    /// the read and the write are one lock window.
    ///
    /// # Errors
    ///
    /// `f`'s refusal, or a sqlite failure opening or committing the transaction —
    /// including `SQLITE_BUSY` when another writer holds the lock past the busy
    /// timeout.
    pub fn write_immediate<T, E>(
        &mut self,
        f: impl FnOnce(&mut rusqlite::Transaction<'_>) -> std::result::Result<T, E>,
    ) -> std::result::Result<T, E>
    where
        E: From<rusqlite::Error>,
    {
        self.write_with(TransactionBehavior::Immediate, f)
    }

    fn write_with<T, E>(
        &mut self,
        behavior: TransactionBehavior,
        f: impl FnOnce(&mut rusqlite::Transaction<'_>) -> std::result::Result<T, E>,
    ) -> std::result::Result<T, E>
    where
        E: From<rusqlite::Error>,
    {
        let mut transaction = self.conn_mut().transaction_with_behavior(behavior)?;
        let value = f(&mut transaction)?;
        transaction.commit()?;
        Ok(value)
    }

    /// Create the whole schema on a fresh file and stamp `user_version`.
    ///
    /// `IMMEDIATE` rather than the default `DEFERRED`: a second process that
    /// raced us to the same fresh file fails its own create cleanly instead of
    /// reading half of ours.
    fn init_fresh(&mut self, version: i64) -> Result<()> {
        if version == i64::from(SCHEMA_VERSION) {
            return Ok(());
        }
        let tx = self
            .conn_mut()
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(MIGRATION_V3)?;
        tx.pragma_update(None, "user_version", i64::from(SCHEMA_VERSION))?;
        tx.commit()?;
        Ok(())
    }
}

/// `PRAGMA user_version`: the schema version the file is actually at.
fn read_user_version(conn: &Connection) -> Result<i64> {
    Ok(conn.query_row("PRAGMA user_version", [], |row| row.get(0))?)
}

/// Refuse a file this build must not touch, before any pragma writes to it.
fn refuse_schema(version: i64, existed: bool) -> Result<()> {
    if version > i64::from(SCHEMA_VERSION) {
        return Err(CatalogError::SchemaTooNew {
            found: version,
            supported: SCHEMA_VERSION,
        });
    }
    if version < 0 {
        return Err(CatalogError::CorruptRow {
            table: "pool_state",
            id: "user_version".to_owned(),
            reason: format!("negative schema version {version}"),
        });
    }
    if version == 1 || version == 2 {
        return Err(CatalogError::NeedsChunkMigration { found: version });
    }
    if existed && version == 0 {
        return Err(CatalogError::SchemaTooOld {
            found: version,
            supported: SCHEMA_VERSION,
        });
    }
    Ok(())
}

/// The pragmas every connection needs.
fn apply_pragmas(conn: &Connection) -> Result<()> {
    conn.busy_timeout(BUSY_TIMEOUT)?;
    conn.execute_batch("PRAGMA foreign_keys = ON;")?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    let _mode: String = conn.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
    Ok(())
}

/// Create `pool_state` on a fresh file, or check the one that is already there.
///
/// Returns the epoch. A file that belongs to another pool, or that a newer build
/// stamped with a higher format, is refused here rather than opened and quietly
/// misread.
fn stamp_pool_state(conn: &Connection, meta: &PoolMeta, now_ms: u64) -> Result<String> {
    let existing: Option<(String, String, i64)> = conn
        .query_row(
            "SELECT name, epoch, format_version FROM pool_state WHERE id = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    match existing {
        None => {
            let epoch = Uuid::new_v4().to_string();
            let now_ms = ms_to_i64(now_ms)?;
            conn.execute(
                "INSERT INTO pool_state(id, name, epoch, seq, format_version, created_at_ms,
                     updated_at_ms)
                 VALUES (1, ?1, ?2, 0, ?3, ?4, ?4)",
                params![meta.name, epoch, i64::from(meta.format_version), now_ms],
            )?;
            Ok(epoch)
        }
        Some((stored_name, epoch, format_version)) => {
            if stored_name != meta.name {
                return Err(CatalogError::PoolNameMismatch {
                    stored: stored_name,
                    requested: meta.name.clone(),
                });
            }
            if format_version < 0 {
                return Err(CatalogError::CorruptRow {
                    table: "pool_state",
                    id: "1".to_owned(),
                    reason: format!("negative format_version {format_version}"),
                });
            }
            let found = u32::try_from(format_version).map_err(|_| CatalogError::CorruptRow {
                table: "pool_state",
                id: "1".to_owned(),
                reason: format!("format_version does not fit u32: {format_version}"),
            })?;
            if found > meta.format_version {
                return Err(CatalogError::FormatTooNew {
                    found,
                    supported: meta.format_version,
                });
            }
            Ok(epoch)
        }
    }
}

/// A millisecond timestamp that does not fit sqlite's signed 64-bit integer is a
/// caller bug, not a schema problem.
pub(crate) fn ms_to_i64(ms: u64) -> Result<i64> {
    i64::try_from(ms).map_err(|_| CatalogError::TimestampOutOfRange { value: ms })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    fn fresh(tag: &str) -> (s3drive_testkit::TestDir, PoolCatalog) {
        let dir = s3drive_testkit::TestDir::new(tag);
        let path = dir.join("catalog.db");
        let catalog = PoolCatalog::open(&path, PoolMeta::new("test-pool"), 1_000).unwrap();
        (dir, catalog)
    }

    #[test]
    fn a_fresh_file_gets_the_schema_and_the_pragmas() {
        let (_dir, catalog) = fresh("db-fresh");
        assert_eq!(catalog.schema_version(), SCHEMA_VERSION);
        assert_eq!(
            catalog
                .conn()
                .query_row("PRAGMA user_version", [], |row| { row.get::<_, i64>(0) })
                .unwrap(),
            i64::from(SCHEMA_VERSION)
        );
        let mode: String = catalog
            .conn()
            .query_row("PRAGMA journal_mode", [], |row| row.get(0))
            .unwrap();
        assert_eq!(mode, "wal");
        let synchronous: i64 = catalog
            .conn()
            .query_row("PRAGMA synchronous", [], |row| row.get(0))
            .unwrap();
        assert_eq!(synchronous, 2);
        let foreign_keys: i64 = catalog
            .conn()
            .query_row("PRAGMA foreign_keys", [], |row| row.get(0))
            .unwrap();
        assert_eq!(foreign_keys, 1);
        let busy_timeout: i64 = catalog
            .conn()
            .query_row("PRAGMA busy_timeout", [], |row| row.get(0))
            .unwrap();
        assert_eq!(busy_timeout, 5_000);
        assert_eq!(catalog.pool_state().unwrap().format_version, FORMAT_VERSION);
        assert_eq!(FORMAT_VERSION, 3);
    }

    #[test]
    fn a_newer_local_schema_version_is_refused_by_name() {
        let (_dir, catalog) = fresh("db-schema-new");
        let error = refuse_schema(i64::from(SCHEMA_VERSION) + 1, true).unwrap_err();
        match error {
            CatalogError::SchemaTooNew { found, supported } => {
                assert_eq!(found, i64::from(SCHEMA_VERSION) + 1);
                assert_eq!(supported, SCHEMA_VERSION);
            }
            other => panic!("expected SchemaTooNew, got {other}"),
        }
        assert_eq!(catalog.schema_version(), SCHEMA_VERSION);
    }

    #[test]
    fn a_v1_or_v2_file_asks_for_migration() {
        for found in [1, 2] {
            let error = refuse_schema(found, true).unwrap_err();
            match error {
                CatalogError::NeedsChunkMigration { found: got } => assert_eq!(got, found),
                other => panic!("expected NeedsChunkMigration, got {other}"),
            }
        }
        assert!(refuse_schema(3, true).is_ok());
    }

    #[test]
    fn an_existing_file_without_a_schema_is_refused() {
        let error = refuse_schema(0, true).unwrap_err();
        assert!(matches!(error, CatalogError::SchemaTooOld { found: 0, .. }));
        assert!(refuse_schema(0, false).is_ok());
    }

    #[test]
    fn a_negative_schema_version_is_a_corrupt_row() {
        let error = refuse_schema(-1, true).unwrap_err();
        assert!(matches!(error, CatalogError::CorruptRow { .. }));
    }

    #[test]
    fn the_read_and_write_doors_agree_with_the_transaction() {
        let (_dir, mut catalog) = fresh("db-doors");
        let seq_before = catalog.read(catalog_seq).unwrap();
        catalog
            .write(|tx| {
                tx.execute(
                    "UPDATE pool_state SET seq = seq + 1, updated_at_ms = 2_000 WHERE id = 1",
                    [],
                )?;
                Ok::<_, CatalogError>(())
            })
            .unwrap();
        assert_eq!(catalog.read(catalog_seq).unwrap(), seq_before + 1);
        let refused = catalog.write(|tx| {
            tx.execute("UPDATE pool_state SET seq = seq + 10 WHERE id = 1", [])?;
            Err::<(), _>(CatalogError::CorruptRow {
                table: "pool_state",
                id: "1".to_owned(),
                reason: "the test said no".to_owned(),
            })
        });
        assert!(refused.is_err());
        assert_eq!(catalog.read(catalog_seq).unwrap(), seq_before + 1);
    }

    fn catalog_seq(conn: &Connection) -> Result<u64> {
        let stored: i64 = conn.query_row("SELECT seq FROM pool_state WHERE id = 1", [], |row| {
            row.get(0)
        })?;
        Ok(u64::try_from(stored).unwrap_or(0))
    }

    fn second_connection(path: &Path) -> PoolCatalog {
        let catalog = PoolCatalog::open(path, PoolMeta::new("test-pool"), 1_000).unwrap();
        catalog
            .conn()
            .busy_timeout(Duration::from_millis(25))
            .unwrap();
        catalog
    }

    fn bump(tx: &mut rusqlite::Transaction<'_>) -> Result<u64> {
        tx.execute("UPDATE pool_state SET seq = seq + 1 WHERE id = 1", [])?;
        let stored: i64 = tx.query_row("SELECT seq FROM pool_state WHERE id = 1", [], |row| {
            row.get(0)
        })?;
        Ok(u64::try_from(stored).unwrap())
    }

    fn seq_of(tx: &mut rusqlite::Transaction<'_>) -> Result<u64> {
        let stored: i64 = tx.query_row("SELECT seq FROM pool_state WHERE id = 1", [], |row| {
            row.get(0)
        })?;
        Ok(u64::try_from(stored).unwrap())
    }

    #[test]
    fn an_immediate_door_holds_the_write_lock_before_it_reads() {
        let dir = s3drive_testkit::TestDir::new("db-immediate");
        let path = dir.join("catalog.db");
        let mut writer = PoolCatalog::open(&path, PoolMeta::new("test-pool"), 1_000).unwrap();
        let mut rival = second_connection(&path);
        let validated = writer
            .write_immediate(|tx| {
                let seen = seq_of(tx)?;
                let intrusion = rival.write(bump);
                assert!(
                    intrusion.is_err(),
                    "a second writer committed inside an IMMEDIATE window: {intrusion:?}"
                );
                let written = bump(tx)?;
                assert_eq!(seen, 0);
                Ok::<_, CatalogError>((seen, written))
            })
            .unwrap();
        assert_eq!(validated, (0, 1));
        assert_eq!(rival.write(bump).unwrap(), 2);
        assert_eq!(writer.read(catalog_seq).unwrap(), 2);
    }

    #[test]
    fn a_pool_name_is_validated() {
        assert!(PoolMeta::new("production").validate().is_ok());
        assert!(PoolMeta::new("").validate().is_err());
        assert!(PoolMeta::new("bad\nname").validate().is_err());
        assert!(PoolMeta::new("a".repeat(65)).validate().is_err());
        assert!(PoolMeta::new("a".repeat(64)).validate().is_ok());
    }

    #[test]
    fn a_timestamp_that_does_not_fit_is_refused() {
        assert!(ms_to_i64(u64::MAX).is_err());
        assert_eq!(ms_to_i64(0).unwrap(), 0);
    }

    #[test]
    fn the_membership_epoch_starts_at_one_and_bumps() {
        let (_dir, mut catalog) = fresh("db-membership");
        assert_eq!(catalog.pool_state().unwrap().membership_epoch, 1);
        assert_eq!(catalog.bump_membership_epoch(500).unwrap(), 2);
        assert_eq!(catalog.bump_membership_epoch(600).unwrap(), 3);
        let state = catalog.pool_state().unwrap();
        assert_eq!(state.membership_epoch, 3);
        assert_eq!(state.updated_at_ms, 600);
        assert_eq!(state.epoch, catalog.epoch());
    }

    #[test]
    fn the_epoch_is_a_uuid_and_survives_a_reopen() {
        let dir = s3drive_testkit::TestDir::new("db-epoch");
        let path = dir.join("catalog.db");
        let epoch = {
            let catalog = PoolCatalog::open(&path, PoolMeta::new("p"), 10).unwrap();
            assert_eq!(catalog.epoch().len(), 36);
            catalog.epoch().to_owned()
        };
        let reopened = PoolCatalog::open(&path, PoolMeta::new("p"), 20).unwrap();
        assert_eq!(reopened.epoch(), epoch);
        assert_eq!(reopened.pool_state().unwrap().created_at_ms, 10);
    }
}
