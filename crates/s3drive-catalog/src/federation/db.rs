//! The catalog handle: opening the file, the pragmas every connection needs, the
//! migration runner, and the one row of `pool_state`.
//!
//! One [`PoolCatalog`] = one sqlite connection, `Send` but deliberately not
//! `Sync` (rusqlite's own stance). The caller decides the threading: a pool is
//! single-writer by design, so hand the catalog to the thread that owns the
//! writes, and let a CLI process open its own connection — WAL is what lets it
//! read while the writer works, which is the whole reason this is a file and not
//! a struct in the mount process.
//!
//! Opening a *fresh* path creates the file and migrates it to
//! [`super::schema::SCHEMA_VERSION`]. Opening a file that **already existed** and
//! claims no schema is refused with [`FederationError::SchemaTooOld`]: a zero-byte
//! file, or some other sqlite database that happens to sit at our path, is not a
//! pool catalog, and adopting it would mean writing our tables into somebody
//! else's file. A newer schema is refused with
//! [`FederationError::SchemaTooNew`]; this build never downgrades, guesses at
//! unknown columns, or migrates a file it did not create.
//!
//! Mutations live in the sibling modules (`objects`, `journal`, `ledger`, ...),
//! which reach the connection through the crate-internal `conn`/`conn_mut`
//! accessors. Nothing in this module writes anything except `pool_state`.

use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use uuid::Uuid;

use super::error::{FederationError, Result};
use super::model::{MAX_POOL_NAME_CHARS, PoolStateRow, validate_key};
use super::schema::{FORMAT_VERSION, SCHEMA_VERSION, migration_step};

/// How long a locked database is retried before `SQLITE_BUSY` surfaces.
///
/// A mount and a CLI on one pool are the expected pair, so the wait is generous:
/// the alternative is a `pool status` that fails because a write happened to be
/// in flight.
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
    /// [`FederationError::InvalidKey`] naming the value.
    pub fn validate(&self) -> Result<()> {
        validate_key("pool name", &self.name)?;
        if self.name.chars().count() > MAX_POOL_NAME_CHARS {
            return Err(FederationError::InvalidKey {
                field: "pool name",
                value: super::model::shown(&self.name),
                reason: "it is longer than 64 characters",
            });
        }
        Ok(())
    }
}

/// The pool's authoritative catalog: one file per pool, shared by every mount of
/// that pool.
#[derive(Debug)]
pub struct PoolCatalog {
    conn: Connection,
    path: Option<PathBuf>,
    schema_version: u32,
    epoch: String,
}

impl PoolCatalog {
    /// Open (creating if needed) the catalog at `path` and bring its schema up to
    /// date.
    ///
    /// `now_ms` stamps a freshly created `pool_state` row; an existing catalog
    /// keeps the timestamps it already has.
    ///
    /// # Errors
    ///
    /// [`FederationError::SchemaTooNew`] for a file from a newer build,
    /// [`FederationError::SchemaTooOld`] for an existing file that holds no pool
    /// catalog, [`FederationError::PoolNameMismatch`] for another pool's file,
    /// [`FederationError::FormatTooNew`] for a newer format stamp, and sqlite
    /// failures (a missing parent directory is one of them — the caller owns the
    /// directory layout).
    pub fn open(path: &Path, meta: PoolMeta, now_ms: u64) -> Result<Self> {
        meta.validate()?;
        // the distinction that matters: did *we* create this file? a fresh path
        // migrates, an existing one without a schema is somebody else's file.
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
        catalog.migrate(version)?;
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
        catalog.migrate(version)?;
        catalog.epoch = stamp_pool_state(catalog.conn(), &meta, now_ms)?;
        Ok(catalog)
    }

    /// The file this catalog lives in, if it is file-backed.
    #[must_use]
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// `PRAGMA user_version` the file is at. Always
    /// [`super::schema::SCHEMA_VERSION`] after a successful open.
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

    /// The highest committed journal seq — the snapshot watermark.
    ///
    /// # Errors
    ///
    /// sqlite failures, or [`FederationError::CorruptRow`] for a sign error.
    pub fn seq(&self) -> Result<u64> {
        Ok(self.pool_state()?.seq)
    }

    /// The one row of `pool_state`, read fresh (a commit elsewhere in this
    /// process moves `seq`).
    ///
    /// # Errors
    ///
    /// sqlite failures, or [`FederationError::CorruptRow`] for an unusable row.
    pub fn pool_state(&self) -> Result<PoolStateRow> {
        let mut statement = self.conn.prepare("SELECT * FROM pool_state WHERE id = 1")?;
        let mut rows = statement.query([])?;
        match rows.next()? {
            Some(row) => PoolStateRow::from_row(row),
            // a catalog without its identity row was written by hand or by a
            // half-migrated build; there is nothing to guess at
            None => Err(FederationError::CorruptRow {
                table: "pool_state",
                id: "1".to_owned(),
                reason: "the row is missing".to_owned(),
            }),
        }
    }

    /// Bump the membership epoch and return the new value.
    ///
    /// Called when the member set changes (add, drain, detach) or when the
    /// placement policy changes — not on any ordinary write. A placement decision
    /// carries the epoch it was taken in, so a member detached after that decision
    /// cannot receive the object. This is *not* the uuid [`PoolCatalog::epoch`]:
    /// that names the catalog and never moves.
    ///
    /// # Errors
    ///
    /// sqlite failures, [`FederationError::TimestampOutOfRange`] for a `now_ms`
    /// that does not fit sqlite's integer, or [`FederationError::CorruptRow`] if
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
        let epoch = u64::try_from(stored).map_err(|_| FederationError::CorruptRow {
            table: "pool_state",
            id: "1".to_owned(),
            reason: format!("membership_epoch does not fit u64: {stored}"),
        })?;
        // both statements are one unit: the counter and its timestamp move together
        tx.commit()?;
        Ok(epoch)
    }

    /// The connection, for the sibling modules that own the mutations.
    pub(crate) fn conn(&self) -> &Connection {
        &self.conn
    }

    /// The connection, mutable, so a sibling can open a transaction on it.
    pub(crate) fn conn_mut(&mut self) -> &mut Connection {
        &mut self.conn
    }

    /// Run one read against the connection.
    ///
    /// The catalog owns a single connection and hands it out read-only through
    /// this door: the sibling modules take a `&Connection`, and a caller outside
    /// this crate (the store) has no other way to reach them. A write needs a
    /// transaction and therefore [`Self::write`] -- there is deliberately no way
    /// to run a mutating statement through here, because a mutation outside a
    /// transaction is the shape that leaves the ledger and the locations
    /// disagreeing after a crash.
    ///
    /// # Errors
    ///
    /// whatever `f` answers; the connection itself hands out nothing new.
    pub fn read<T>(&self, f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        f(self.conn())
    }

    /// Open one transaction, run `f`, and commit it when `f` answers `Ok`.
    ///
    /// One call is one transaction: this is the whole write protocol for the
    /// pool, because every mutation in the sibling modules either commits a
    /// complete change (object, locations, ledger, reservations) or writes
    /// nothing at all. An `Err` from `f` rolls the transaction back -- dropping
    /// the `Transaction` is the rollback -- and the catalog is left exactly as it
    /// was.
    ///
    /// `E: From<rusqlite::Error>` so the caller keeps its own error type
    /// (`ObjectError`, `JournalError`, `FederationError`) instead of flattening
    /// every refusal into one.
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
    /// Same contract as [`Self::write`] with one difference that matters to a
    /// commit which *validates a version*: sqlite takes the write lock when the
    /// transaction opens, not at its first mutating statement.
    ///
    /// A `DEFERRED` transaction reads a snapshot and only then asks for the
    /// write lock. When another connection commits in that window the upgrade is
    /// refused by sqlite (`SQLITE_BUSY_SNAPSHOT`) — or, outside WAL, the whole
    /// transaction waits and can time out — and the version it validated was the
    /// one from *before* that writer. `IMMEDIATE` makes the read and the write
    /// one lock window, so "the object is still at revision N" is still true
    /// when the transaction commits: the other writer either finished before the
    /// check or waits behind it (the connection's own `busy_timeout`, 5 s).
    ///
    /// The cost is that the write lock is held from the first statement rather
    /// than from the first write; every caller of this door commits something, so
    /// it would take that lock anyway. Read-only work stays on
    /// [`Self::read`]/[`Self::write`].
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

    /// Bring the file from `from` up to [`SCHEMA_VERSION`], one transaction per
    /// step.
    ///
    /// `IMMEDIATE` rather than the default `DEFERRED`: a second process that raced
    /// us to the same fresh file fails its own migration cleanly instead of
    /// reading half of ours.
    fn migrate(&mut self, from: i64) -> Result<()> {
        let mut version = from;
        while version < i64::from(SCHEMA_VERSION) {
            let sql = migration_step(version)?;
            let tx = self
                .conn_mut()
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            tx.execute_batch(sql)?;
            tx.pragma_update(None, "user_version", version + 1)?;
            tx.commit()?;
            version += 1;
        }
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
        return Err(FederationError::SchemaTooNew {
            found: version,
            supported: SCHEMA_VERSION,
        });
    }
    if version < 0 {
        // negative user_version is hand-corrupted state, not a schema to walk
        // down from; indexing the migration table with a wrapped cast is worse
        // than refusing
        return Err(FederationError::CorruptRow {
            table: "pool_state",
            id: "user_version".to_owned(),
            reason: format!("negative schema version {version}"),
        });
    }
    if existed && version == 0 {
        return Err(FederationError::SchemaTooOld {
            found: version,
            supported: SCHEMA_VERSION,
        });
    }
    Ok(())
}

/// The pragmas every connection needs.
///
/// `journal_mode` and `synchronous` are per-connection settings, so they are set
/// on every open, not once in the migration: a CLI that opened the file with
/// sqlite's defaults would run with a rollback journal and a weaker fsync than
/// the mount it is reading for.
fn apply_pragmas(conn: &Connection) -> Result<()> {
    conn.busy_timeout(BUSY_TIMEOUT)?;
    // foreign_keys is per-connection and off by default; without it a location
    // row would not have to name a member, and the "one copy per member" story
    // would be decoration
    conn.execute_batch("PRAGMA foreign_keys = ON;")?;
    conn.pragma_update(None, "synchronous", "FULL")?;
    // returns the resulting mode; an in-memory database answers "memory" and
    // cannot do WAL, which is fine — it survives nothing anyway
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
                return Err(FederationError::PoolNameMismatch {
                    stored: stored_name,
                    requested: meta.name.clone(),
                });
            }
            if format_version < 0 {
                return Err(FederationError::CorruptRow {
                    table: "pool_state",
                    id: "1".to_owned(),
                    reason: format!("negative format_version {format_version}"),
                });
            }
            let found = u32::try_from(format_version).map_err(|_| FederationError::CorruptRow {
                table: "pool_state",
                id: "1".to_owned(),
                reason: format!("format_version does not fit u32: {format_version}"),
            })?;
            if found > meta.format_version {
                return Err(FederationError::FormatTooNew {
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
    i64::try_from(ms).map_err(|_| FederationError::TimestampOutOfRange { value: ms })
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
        // 2 = FULL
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
    }

    #[test]
    fn every_table_of_the_schema_exists() {
        let (_dir, catalog) = fresh("db-tables");
        let mut names: Vec<String> = catalog
            .conn()
            .prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        names.retain(|name| !name.starts_with("sqlite_"));
        assert_eq!(
            names,
            vec![
                "capacity",
                "chunk_files",
                "chunk_gc_candidates",
                "chunk_generations",
                "chunk_pieces",
                "chunk_refs",
                "chunk_snapshot_refs",
                "chunk_snapshots",
                "chunk_transactions",
                "chunk_txn_chunks",
                "chunk_upload_chunks",
                "chunk_upload_parts",
                "chunk_uploads",
                "chunks",
                "counters_daily",
                "journal",
                "locations",
                "members",
                "multipart",
                "objects",
                "piece_journal",
                "placement_counters",
                "pool_state",
                "reservations",
            ]
        );
    }

    #[test]
    fn the_indexes_of_the_schema_exist() {
        let (_dir, catalog) = fresh("db-indexes");
        let mut names: Vec<String> = catalog
            .conn()
            .prepare("SELECT name FROM sqlite_master WHERE type = 'index' AND name NOT LIKE 'sqlite_%' ORDER BY name")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        names.retain(|name| !name.starts_with("sqlite_"));
        assert_eq!(
            names,
            vec![
                "chunk_files_state",
                "chunk_gc_due",
                "chunk_pieces_member",
                "chunk_pieces_physical",
                "chunk_pieces_primary_unique",
                "chunk_pieces_shard_unique",
                "chunk_refs_chunk",
                "chunk_txn_chunks_chunk",
                "chunk_txn_file",
                "chunk_txn_one_active",
                "chunk_txn_open",
                "chunk_uploads_key",
                "chunk_uploads_open",
                "journal_object",
                "journal_open",
                "locations_member",
                "locations_physical",
                "objects_recent_del",
                "piece_journal_chunk",
                "piece_journal_open",
                "reservations_chunk",
                "reservations_key",
                "reservations_member",
            ]
        );
    }

    #[test]
    fn migrating_twice_changes_nothing() {
        let (_dir, mut catalog) = fresh("db-migrate-idempotent");
        catalog.migrate(i64::from(SCHEMA_VERSION)).unwrap();
        assert_eq!(
            catalog
                .conn()
                .query_row("PRAGMA user_version", [], |row| row.get::<_, i64>(0))
                .unwrap(),
            i64::from(SCHEMA_VERSION)
        );
        let rows: i64 = catalog
            .conn()
            .query_row("SELECT COUNT(*) FROM pool_state", [], |row| row.get(0))
            .unwrap();
        assert_eq!(rows, 1);
    }

    /// A catalog written by a v1 build must open: the v2 step is additive, and a day
    /// the older build already rolled up keeps its traffic and gains zeros for the
    /// two figures it had nowhere to put.
    #[test]
    fn a_v1_file_migrates_and_keeps_its_daily_counters() {
        let dir = s3drive_testkit::TestDir::new("db-v1-migrate");
        let path = dir.join("catalog.db");
        {
            // exactly what a v1 build left on disk: v1's DDL, its user_version, and a
            // day of counters it did write
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch(super::super::schema::MIGRATION_V1)
                .unwrap();
            conn.pragma_update(None, "user_version", 1).unwrap();
            conn.execute(
                "INSERT INTO pool_state(id, name, epoch, seq, format_version, created_at_ms,
                     updated_at_ms)
                 VALUES (1, 'test-pool', 'b1d4c1a2-0000-4000-8000-000000000000', 0, 1, 10, 10)",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO counters_daily(day, member_id, puts, gets, deletes, bytes_written,
                     bytes_read, physical_sampled)
                 VALUES ('2026-12-24', 'aws', 3, 5, 1, 300, 500, 4096)",
                [],
            )
            .unwrap();
        }

        let mut catalog = PoolCatalog::open(&path, PoolMeta::new("test-pool"), 1_000).unwrap();
        assert_eq!(catalog.schema_version(), 3);
        assert!(
            catalog.migrate(i64::from(SCHEMA_VERSION)).is_ok(),
            "the runner at the current version is a no-op, not a second ALTER"
        );

        let row: (String, String, i64, i64, i64, i64, i64) = catalog
            .conn()
            .query_row(
                "SELECT day, member_id, puts, physical_sampled, logical_bytes, objects,
                        bytes_read
                   FROM counters_daily",
                [],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                        row.get(6)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(row.0, "2026-12-24");
        assert_eq!(row.1, "aws");
        assert_eq!(row.2, 3, "the traffic the v1 build wrote survived");
        assert_eq!(row.3, 4_096, "and so did its physical sample");
        assert_eq!(row.4, 0, "a v1 row never stated a logical figure");
        assert_eq!(row.5, 0, "nor an object count");
        assert_eq!(row.6, 500);

        // and the file is a v2 file from here on: reopening it migrates nothing
        drop(catalog);
        let again = PoolCatalog::open(&path, PoolMeta::new("test-pool"), 1_000).unwrap();
        assert_eq!(again.schema_version(), 3);
        let kept: i64 = again
            .conn()
            .query_row("SELECT COUNT(*) FROM counters_daily", [], |row| row.get(0))
            .unwrap();
        assert_eq!(kept, 1, "the row the v1 build wrote is still there");
    }

    #[test]
    fn a_newer_local_schema_version_is_refused_by_name() {
        let (_dir, catalog) = fresh("db-schema-new");
        let error = refuse_schema(i64::from(SCHEMA_VERSION) + 1, true).unwrap_err();
        match error {
            FederationError::SchemaTooNew { found, supported } => {
                assert_eq!(found, i64::from(SCHEMA_VERSION) + 1);
                assert_eq!(supported, SCHEMA_VERSION);
            }
            other => panic!("expected SchemaTooNew, got {other}"),
        }
        // and the live catalog is untouched
        assert_eq!(catalog.schema_version(), SCHEMA_VERSION);
    }

    #[test]
    fn an_existing_file_without_a_schema_is_refused() {
        let error = refuse_schema(0, true).unwrap_err();
        assert!(matches!(
            error,
            FederationError::SchemaTooOld { found: 0, .. }
        ));
        // a file we are about to create walks past
        assert!(refuse_schema(0, false).is_ok());
        assert!(refuse_schema(1, true).is_ok());
    }

    #[test]
    fn a_negative_schema_version_is_a_corrupt_row() {
        let error = refuse_schema(-1, true).unwrap_err();
        assert!(matches!(error, FederationError::CorruptRow { .. }));
    }

    /// The two doors the store uses: a read sees committed state, and a write is
    /// one transaction that either lands completely or not at all.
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
                Ok::<_, FederationError>(())
            })
            .unwrap();
        assert_eq!(
            catalog.read(catalog_seq).unwrap(),
            seq_before + 1,
            "a committed transaction is visible through the read door"
        );

        let refused = catalog.write(|tx| {
            tx.execute("UPDATE pool_state SET seq = seq + 10 WHERE id = 1", [])?;
            Err::<(), _>(FederationError::CorruptRow {
                table: "pool_state",
                id: "1".to_owned(),
                reason: "the test said no".to_owned(),
            })
        });
        assert!(refused.is_err());
        assert_eq!(
            catalog.read(catalog_seq).unwrap(),
            seq_before + 1,
            "a refused transaction leaves no half-written state behind"
        );
    }

    fn catalog_seq(conn: &Connection) -> Result<u64> {
        let stored: i64 = conn.query_row("SELECT seq FROM pool_state WHERE id = 1", [], |row| {
            row.get(0)
        })?;
        Ok(u64::try_from(stored).unwrap_or(0))
    }

    /// A second connection on the same file, with a short patience: the test wants
    /// "is the lock there" as an answer, not a five-second wait.
    fn second_connection(path: &Path) -> PoolCatalog {
        let catalog = PoolCatalog::open(path, PoolMeta::new("test-pool"), 1_000).unwrap();
        catalog
            .conn()
            .busy_timeout(Duration::from_millis(25))
            .unwrap();
        catalog
    }

    /// One bump of `pool_state.seq`, the smallest write this file has.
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

    /// The property the `IMMEDIATE` door exists for: a version read inside the
    /// window is still the version the window writes, because no other connection
    /// can commit in between. A second connection is asked, inside the open
    /// transaction, to bump the same row, and its refusal is the answer.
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
                assert_eq!(seen, 0, "nothing moved between the check and the write");
                Ok::<_, FederationError>((seen, written))
            })
            .unwrap();
        assert_eq!(validated, (0, 1), "the check and the write see one state");

        // and the lock is gone once the transaction committed: the rival's write is
        // the next one, on top of ours
        let after = rival.write(bump).unwrap();
        assert_eq!(after, 2, "the second writer's bump follows, never overlaps");
        assert_eq!(writer.read(catalog_seq).unwrap(), 2);
    }

    /// The same interleaving through the `DEFERRED` door: the other connection
    /// commits inside the window, so the version the transaction read is already
    /// stale by the time it writes. Kept as the witness for why the move's commit
    /// asked for its own door rather than `write`: the commit validates the revision it
    /// read, so it takes the write lock before it reads.
    #[test]
    #[ignore = "witness: shows the race the IMMEDIATE door closes"]
    fn a_deferred_door_lets_a_second_writer_commit_inside_its_window() {
        let dir = s3drive_testkit::TestDir::new("db-deferred-witness");
        let path = dir.join("catalog.db");
        let mut writer = PoolCatalog::open(&path, PoolMeta::new("test-pool"), 1_000).unwrap();
        let mut rival = second_connection(&path);

        let answer = writer.write(|tx| {
            let seen = seq_of(tx)?;
            assert_eq!(seen, 0);
            let intrusion = rival.write(bump);
            assert!(
                intrusion.is_ok(),
                "the deferred door was supposed to let this through: {intrusion:?}"
            );
            bump(tx)?;
            Ok::<_, FederationError>(seen)
        });

        // either sqlite refuses the stale upgrade (BUSY_SNAPSHOT) or the write
        // lands over a state the transaction never saw; both mean "the check did
        // not cover the write", which is the whole point
        let end = writer.read(catalog_seq).unwrap();
        match answer {
            Err(error) => {
                assert!(
                    error.to_string().contains("locked") || error.to_string().contains("busy"),
                    "a refused stale upgrade is an sqlite lock answer, got {error}"
                );
                assert_eq!(
                    end, 1,
                    "the rival's commit is in the file and the stale write was refused"
                );
            }
            Ok(seen) => {
                assert_eq!(seen, 0, "the version this transaction validated");
                assert_eq!(
                    end, 2,
                    "the deferred write landed on top of a state it never read"
                );
            }
        }
    }

    /// One live object at revision 1, on a member the catalog knows: the state every
    /// "validates a revision" commit needs in order to be interesting.
    fn one_object(catalog: &mut PoolCatalog) {
        use s3drive_core::WriteCondition;
        use s3drive_pool::{Endpoint, HostPolicy, MemberId, MemberSet, MemberSpec, ProviderKind};

        use super::super::objects::{CommittedLocation, CommittedPut, commit_put};
        use super::super::{LocationRole, ObjectOrigin};

        let endpoint = Endpoint::parse_strict("https://aws.example").unwrap();
        let mut builder = MemberSpec::builder(
            MemberId::new("aws").unwrap(),
            ProviderKind::S3,
            endpoint,
            HostPolicy::strict(),
            "eu-west-1",
            "pool-aws",
        );
        builder.spec_mut().prefix = "data/aws/".to_owned();
        builder.spec_mut().capacity_limit = Some(1_000_000);
        let members = MemberSet::new([builder.build().unwrap()]).unwrap();
        catalog.sync_members(&members, 1_000).unwrap();

        let mut put = CommittedPut::new("docs/a.txt", 8, ObjectOrigin::Created, 1_000);
        put.condition = WriteCondition::CreateNew;
        put.locations = vec![CommittedLocation::new(
            "aws",
            "data/aws/docs/a.txt",
            LocationRole::Primary,
        )];
        let outcome = catalog.write(|tx| commit_put(tx, put.clone())).unwrap();
        assert_eq!(outcome.version, 1, "the revision the delete validates");
    }

    /// The delete and multipart-complete commits validate a pool revision and then
    /// write, so the store runs them on the `IMMEDIATE` door. Same two connections as
    /// the witnesses above, with the real commit: inside the window a rival cannot
    /// move the revision, and the tombstone still honours the revision it read.
    #[test]
    fn a_delete_that_validates_a_revision_cannot_be_overtaken() {
        use s3drive_core::{Etag, WriteCondition};

        use super::super::objects::{commit_delete, object_get};

        let dir = s3drive_testkit::TestDir::new("db-delete-immediate");
        let path = dir.join("catalog.db");
        let mut writer = PoolCatalog::open(&path, PoolMeta::new("test-pool"), 1_000).unwrap();
        one_object(&mut writer);
        let mut rival = second_connection(&path);

        let expectation = WriteCondition::MatchEtag(Etag::new("\"p1\"").unwrap());
        let outcome = writer
            .write_immediate(|tx| {
                let intrusion = rival.write(bump);
                assert!(
                    intrusion.is_err(),
                    "a second writer committed inside an IMMEDIATE window: {intrusion:?}"
                );
                commit_delete(tx, "docs/a.txt", &expectation, 2_000)
            })
            .unwrap();
        assert!(
            outcome.tombstoned,
            "the revision the delete validated was still the file's"
        );
        let row = object_get(writer.conn(), "docs/a.txt").unwrap().unwrap();
        assert!(row.is_deleted(), "the tombstone is in the file: {row:?}");
        assert_eq!(row.version, 1, "a delete does not move the revision");
    }

    /// The same commit on the deferred door: the rival moves the revision inside the
    /// window, so the revision the delete validated is stale by the time it writes.
    /// Kept as the witness for why the store writes this commit on the other door.
    #[test]
    #[ignore = "witness: shows the race the IMMEDIATE door closes for the delete commit"]
    fn a_deferred_delete_commit_lets_a_rival_move_the_revision() {
        use s3drive_core::{Etag, WriteCondition};

        use super::super::objects::{self, commit_delete, commit_put};
        use super::super::{LocationRole, ObjectOrigin};

        let dir = s3drive_testkit::TestDir::new("db-delete-deferred-witness");
        let path = dir.join("catalog.db");
        let mut writer = PoolCatalog::open(&path, PoolMeta::new("test-pool"), 1_000).unwrap();
        one_object(&mut writer);
        let mut rival = second_connection(&path);

        let expectation = WriteCondition::MatchEtag(Etag::new("\"p1\"").unwrap());
        let answer = writer.write(|tx| {
            // the read `commit_delete` starts with; it is also what fixes the snapshot
            // the write later asks to upgrade
            let before = objects::object_get(tx, "docs/a.txt")?.map(|row| row.version);
            // the rival commits revision 2 inside the window
            let intrusion = rival.write(|tx| {
                let mut put =
                    objects::CommittedPut::new("docs/a.txt", 9, ObjectOrigin::Created, 1_500);
                put.condition = WriteCondition::MatchEtag(Etag::new("\"p1\"").unwrap());
                put.locations = vec![objects::CommittedLocation::new(
                    "aws",
                    "data/aws/docs/a.txt",
                    LocationRole::Primary,
                )];
                commit_put(tx, put)
            });
            assert!(
                intrusion.is_ok(),
                "the deferred door was supposed to let this through: {intrusion:?}"
            );
            let outcome = commit_delete(tx, "docs/a.txt", &expectation, 2_000)?;
            Ok::<_, objects::ObjectError>((before, outcome))
        });

        // either sqlite refuses the stale upgrade (BUSY_SNAPSHOT) or the tombstone
        // lands over a revision this transaction never read; both mean the check did
        // not cover the write
        match answer {
            Err(error) => assert!(
                error.to_string().contains("locked") || error.to_string().contains("busy"),
                "a refused stale upgrade is an sqlite lock answer, got {error}"
            ),
            Ok((seen, outcome)) => {
                assert_eq!(seen, Some(1), "the revision this commit validated");
                assert!(
                    outcome.tombstoned,
                    "the tombstone landed over a state nobody read"
                );
            }
        }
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
        // the catalog's uuid identity is a different thing and does not move
        assert_eq!(state.epoch, catalog.epoch());
    }

    #[test]
    fn a_membership_epoch_timestamp_that_does_not_fit_is_refused() {
        let (_dir, mut catalog) = fresh("db-membership-range");
        assert!(catalog.bump_membership_epoch(u64::MAX).is_err());
        // and the counter did not move
        assert_eq!(catalog.pool_state().unwrap().membership_epoch, 1);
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
        // the created_at of the first open is kept, not re-stamped
        assert_eq!(reopened.pool_state().unwrap().created_at_ms, 10);
    }
}
