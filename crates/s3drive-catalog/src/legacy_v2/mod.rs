//! Read-only reader of a v2 whole-object pool catalog, for `pool migrate`.
//!
//! A 0.1.0 build left `catalog.db` at schema v2: `pool_state`, `members`,
//! `objects`, `locations`, `capacity`, `counters_daily`, `placement_counters`
//! (plus the whole-object journal/multipart/reservations tables nobody reads
//! here). The migration engine needs to walk those rows without changing a
//! single byte of the file before the final rename, so this module opens the
//! database read-only, checks `user_version == 2` first and refuses anything
//! else with a typed error.
//!
//! Nothing here writes. Every row is validated on the way out: a hand-edited
//! catalog, a negative size, an unknown state string or a missing `pool_state`
//! row is a [`LegacyError::CorruptRow`] naming the table and the id, never a
//! silent default and never a panic.
//!
//! The connection is an immutable sqlite URI (`SQLITE_OPEN_READ_ONLY` +
//! `immutable=1`), so no `-wal`/`-shm` sidecar is created and the file is not
//! touched. A crashed mount can leave committed frames in a non-empty
//! `catalog.db-wal`; an immutable connection would silently skip them, so in
//! that one case the file and its WAL are copied to a private temp directory
//! and the copy is opened instead (the original directory is still untouched).
//!
//! The v1 DDL stayed frozen in the old schema module only until the cutover;
//! after it this module is the one place that still knows what a v2 catalog
//! looks like. The row shapes are our own (not `federation::model`): the
//! `federation` module is scheduled for deletion, this reader is not.

mod counters;
mod rows;

pub use counters::{LegacyCapacity, LegacyDailyCounter, LegacyPlacementCounter};
pub use rows::{
    LegacyLocation, LegacyLocationRole, LegacyLocationState, LegacyMember, LegacyMemberMode,
    LegacyObject, LegacyObjectState, LegacyOrigin, LegacyState,
};

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, OpenFlags, Row};

/// The `PRAGMA user_version` a migratable whole-object catalog carries.
pub const LEGACY_SCHEMA_VERSION: i64 = 2;

/// The `pool_state.format_version` a v2 catalog was written at.
pub const LEGACY_FORMAT_VERSION: u32 = 1;

/// How long a locked database is retried before `SQLITE_BUSY` surfaces.
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// Everything that can go wrong reading a v2 pool catalog.
#[derive(Debug, thiserror::Error)]
pub enum LegacyError {
    /// The file is schema v1 (the 0.1.0 layout before the two counter columns):
    /// there is no v2 reader for it and the operator has to produce a v2 file
    /// with the old build first.
    #[error(
        "the pool catalog is schema v1 (0.1.0); create a v2 backup with the 0.1.0 build \
         first, then migrate"
    )]
    LegacyV1,
    /// The file is some other schema version (a fresh v3 catalog, a foreign
    /// sqlite file, a future build).
    #[error(
        "the file is not a v2 pool catalog: PRAGMA user_version is {found}, expected {expected}"
    )]
    UnsupportedSchema {
        /// Version found in the file.
        found: i64,
        /// Version this reader requires.
        expected: i64,
    },
    /// The sqlite connection complained (missing file, I/O, a value in the
    /// wrong column type).
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    /// A row this build cannot interpret: hand-edited file, a partial write,
    /// another tool's database.
    #[error("corrupt row in {table} (id {id:?}): {reason}")]
    CorruptRow {
        /// Table the bad row came from.
        table: &'static str,
        /// Row id or key, escaped for a log line.
        id: String,
        /// What was wrong with it.
        reason: String,
    },
}

/// Escape and shorten a value so it is safe in an error line.
fn shown(value: &str) -> String {
    const LIMIT: usize = 60;
    let mut out = String::with_capacity(value.len() + 2);
    for (index, c) in value.chars().enumerate() {
        if index == LIMIT {
            out.push('…');
            break;
        }
        if c.is_control() {
            out.extend(c.escape_debug());
        } else {
            out.push(c);
        }
    }
    out
}

/// A typed row refusal naming the table and the row.
pub(super) fn corrupt(
    table: &'static str,
    id: impl AsRef<str>,
    reason: impl Into<String>,
) -> LegacyError {
    LegacyError::CorruptRow {
        table,
        id: shown(id.as_ref()),
        reason: reason.into(),
    }
}

/// One column read: a wrong sqlite type becomes a `CorruptRow`, not a raw
/// sqlite error, so every refusal names the table and the row.
pub(super) fn cell<T: rusqlite::types::FromSql>(
    row: &Row<'_>,
    column: &str,
    table: &'static str,
    id: &str,
) -> Result<T, LegacyError> {
    row.get(column)
        .map_err(|error| corrupt(table, id, format!("column {column}: {error}")))
}

pub(super) fn u64_of(
    value: i64,
    table: &'static str,
    id: &str,
    column: &str,
) -> Result<u64, LegacyError> {
    u64::try_from(value).map_err(|_| corrupt(table, id, format!("{column} {value} is negative")))
}

pub(super) fn opt_u64_of(
    value: Option<i64>,
    table: &'static str,
    id: &str,
    column: &str,
) -> Result<Option<u64>, LegacyError> {
    value
        .map(|value| u64_of(value, table, id, column))
        .transpose()
}

pub(super) fn u32_of(
    value: i64,
    table: &'static str,
    id: &str,
    column: &str,
) -> Result<u32, LegacyError> {
    u32::try_from(value)
        .map_err(|_| corrupt(table, id, format!("{column} {value} is out of range")))
}

pub(super) fn u8_of(
    value: i64,
    table: &'static str,
    id: &str,
    column: &str,
) -> Result<u8, LegacyError> {
    u8::try_from(value).map_err(|_| corrupt(table, id, format!("{column} {value} is out of range")))
}

/// A read-only handle on a v2 pool catalog.
#[derive(Debug)]
pub struct LegacyCatalog {
    conn: Connection,
    /// Private copy directory to remove when the reader goes away.
    temp: Option<PathBuf>,
}

impl Drop for LegacyCatalog {
    fn drop(&mut self) {
        if let Some(dir) = self.temp.take() {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

/// `catalog.db` + `-wal` / `-shm` next to it.
fn sidecar(path: &Path, suffix: &str) -> PathBuf {
    let mut raw = path.as_os_str().to_os_string();
    raw.push(suffix);
    PathBuf::from(raw)
}

/// Build a `file:` URI that sqlite opens without locks, WAL or sidecar files.
fn immutable_uri(path: &Path) -> String {
    let raw = path.to_string_lossy();
    let mut out = String::with_capacity(raw.len() + 24);
    out.push_str("file:");
    if !raw.starts_with('/') {
        out.push_str("///");
    }
    for byte in raw.bytes() {
        match byte {
            b'\\' => out.push('/'),
            b'%' | b'?' | b'#' | b' ' => {
                out.push('%');
                out.push_str(&format!("{byte:02X}"));
            }
            _ => out.push(byte as char),
        }
    }
    out.push_str("?immutable=1");
    out
}

/// Copy the database and a non-empty WAL into a private temp directory; `None`
/// when there is no WAL worth reading.
fn copy_nonempty_wal(path: &Path) -> Option<PathBuf> {
    let wal = sidecar(path, "-wal");
    let len = std::fs::metadata(&wal).ok()?.len();
    if len == 0 {
        return None;
    }
    // unique enough: pid + clock + a counter; the directory is ours alone
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|since| since.as_nanos())
        .unwrap_or(0);
    let dir = std::env::temp_dir().join(format!(
        "s3drive-legacy-v2-{}-{nanos}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).ok()?;
    let db_copy = dir.join("catalog.db");
    if std::fs::copy(path, &db_copy).is_err() {
        let _ = std::fs::remove_dir_all(&dir);
        return None;
    }
    if std::fs::copy(&wal, sidecar(&db_copy, "-wal")).is_err() {
        let _ = std::fs::remove_dir_all(&dir);
        return None;
    }
    Some(dir)
}

impl LegacyCatalog {
    /// Open a v2 catalog read-only.
    ///
    /// Refuses schema v1 with [`LegacyError::LegacyV1`] and anything else that
    /// is not `user_version == 2` with [`LegacyError::UnsupportedSchema`]
    /// before a single table is touched. The file is opened immutable
    /// (`SQLITE_OPEN_READ_ONLY` + `where immutable=1`), so sqlite creates no
    /// `-wal`/`-shm` sidecars and writes nothing; when a non-empty `-wal`
    /// exists the pair is read from a temp copy so the committed frames in it
    /// are not lost.
    ///
    /// # Errors
    ///
    /// As above, plus [`LegacyError::Sqlite`] when the file cannot be opened
    /// or `PRAGMA user_version` cannot be read.
    pub fn open(path: &Path) -> Result<Self, LegacyError> {
        let (conn, temp) = match copy_nonempty_wal(path) {
            Some(dir) => {
                let conn = Connection::open(dir.join("catalog.db"))?;
                (conn, Some(dir))
            }
            None => {
                let flags = OpenFlags::SQLITE_OPEN_READ_ONLY
                    | OpenFlags::SQLITE_OPEN_NO_MUTEX
                    | OpenFlags::SQLITE_OPEN_URI;
                let conn = Connection::open_with_flags(immutable_uri(path), flags)?;
                (conn, None)
            }
        };
        let catalog = Self { conn, temp };
        catalog.conn.busy_timeout(BUSY_TIMEOUT)?;
        catalog.conn.execute_batch("PRAGMA query_only = ON;")?;
        let version: i64 = catalog
            .conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))?;
        if version == 1 {
            return Err(LegacyError::LegacyV1);
        }
        if version != LEGACY_SCHEMA_VERSION {
            return Err(LegacyError::UnsupportedSchema {
                found: version,
                expected: LEGACY_SCHEMA_VERSION,
            });
        }
        Ok(catalog)
    }

    fn collect<T>(
        &self,
        sql: &str,
        params: impl rusqlite::Params,
        mut map: impl FnMut(&Row<'_>) -> Result<T, LegacyError>,
    ) -> Result<Vec<T>, LegacyError> {
        let mut statement = self.conn.prepare(sql)?;
        let mut rows = statement.query(params)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push(map(row)?);
        }
        Ok(out)
    }

    /// The one `pool_state` row.
    ///
    /// # Errors
    ///
    /// [`LegacyError::CorruptRow`] for a missing row or an unusable value, and
    /// sqlite failures.
    pub fn state(&self) -> Result<LegacyState, LegacyError> {
        let mut statement = self.conn.prepare(
            "SELECT name, epoch, seq, format_version, membership_epoch, created_at_ms, \
                    updated_at_ms
               FROM pool_state WHERE id = 1",
        )?;
        let mut rows = statement.query([])?;
        match rows.next()? {
            Some(row) => LegacyState::from_row(row),
            None => Err(corrupt("pool_state", "1", "the row is missing")),
        }
    }

    /// Every row of `members`, in id order.
    ///
    /// # Errors
    ///
    /// [`LegacyError::CorruptRow`] for a bad id, prefix or mode, and sqlite
    /// failures.
    pub fn members(&self) -> Result<Vec<LegacyMember>, LegacyError> {
        self.collect(
            "SELECT id, provider, endpoint, region, bucket, prefix, mode, weight, \
                    capacity_limit, failure_domain, health, lifecycle, health_at_ms, \
                    added_at_ms, detached_at_ms
               FROM members ORDER BY id ASC",
            [],
            LegacyMember::from_row,
        )
    }

    /// Every live object row, in key order. Tombstones are not returned: the
    /// migration only rewrites what the fs layer could still read.
    ///
    /// # Errors
    ///
    /// [`LegacyError::CorruptRow`] for an unusable key, state, origin or
    /// value, and sqlite failures.
    pub fn live_objects(&self) -> Result<Vec<LegacyObject>, LegacyError> {
        self.collect(
            "SELECT key, size, version, checksum, content_type, created_at_ms, modified_at_ms, \
                    state, deleted_at_ms, copies_expected, origin
               FROM objects WHERE state = 'live' ORDER BY key ASC",
            [],
            LegacyObject::from_row,
        )
    }

    /// Every copy of one object, in member id order.
    ///
    /// # Errors
    ///
    /// [`LegacyError::CorruptRow`] for an unusable key, member id, role or
    /// state, and sqlite failures.
    pub fn locations_of(&self, object_key: &str) -> Result<Vec<LegacyLocation>, LegacyError> {
        self.collect(
            "SELECT object_key, member_id, physical_key, key_digest, endpoint_fingerprint, \
                    member_etag, member_size, role, state, verified_at_ms, written_at_ms
               FROM locations WHERE object_key = ?1 ORDER BY member_id ASC",
            [object_key],
            LegacyLocation::from_row,
        )
    }

    /// Every row of `capacity`, in member id order.
    ///
    /// # Errors
    ///
    /// [`LegacyError::CorruptRow`] for a bad member id or a negative value,
    /// and sqlite failures.
    pub fn capacity(&self) -> Result<Vec<LegacyCapacity>, LegacyError> {
        self.collect(
            "SELECT member_id, reported_used, reported_at_ms, reported_source, indexed_used, \
                    reserve_floor
               FROM capacity ORDER BY member_id ASC",
            [],
            LegacyCapacity::from_row,
        )
    }

    /// Every row of `placement_counters`, in member id order.
    ///
    /// # Errors
    ///
    /// [`LegacyError::CorruptRow`] for a bad member id or a negative value,
    /// and sqlite failures.
    pub fn placement_counters(&self) -> Result<Vec<LegacyPlacementCounter>, LegacyError> {
        self.collect(
            "SELECT member_id, objects, last_placed_ms FROM placement_counters \
               ORDER BY member_id ASC",
            [],
            LegacyPlacementCounter::from_row,
        )
    }

    /// Every row of `counters_daily`, in day then member order.
    ///
    /// # Errors
    ///
    /// [`LegacyError::CorruptRow`] for a bad day, member id or negative value,
    /// and sqlite failures.
    pub fn counters_daily(&self) -> Result<Vec<LegacyDailyCounter>, LegacyError> {
        self.collect(
            "SELECT day, member_id, puts, gets, deletes, bytes_written, bytes_read, \
                    physical_sampled, logical_bytes, objects
               FROM counters_daily ORDER BY day ASC, member_id ASC",
            [],
            LegacyDailyCounter::from_row,
        )
    }
}
