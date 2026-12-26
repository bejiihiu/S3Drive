//! Reading the pool catalog with no mount behind it.
//!
//! `pool status`, `members`, `capacity` and `analytics` all answer "what does the
//! pool hold right now", and a mount does not have to be running to ask: the
//! catalog is a SQLite file under the data directory, and WAL is what lets a
//! short-lived CLI read it while the writer works.
//!
//! This module opens it with a plain connection on purpose. The crate's
//! `PoolCatalog` handle creates and migrates a file, which a report must never
//! do -- a `pool status` on a machine that has never mounted the pool prints what
//! the document says and "no catalog yet", and leaves the disk alone. Everything
//! read here goes through the catalog's own row mappers, so a schema change
//! breaks this file's compile instead of silently shifting a column.
//!
//! One pass over the live objects is what under-replication needs: the number
//! `pool status` prints is exact, and a pool with a million objects makes the
//! command slow rather than wrong.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::Connection;
use s3drive_catalog::federation::model::{
    CapacityRow, JournalOp, JournalRow, JournalState, LocationRow, MemberRow, MultipartRow,
    ObjectRow, ReservationRow,
};
use s3drive_pool::{MemberHealth, MemberLifecycle};

use crate::error::CliError;

/// How long a locked database is waited for. The same grace the catalog's own
/// handle uses: a report that fails because a write was in flight would be a
/// report nobody can run on a working pool.
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// The catalog as one report needs it.
#[derive(Debug, Default)]
pub struct Facts {
    /// The member set the catalog records, in id order.
    pub members: Vec<MemberRow>,
    /// Per member, the ledger's own numbers, keyed by member id.
    pub capacities: BTreeMap<String, CapacityRow>,
    /// Per member, Σ `reservations.bytes`.
    pub reserved: BTreeMap<String, u64>,
    /// Per member, Σ `multipart.bytes_reserved`.
    pub uploads: BTreeMap<String, u64>,
    /// Journal rows that are not `committed` or `abandoned`.
    pub journal_open: u64,
    /// Journal rows in the file.
    pub journal_rows: u64,
    /// The object keys an unfinished journal row names: a placement, move or
    /// replicate is in flight for each, so a plan leaves them alone.
    #[allow(dead_code)]
    pub open_keys: BTreeSet<String>,
    /// The highest committed seq.
    pub seq: u64,
    /// Every live object with its copies, in key order.
    pub objects: Vec<(ObjectRow, Vec<LocationRow>)>,
}

impl Facts {
    /// How many copies a member holds, and how many bytes they account for.
    ///
    /// This is the number `pool member remove` refuses on: a member that still
    /// holds a location cannot leave, whatever its health says.
    pub fn held_by(&self, member: &str) -> (u64, u64) {
        let mut copies = 0u64;
        let mut bytes = 0u64;
        for (object, locations) in &self.objects {
            for location in locations.iter().filter(|row| row.member_id == member) {
                copies += 1;
                bytes = bytes.saturating_add(location.accounted_size(object.size));
            }
        }
        (copies, bytes)
    }

    /// How many live objects there are.
    pub fn live_objects(&self) -> u64 {
        u64::try_from(self.objects.len()).unwrap_or(u64::MAX)
    }

    /// The member row for this id, when the catalog has one.
    pub fn member(&self, id: &str) -> Option<&MemberRow> {
        self.members.iter().find(|row| row.id == id)
    }
}

/// An open, read-only-in-practice connection to one pool's catalog.
pub struct Catalog {
    conn: Connection,
    path: PathBuf,
}

impl Catalog {
    /// Open the catalog, or answer `None` when this machine has none yet.
    ///
    /// # Errors
    ///
    /// A database that exists and will not open (a truncated file, a locked one,
    /// another program's sqlite file at our path).
    pub fn open(path: &Path) -> Result<Option<Self>, CliError> {
        if !path.is_file() {
            return Ok(None);
        }
        let conn = Connection::open(path).map_err(|error| unreadable(path, &error))?;
        conn.busy_timeout(BUSY_TIMEOUT)
            .map_err(|error| unreadable(path, &error))?;
        Ok(Some(Self {
            conn,
            path: path.to_path_buf(),
        }))
    }

    /// The connection, for the crates that read it directly (`analytics`, the
    /// snapshot writer).
    #[allow(dead_code)]
    pub fn connection(&self) -> &Connection {
        &self.conn
    }

    /// Everything a report needs, in one pass per table.
    ///
    /// # Errors
    ///
    /// sqlite failures, and a row this build cannot read (the catalog's own
    /// refusal, with the table and the id it was about).
    pub fn facts(&self) -> Result<Facts, CliError> {
        let members = rows::<MemberRow>(
            &self.conn,
            "SELECT * FROM members ORDER BY id",
            MemberRow::from_row,
        )?;
        let capacities = rows::<CapacityRow>(
            &self.conn,
            "SELECT * FROM capacity ORDER BY member_id",
            CapacityRow::from_row,
        )?
        .into_iter()
        .map(|row| (row.member_id.clone(), row))
        .collect();
        let reserved = sums(
            &self.conn,
            "SELECT * FROM reservations",
            ReservationRow::from_row,
            |row| (row.member_id.clone(), row.bytes),
        )?;
        let upload_rows = rows::<MultipartRow>(
            &self.conn,
            "SELECT * FROM multipart ORDER BY upload_key",
            MultipartRow::from_row,
        )?;
        let mut uploads: BTreeMap<String, u64> = BTreeMap::new();
        for row in &upload_rows {
            let entry = uploads.entry(row.member_id.clone()).or_insert(0);
            *entry = entry.saturating_add(row.bytes_reserved);
        }

        let journal_rows = count(&self.conn, "SELECT COUNT(*) FROM journal", &[])?;
        let committed = JournalState::Committed.as_str();
        let abandoned = JournalState::Abandoned.as_str();
        let journal_open = count(
            &self.conn,
            "SELECT COUNT(*) FROM journal WHERE state NOT IN (?1, ?2)",
            &[&committed as &dyn rusqlite::ToSql, &abandoned],
        )?;
        let open_keys = self.open_keys()?;
        let seq = self.seq()?;

        let objects = self.objects()?;
        Ok(Facts {
            members,
            capacities,
            reserved,
            uploads,
            journal_open,
            journal_rows,
            open_keys,
            seq,
            objects,
        })
    }

    /// The object keys an unfinished journal row names.
    fn open_keys(&self) -> Result<BTreeSet<String>, CliError> {
        let committed = JournalState::Committed.as_str();
        let abandoned = JournalState::Abandoned.as_str();
        let mut statement = self
            .conn
            .prepare("SELECT DISTINCT object_key FROM journal WHERE state NOT IN (?1, ?2)")
            .map_err(|error| unreadable(&self.path, &error))?;
        let mut cursor = statement
            .query(rusqlite::params![committed, abandoned])
            .map_err(|error| unreadable(&self.path, &error))?;
        let mut keys = BTreeSet::new();
        while let Some(row) = cursor
            .next()
            .map_err(|error| unreadable(&self.path, &error))?
        {
            keys.insert(
                row.get::<_, String>(0)
                    .map_err(|error| unreadable(&self.path, &error))?,
            );
        }
        Ok(keys)
    }

    /// How many unfinished journal rows name this member, as source or destination.
    ///
    /// A drain counts these before it calls the member empty: a move mid-flight is
    /// a byte that is neither here nor gone yet.
    #[allow(dead_code)]
    pub fn open_intents_for(&self, member: &str) -> Result<u64, CliError> {
        let committed = JournalState::Committed.as_str();
        let abandoned = JournalState::Abandoned.as_str();
        let raw: i64 = self
            .conn
            .query_row(
                "SELECT COUNT(*) FROM journal
                  WHERE state NOT IN (?1, ?2) AND (src_member = ?3 OR dst_member = ?3)",
                rusqlite::params![committed, abandoned, member],
                |row| row.get(0),
            )
            .map_err(|error| unreadable(&self.path, &error))?;
        u64::try_from(raw).map_err(|error| unreadable(&self.path, &error))
    }

    /// The moves an earlier run left open, oldest first.
    ///
    /// `--resume` continues these instead of planning from scratch: the journal row
    /// is the authority on what was in flight, and re-planning would lose the
    /// upload id and the parts a streamed move already landed.
    #[allow(dead_code)]
    pub fn open_moves(&self) -> Result<Vec<JournalRow>, CliError> {
        let pending = JournalState::Pending.as_str();
        let applied = JournalState::Applied.as_str();
        let moving = JournalOp::Move.as_str();
        let mut statement = self
            .conn
            .prepare("SELECT * FROM journal WHERE state IN (?1, ?2) AND op = ?3 ORDER BY seq")
            .map_err(|error| unreadable(&self.path, &error))?;
        let mut cursor = statement
            .query(rusqlite::params![pending, applied, moving])
            .map_err(|error| unreadable(&self.path, &error))?;
        let mut out = Vec::new();
        while let Some(row) = cursor
            .next()
            .map_err(|error| unreadable(&self.path, &error))?
        {
            out.push(JournalRow::from_row(row).map_err(|error| unreadable(&self.path, &error))?);
        }
        Ok(out)
    }

    /// The highest committed journal seq, which is also the snapshot watermark.
    pub fn seq(&self) -> Result<u64, CliError> {
        let raw: i64 = self
            .conn
            .query_row("SELECT seq FROM pool_state WHERE id = 1", [], |row| {
                row.get(0)
            })
            .map_err(|error| unreadable(&self.path, &error))?;
        u64::try_from(raw).map_err(|error| unreadable(&self.path, &error))
    }

    /// The journal rows at or before `seq`, oldest first.
    ///
    /// This is the journal side of "snapshot and journal disagree": a restore
    /// compares every row its document carries against the row this machine's
    /// journal holds at the same seq.
    #[allow(dead_code)]
    pub fn journal_upto(&self, seq: u64) -> Result<Vec<JournalRow>, CliError> {
        let seq = i64::try_from(seq)
            .map_err(|error| CliError::message(format!("pool catalog: {error}")))?;
        let mut statement = self
            .conn
            .prepare("SELECT * FROM journal WHERE seq <= ?1 ORDER BY seq")
            .map_err(|error| unreadable(&self.path, &error))?;
        let mut cursor = statement
            .query(rusqlite::params![seq])
            .map_err(|error| unreadable(&self.path, &error))?;
        let mut out = Vec::new();
        while let Some(row) = cursor
            .next()
            .map_err(|error| unreadable(&self.path, &error))?
        {
            out.push(JournalRow::from_row(row).map_err(|error| unreadable(&self.path, &error))?);
        }
        Ok(out)
    }

    fn objects(&self) -> Result<Vec<(ObjectRow, Vec<LocationRow>)>, CliError> {
        let objects = rows::<ObjectRow>(
            &self.conn,
            "SELECT * FROM objects WHERE state = 'live' ORDER BY key",
            ObjectRow::from_row,
        )?;
        let locations = rows::<LocationRow>(
            &self.conn,
            "SELECT * FROM locations ORDER BY object_key, member_id",
            LocationRow::from_row,
        )?;
        let mut by_key: BTreeMap<&str, Vec<LocationRow>> = BTreeMap::new();
        for row in &locations {
            by_key.entry(&row.object_key).or_default().push(row.clone());
        }
        Ok(objects
            .into_iter()
            .map(|object| {
                let copies = by_key.remove(object.key.as_str()).unwrap_or_default();
                (object, copies)
            })
            .collect())
    }
}

/// The member's health as the pool crate spells it.
///
/// # Errors
///
/// A spelling this build does not know: a row written by a newer build than this
/// is not something to guess at, because every decision above it reads health.
pub fn health_of(row: &MemberRow) -> Result<MemberHealth, CliError> {
    match row.health.as_str() {
        "healthy" => Ok(MemberHealth::Healthy),
        "degraded" => Ok(MemberHealth::Degraded),
        "offline" => Ok(MemberHealth::Offline),
        "read_only" | "readonly" => Ok(MemberHealth::ReadOnly),
        "full" => Ok(MemberHealth::Full),
        other => Err(unknown(row, "health", other)),
    }
}

/// The member's lifecycle as the pool crate spells it.
///
/// # Errors
///
/// as [`health_of`].
pub fn lifecycle_of(row: &MemberRow) -> Result<MemberLifecycle, CliError> {
    match row.lifecycle.as_str() {
        "attached" => Ok(MemberLifecycle::Attached),
        "draining" => Ok(MemberLifecycle::Draining),
        "migrating" => Ok(MemberLifecycle::Migrating),
        "verifying" => Ok(MemberLifecycle::Verifying),
        "detached" => Ok(MemberLifecycle::Detached),
        other => Err(unknown(row, "lifecycle", other)),
    }
}

fn unknown(row: &MemberRow, field: &str, value: &str) -> CliError {
    CliError::message(format!(
        "the pool catalog records {field} {value:?} for member {:?}, and this build does not know \
         that state; nothing was guessed, and `s3drive pool status` has no number to print for it",
        row.id
    ))
}

fn rows<T>(
    conn: &Connection,
    sql: &str,
    map: fn(&rusqlite::Row<'_>) -> s3drive_catalog::federation::Result<T>,
) -> Result<Vec<T>, CliError> {
    let mut statement = conn
        .prepare(sql)
        .map_err(|error| CliError::message(format!("pool catalog: {error}")))?;
    let mut cursor = statement
        .query([])
        .map_err(|error| CliError::message(format!("pool catalog: {error}")))?;
    let mut out = Vec::new();
    while let Some(row) = cursor
        .next()
        .map_err(|error| CliError::message(format!("pool catalog: {error}")))?
    {
        out.push(map(row).map_err(|error| CliError::message(format!("pool catalog: {error}")))?);
    }
    Ok(out)
}

fn sums<T>(
    conn: &Connection,
    sql: &str,
    map: fn(&rusqlite::Row<'_>) -> s3drive_catalog::federation::Result<T>,
    key: fn(&T) -> (String, u64),
) -> Result<BTreeMap<String, u64>, CliError> {
    let mut out: BTreeMap<String, u64> = BTreeMap::new();
    for row in rows(conn, sql, map)? {
        let (member, bytes) = key(&row);
        let entry = out.entry(member).or_insert(0);
        *entry = entry.saturating_add(bytes);
    }
    Ok(out)
}

fn count(conn: &Connection, sql: &str, args: &[&dyn rusqlite::ToSql]) -> Result<u64, CliError> {
    let raw: i64 = conn
        .query_row(sql, args, |row| row.get(0))
        .map_err(|error| CliError::message(format!("pool catalog: {error}")))?;
    u64::try_from(raw).map_err(|error| CliError::message(format!("pool catalog: {error}")))
}

fn unreadable(path: &Path, error: &dyn std::fmt::Display) -> CliError {
    CliError::message(format!(
        "the pool catalog at {} could not be read: {error}",
        path.display()
    ))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[test]
    fn a_missing_catalog_is_not_an_error() {
        let dir = s3drive_testkit::TestDir::new("cli-pool-catalog-absent");
        assert!(
            Catalog::open(&dir.join("pools/prod/catalog.db"))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn an_unknown_state_is_refused_by_name() {
        let row = MemberRow {
            id: "r2".to_owned(),
            provider: "r2".to_owned(),
            endpoint: "https://r2.example.com".to_owned(),
            region: "auto".to_owned(),
            bucket: "cold".to_owned(),
            prefix: String::new(),
            mode: "managed".to_owned(),
            weight: 1,
            capacity_limit: None,
            failure_domain: "provider:r2".to_owned(),
            health: "hibernating".to_owned(),
            lifecycle: "attached".to_owned(),
            health_at_ms: None,
            added_at_ms: 1,
            detached_at_ms: None,
        };
        let error = health_of(&row).unwrap_err();
        assert!(error.to_string().contains("hibernating"), "{error}");
        assert!(error.to_string().contains("r2"), "{error}");
        assert!(lifecycle_of(&row).is_ok());
    }
}
