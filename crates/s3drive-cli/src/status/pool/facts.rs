//! The pool catalog, as a report reads it: no mount, no bucket, no write.
//!
//! `status` and `doctor` both answer "what does the pool hold right now" on a
//! machine where nothing is mounted, so the catalog is opened with a plain
//! `rusqlite` connection: WAL lets a short-lived CLI read it while a writer
//! works, and `PoolCatalog` is deliberately not used because it creates and
//! migrates a file -- a report must never do either. Everything read here goes
//! through the catalog's own row mappers, so a schema change breaks this file's
//! compile instead of silently shifting a column.
//!
//! Two costs are accepted on purpose, both the same the `pool status` screen
//! already pays:
//!
//! - one pass over the live objects and their copies, because under-replication
//!   is exact only when every object is looked at (a slow report beats a wrong
//!   number);
//! - a failure to read is a *finding*, not an error: a truncated or foreign
//!   catalog still lets `status` print the document and `doctor` say
//!   `FAIL pool catalog` with the reason.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::Connection;
use s3drive_catalog::federation::journal::open_intents;
use s3drive_catalog::federation::ledger::RESERVATION_TTL_MS;
use s3drive_catalog::federation::model::{
    CapacityRow, JournalRow, LocationRow, MemberRow, MultipartRow, ObjectRow, PoolStateRow,
    ReservationRow,
};
use s3drive_catalog::federation::schema::SCHEMA_VERSION;
use s3drive_config::PoolConfig;

/// How long a locked catalog is waited for. The same grace the catalog's own
/// handle uses: a report that fails because a write was in flight would be a
/// report nobody can run on a working pool.
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// How long an intent may sit untouched before a recovery pass is supposed to
/// have settled it. `now - 60_000` is the freshness the mount's own pass uses,
/// so a row that is younger than this is work in flight, not a leftover.
pub const INTENT_GRACE_MS: u64 = 60_000;

/// One member whose `indexed_used` says something its location rows do not.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Drift {
    pub member: String,
    /// `capacity.indexed_used` as stored.
    pub stored: u64,
    /// Σ accounted size of the live locations on that member.
    pub derived: u64,
}

impl Drift {
    /// `derived - stored`: what the bookkeeping is short by, negative when it
    /// is over.
    pub(crate) fn drift(&self) -> i64 {
        let diff = i128::from(self.derived) - i128::from(self.stored);
        i64::try_from(diff).unwrap_or(if diff.is_negative() {
            i64::MIN
        } else {
            i64::MAX
        })
    }
}

/// The catalog as one report needs it, plus what it could not read.
#[derive(Debug, Clone, Default)]
pub struct Facts {
    /// `pools/<pool>/catalog.db` under the data directory.
    pub path: PathBuf,
    /// The file is there.
    pub present: bool,
    /// The file is there *and* was read: every number below is a measurement.
    pub measured: bool,
    /// Why the file could not be read, when it is there and unusable.
    pub problem: Option<String>,
    /// `PRAGMA user_version` as the file carries it.
    pub schema: Option<u32>,
    /// The schema this build writes and reads.
    pub expected_schema: u32,
    /// `pool_state.name`: the pool the file says it belongs to.
    pub pool_name: Option<String>,
    /// `pool_state.seq`: the last committed journal seq, which is also the
    /// snapshot watermark.
    pub seq: u64,
    /// Journal rows in the file.
    pub journal_rows: u64,
    /// Journal rows that are not committed or abandoned.
    pub journal_open: u64,
    /// The highest seq a *committed* row holds. A watermark below this one is
    /// behind the catalog it lives in.
    pub committed_high: u64,
    /// Open intents nobody has touched for longer than [`INTENT_GRACE_MS`],
    /// and intents stamped in the future (no live writer owns those).
    pub stale_intents: Vec<JournalRow>,
    /// Claims that outlived [`RESERVATION_TTL_MS`]: they shrink `Free` until
    /// the mount's sweep releases them.
    pub expired_reservations: Vec<ReservationRow>,
    /// The member set the catalog records, in id order.
    pub members: Vec<MemberRow>,
    /// Per member, the ledger's own numbers.
    pub capacity: BTreeMap<String, CapacityRow>,
    /// Per member, Σ `reservations.bytes`.
    pub reserved: BTreeMap<String, u64>,
    /// Per member, Σ `multipart.bytes_reserved`.
    pub uploads: BTreeMap<String, u64>,
    /// Every live object with its copies, in key order.
    pub objects: Vec<(ObjectRow, Vec<LocationRow>)>,
    /// Per member, the stored number against the one the rows add up to.
    pub drift: Vec<Drift>,
}

impl Facts {
    /// The member row for this id, when the catalog has one.
    pub(crate) fn member(&self, id: &str) -> Option<&MemberRow> {
        self.members.iter().find(|row| row.id == id)
    }

    /// How many live objects there are.
    pub(crate) fn live_objects(&self) -> u64 {
        u64::try_from(self.objects.len()).unwrap_or(u64::MAX)
    }

    /// A member's reservation bytes (plain claims, no multipart parts).
    pub(crate) fn reserved_of(&self, id: &str) -> u64 {
        self.reserved.get(id).copied().unwrap_or(0)
    }

    /// A member's unfinished-upload bytes.
    pub(crate) fn uploads_of(&self, id: &str) -> u64 {
        self.uploads.get(id).copied().unwrap_or(0)
    }
}

/// Read one pool's catalog under `data_dir`. Never fails: an unusable file is
/// reported in [`Facts::problem`], because a report that refuses to print would
/// be useless exactly when somebody needs it.
pub fn read(pool: &PoolConfig, data_dir: &Path, now_ms: u64) -> Facts {
    let path = data_dir.join("pools").join(&pool.name).join("catalog.db");
    let mut facts = Facts {
        expected_schema: SCHEMA_VERSION,
        path: path.clone(),
        ..Facts::default()
    };
    if !path.is_file() {
        return facts;
    }
    facts.present = true;
    match read_file(&path, &pool.name, now_ms) {
        Ok(parts) => {
            facts.measured = true;
            facts.schema = Some(parts.schema);
            facts.pool_name = Some(parts.pool_name);
            facts.seq = parts.seq;
            facts.journal_rows = parts.journal_rows;
            facts.journal_open = parts.journal_open;
            facts.committed_high = parts.committed_high;
            facts.stale_intents = parts.stale_intents;
            facts.expired_reservations = parts.expired_reservations;
            facts.members = parts.members;
            facts.capacity = parts.capacity;
            facts.reserved = parts.reserved;
            facts.uploads = parts.uploads;
            facts.objects = parts.objects;
            facts.drift = parts.drift;
        }
        Err(problem) => facts.problem = Some(problem),
    }
    facts
}

/// The tables, read in one go.
struct Parts {
    schema: u32,
    pool_name: String,
    seq: u64,
    journal_rows: u64,
    journal_open: u64,
    committed_high: u64,
    stale_intents: Vec<JournalRow>,
    expired_reservations: Vec<ReservationRow>,
    members: Vec<MemberRow>,
    capacity: BTreeMap<String, CapacityRow>,
    reserved: BTreeMap<String, u64>,
    uploads: BTreeMap<String, u64>,
    objects: Vec<(ObjectRow, Vec<LocationRow>)>,
    drift: Vec<Drift>,
}

fn read_file(path: &Path, pool: &str, now_ms: u64) -> Result<Parts, String> {
    let conn = Connection::open(path).map_err(|error| unreadable(path, &error))?;
    conn.busy_timeout(BUSY_TIMEOUT)
        .map_err(|error| unreadable(path, &error))?;

    let schema = user_version(&conn).map_err(|error| unreadable(path, &error))?;
    if schema != SCHEMA_VERSION {
        // a file this build does not know how to read is not something to guess
        // at: the row mappers would shift a column on us, so say the numbers and
        // stop. Mounting the pool once migrates a file that is merely older.
        return Err(format!(
            "{} is at schema {schema} and this build reads schema {SCHEMA_VERSION}; nothing was \
             guessed -- `pool catalog restore` or a mount of the pool settles which way it goes",
            path.display()
        ));
    }

    let state = state_row(&conn)?;
    if state.name != pool {
        return Err(format!(
            "{} belongs to the pool {:?}, not {pool:?}; a report never renames a catalog",
            path.display(),
            state.name
        ));
    }

    let members = rows(
        &conn,
        "SELECT * FROM members ORDER BY id",
        MemberRow::from_row,
    )?;
    let capacity = rows(
        &conn,
        "SELECT * FROM capacity ORDER BY member_id",
        CapacityRow::from_row,
    )?
    .into_iter()
    .map(|row| (row.member_id.clone(), row))
    .collect();
    let reserved = sums(
        &conn,
        "SELECT * FROM reservations",
        ReservationRow::from_row,
        |row| (row.member_id.clone(), row.bytes),
    )?;
    let upload_rows = rows(
        &conn,
        "SELECT * FROM multipart ORDER BY upload_key",
        MultipartRow::from_row,
    )?;
    let mut uploads: BTreeMap<String, u64> = BTreeMap::new();
    for row in &upload_rows {
        let entry = uploads.entry(row.member_id.clone()).or_insert(0);
        *entry = entry.saturating_add(row.bytes_reserved);
    }

    let journal_rows = count(&conn, "SELECT COUNT(*) FROM journal", &[])
        .map_err(|error| unreadable(path, &error))?;
    let journal_open = count(
        &conn,
        "SELECT COUNT(*) FROM journal WHERE state NOT IN ('committed', 'abandoned')",
        &[],
    )
    .map_err(|error| unreadable(path, &error))?;
    let committed_high = count(
        &conn,
        "SELECT COALESCE(MAX(seq), 0) FROM journal WHERE state = 'committed'",
        &[],
    )
    .map_err(|error| unreadable(path, &error))?;

    // `open_intents` is the journal's own definition of "stale", so the report
    // and the recovery pass cannot disagree about which rows are leftovers
    let stale_intents = open_intents(&conn, now_ms.saturating_sub(INTENT_GRACE_MS), now_ms)
        .map_err(|error| unreadable(path, &error))?;
    // the TTL is the ledger's own constant, and the filter is the same one its
    // sweep applies: a claim nobody touched for a day is a leak
    let expired_reservations = rows(
        &conn,
        "SELECT * FROM reservations ORDER BY touched_at_ms",
        ReservationRow::from_row,
    )?
    .into_iter()
    .filter(|row| now_ms.saturating_sub(row.touched_at_ms) > RESERVATION_TTL_MS)
    .collect();

    let objects = live_objects(&conn)?;
    let drift = drift(&conn)?;

    Ok(Parts {
        schema,
        pool_name: state.name,
        seq: state.seq,
        journal_rows,
        journal_open,
        committed_high,
        stale_intents,
        expired_reservations,
        members,
        capacity,
        reserved,
        uploads,
        objects,
        drift,
    })
}

fn user_version(conn: &Connection) -> rusqlite::Result<u32> {
    let raw: i64 = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    Ok(u32::try_from(raw).unwrap_or(u32::MAX))
}

fn state_row(conn: &Connection) -> Result<PoolStateRow, String> {
    let mut statement = conn
        .prepare("SELECT * FROM pool_state WHERE id = 1")
        .map_err(|error| format!("pool catalog: {error}"))?;
    let mut rows = statement
        .query([])
        .map_err(|error| format!("pool catalog: {error}"))?;
    match rows
        .next()
        .map_err(|error| format!("pool catalog: {error}"))?
    {
        Some(row) => PoolStateRow::from_row(row).map_err(|error| format!("pool catalog: {error}")),
        // a catalog without its identity row was written by hand or by a
        // half-migrated build; there is nothing to guess at
        None => Err("the pool catalog has no pool_state row".to_owned()),
    }
}

fn live_objects(conn: &Connection) -> Result<Vec<(ObjectRow, Vec<LocationRow>)>, String> {
    let objects = rows(
        conn,
        "SELECT * FROM objects WHERE state = 'live' ORDER BY key",
        ObjectRow::from_row,
    )?;
    let locations = rows(
        conn,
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

/// `capacity.indexed_used` against Σ `locations` for every member either side
/// knows: the same comparison `PoolCatalog::reconcile` makes, over the same
/// rows and with the same rule (`member_size`, falling back to the object's
/// size, on every location row that exists -- a kept copy under a tombstone
/// still holds bytes).
fn drift(conn: &Connection) -> Result<Vec<Drift>, String> {
    let mut stored: BTreeMap<String, u64> = BTreeMap::new();
    let mut statement = conn
        .prepare("SELECT member_id, indexed_used FROM capacity")
        .map_err(|error| format!("pool catalog: {error}"))?;
    let mut cursor = statement
        .query([])
        .map_err(|error| format!("pool catalog: {error}"))?;
    while let Some(row) = cursor
        .next()
        .map_err(|error| format!("pool catalog: {error}"))?
    {
        let member: String = row
            .get(0)
            .map_err(|error| format!("pool catalog: {error}"))?;
        let value: i64 = row
            .get(1)
            .map_err(|error| format!("pool catalog: {error}"))?;
        // a negative counter never reaches here: the catalog's own row mapper
        // refuses the capacity table before this query runs
        stored.insert(member, u64::try_from(value).unwrap_or(0));
    }

    let mut derived: BTreeMap<String, u64> = BTreeMap::new();
    let mut statement = conn
        .prepare(
            "SELECT l.member_id, SUM(COALESCE(l.member_size, o.size))
             FROM locations l
             JOIN objects o ON o.key = l.object_key
             GROUP BY l.member_id",
        )
        .map_err(|error| format!("pool catalog: {error}"))?;
    let mut cursor = statement
        .query([])
        .map_err(|error| format!("pool catalog: {error}"))?;
    while let Some(row) = cursor
        .next()
        .map_err(|error| format!("pool catalog: {error}"))?
    {
        let member: String = row
            .get(0)
            .map_err(|error| format!("pool catalog: {error}"))?;
        let value: i64 = row
            .get(1)
            .map_err(|error| format!("pool catalog: {error}"))?;
        derived.insert(member, u64::try_from(value).unwrap_or(0));
    }

    let mut ids: Vec<&String> = stored.keys().collect();
    for id in derived.keys() {
        if !stored.contains_key(id) {
            ids.push(id);
        }
    }
    ids.sort();
    Ok(ids
        .into_iter()
        .map(|member| Drift {
            member: member.clone(),
            stored: stored.get(member).copied().unwrap_or(0),
            derived: derived.get(member).copied().unwrap_or(0),
        })
        .collect())
}

fn rows<T>(
    conn: &Connection,
    sql: &str,
    map: fn(&rusqlite::Row<'_>) -> s3drive_catalog::federation::Result<T>,
) -> Result<Vec<T>, String> {
    let mut statement = conn
        .prepare(sql)
        .map_err(|error| format!("pool catalog: {error}"))?;
    let mut cursor = statement
        .query([])
        .map_err(|error| format!("pool catalog: {error}"))?;
    let mut out = Vec::new();
    while let Some(row) = cursor
        .next()
        .map_err(|error| format!("pool catalog: {error}"))?
    {
        // a row this build cannot read is the catalog's own refusal, and it
        // already names the table and the id it was about
        out.push(map(row).map_err(|error| format!("pool catalog: {error}"))?);
    }
    Ok(out)
}

fn sums<T>(
    conn: &Connection,
    sql: &str,
    map: fn(&rusqlite::Row<'_>) -> s3drive_catalog::federation::Result<T>,
    key: fn(&T) -> (String, u64),
) -> Result<BTreeMap<String, u64>, String> {
    let mut out: BTreeMap<String, u64> = BTreeMap::new();
    for row in rows(conn, sql, map)? {
        let (member, bytes) = key(&row);
        let entry = out.entry(member).or_insert(0);
        *entry = entry.saturating_add(bytes);
    }
    Ok(out)
}

fn count(conn: &Connection, sql: &str, args: &[&dyn rusqlite::ToSql]) -> rusqlite::Result<u64> {
    let raw: i64 = conn.query_row(sql, args, |row| row.get(0))?;
    Ok(u64::try_from(raw).unwrap_or(0))
}

fn unreadable(path: &Path, error: &dyn std::fmt::Display) -> String {
    format!(
        "the pool catalog at {} could not be read: {error}",
        path.display()
    )
}
