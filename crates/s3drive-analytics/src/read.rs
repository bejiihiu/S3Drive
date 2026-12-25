//! Everything this crate reads out of the pool catalog, in one place.
//!
//! One responsibility: turn the catalog's tables into the handful of facts the
//! report needs. No policy lives here — whether a number may be shown, added or
//! priced is decided in [`crate::rollup`], [`crate::view`] and [`crate::cost`].
//!
//! Two rules the SQL keeps:
//!
//! - **live objects only.** A tombstone is not a file: its `locations` rows are
//!   gone (the delete drops them) and anything still pointing at one must not count
//!   as bytes we hold.
//! - **sums are folded in Rust, not by sqlite.** `SUM()` over `INTEGER` raises
//!   "integer overflow" the moment a figure passes `i64::MAX`, and this report's
//!   whole job is to stay readable when a number is absurd. Folding with
//!   `u64::saturating_add` keeps the row order streaming and the answer total.
//!
//! Columns are read by name through the catalog's own row mappers where one exists
//! ([`MemberRow`], [`DailyCounterRow`]), so a schema change breaks the mapper rather
//! than silently shifting a column.

use std::collections::BTreeMap;

use rusqlite::Connection;
use s3drive_catalog::federation::model::{DailyCounterRow, MemberRow};

use crate::day::Day;
use crate::error::{AnalyticsError, Result};
use crate::traffic::Traffic;

/// What the live objects add up to.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct LiveUsage {
    /// Live object rows.
    pub objects: u64,
    /// Σ `objects.size`: the logical bytes a user sees. Replication does not
    /// multiply this one, which is the whole difference from the physical figure.
    pub logical_bytes: u64,
}

/// One member's share of what we wrote.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct MemberUsage {
    /// How many live objects have a copy here.
    pub copies: u64,
    /// Σ `locations.member_size`, falling back to the object's logical size when the
    /// member never reported one — the catalog's own `LocationRow::accounted_size`
    /// rule, applied in SQL because only the two numbers are needed.
    pub physical_bytes: u64,
    /// Σ `objects.size` over the objects copied here. Useful per member; never
    /// summed into the pool's logical figure (that would multiply replication).
    pub logical_bytes: u64,
}

/// One member as the report sees it: its own limits, its own health, and the two
/// figures a provider may have stated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MemberFacts {
    /// Member id, as the catalog spells it.
    pub id: String,
    /// `health = 'healthy'`. Anything else is counted as degraded: the breakdown is
    /// `pool status`'s job, this report prints one warning number.
    pub healthy: bool,
    /// The configured capacity ceiling, `None` when nobody stated one.
    pub capacity_limit: Option<u64>,
    /// Bytes this member keeps back from `Free`.
    pub reserve_floor: u64,
    /// The provider's own figure and when it was measured, when it stated one.
    pub reported: Option<(u64, u64)>,
    /// Reservations on this member: bytes promised to writes that have not landed.
    pub reserved: u64,
    /// The part of [`MemberFacts::reserved`] that is unfinished multipart parts.
    pub pending_uploads: u64,
}

/// Σ `objects.size` over live objects, and how many there are.
pub(crate) fn live_usage(conn: &Connection) -> Result<LiveUsage> {
    let mut statement = conn.prepare("SELECT size FROM objects WHERE state = 'live'")?;
    let mut rows = statement.query([])?;
    let mut usage = LiveUsage::default();
    while let Some(row) = rows.next()? {
        usage.objects = usage.objects.saturating_add(1);
        usage.logical_bytes = usage.logical_bytes.saturating_add(u64_at(row, "size")?);
    }
    Ok(usage)
}

/// Per member: copies, physical bytes, and the logical bytes those copies hold.
pub(crate) fn usage_by_member(conn: &Connection) -> Result<BTreeMap<String, MemberUsage>> {
    let mut statement = conn.prepare(
        "SELECT l.member_id AS member_id, l.member_size AS member_size, o.size AS object_size
           FROM locations l
           JOIN objects o ON o.key = l.object_key
          WHERE o.state = 'live'
          ORDER BY l.member_id",
    )?;
    let mut rows = statement.query([])?;
    let mut usage: BTreeMap<String, MemberUsage> = BTreeMap::new();
    while let Some(row) = rows.next()? {
        let member: String = row.get("member_id")?;
        let object_size = u64_at(row, "object_size")?;
        let physical = opt_u64_at(row, "member_size")?.unwrap_or(object_size);
        let entry = usage.entry(member).or_default();
        entry.copies = entry.copies.saturating_add(1);
        entry.physical_bytes = entry.physical_bytes.saturating_add(physical);
        entry.logical_bytes = entry.logical_bytes.saturating_add(object_size);
    }
    Ok(usage)
}

/// Every member, with its ledger facts attached, ordered by id.
pub(crate) fn member_facts(conn: &Connection) -> Result<Vec<MemberFacts>> {
    let reserved = sums_by_member(conn, "SELECT member_id, bytes FROM reservations")?;
    let uploads = sums_by_member(conn, "SELECT member_id, bytes_reserved FROM multipart")?;
    let mut statement = conn.prepare(
        "SELECT m.*, c.reserve_floor AS reserve_floor, c.reported_used AS reported_used,
                c.reported_at_ms AS reported_at_ms
           FROM members m
           LEFT JOIN capacity c ON c.member_id = m.id
          ORDER BY m.id",
    )?;
    let mut rows = statement.query([])?;
    let mut facts = Vec::new();
    while let Some(row) = rows.next()? {
        let member = MemberRow::from_row(row)?;
        let pending_uploads = uploads.get(&member.id).copied().unwrap_or(0);
        let reserved = reserved
            .get(&member.id)
            .copied()
            .unwrap_or(0)
            .saturating_add(pending_uploads);
        let reported_at_ms = opt_u64_at(row, "reported_at_ms")?.unwrap_or(0);
        facts.push(MemberFacts {
            healthy: member.health == "healthy",
            capacity_limit: member.capacity_limit,
            reserve_floor: opt_u64_at(row, "reserve_floor")?.unwrap_or(0),
            // a figure with no timestamp is treated as measured at the epoch: the
            // age rule then calls it stale, which is the safe direction
            reported: opt_u64_at(row, "reported_used")?.map(|value| (value, reported_at_ms)),
            reserved,
            pending_uploads,
            id: member.id,
        });
    }
    Ok(facts)
}

/// How many multipart uploads the catalog still has open.
pub(crate) fn pending_uploads(conn: &Connection) -> Result<u64> {
    count(conn, "SELECT COUNT(*) FROM multipart")
}

/// Open `move` intents: the moves a rebalance left to finish.
///
/// "Open" here is the journal's own definition (`open_intents`): every state except
/// the two terminal ones, `committed` and `abandoned`. That makes `failed` open on
/// purpose — a failed move is retried or abandoned by recovery, so until one of
/// those happens the work is still on the books.
pub(crate) fn pending_migrations(conn: &Connection) -> Result<u64> {
    use s3drive_catalog::federation::model::{JournalOp, JournalState};
    let moved: i64 = conn.query_row(
        "SELECT COUNT(*) FROM journal WHERE op = ?1 AND state NOT IN (?2, ?3)",
        rusqlite::params![
            JournalOp::Move.as_str(),
            JournalState::Committed.as_str(),
            JournalState::Abandoned.as_str(),
        ],
        |row| row.get(0),
    )?;
    u64::try_from(moved).map_err(|_| AnalyticsError::UnreadableColumn {
        table: "journal",
        column: "seq",
    })
}

/// One day's traffic counters, one row per member, ordered by member.
pub(crate) fn counters_on(conn: &Connection, day: Day) -> Result<Vec<DailyCounterRow>> {
    let mut statement =
        conn.prepare("SELECT * FROM counters_daily WHERE day = ?1 ORDER BY member_id")?;
    let mut rows = statement.query(rusqlite::params![day.to_string()])?;
    let mut counters = Vec::new();
    while let Some(row) = rows.next()? {
        counters.push(DailyCounterRow::from_row(row)?);
    }
    Ok(counters)
}

/// The stored counters of every day in `from..=to`, ordered by day and member.
///
/// `None` for `from` means "from the beginning": days are zero-padded text, so the
/// empty string sorts before every one of them and the same query serves both
/// cases.
pub(crate) fn counters_between(
    conn: &Connection,
    from: Option<Day>,
    to: Day,
) -> Result<Vec<DailyCounterRow>> {
    let floor = from.map(|day| day.to_string()).unwrap_or_default();
    let mut statement = conn.prepare(
        "SELECT * FROM counters_daily WHERE day >= ?1 AND day <= ?2 ORDER BY day, member_id",
    )?;
    let mut rows = statement.query(rusqlite::params![floor, to.to_string()])?;
    let mut counters = Vec::new();
    while let Some(row) = rows.next()? {
        counters.push(DailyCounterRow::from_row(row)?);
    }
    Ok(counters)
}

/// The counters of one stored row as [`Traffic`].
pub(crate) fn traffic_of(row: &DailyCounterRow) -> Traffic {
    Traffic {
        puts: row.puts,
        gets: row.gets,
        deletes: row.deletes,
        bytes_written: row.bytes_written,
        bytes_read: row.bytes_read,
    }
}

/// `SELECT member_id, bytes` folded per member, saturating. Used for the two byte
/// sums the ledger keeps in their own tables (`reservations.bytes`,
/// `multipart.bytes_reserved`).
fn sums_by_member(conn: &Connection, sql: &str) -> Result<BTreeMap<String, u64>> {
    let mut statement = conn.prepare(sql)?;
    let mut rows = statement.query([])?;
    let mut sums: BTreeMap<String, u64> = BTreeMap::new();
    while let Some(row) = rows.next()? {
        let member: String = row.get(0)?;
        let raw: i64 = row.get(1)?;
        let value = u64::try_from(raw).map_err(|_| AnalyticsError::UnreadableColumn {
            table: "ledger",
            column: "bytes",
        })?;
        let entry = sums.entry(member).or_insert(0);
        *entry = entry.saturating_add(value);
    }
    Ok(sums)
}

fn count(conn: &Connection, sql: &str) -> Result<u64> {
    let value: i64 = conn.query_row(sql, [], |row| row.get(0))?;
    u64::try_from(value).map_err(|_| AnalyticsError::UnreadableColumn {
        table: "multipart",
        column: "rows",
    })
}

/// One `INTEGER` column as a `u64`, naming the column when it is negative.
fn u64_at(row: &rusqlite::Row<'_>, column: &'static str) -> Result<u64> {
    let raw: i64 = row.get(column)?;
    u64::try_from(raw).map_err(|_| AnalyticsError::UnreadableColumn {
        table: "catalog",
        column,
    })
}

/// One nullable `INTEGER` column as an `Option<u64>`.
fn opt_u64_at(row: &rusqlite::Row<'_>, column: &'static str) -> Result<Option<u64>> {
    let raw: Option<i64> = row.get(column)?;
    raw.map(|value| {
        u64::try_from(value).map_err(|_| AnalyticsError::UnreadableColumn {
            table: "catalog",
            column,
        })
    })
    .transpose()
}

// `sums_by_member` reads its value column positionally because the two call sites
// name the column differently (`bytes`, `bytes_reserved`) while the fold is the
// same; the type is read through the same helper so a negative number is still
// refused by name.
