//! Chunk-model day history, rollup and modelled cost.
//!
//! The contract is the old report's contract, on the chunk tables:
//!
//! - **`chunk_rollup`** samples what the chunk catalog holds now per member —
//!   live files the member holds bytes of, their logical size, the reachable piece
//!   bytes on it — and multiplies them by the operator's prices together with the
//!   day's own traffic. It writes only its own three sample columns
//!   (`physical_sampled`, `logical_bytes`, `files`) into `counters_daily`; the
//!   store's traffic columns and the v2 `objects` column are never touched.
//! - **`chunk_history`** reads the stored sample and traffic back for the window
//!   and prices it row by row, exactly like the old history. It sums
//!   `counters_daily.files` (the chunk-side rollup counter), not the v2 `objects`.
//!
//! A member with no stated price has no cost ([`CostModel::day`] answers `None`),
//! never zero; the pool total is `None` as soon as any member has no price, and
//! two currencies refuse to add up ([`AnalyticsError::MixedCurrencies`]).

use std::collections::{BTreeMap, BTreeSet};

use rusqlite::Connection;
use s3drive_capacity::shard_size_for;
use s3drive_catalog::pool::model::DailyCounterRow;
use serde::Serialize;

use super::{REACHABLE_CTE, chunk_view, parse_capacity_encoding, u64_column};
use crate::cost::{self, CostModel};
use crate::day::Day;
use crate::error::{AnalyticsError, Result};
use crate::figure::{Figure, Money};
use crate::traffic::Traffic;

/// One member's part of a chunk-model day.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ChunkMemberDay {
    /// Which member.
    pub member: String,
    /// Live files this member holds at least one reachable chunk piece of.
    pub files: u64,
    /// Σ `chunk_files.size` over those files, labelled [`crate::FigureSource::Catalog`].
    /// Per member on purpose: summing it across members multiplies replication.
    pub logical_bytes: Figure,
    /// Σ piece bytes of the reachable chunks on this member: raw `chunks.size`,
    /// EC `shard_size_for(size)` per shard row.
    pub physical_bytes: Figure,
    /// That day's piece traffic at this member.
    pub traffic: Traffic,
    /// The day's modelled cost here, `None` when the operator stated no price.
    pub cost: Option<Money>,
}

/// One day of the chunk catalog, sampled by [`chunk_rollup`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ChunkDailyRow {
    /// The UTC day sampled.
    pub day: Day,
    /// Live files in the pool (counted once, not per member).
    pub files: u64,
    /// Σ `chunk_files.size` over live files: what the user sees.
    pub logical_bytes: Figure,
    /// Σ piece bytes over the members (reachable pieces only): what the pool stores.
    pub physical_bytes: Figure,
    /// The pool's own traffic for the day.
    pub traffic: Traffic,
    /// The day's modelled cost, `None` when any member has no price or the pool
    /// is empty.
    pub cost: Option<Money>,
    /// One entry per member, ordered by id.
    pub members: Vec<ChunkMemberDay>,
}

/// One day of the chunk history window, as stored in `counters_daily`.
///
/// `files` is Σ `counters_daily.files` over the members that recorded a row on
/// that day. A replicated file therefore appears once per member — the stored
/// row is per member, and the figure that counts a file once is
/// [`ChunkAnalytics::files`](crate::ChunkAnalytics::files).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ChunkDaySummary {
    /// The day.
    pub day: Day,
    /// Σ `counters_daily.files` for the day (the chunk rollup sample).
    pub files: u64,
    /// Σ `counters_daily.logical_bytes` for the day, stamped with the day's start.
    pub logical_bytes: Figure,
    /// That day's piece traffic, summed over the members that recorded any.
    pub traffic: Traffic,
    /// Σ `counters_daily.physical_sampled` for the day.
    pub physical_sampled: Figure,
    /// The model's cost for that day, `None` when a member with traffic has no
    /// price.
    pub cost: Option<Money>,
}

/// Sample the chunk catalog for one day and record its per-member figures.
///
/// Returns the day as it stands now: live files and logical/physical bytes from
/// the chunk tables, traffic from `counters_daily`, cost from `costs`. Writes
/// `physical_sampled`, `logical_bytes` and `files` per member, only once the whole
/// row could be built, so a refused rollup leaves no half-sample behind.
///
/// # Errors
///
/// [`AnalyticsError::MixedCurrencies`] when two priced members disagree on the
/// currency, [`AnalyticsError::ValueTooLarge`] when a sample does not fit the
/// signed 64-bit column (refused, never clamped), and catalog/database failures.
pub fn chunk_rollup(
    conn: &Connection,
    day: Day,
    costs: &CostModel,
    now_ms: u64,
) -> Result<ChunkDailyRow> {
    let analytics = chunk_view(conn, None)?;
    let piece_bytes = member_piece_bytes(conn)?;
    let live_files = member_live_files(conn)?;
    let stored = counters_on(conn, day)?;

    // every member the catalog knows, plus anyone with reachable pieces or a day
    // of traffic that belongs in the report
    let mut members = member_ids(conn)?;
    members.extend(piece_bytes.keys().cloned());
    members.extend(live_files.keys().cloned());
    members.extend(stored.iter().map(|row| row.member_id.clone()));

    let mut rows = Vec::with_capacity(members.len());
    let mut traffic = Traffic::ZERO;
    let mut physical: Option<Figure> = None;
    let mut samples: Vec<(String, u64, u64, u64)> = Vec::with_capacity(members.len());
    for member in members {
        let member_physical =
            Figure::indexed(piece_bytes.get(&member).copied().unwrap_or(0), now_ms);
        let (files, logical) = live_files.get(&member).copied().unwrap_or((0, 0));
        let day_traffic = stored
            .iter()
            .find(|row| row.member_id == member)
            .map_or(Traffic::ZERO, traffic_of);
        let cost = costs.day(&member, member_physical.value, &day_traffic)?;
        rows.push(ChunkMemberDay {
            member: member.clone(),
            files,
            logical_bytes: Figure::catalog(logical, now_ms),
            physical_bytes: member_physical,
            traffic: day_traffic,
            cost,
        });
        traffic = traffic.plus(day_traffic);
        physical = Some(match physical {
            None => member_physical,
            Some(sum) => sum.checked_add(member_physical)?,
        });
        samples.push((member, member_physical.value, logical, files));
    }

    let total = cost::total_cost(rows.iter().map(|row| row.cost.as_ref()))?;
    // turn every sample into its sqlite slot before writing any of them: a value
    // the column cannot hold refuses the whole rollup, not half of it
    let mut prepared = Vec::with_capacity(samples.len());
    for (member, physical_bytes, logical_bytes, files) in samples {
        prepared.push((
            member,
            sample_slot(physical_bytes, "physical_sampled")?,
            sample_slot(logical_bytes, "logical_bytes")?,
            sample_slot(files, "files")?,
        ));
    }
    for (member, physical_slot, logical_slot, files_slot) in prepared {
        store_sample(conn, day, &member, physical_slot, logical_slot, files_slot)?;
    }

    Ok(ChunkDailyRow {
        day,
        files: analytics.files,
        logical_bytes: Figure::catalog(analytics.logical, now_ms),
        physical_bytes: physical.unwrap_or_else(|| Figure::indexed(0, now_ms)),
        traffic,
        cost: total,
        members: rows,
    })
}

/// The chunk model's history window, oldest day first.
///
/// Reads `counters_daily` rows in `from..=to` the way the old [`crate::view`]
/// does, except that the per-day count is `counters_daily.files` (the chunk
/// rollup counter) rather than the v2 `objects` column. Days with no recorded
/// traffic are absent rather than zero: a gap is a day nobody wrote, and a row of
/// zeroes would claim it was sampled.
///
/// # Errors
///
/// [`AnalyticsError::MixedCurrencies`] when the window's priced members disagree
/// on a currency, [`AnalyticsError::InvalidDay`]/[`AnalyticsError::ImpossibleDay`]
/// for an unparseable day row, and catalog/database failures.
pub fn chunk_history(
    conn: &Connection,
    days: u32,
    now_ms: u64,
    costs: &CostModel,
) -> Result<Vec<ChunkDaySummary>> {
    if days == 0 {
        return Ok(Vec::new());
    }
    let Some(today) = Day::from_unix_ms(now_ms) else {
        return Ok(Vec::new());
    };
    let from = today.checked_sub_days(days - 1);
    let rows = counters_between(conn, from, today)?;

    let mut by_day: BTreeMap<Day, Vec<&DailyCounterRow>> = BTreeMap::new();
    for row in &rows {
        by_day.entry(Day::parse(&row.day)?).or_default().push(row);
    }

    let mut summaries = Vec::with_capacity(by_day.len());
    for (day, rows) in by_day {
        let mut traffic = Traffic::ZERO;
        let mut files = 0u64;
        let mut logical: Option<Figure> = None;
        let mut sampled: Option<Figure> = None;
        let mut costs_for_day: Vec<Option<Money>> = Vec::with_capacity(rows.len());
        for row in rows {
            let day_traffic = traffic_of(row);
            traffic = traffic.plus(day_traffic);
            files = files.saturating_add(row.files);
            let logical_figure = Figure::catalog(row.logical_bytes, day.start_ms());
            logical = Some(match logical {
                None => logical_figure,
                Some(sum) => sum.checked_add(logical_figure)?,
            });
            let figure = Figure::indexed(row.physical_sampled, day.start_ms());
            sampled = Some(match sampled {
                None => figure,
                Some(sum) => sum.checked_add(figure)?,
            });
            costs_for_day.push(costs.day(&row.member_id, row.physical_sampled, &day_traffic)?);
        }
        summaries.push(ChunkDaySummary {
            day,
            files,
            logical_bytes: logical.unwrap_or_else(|| Figure::catalog(0, day.start_ms())),
            traffic,
            physical_sampled: sampled.unwrap_or_else(|| Figure::indexed(0, day.start_ms())),
            cost: cost::total_cost(costs_for_day.iter().map(Option::as_ref))?,
        });
    }
    Ok(summaries)
}

// ---------------------------------------------------------------------------
// per-member reads for the rollup
// ---------------------------------------------------------------------------

/// Σ reachable piece bytes per member.
///
/// One row per `chunk_pieces` row of a reachable chunk: raw counts `chunks.size`,
/// EC counts `shard_size_for(chunks.size)` (the ledger's own piece arithmetic).
fn member_piece_bytes(conn: &Connection) -> Result<BTreeMap<String, u64>> {
    let sql = format!(
        "{REACHABLE_CTE}
         SELECT p.member_id AS member_id, p.chunk_id AS chunk_id, c.size AS size,
                c.encoding AS encoding
           FROM chunk_pieces p
           JOIN chunks c ON c.id = p.chunk_id
           JOIN reachable rc ON rc.id = p.chunk_id
          ORDER BY p.member_id"
    );
    let mut statement = conn.prepare(&sql)?;
    let mut rows = statement.query([])?;
    let mut sums: BTreeMap<String, u64> = BTreeMap::new();
    while let Some(row) = rows.next()? {
        let member: String = row.get("member_id")?;
        let chunk: String = row.get("chunk_id")?;
        let size = u64_column(row, "size")?;
        let raw_encoding: String = row.get("encoding")?;
        let bytes = match parse_capacity_encoding(&raw_encoding, &chunk)? {
            s3drive_capacity::ChunkEncoding::Raw => size,
            s3drive_capacity::ChunkEncoding::Ec42 => u64::from(shard_size_for(size)),
        };
        let entry = sums.entry(member).or_insert(0);
        *entry = entry.saturating_add(bytes);
    }
    Ok(sums)
}

/// For each member: how many live files it holds at least one reachable chunk
/// piece of, and the sum of their logical sizes.
///
/// One row per distinct `(file, member)`: a file with three chunks on the same
/// member is one file there, not three.
fn member_live_files(conn: &Connection) -> Result<BTreeMap<String, (u64, u64)>> {
    let mut statement = conn.prepare(
        "SELECT DISTINCT f.file_key AS file_key, f.size AS size, p.member_id AS member_id
           FROM chunk_files f
           JOIN chunk_refs r
             ON r.file_key = f.file_key AND r.generation = f.generation
           JOIN chunk_pieces p ON p.chunk_id = r.chunk_id
          WHERE f.state = 'live'
          ORDER BY p.member_id, f.file_key",
    )?;
    let mut rows = statement.query([])?;
    let mut by_member: BTreeMap<String, (u64, u64)> = BTreeMap::new();
    while let Some(row) = rows.next()? {
        let member: String = row.get("member_id")?;
        let size = u64_column(row, "size")?;
        let entry = by_member.entry(member).or_insert((0, 0));
        entry.0 = entry.0.saturating_add(1);
        entry.1 = entry.1.saturating_add(size);
    }
    Ok(by_member)
}

fn member_ids(conn: &Connection) -> Result<BTreeSet<String>> {
    let mut statement = conn.prepare("SELECT id FROM members")?;
    let mut rows = statement.query([])?;
    let mut ids = BTreeSet::new();
    while let Some(row) = rows.next()? {
        ids.insert(row.get::<_, String>(0)?);
    }
    Ok(ids)
}

// ---------------------------------------------------------------------------
// counters_daily
// ---------------------------------------------------------------------------

/// One day's counter rows, one per member, ordered by member.
fn counters_on(conn: &Connection, day: Day) -> Result<Vec<DailyCounterRow>> {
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
/// `None` for `from` means "from the beginning" (the empty string sorts first).
fn counters_between(conn: &Connection, from: Option<Day>, to: Day) -> Result<Vec<DailyCounterRow>> {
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

/// One stored row's traffic counters as [`Traffic`].
fn traffic_of(row: &DailyCounterRow) -> Traffic {
    Traffic {
        puts: row.puts,
        gets: row.gets,
        deletes: row.deletes,
        bytes_written: row.bytes_written,
        bytes_read: row.bytes_read,
    }
}

/// Record this rollup's sample for one member, leaving traffic and `objects` alone.
fn store_sample(
    conn: &Connection,
    day: Day,
    member: &str,
    physical_slot: i64,
    logical_slot: i64,
    files_slot: i64,
) -> Result<()> {
    conn.execute(
        "INSERT INTO counters_daily
             (day, member_id, physical_sampled, logical_bytes, files)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(day, member_id) DO UPDATE SET
             physical_sampled = excluded.physical_sampled,
             logical_bytes = excluded.logical_bytes,
             files = excluded.files",
        rusqlite::params![
            day.to_string(),
            member,
            physical_slot,
            logical_slot,
            files_slot,
        ],
    )?;
    Ok(())
}

/// One sampled figure as the signed 64-bit integer `counters_daily` stores.
fn sample_slot(value: u64, column: &'static str) -> Result<i64> {
    i64::try_from(value).map_err(|_| AnalyticsError::ValueTooLarge {
        table: "counters_daily",
        column,
        value,
    })
}
