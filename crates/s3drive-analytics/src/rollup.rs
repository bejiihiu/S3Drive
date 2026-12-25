//! One day of the pool, sampled: what it holds now and what it moved that day.
//!
//! The numbers come from two places and stay apart:
//!
//! - **the catalog as it is now** — live objects, and the copies of them. Object
//!   count and both byte figures are a *sample taken at rollup time*, not a
//!   history: the catalog keeps no per-day object history, and inventing one from
//!   the journal would be a second copy of the catalog.
//! - **`counters_daily`** — exact traffic for that day, written by the store as it
//!   did the work.
//!
//! The one thing this module writes is its own sample: `physical_sampled`,
//! `logical_bytes` and `objects` per member, which is what makes yesterday's usage
//! readable tomorrow. The traffic columns belong to the store, so the upsert names
//! only its own three columns and leaves `puts`/`gets`/`deletes`/bytes alone — a
//! rollup must never be able to zero somebody else's count.

use std::collections::BTreeSet;

use rusqlite::Connection;

use crate::cost::{self, CostModel};
use crate::day::Day;
use crate::error::{AnalyticsError, Result};
use crate::figure::{Figure, Money};
use crate::read;
use crate::traffic::Traffic;

/// One member's part of a day.
///
/// This is the design's per-member rollup row, with the object count and both byte
/// figures sampled at rollup time and the cost that the operator's prices make of
/// them.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct MemberDay {
    /// Which member.
    pub member: String,
    /// Live objects with a copy here.
    pub objects: u64,
    /// Σ `objects.size` over those objects. Labelled [`crate::FigureSource::Catalog`]
    /// and per member on purpose: summing it across members would multiply
    /// replication, which is the pool figure's job to avoid.
    pub logical_bytes: Figure,
    /// Σ `locations.member_size` — what this member actually stores.
    pub physical_bytes: Figure,
    /// That day's traffic at this member.
    pub traffic: Traffic,
    /// The day's modelled cost, `None` when the operator stated no price for this
    /// member.
    pub cost: Option<Money>,
}

/// One day of the pool: the sample plus every member's part of it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct DailyRow {
    /// The UTC day sampled.
    pub day: Day,
    /// Live objects in the pool.
    pub objects: u64,
    /// Σ `objects.size` over live objects — what the user sees, replication
    /// excluded.
    pub logical_bytes: Figure,
    /// Σ `locations.member_size` over live objects — what the pool really stores,
    /// replication included.
    pub physical_bytes: Figure,
    /// The pool's own traffic for the day.
    pub traffic: Traffic,
    /// The day's modelled cost, `None` when any member has no price (a partial sum
    /// is not a total) or when the pool is empty.
    pub cost: Option<Money>,
    /// One entry per member, ordered by id.
    pub members: Vec<MemberDay>,
}

/// Sample a day and record its figures.
///
/// Returns the day as it stands now: object count and logical/physical bytes from
/// the live catalog, traffic from `counters_daily`, cost from `costs`. A day with
/// no rows at all — a fresh pool, a day nobody touched — is a row of zeroes, not an
/// error.
///
/// Writes `counters_daily.physical_sampled`, `.logical_bytes` and `.objects` for
/// every member named by the catalog or by that day's counters, and nothing else —
/// and only once the whole row could be built, so a refused rollup leaves no
/// half-sample behind.
///
/// # Errors
///
/// [`AnalyticsError::MixedCurrencies`] when two priced members disagree on the
/// currency — the rollup itself is refused rather than storing bytes with a cost
/// nobody can add up. [`AnalyticsError::ValueTooLarge`] when a figure does not fit
/// the signed 64-bit column it is stored in, rather than clamping it. Catalog and
/// database failures are passed through.
pub fn rollup(conn: &Connection, day: Day, costs: &CostModel, now_ms: u64) -> Result<DailyRow> {
    let live = read::live_usage(conn)?;
    let usage = read::usage_by_member(conn)?;
    let stored = read::counters_on(conn, day)?;

    // every member the catalog knows, plus anyone the counters remember: a member
    // that was detached still has a day of traffic that belongs in the report
    let mut members: BTreeSet<String> = read::member_facts(conn)?
        .into_iter()
        .map(|facts| facts.id)
        .collect();
    members.extend(usage.keys().cloned());
    members.extend(stored.iter().map(|row| row.member_id.clone()));

    let mut rows = Vec::with_capacity(members.len());
    let mut traffic = Traffic::ZERO;
    let mut physical: Option<Figure> = None;
    let mut samples: Vec<(String, u64, u64, u64)> = Vec::with_capacity(members.len());
    for member in members {
        let held = usage.get(&member).copied().unwrap_or_default();
        let day_traffic = stored
            .iter()
            .find(|row| row.member_id == member)
            .map_or(Traffic::ZERO, read::traffic_of);
        let member_physical = Figure::indexed(held.physical_bytes, now_ms);
        let cost = costs.day(&member, member_physical.value, &day_traffic)?;
        rows.push(MemberDay {
            objects: held.copies,
            logical_bytes: Figure::catalog(held.logical_bytes, now_ms),
            physical_bytes: member_physical,
            traffic: day_traffic,
            cost,
            member: member.clone(),
        });
        traffic = traffic.plus(day_traffic);
        physical = Some(match physical {
            None => member_physical,
            Some(sum) => sum.checked_add(member_physical)?,
        });
        samples.push((
            member,
            member_physical.value,
            held.logical_bytes,
            held.copies,
        ));
    }

    let total = cost::total_cost(rows.iter().map(|row| row.cost.as_ref()))?;
    for (member, physical_bytes, logical_bytes, objects) in samples {
        store_sample(conn, day, &member, physical_bytes, logical_bytes, objects)?;
    }

    Ok(DailyRow {
        day,
        objects: live.objects,
        logical_bytes: Figure::catalog(live.logical_bytes, now_ms),
        physical_bytes: physical.unwrap_or_else(|| Figure::indexed(0, now_ms)),
        traffic,
        cost: total,
        members: rows,
    })
}

/// Record this rollup's sample for one member.
///
/// `ON CONFLICT` keeps the traffic columns of an existing row: a rollup brings its
/// own three numbers and touches nobody else's.
fn store_sample(
    conn: &Connection,
    day: Day,
    member: &str,
    physical_bytes: u64,
    logical_bytes: u64,
    objects: u64,
) -> Result<()> {
    conn.execute(
        "INSERT INTO counters_daily
             (day, member_id, physical_sampled, logical_bytes, objects)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(day, member_id) DO UPDATE SET
             physical_sampled = excluded.physical_sampled,
             logical_bytes = excluded.logical_bytes,
             objects = excluded.objects",
        rusqlite::params![
            day.to_string(),
            member,
            sample_slot(physical_bytes, "physical_sampled")?,
            sample_slot(logical_bytes, "logical_bytes")?,
            sample_slot(objects, "objects")?,
        ],
    )?;
    Ok(())
}

/// One sampled figure as the signed 64-bit integer `counters_daily` stores.
///
/// Past `i64::MAX` the rollup is refused rather than clamped: a clamped sample is a
/// number that never was, and history is read months later by somebody who cannot
/// tell it from the truth.
fn sample_slot(value: u64, column: &'static str) -> Result<i64> {
    i64::try_from(value).map_err(|_| AnalyticsError::ValueTooLarge {
        table: "counters_daily",
        column,
        value,
    })
}
