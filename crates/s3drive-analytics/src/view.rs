//! What a pool can honestly say about itself right now, and what it did per day.
//!
//! Every field of [`PoolAnalytics`] is either measured from the catalog or marked as
//! somebody else's number ([`FigureSource::Local`](crate::FigureSource::Local) for the
//! cache). Three of them are
//! allowed to be absent, and the absence is the answer:
//!
//! - `configured` is `None` when no member states a capacity limit. A pool that
//!   cannot say how big it is cannot say how much is left either, and printing zero
//!   would read as "full".
//! - `physical_reported` is `None` unless **every** member's provider stated a
//!   figure. A partial sum would look like a total.
//! - `available` is `None` for the same reason as `configured`, and it is the
//!   quota-mode arithmetic: the mode lives in the configuration document, which this
//!   crate never sees.

use std::collections::BTreeMap;

use rusqlite::Connection;
use s3drive_capacity::{MemberCapacity, PoolLimits, ReportedUsage, UsageSource, free_of};
use s3drive_catalog::federation::model::DailyCounterRow;
use s3drive_pool::MemberId;

use crate::cost::{self, CostModel};
use crate::day::Day;
use crate::error::{AnalyticsError, Result};
use crate::figure::{Figure, Money};
use crate::read;
use crate::traffic::Traffic;

/// What to report on: how many days of history, as of when, at whose prices.
///
/// `days` includes today, so `90` is the retention window and the length of the
/// table at once. `0` means "no history table at all".
#[derive(Debug, Clone)]
pub struct ViewRequest<'a> {
    /// How many days of history to read, today included.
    pub days: u32,
    /// The caller's clock, in milliseconds since the unix epoch. This crate never
    /// reads one, and the day window is computed from this.
    pub now_ms: u64,
    /// The operator's prices. An empty model means "no cost column".
    pub costs: &'a CostModel,
    /// What the local cache holds, when the caller can ask it.
    ///
    /// The cache crate accounts per mount, so this figure belongs to one volume and
    /// is never added to a pool number: it arrives already labelled
    /// [`FigureSource::Local`](crate::FigureSource::Local).
    pub cached_locally: Option<Figure>,
}

impl<'a> ViewRequest<'a> {
    /// A request for the last `days` days with no cost table and no cache figure.
    #[must_use]
    pub fn new(days: u32, now_ms: u64, costs: &'a CostModel) -> Self {
        Self {
            days,
            now_ms,
            costs,
            cached_locally: None,
        }
    }

    /// The same request with the cache's figure attached.
    #[must_use]
    pub fn with_cache(mut self, cached: Figure) -> Self {
        self.cached_locally = Some(cached);
        self
    }
}

/// One day of the history table: the stored sample and the model's price for it.
///
/// Every figure here is what the rollup wrote for that day, never a reading of the
/// live catalog: that is the whole point of the stored sample, and the live numbers
/// are [`PoolAnalytics::logical`] and [`PoolAnalytics::physical_indexed`].
///
/// `counters_daily` holds one row per member, so the object count and the logical
/// bytes are *added up over the members that recorded a row*. A replicated object
/// therefore appears once per member — the row is per member because that is the
/// shape the catalog stores, and the figure that counts a file once is the live
/// one.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct DaySummary {
    /// The day.
    pub day: Day,
    /// Live objects with a copy on any member that day, summed per member.
    pub objects: u64,
    /// Σ `counters_daily.logical_bytes` for the day — Σ `objects.size` over the live
    /// objects each member held, labelled [`crate::FigureSource::Catalog`] and
    /// stamped with the day it was sampled on (the catalog keeps the day, not the
    /// second).
    pub logical_bytes: Figure,
    /// That day's traffic, summed over the members that recorded any.
    pub traffic: Traffic,
    /// Σ `counters_daily.physical_sampled` for the day — the sample the rollup took,
    /// not a measurement taken now.
    pub physical_sampled: Figure,
    /// The model's cost for that day, `None` when a member that recorded traffic has
    /// no price.
    pub cost: Option<Money>,
}

/// The pool as it stands, plus the history window.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct PoolAnalytics {
    /// Σ configured capacity limits, `None` when no member states one.
    pub configured: Option<Figure>,
    /// Σ `objects.size` over live objects: what a user sees.
    pub logical: Figure,
    /// Σ `locations.member_size` over live objects: what the pool stores, replication
    /// included.
    pub physical_indexed: Figure,
    /// Σ of the members' provider figures, only when every member stated one.
    pub physical_reported: Option<Figure>,
    /// Bytes that may still be written, by the quota-mode arithmetic over the
    /// configured limits. `None` when nothing states a limit. The mode and its
    /// reserve live in the configuration document, so a `provider` or `virtual` pool
    /// has to be asked through `pool capacity`.
    pub available: Option<u64>,
    /// How many members the catalog holds.
    pub members: u64,
    /// Live objects.
    pub objects: u64,
    /// Multipart uploads the catalog still has open.
    pub pending_uploads: u64,
    /// Open `move` intents: work a rebalance has not finished.
    pub pending_migrations: u64,
    /// Members whose health is not `healthy` (degraded, offline, full, read-only —
    /// one count; `pool status` has the breakdown).
    pub degraded_members: u16,
    /// What the local cache holds, per mount, when the caller passed it in.
    pub cached_locally: Option<Figure>,
    /// The history window, oldest first. Days with no recorded traffic are absent
    /// rather than zero: a gap in the table is a day nobody wrote to the pool, and a
    /// row of zeroes would claim it was sampled.
    pub days: Vec<DaySummary>,
}

/// Read the pool's current numbers and its history window.
///
/// Reads only: no member is called, no row is written, no clock is read beyond the
/// `now_ms` the caller supplied.
///
/// # Errors
///
/// [`AnalyticsError::MixedCurrencies`] when the history window's members disagree on
/// a currency, [`AnalyticsError::InvalidMemberId`] for a member id the pool crate
/// would not accept, and catalog/database failures.
pub fn view(conn: &Connection, request: ViewRequest<'_>) -> Result<PoolAnalytics> {
    let live = read::live_usage(conn)?;
    let usage = read::usage_by_member(conn)?;
    let facts = read::member_facts(conn)?;
    let now = request.now_ms;

    let configured = Figure::total(
        facts
            .iter()
            .filter_map(|member| member.capacity_limit)
            .map(|limit| Figure::configured(limit, now)),
    )?;

    let physical_indexed = Figure::total(
        facts
            .iter()
            .map(|member| Figure::indexed(member_bytes(&usage, &member.id), now)),
    )?
    .unwrap_or_else(|| Figure::indexed(0, now));

    let reported = reported_total(&facts)?;
    let available = match &configured {
        Some(_) => Some(available_bytes(&facts, &usage)?),
        None => None,
    };
    let degraded_members =
        u16::try_from(facts.iter().filter(|member| !member.healthy).count()).unwrap_or(u16::MAX);

    Ok(PoolAnalytics {
        configured,
        logical: Figure::catalog(live.logical_bytes, now),
        physical_indexed,
        physical_reported: reported,
        available,
        members: u64::try_from(facts.len()).unwrap_or(u64::MAX),
        objects: live.objects,
        pending_uploads: read::pending_uploads(conn)?,
        pending_migrations: read::pending_migrations(conn)?,
        degraded_members,
        cached_locally: request.cached_locally,
        days: history(conn, &request)?,
    })
}

/// One member's physical bytes from the usage map.
fn member_bytes(usage: &BTreeMap<String, read::MemberUsage>, member: &str) -> u64 {
    usage.get(member).map_or(0, |held| held.physical_bytes)
}

/// The provider figure for the whole pool: every member or nothing.
fn reported_total(facts: &[read::MemberFacts]) -> Result<Option<Figure>> {
    if facts.is_empty() || facts.iter().any(|member| member.reported.is_none()) {
        return Ok(None);
    }
    Figure::total(
        facts
            .iter()
            .filter_map(|member| member.reported)
            .map(|(value, at_ms)| Figure::reported(value, at_ms)),
    )
}

/// Bytes still writable, by the capacity crate's own arithmetic.
///
/// The used side is recomputed from `locations` rather than taken from
/// `capacity.indexed_used`, so a ledger that has drifted from the locations cannot
/// turn into free space: the report and the admission path disagree loudly instead
/// of quietly. Comparing the two is `doctor`'s job, not this report's.
///
/// # Errors
///
/// [`AnalyticsError::InvalidMemberId`] for an id in the `members` table that the pool
/// crate would refuse: skipping it would quietly raise the free figure, which is the
/// one direction a capacity number must not move by accident.
fn available_bytes(
    facts: &[read::MemberFacts],
    usage: &BTreeMap<String, read::MemberUsage>,
) -> Result<u64> {
    let limits = PoolLimits::default();
    let mut available = 0u64;
    for member in facts {
        let id = MemberId::new(&member.id).map_err(|_| AnalyticsError::InvalidMemberId {
            raw: member.id.clone(),
        })?;
        let capacity = MemberCapacity {
            id,
            limit: member.capacity_limit,
            provider_total: None,
            indexed_used: member_bytes(usage, &member.id),
            // the label only distinguishes a provider metric from a quota read, and
            // this crate keeps the value and its age rather than the catalog's own
            // spelling of which mechanism produced it (`pool status` prints that one)
            reported_usage: member.reported.map(|(value, at_ms)| ReportedUsage {
                value,
                source: UsageSource::ProviderMetrics,
                at_ms,
            }),
            reserved: member.reserved,
            pending_uploads: member.pending_uploads,
            reserve_floor: member.reserve_floor,
        };
        available = available.saturating_add(free_of(&capacity, &limits));
    }
    Ok(available)
}

/// The stored history of the requested window, oldest day first.
fn history(conn: &Connection, request: &ViewRequest<'_>) -> Result<Vec<DaySummary>> {
    if request.days == 0 {
        return Ok(Vec::new());
    }
    let Some(today) = Day::from_unix_ms(request.now_ms) else {
        return Ok(Vec::new());
    };
    let from = today.checked_sub_days(request.days - 1);
    let rows = read::counters_between(conn, from, today)?;

    let mut by_day: BTreeMap<Day, Vec<&DailyCounterRow>> = BTreeMap::new();
    for row in &rows {
        // a row whose day cannot be parsed is a row this build cannot place in a
        // calendar, and guessing where it belongs is how a history table lies
        by_day.entry(Day::parse(&row.day)?).or_default().push(row);
    }

    let mut days = Vec::with_capacity(by_day.len());
    for (day, rows) in by_day {
        let mut traffic = Traffic::ZERO;
        let mut objects = 0u64;
        let mut logical: Option<Figure> = None;
        let mut sampled: Option<Figure> = None;
        let mut costs: Vec<Option<Money>> = Vec::with_capacity(rows.len());
        for row in rows {
            let day_traffic = read::traffic_of(row);
            traffic = traffic.plus(day_traffic);
            objects = objects.saturating_add(row.objects);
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
            costs.push(
                request
                    .costs
                    .day(&row.member_id, row.physical_sampled, &day_traffic)?,
            );
        }
        days.push(DaySummary {
            day,
            objects,
            logical_bytes: logical.unwrap_or_else(|| Figure::catalog(0, day.start_ms())),
            traffic,
            physical_sampled: sampled.unwrap_or_else(|| Figure::indexed(0, day.start_ms())),
            cost: cost::total_cost(costs.iter().map(Option::as_ref))?,
        });
    }
    Ok(days)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn a_member_fact_without_a_provider_figure_keeps_the_pool_figure_absent() {
        let facts = [
            read::MemberFacts {
                id: "a".to_owned(),
                healthy: true,
                capacity_limit: Some(100),
                reserve_floor: 0,
                reported: Some((10, 5)),
                reserved: 0,
                pending_uploads: 0,
            },
            read::MemberFacts {
                id: "b".to_owned(),
                healthy: true,
                capacity_limit: Some(100),
                reserve_floor: 0,
                reported: None,
                reserved: 0,
                pending_uploads: 0,
            },
        ];
        assert_eq!(reported_total(&facts).unwrap(), None);
        assert_eq!(
            reported_total(&facts[..1]).unwrap(),
            Some(Figure::reported(10, 5))
        );
        assert_eq!(reported_total(&[]).unwrap(), None);
    }
}
