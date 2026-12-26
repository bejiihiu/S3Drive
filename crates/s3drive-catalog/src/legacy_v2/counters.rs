//! Counter and capacity rows of a v2 catalog: `capacity`,
//! `placement_counters` and `counters_daily`. Same rules as `rows`: every
//! value is validated on the way out and a bad row is a typed
//! [`LegacyError::CorruptRow`](super::LegacyError::CorruptRow).

use rusqlite::Row;

use crate::pool::model::validate_member_id;

use super::{LegacyError, cell, corrupt, opt_u64_of, u64_of};

/// One row of `capacity`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegacyCapacity {
    /// Member the numbers belong to.
    pub member_id: String,
    /// Provider-reported used bytes.
    pub reported_used: Option<u64>,
    /// When the provider figure is from.
    pub reported_at_ms: Option<u64>,
    /// Where the figure came from.
    pub reported_source: String,
    /// Old ledger sum (replaced by piece bytes in v3).
    pub indexed_used: u64,
    /// Reserve floor kept for the member.
    pub reserve_floor: u64,
}

impl LegacyCapacity {
    pub(super) fn from_row(row: &Row<'_>) -> Result<Self, LegacyError> {
        const TABLE: &str = "capacity";
        let member_id: String = cell(row, "member_id", TABLE, "?")?;
        validate_member_id(&member_id)
            .map_err(|error| corrupt(TABLE, &member_id, error.to_string()))?;
        Ok(Self {
            reported_used: opt_u64_of(
                cell(row, "reported_used", TABLE, &member_id)?,
                TABLE,
                &member_id,
                "reported_used",
            )?,
            reported_at_ms: opt_u64_of(
                cell(row, "reported_at_ms", TABLE, &member_id)?,
                TABLE,
                &member_id,
                "reported_at_ms",
            )?,
            reported_source: cell(row, "reported_source", TABLE, &member_id)?,
            indexed_used: u64_of(
                cell(row, "indexed_used", TABLE, &member_id)?,
                TABLE,
                &member_id,
                "indexed_used",
            )?,
            reserve_floor: u64_of(
                cell(row, "reserve_floor", TABLE, &member_id)?,
                TABLE,
                &member_id,
                "reserve_floor",
            )?,
            member_id,
        })
    }
}

/// One row of `placement_counters` (v2's object counter).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegacyPlacementCounter {
    /// Member the counter belongs to.
    pub member_id: String,
    /// Objects placed since the counter was created.
    pub objects: u64,
    /// Last placement time.
    pub last_placed_ms: Option<u64>,
}

impl LegacyPlacementCounter {
    pub(super) fn from_row(row: &Row<'_>) -> Result<Self, LegacyError> {
        const TABLE: &str = "placement_counters";
        let member_id: String = cell(row, "member_id", TABLE, "?")?;
        validate_member_id(&member_id)
            .map_err(|error| corrupt(TABLE, &member_id, error.to_string()))?;
        Ok(Self {
            objects: u64_of(
                cell(row, "objects", TABLE, &member_id)?,
                TABLE,
                &member_id,
                "objects",
            )?,
            last_placed_ms: opt_u64_of(
                cell(row, "last_placed_ms", TABLE, &member_id)?,
                TABLE,
                &member_id,
                "last_placed_ms",
            )?,
            member_id,
        })
    }
}

/// One row of `counters_daily` (v2 traffic and rollup sample).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegacyDailyCounter {
    /// UTC day, `YYYY-MM-DD`.
    pub day: String,
    /// Member the traffic belongs to.
    pub member_id: String,
    /// Object puts that day.
    pub puts: u64,
    /// Object gets that day.
    pub gets: u64,
    /// Object deletes that day.
    pub deletes: u64,
    /// Bytes written that day.
    pub bytes_written: u64,
    /// Bytes read that day.
    pub bytes_read: u64,
    /// Physical bytes sampled at rollup time.
    pub physical_sampled: u64,
    /// Logical bytes sampled at rollup time.
    pub logical_bytes: u64,
    /// Objects sampled at rollup time.
    pub objects: u64,
}

impl LegacyDailyCounter {
    pub(super) fn from_row(row: &Row<'_>) -> Result<Self, LegacyError> {
        const TABLE: &str = "counters_daily";
        let day: String = cell(row, "day", TABLE, "?")?;
        let member_id: String = cell(row, "member_id", TABLE, "?")?;
        let id = format!("{day}@{member_id}");
        validate_day(&day).map_err(|reason| corrupt(TABLE, &id, reason))?;
        validate_member_id(&member_id).map_err(|error| corrupt(TABLE, &id, error.to_string()))?;
        Ok(Self {
            puts: u64_of(cell(row, "puts", TABLE, &id)?, TABLE, &id, "puts")?,
            gets: u64_of(cell(row, "gets", TABLE, &id)?, TABLE, &id, "gets")?,
            deletes: u64_of(cell(row, "deletes", TABLE, &id)?, TABLE, &id, "deletes")?,
            bytes_written: u64_of(
                cell(row, "bytes_written", TABLE, &id)?,
                TABLE,
                &id,
                "bytes_written",
            )?,
            bytes_read: u64_of(
                cell(row, "bytes_read", TABLE, &id)?,
                TABLE,
                &id,
                "bytes_read",
            )?,
            physical_sampled: u64_of(
                cell(row, "physical_sampled", TABLE, &id)?,
                TABLE,
                &id,
                "physical_sampled",
            )?,
            logical_bytes: u64_of(
                cell(row, "logical_bytes", TABLE, &id)?,
                TABLE,
                &id,
                "logical_bytes",
            )?,
            objects: u64_of(cell(row, "objects", TABLE, &id)?, TABLE, &id, "objects")?,
            day,
            member_id,
        })
    }
}

/// Refuse a day that is not the `YYYY-MM-DD` spelling the rollup wrote.
fn validate_day(day: &str) -> Result<(), String> {
    let bytes = day.as_bytes();
    let shaped = bytes.len() == 10
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && bytes
            .iter()
            .enumerate()
            .all(|(index, byte)| index == 4 || index == 7 || byte.is_ascii_digit());
    if shaped {
        Ok(())
    } else {
        Err(format!("day {day:?} is not YYYY-MM-DD"))
    }
}
