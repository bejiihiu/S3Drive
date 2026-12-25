//! Pruning the daily history, by explicit call and never by a timer.
//!
//! `[pool.metadata] analytics_days` (90 by default) is the promise: the history
//! keeps that many days and no more. Keeping it is a call the CLI makes — `pool
//! analytics` prunes to the window on its own run, and prints the window it stamped
//! into the catalog — never a timer: this crate has no daemon, no interval and no
//! thread, and a mount that happened to be idle is not a place where history should
//! disappear behind the operator's back.
//!
//! The pruning call returns how many rows went, so a maintenance command can print
//! "pruned 12 rows" or "nothing to prune" instead of a shrug.

use rusqlite::Connection;

use crate::day::Day;
use crate::error::{AnalyticsError, Result};

/// How many days of history the product keeps when the document says nothing.
///
/// The same number `[pool.metadata] analytics_days` defaults to: a quarter of a
/// year is enough to see a bill's shape, and the table is one row per member per
/// day, so 90 days of a six-member pool is 540 rows.
pub const DEFAULT_ANALYTICS_DAYS: u32 = 90;

/// Delete the days that fall out of the window, and say how many rows went.
///
/// The window is `keep_days` days ending at `through` inclusive: `prune(conn, 90,
/// today)` keeps today and the 89 days before it. A pool that is older than the
/// catalogue's own epoch is unaffected — rows outside the window are the only ones
/// touched.
///
/// # Errors
///
/// [`AnalyticsError::ZeroRetentionWindow`] for `keep_days == 0`, which would empty
/// the history, and database failures.
pub fn prune(conn: &Connection, keep_days: u32, through: Day) -> Result<u64> {
    if keep_days == 0 {
        return Err(AnalyticsError::ZeroRetentionWindow);
    }
    // the window reaches before year 1: nothing can be older than it, so there is
    // nothing to delete rather than "delete everything"
    let Some(oldest_kept) = through.checked_sub_days(keep_days - 1) else {
        return Ok(0);
    };
    // days are zero-padded text in the column, so the comparison is chronological;
    // parsing every row to compare dates would be the same order with more work
    let deleted = conn.execute(
        "DELETE FROM counters_daily WHERE day < ?1",
        rusqlite::params![oldest_kept.to_string()],
    )?;
    u64::try_from(deleted).map_err(|_| AnalyticsError::UnreadableColumn {
        table: "counters_daily",
        column: "rows",
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn the_window_counts_the_last_day_in() {
        // `through - (keep - 1)` is the oldest day kept: keep 3, so the oldest is
        // two days back
        let through = Day::new(2026, 12, 25).unwrap();
        assert_eq!(
            through.checked_sub_days(3 - 1),
            Some(Day::new(2026, 12, 23).unwrap())
        );
        assert_eq!(DEFAULT_ANALYTICS_DAYS, 90);
    }

    #[test]
    fn a_zero_window_is_refused_before_anything_is_deleted() {
        let conn = Connection::open_in_memory().unwrap();
        let refused = prune(&conn, 0, Day::new(2026, 12, 25).unwrap()).unwrap_err();
        assert!(matches!(refused, AnalyticsError::ZeroRetentionWindow));
    }
}
