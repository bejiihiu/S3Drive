//! The day's traffic per member: the one writer of `counters_daily`'s traffic
//! columns.
//!
//! `s3drive-analytics` reads this table and owns the *sample* columns
//! (`physical_sampled`, `logical_bytes`, `objects`); the store owns the traffic
//! (`puts`, `gets`, `deletes`, `bytes_written`, `bytes_read`) because the store is the
//! only thing that knows an operation happened. The two halves touch disjoint columns on
//! purpose: a rollup must never be able to zero somebody else's count, and this module
//! must never overwrite a sample.
//!
//! ## Why it is a delta, not a set
//!
//! The store batches. A put's counters are added inside the transaction that already
//! commits the put (no extra transaction), and a day of reads is carried in memory and
//! added by the next commit or the clean close. So the only operation here is "add this
//! much to that member's row for that day", which is an upsert on the primary key and
//! costs nothing extra when the caller already holds a transaction.
//!
//! ## Days are UTC text
//!
//! The column is `YYYY-MM-DD` in UTC (`s3drive_utils::utc_day`), the same string
//! `s3drive_analytics::Day` parses. A local day would make two machines disagree about
//! which row an operation belongs to.

use rusqlite::Connection;

use super::error::{FederationError, Result};

/// One operation's worth of traffic, per member.
///
/// Counts and bytes both, because a cost model prices both: a request and a gigabyte are
/// two different numbers on a bill.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Traffic {
    /// Puts that committed.
    pub puts: u64,
    /// Reads served (whole or range).
    pub gets: u64,
    /// Copies the pool deleted.
    pub deletes: u64,
    /// Bytes the pool wrote to the member.
    pub bytes_written: u64,
    /// Bytes the pool read from the member.
    pub bytes_read: u64,
}

impl Traffic {
    /// The traffic of one committed put of `size` bytes.
    #[must_use]
    pub fn put(size: u64) -> Self {
        Self {
            puts: 1,
            bytes_written: size,
            ..Self::default()
        }
    }

    /// The traffic of one delete.
    #[must_use]
    pub fn delete() -> Self {
        Self {
            deletes: 1,
            ..Self::default()
        }
    }

    /// The traffic of one served read of `bytes` bytes.
    #[must_use]
    pub fn read(bytes: u64) -> Self {
        Self {
            gets: 1,
            bytes_read: bytes,
            ..Self::default()
        }
    }

    /// Did this delta move anything? A no-op delta writes no row.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.puts == 0
            && self.gets == 0
            && self.deletes == 0
            && self.bytes_written == 0
            && self.bytes_read == 0
    }

    /// Add two deltas, saturating: a counter that wrapped would turn a busy row into a
    /// corrupt one.
    #[must_use]
    pub fn plus(self, other: Self) -> Self {
        Self {
            puts: self.puts.saturating_add(other.puts),
            gets: self.gets.saturating_add(other.gets),
            deletes: self.deletes.saturating_add(other.deletes),
            bytes_written: self.bytes_written.saturating_add(other.bytes_written),
            bytes_read: self.bytes_read.saturating_add(other.bytes_read),
        }
    }
}

/// Add `delta` to `member`'s row for `day`, creating the row when it is the first
/// operation of that day.
///
/// The row's sample columns are left at their defaults by the insert and untouched by the
/// update: the store never writes a sample, and `counters_daily`'s `ON CONFLICT` target is
/// only the five traffic columns.
///
/// # Errors
///
/// [`FederationError::TimestampOutOfRange`] for a count that does not fit sqlite's signed
/// integer, and sqlite failures.
pub fn add(conn: &Connection, day: &str, member: &str, delta: &Traffic) -> Result<()> {
    if delta.is_empty() {
        return Ok(());
    }
    conn.execute(
        "INSERT INTO counters_daily
             (day, member_id, puts, gets, deletes, bytes_written, bytes_read)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
         ON CONFLICT(day, member_id) DO UPDATE SET
             puts = puts + excluded.puts,
             gets = gets + excluded.gets,
             deletes = deletes + excluded.deletes,
             bytes_written = bytes_written + excluded.bytes_written,
             bytes_read = bytes_read + excluded.bytes_read",
        rusqlite::params![
            day,
            member,
            fits(delta.puts, "puts")?,
            fits(delta.gets, "gets")?,
            fits(delta.deletes, "deletes")?,
            fits(delta.bytes_written, "bytes_written")?,
            fits(delta.bytes_read, "bytes_read")?,
        ],
    )?;
    Ok(())
}

/// One counter as the signed 64-bit integer the column stores.
fn fits(value: u64, column: &'static str) -> Result<i64> {
    i64::try_from(value).map_err(|_| FederationError::CounterOutOfRange { column, value })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn catalog() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(super::super::schema::MIGRATION_V1)
            .unwrap();
        conn
    }

    fn stored(conn: &Connection, day: &str, member: &str) -> (i64, i64, i64, i64, i64) {
        conn.query_row(
            "SELECT puts, gets, deletes, bytes_written, bytes_read
               FROM counters_daily WHERE day = ?1 AND member_id = ?2",
            rusqlite::params![day, member],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )
        .unwrap()
    }

    /// Two puts on one day are one row of two, and a second day is a second row: the
    /// counter is a delta, not a set.
    #[test]
    fn deltas_add_up_per_day_and_per_member() {
        let conn = catalog();
        add(&conn, "2026-12-20", "aws", &Traffic::put(10)).unwrap();
        add(&conn, "2026-12-20", "aws", &Traffic::put(5)).unwrap();
        add(&conn, "2026-12-20", "aws", &Traffic::read(7)).unwrap();
        add(&conn, "2026-12-20", "aws", &Traffic::delete()).unwrap();
        add(&conn, "2026-12-21", "aws", &Traffic::read(1)).unwrap();
        add(&conn, "2026-12-20", "r2", &Traffic::put(3)).unwrap();

        assert_eq!(stored(&conn, "2026-12-20", "aws"), (2, 1, 1, 15, 7));
        assert_eq!(stored(&conn, "2026-12-21", "aws"), (0, 1, 0, 0, 1));
        assert_eq!(stored(&conn, "2026-12-20", "r2"), (1, 0, 0, 3, 0));
    }

    /// An empty delta writes no row, so a flush with nothing to say costs nothing.
    #[test]
    fn a_noop_delta_creates_nothing() {
        let conn = catalog();
        add(&conn, "2026-12-20", "aws", &Traffic::default()).unwrap();
        let rows: i64 = conn
            .query_row("SELECT COUNT(*) FROM counters_daily", [], |row| row.get(0))
            .unwrap();
        assert_eq!(rows, 0);
    }
}
