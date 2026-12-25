//! A day of our own traffic counters, exact by construction.
//!
//! These are the only numbers in the report that are facts rather than samples:
//! `counters_daily` is written by the store as it does the work, so "1 402 puts"
//! is a count of calls we made, not an estimate from a byte total.
//!
//! Every addition saturates. Two days of `u64::MAX` puts is a report with a bug in
//! it, not a reason to wrap to zero and show an empty day.

use serde::Serialize;

/// One day's traffic on one member — or on the whole pool, once summed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct Traffic {
    /// Writes that landed (single PUTs and completed multipart uploads).
    pub puts: u64,
    /// Reads served.
    pub gets: u64,
    /// Deletes issued.
    pub deletes: u64,
    /// Bytes written to the member.
    pub bytes_written: u64,
    /// Bytes read from the member: the number an egress price multiplies.
    pub bytes_read: u64,
}

impl Traffic {
    /// Nothing happened.
    pub const ZERO: Self = Self {
        puts: 0,
        gets: 0,
        deletes: 0,
        bytes_written: 0,
        bytes_read: 0,
    };

    /// This day's counters plus another's, saturating.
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

    /// Whether anything was recorded at all.
    #[must_use]
    pub const fn is_zero(self) -> bool {
        self.puts == 0
            && self.gets == 0
            && self.deletes == 0
            && self.bytes_written == 0
            && self.bytes_read == 0
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn day(puts: u64, gets: u64) -> Traffic {
        Traffic {
            puts,
            gets,
            deletes: 1,
            bytes_written: 10,
            bytes_read: 20,
        }
    }

    #[test]
    fn traffic_adds_field_by_field() {
        let sum = day(2, 3).plus(day(4, 5));
        assert_eq!(sum.puts, 6);
        assert_eq!(sum.gets, 8);
        assert_eq!(sum.deletes, 2);
        assert_eq!(sum.bytes_written, 20);
        assert_eq!(sum.bytes_read, 40);
        assert_eq!(Traffic::ZERO.plus(Traffic::ZERO), Traffic::ZERO);
        assert!(Traffic::ZERO.is_zero());
        assert!(!day(1, 0).is_zero());
    }

    #[test]
    fn a_day_cannot_wrap() {
        let full = Traffic {
            puts: u64::MAX,
            gets: u64::MAX,
            deletes: u64::MAX,
            bytes_written: u64::MAX,
            bytes_read: u64::MAX,
        };
        let sum = full.plus(day(1, 1));
        assert_eq!(sum.puts, u64::MAX);
        assert_eq!(sum.bytes_read, u64::MAX);
    }
}
