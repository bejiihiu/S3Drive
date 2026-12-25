//! A UTC day, `YYYY-MM-DD` — the one date this crate stores and prunes by.
//!
//! `counters_daily.day` is text in the catalog and the catalog is not going to
//! grow a date type for one column, so a day lives here: a year, a month and a
//! day-of-month that refuse dates the calendar does not have, convert to and from
//! unix milliseconds for a caller that has a clock, and render as exactly the
//! string the column holds.
//!
//! No `chrono`: the arithmetic is the civil-calendar conversion (Hinnant's
//! `days_from_civil` / `civil_from_days`), which is a few lines of integer maths
//! with no timezone, leap-second or locale surface to get wrong. Days are UTC
//! because the column's comment says UTC and a local day would make two machines
//! disagree about which row a rollup overwrites.

use std::fmt;

use serde::Serialize;

use crate::error::AnalyticsError;

/// Milliseconds in one day at UTC. The only unit conversion this type needs.
pub const MILLIS_PER_DAY: u64 = 86_400_000;

/// The highest year this type will render as four digits.
const MAX_YEAR: i32 = 9999;

/// One calendar day, in UTC, with no time of day.
///
/// Ordering is chronological (the fields compare year, then month, then day),
/// which is what a retention window and a sorted history table both rely on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Day {
    year: i32,
    month: u8,
    day: u8,
}

impl Day {
    /// A day that exists on the calendar.
    ///
    /// # Errors
    ///
    /// [`AnalyticsError::ImpossibleDay`] for a month outside `1..=12`, a day
    /// outside the month's own length, or a year outside `1..=9999`.
    pub fn new(year: i32, month: u8, day: u8) -> Result<Self, AnalyticsError> {
        let exists = (1..=MAX_YEAR).contains(&year)
            && (1..=12).contains(&month)
            && day >= 1
            && day <= days_in_month(year, month);
        if !exists {
            return Err(AnalyticsError::ImpossibleDay { year, month, day });
        }
        Ok(Self { year, month, day })
    }

    /// Parse the exact string the catalog stores.
    ///
    /// # Errors
    ///
    /// [`AnalyticsError::InvalidDay`] for anything that is not `YYYY-MM-DD` with
    /// four, two and two digits, and [`AnalyticsError::ImpossibleDay`] for a shape
    /// that is not a real date.
    pub fn parse(raw: &str) -> Result<Self, AnalyticsError> {
        let bytes = raw.as_bytes();
        let shaped = bytes.len() == 10 && bytes[4] == b'-' && bytes[7] == b'-';
        if !shaped {
            return Err(AnalyticsError::InvalidDay {
                raw: raw.to_owned(),
            });
        }
        let digits = |range: std::ops::Range<usize>| -> Option<u32> {
            let slice = &raw[range];
            if !slice.bytes().all(|byte| byte.is_ascii_digit()) {
                return None;
            }
            slice.parse::<u32>().ok()
        };
        let (Some(year), Some(month), Some(day)) = (digits(0..4), digits(5..7), digits(8..10))
        else {
            return Err(AnalyticsError::InvalidDay {
                raw: raw.to_owned(),
            });
        };
        let year = i32::try_from(year).map_err(|_| AnalyticsError::InvalidDay {
            raw: raw.to_owned(),
        })?;
        let month = u8::try_from(month).map_err(|_| AnalyticsError::InvalidDay {
            raw: raw.to_owned(),
        })?;
        let day = u8::try_from(day).map_err(|_| AnalyticsError::InvalidDay {
            raw: raw.to_owned(),
        })?;
        Self::new(year, month, day)
    }

    /// The UTC day a unix timestamp falls in, `None` before 1970 or past year 9999.
    ///
    /// A caller with a clock hands over `now_ms`; this crate never reads one.
    #[must_use]
    pub fn from_unix_ms(ms: u64) -> Option<Self> {
        let days = i64::try_from(ms / MILLIS_PER_DAY).ok()?;
        let (year, month, day) = civil_from_days(days);
        if (1..=MAX_YEAR).contains(&year) {
            Some(Self { year, month, day })
        } else {
            None
        }
    }

    /// Days since 1970-01-01, negative before it.
    #[must_use]
    pub fn days_since_epoch(self) -> i64 {
        days_from_civil(self.year, self.month, self.day)
    }

    /// The first millisecond of this day, UTC.
    ///
    /// Used as the timestamp of a *stored* figure: the catalog records the day a
    /// sample belongs to, not the second it was taken, so the honest stamp is the
    /// day's own start rather than a `now` that belongs to whoever is reading.
    #[must_use]
    pub fn start_ms(self) -> u64 {
        let days = self.days_since_epoch();
        u64::try_from(days)
            .ok()
            .and_then(|days| days.checked_mul(MILLIS_PER_DAY))
            .unwrap_or(0)
    }

    /// The day `days` days earlier, `None` if that is before year 1.
    #[must_use]
    pub fn checked_sub_days(self, days: u32) -> Option<Self> {
        let earlier = self.days_since_epoch().checked_sub(i64::from(days))?;
        let (year, month, day) = civil_from_days(earlier);
        (1..=MAX_YEAR)
            .contains(&year)
            .then_some(Self { year, month, day })
    }

    /// The year, `1..=9999`.
    #[must_use]
    pub const fn year(self) -> i32 {
        self.year
    }

    /// The month, `1..=12`.
    #[must_use]
    pub const fn month(self) -> u8 {
        self.month
    }

    /// The day of the month.
    #[must_use]
    pub const fn day_of_month(self) -> u8 {
        self.day
    }
}

impl fmt::Display for Day {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:04}-{:02}-{:02}", self.year, self.month, self.day)
    }
}

impl Serialize for Day {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

const fn is_leap(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

const fn days_in_month(year: i32, month: u8) -> u8 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap(year) => 29,
        2 => 28,
        // unreachable: the caller checks the range first, and a month outside it
        // is refused with `ImpossibleDay` rather than given a length
        _ => 0,
    }
}

/// Days since 1970-01-01 for a civil date (Hinnant's algorithm).
fn days_from_civil(year: i32, month: u8, day: u8) -> i64 {
    let year = i64::from(year) - i64::from(month <= 2);
    let era = if year >= 0 { year } else { year - 399 } / 400;
    let year_of_era = year - era * 400; // [0, 399]
    let month_from_march = (i64::from(month) + 9) % 12; // [0, 11], March = 0
    let day_of_year = (153 * month_from_march + 2) / 5 + i64::from(day) - 1; // [0, 365]
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

/// The civil date for a count of days since 1970-01-01 (Hinnant's algorithm).
fn civil_from_days(days: i64) -> (i32, u8, u8) {
    let shifted = days + 719_468;
    let era = if shifted >= 0 {
        shifted
    } else {
        shifted - 146_096
    } / 146_097;
    let day_of_era = shifted - era * 146_097; // [0, 146096]
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_from_march = (5 * day_of_year + 2) / 153; // [0, 11]
    let day = day_of_year - (153 * month_from_march + 2) / 5 + 1; // [1, 31]
    let month = if month_from_march < 10 {
        month_from_march + 3
    } else {
        month_from_march - 9
    }; // [1, 12]
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let year = (if month <= 2 { year + 1 } else { year }) as i32;
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let (month, day) = (month as u8, day as u8);
    (year, month, day)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn the_epoch_is_day_zero() {
        assert_eq!(Day::new(1970, 1, 1).unwrap().days_since_epoch(), 0);
        assert_eq!(Day::new(1970, 1, 2).unwrap().days_since_epoch(), 1);
        assert_eq!(Day::new(1969, 12, 31).unwrap().days_since_epoch(), -1);
        assert_eq!(Day::new(2000, 3, 1).unwrap().days_since_epoch(), 11_017);
    }

    #[test]
    fn a_day_round_trips_through_the_day_count() {
        for (year, month, day) in [
            (1970, 1, 1),
            (1999, 12, 31),
            (2000, 2, 29),
            (2024, 2, 29),
            (2026, 12, 25),
            (2100, 3, 1),
            (9999, 12, 31),
        ] {
            let expected = Day::new(year, month, day).unwrap();
            let (y, m, d) = civil_from_days(expected.days_since_epoch());
            assert_eq!(Day::new(y, m, d).unwrap(), expected, "{expected}");
        }
    }

    #[test]
    fn a_missing_day_is_refused() {
        assert!(Day::new(2023, 2, 29).is_err(), "2023 is not a leap year");
        assert!(Day::new(2100, 2, 29).is_err(), "2100 is not a leap year");
        assert!(Day::new(2026, 4, 31).is_err());
        assert!(Day::new(2026, 13, 1).is_err());
        assert!(Day::new(2026, 0, 1).is_err());
        assert!(Day::new(2026, 1, 0).is_err());
        assert!(Day::new(2026, 1, 32).is_err());
        assert!(Day::new(0, 1, 1).is_err(), "there is no year zero here");
        assert!(Day::new(10_000, 1, 1).is_err(), "four digits only");
    }

    #[test]
    fn the_stored_string_is_parsed_and_rendered_exactly() {
        let day = Day::new(2026, 12, 25).unwrap();
        assert_eq!(day.to_string(), "2026-12-25");
        assert_eq!(Day::parse("2026-12-25").unwrap(), day);
        assert_eq!(Day::parse("2026-01-05").unwrap().to_string(), "2026-01-05");
        for bad in [
            "2026-12-25T00:00",
            "2026-1-5",
            "2026/12/25",
            "2026-12-2x",
            "",
            "2026122",
            " 2026-12-25",
        ] {
            assert!(
                matches!(Day::parse(bad), Err(AnalyticsError::InvalidDay { .. })),
                "{bad:?} should not parse"
            );
        }
        assert!(matches!(
            Day::parse("2023-02-29"),
            Err(AnalyticsError::ImpossibleDay { .. })
        ));
    }

    #[test]
    fn unix_milliseconds_land_on_the_right_day() {
        assert_eq!(Day::from_unix_ms(0), Some(Day::new(1970, 1, 1).unwrap()));
        // 2026-12-25T00:00:00Z
        let start = Day::new(2026, 12, 25).unwrap().start_ms();
        assert_eq!(start, 1_798_156_800_000);
        assert_eq!(
            Day::from_unix_ms(start),
            Some(Day::new(2026, 12, 25).unwrap())
        );
        assert_eq!(
            Day::from_unix_ms(start + MILLIS_PER_DAY - 1),
            Some(Day::new(2026, 12, 25).unwrap()),
            "the last millisecond of a day still belongs to it"
        );
        assert_eq!(
            Day::from_unix_ms(start + MILLIS_PER_DAY),
            Some(Day::new(2026, 12, 26).unwrap())
        );
        assert_eq!(Day::from_unix_ms(u64::MAX), None, "past year 9999");
    }

    #[test]
    fn subtracting_days_crosses_months_and_years() {
        let day = Day::new(2026, 1, 1).unwrap();
        assert_eq!(
            day.checked_sub_days(1),
            Some(Day::new(2025, 12, 31).unwrap())
        );
        assert_eq!(day.checked_sub_days(0), Some(day));
        assert_eq!(
            Day::new(2024, 3, 1).unwrap().checked_sub_days(1),
            Some(Day::new(2024, 2, 29).unwrap())
        );
        assert_eq!(Day::new(1, 1, 1).unwrap().checked_sub_days(1), None);
        assert_eq!(
            Day::new(1970, 1, 1).unwrap().checked_sub_days(u32::MAX),
            None
        );
    }

    #[test]
    fn a_day_serializes_as_the_stored_string() {
        let day = Day::new(2026, 12, 25).unwrap();
        assert_eq!(serde_json::to_string(&day).unwrap(), "\"2026-12-25\"");
    }
}
