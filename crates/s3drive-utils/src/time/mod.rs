//! The workspace's one timestamp vocabulary.
//!
//! Two directions over the same spelling:
//!
//! - [`parse_rfc3339`] reads what a provider or a state file puts in front of
//!   us and hands back a comparable [`std::time::SystemTime`];
//! - [`format_rfc3339_secs`] writes an instant back out in the spelling this
//!   workspace commits to: UTC, a `Z`, seconds resolution.
//!
//! Comparing two stamps needs nothing from here -- [`std::time::SystemTime`] is
//! [`Ord`] -- and the skew between two of them is
//! [`SystemTime::duration_since`](std::time::SystemTime::duration_since). No
//! wrapper is provided on purpose: a second definition of "later" is exactly the
//! kind of thing that drifts away from the first.
//!
//! ## why there is no date crate
//!
//! A date crate (`chrono`, `time`, `jiff`) buys a time-zone database, leap
//! seconds, calendars and formatting locales. Nothing in this workspace asks for
//! any of that. What the crates here actually need is narrow: read the two
//! spellings S3 providers emit for an upload's start, and write one spelling
//! back for a state file. That is the days-from-civil trick of Howard Hinnant
//! in one direction and its inverse in the other, a dozen lines each, against a
//! dependency in every binary that touches a timestamp. Both halves used to live
//! apart, each with a comment refusing the crate; they live here now so the
//! refusal only has to be argued once.
//!
//! ## the two directions are not symmetric
//!
//! They are inverses for the ordinary case and disagree at the edges on
//! purpose. Neither side was changed when it moved here, because each is what
//! its caller needs:
//!
//! | input | [`parse_rfc3339`] | [`format_rfc3339_secs`] |
//! |---|---|---|
//! | instant before 1970 | refused ([`TimestampError::BeforeEpoch`]) | clamped to `1970-01-01T00:00:00Z` |
//! | fractional seconds | kept, up to nine digits | dropped -- truncated, never rounded |
//! | leap second `:60` | accepted, folded into the next minute | never emitted |
//! | zone | `Z`, `z` or `±hh:mm` | always `Z` |
//! | date/time separator | `T` or a space | always `T` |
//! | surrounding whitespace | trimmed | never emitted |
//!
//! The pre-1970 row is the one worth knowing: a stamp can be written out that
//! cannot be read back. That is deliberate. Every caller here wants an age out
//! of a stamp and an age cannot be negative, so the reader refuses; the writer
//! has nowhere to put a refusal in a `String`, so it clamps. In practice neither
//! caller ever holds a pre-1970 [`std::time::SystemTime`] to write.

mod format;
mod parse;

pub use format::{format_rfc3339_secs, utc_day};
pub use parse::{TimestampError, parse_rfc3339, parse_rfc3339_strict};

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use std::time::Duration;

    use super::{format_rfc3339_secs, parse_rfc3339};

    #[test]
    fn an_instant_survives_a_trip_through_the_text_form() {
        for stamp in [
            "1970-01-01T00:00:00Z",
            "2000-02-29T12:34:56Z",
            "2024-02-29T00:00:00Z",
            "2024-12-31T23:59:59Z",
            "2025-01-01T00:00:00Z",
            "2100-02-28T00:00:00Z",
            "2026-12-20T00:00:00Z",
        ] {
            let instant = parse_rfc3339(stamp).unwrap();
            let written = format_rfc3339_secs(instant);
            assert_eq!(written, stamp);
            assert_eq!(parse_rfc3339(&written), Some(instant));
        }
    }

    #[test]
    fn the_trip_keeps_the_second_and_loses_the_fraction() {
        let instant = parse_rfc3339("2024-05-06T07:08:09.123456789Z").unwrap();
        let written = format_rfc3339_secs(instant);
        assert_eq!(written, "2024-05-06T07:08:09Z");

        // what came back is the whole second, and the instant is past it: the
        // fraction is dropped, not rounded up into the next one
        let back = parse_rfc3339(&written).unwrap();
        assert_eq!(
            instant.duration_since(back).unwrap().subsec_micros(),
            123_456
        );
        assert!(back < instant);
    }

    #[test]
    fn a_leap_day_and_a_year_end_roll_over_by_one_second() {
        let last_of_february = parse_rfc3339("2024-02-28T23:59:59Z").unwrap();
        let leap_day = parse_rfc3339("2024-02-29T00:00:00Z").unwrap();
        assert_eq!(leap_day, last_of_february + Duration::from_secs(1));

        let last_of_the_year = parse_rfc3339("2024-12-31T23:59:59Z").unwrap();
        let new_year = parse_rfc3339("2025-01-01T00:00:00Z").unwrap();
        assert_eq!(new_year, last_of_the_year + Duration::from_secs(1));
    }
}
