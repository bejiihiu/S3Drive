//! Writing an instant back out as an RFC 3339 stamp.
//!
//! One spelling, chosen once: UTC, a `Z`, seconds resolution. That is what the
//! updater's state file has to contain, and it is the least surprising thing to
//! print in a diagnostic.

use std::time::{SystemTime, UNIX_EPOCH};

/// Format an instant as RFC 3339 in UTC, at seconds resolution.
///
/// ```text
/// 2026-12-20T00:00:00Z
/// ```
///
/// Seconds resolution means a fraction is truncated, never rounded up: an
/// instant 999 ms into a second still prints that second. Rounding would make
/// the written stamp claim a moment that has not happened yet.
///
/// An instant before `1970-01-01T00:00:00Z` is written as the epoch itself. That
/// is not a claim about the instant -- it is the absence of a way to say "no" in
/// a `String`. Callers that can hold such a value are expected to have refused
/// it earlier: [`parse_rfc3339`](super::parse_rfc3339) does exactly that, so the
/// two directions are not symmetric at that edge. See the [module
/// docs](super) for the full table.
///
/// # Examples
///
/// ```
/// use std::time::{SystemTime, UNIX_EPOCH};
///
/// let instant = UNIX_EPOCH + std::time::Duration::from_secs(1_797_724_800);
/// assert_eq!(
///     s3drive_utils::time::format_rfc3339_secs(instant),
///     "2026-12-20T00:00:00Z"
/// );
/// ```
pub fn format_rfc3339_secs(time: SystemTime) -> String {
    let seconds = time
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs() as i64)
        .unwrap_or(0);
    let days = seconds.div_euclid(86_400);
    let rest = seconds.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        rest / 3_600,
        (rest % 3_600) / 60,
        rest % 60
    )
}

/// The UTC calendar day an instant falls in, as `YYYY-MM-DD`.
///
/// This is the shape `counters_daily.day` stores and `s3drive_analytics::Day` parses:
/// one spelling for the column and for everybody who reads it. `None` outside years
/// 1..=9999, which is the range both sides understand — a caller with an impossible
/// clock gets no day rather than a string nobody can read back.
///
/// # Examples
///
/// ```
/// assert_eq!(s3drive_utils::time::utc_day(0).as_deref(), Some("1970-01-01"));
/// assert_eq!(
///     s3drive_utils::time::utc_day(1_797_724_800_000).as_deref(),
///     Some("2026-12-20")
/// );
/// ```
#[must_use]
pub fn utc_day(ms: u64) -> Option<String> {
    let days = i64::try_from(ms / 86_400_000).ok()?;
    let (year, month, day) = civil_from_days(days);
    (1..=9999)
        .contains(&year)
        .then(|| format!("{year:04}-{month:02}-{day:02}"))
}

/// Days since the Unix epoch to a proleptic Gregorian date. This is Howard
/// Hinnant's `civil_from_days`; it is here because the alternative is a date
/// crate for one line of output.
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let shifted = days + 719_468;
    let era = if shifted >= 0 {
        shifted
    } else {
        shifted - 146_096
    } / 146_097;
    let day_of_era = shifted - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = (day_of_year - (153 * month_prime + 2) / 5 + 1) as u32;
    let month = if month_prime < 10 {
        month_prime + 3
    } else {
        month_prime - 9
    } as u32;
    (if month <= 2 { year + 1 } else { year }, month, day)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn the_day_is_the_utc_calendar_day() {
        assert_eq!(utc_day(0).as_deref(), Some("1970-01-01"));
        // 2026-12-20T00:00:00Z is 1_797_724_800 seconds
        let start = 1_797_724_800_000;
        assert_eq!(utc_day(start).as_deref(), Some("2026-12-20"));
        assert_eq!(
            utc_day(start + 86_400_000 - 1).as_deref(),
            Some("2026-12-20"),
            "the last millisecond of a day still belongs to it"
        );
        assert_eq!(utc_day(start + 86_400_000).as_deref(), Some("2026-12-21"));
        assert_eq!(
            utc_day(u64::MAX),
            None,
            "a clock past year 9999 has no day the column can hold"
        );
    }

    #[test]
    fn the_timestamp_is_rfc3339_utc() {
        assert_eq!(format_rfc3339_secs(UNIX_EPOCH), "1970-01-01T00:00:00Z");
        assert_eq!(
            format_rfc3339_secs(UNIX_EPOCH + Duration::from_secs(1_797_724_800)),
            "2026-12-20T00:00:00Z"
        );
        assert_eq!(
            format_rfc3339_secs(UNIX_EPOCH + Duration::from_secs(1_797_724_800 + 86_399)),
            "2026-12-20T23:59:59Z"
        );
    }

    #[test]
    fn a_fraction_is_truncated_never_rounded() {
        // 2024-05-06T07:08:09Z, plus a fraction one nanosecond short of the
        // next second: a rounding writer would print :10 here
        let almost_ten = UNIX_EPOCH + Duration::new(1_714_979_289, 999_999_999);
        assert_eq!(
            format_rfc3339_secs(almost_ten),
            "2024-05-06T07:08:09Z",
            "the written stamp must not claim a second that has not arrived"
        );
    }

    #[test]
    fn a_stamp_before_the_epoch_is_clamped_to_it() {
        assert_eq!(
            format_rfc3339_secs(UNIX_EPOCH - Duration::from_secs(1)),
            "1970-01-01T00:00:00Z"
        );
    }

    #[test]
    fn the_written_stamp_always_has_a_zone_and_no_fraction() {
        for seconds in [0, 1_000_000_000, 1_714_979_289, 1_797_724_800] {
            let written = format_rfc3339_secs(UNIX_EPOCH + Duration::from_secs(seconds));
            assert!(written.ends_with('Z'), "{written}");
            assert_eq!(written.len(), 20, "{written}");
            assert!(!written.contains('.'), "{written}");
            assert_eq!(written.matches('T').count(), 1, "{written}");
        }
    }
}
