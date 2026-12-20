//! Timestamps: parsing what the bucket tells us about multipart upload age.
//!
//! `ListedUpload::initiated` is the provider's own rendering (RFC 3339 when
//! the provider gives one), and the storage crate deliberately keeps no
//! clock. Recovery needs an age to decide whether an abandoned upload is
//! old enough to abort, so this module parses the two spellings real S3
//! providers emit. No chrono: the arithmetic is a dozen lines of civil-date
//! math and adding a time crate for that would be silly.

use std::time::{Duration, SystemTime};

/// Parse an RFC 3339 instant (`2024-05-06T07:08:09Z`,
/// `2024-05-06T07:08:09.123Z`, `2024-05-06T07:08:09+03:00`) into a
/// [`SystemTime`].
///
/// Returns `none` for anything else, including the empty string some
/// providers send. Callers must treat `none` as "age unknown" and keep
/// their hands off: an upload we cannot date is not an upload we get to
/// abort.
pub(crate) fn parse_rfc3339(text: &str) -> Option<SystemTime> {
    let text = text.trim();
    let (date, rest) = text.split_once('T').or_else(|| text.split_once(' '))?;
    let mut parts = date.split('-');
    let year: i64 = parts.next()?.parse().ok()?;
    let month: u32 = parts.next()?.parse().ok()?;
    let day: u32 = parts.next()?.parse().ok()?;
    if parts.next().is_some() || !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }

    // clock, optional fraction, then the zone
    let (clock, zone) = split_zone(rest)?;
    let mut clock_parts = clock.split(':');
    let hour: u32 = clock_parts.next()?.parse().ok()?;
    let minute: u32 = clock_parts.next()?.parse().ok()?;
    let second_text = clock_parts.next()?;
    if clock_parts.next().is_some() || hour > 23 || minute > 59 {
        return None;
    }
    let (second_text, fraction_text) = match second_text.split_once('.') {
        Some((s, f)) => (s, Some(f)),
        None => (second_text, None),
    };
    let second: u32 = second_text.parse().ok()?;
    if second > 60 {
        // 60 is a leap second; anything larger is garbage
        return None;
    }
    let nanos = match fraction_text {
        None => 0,
        Some(f) => {
            if f.is_empty() || f.len() > 9 || !f.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            let padded = format!("{f:0<9}");
            padded.parse::<u32>().ok()?
        }
    };

    let offset_secs = match zone {
        Zone::Utc => 0,
        Zone::Offset(sign, hours, minutes) => {
            if hours > 23 || minutes > 59 {
                return None;
            }
            let magnitude = i64::from(hours) * 3600 + i64::from(minutes) * 60;
            sign * magnitude
        }
    };

    let days = days_from_civil(year, month, day)?;
    let secs = days
        .checked_mul(86_400)?
        .checked_add(i64::from(hour) * 3600 + i64::from(minute) * 60 + i64::from(second))?
        .checked_sub(offset_secs)?;
    // pre-1970 stamps are legal RFC 3339 but never a multipart upload age
    if secs < 0 {
        return None;
    }
    let secs = u64::try_from(secs).ok()?;
    SystemTime::UNIX_EPOCH.checked_add(Duration::new(secs, nanos))
}

enum Zone {
    Utc,
    /// sign, hours, minutes
    Offset(i64, u32, u32),
}

fn split_zone(rest: &str) -> Option<(&str, Zone)> {
    if let Some(clock) = rest.strip_suffix('Z').or_else(|| rest.strip_suffix('z')) {
        return Some((clock, Zone::Utc));
    }
    // find the offset sign past the clock, skipping nothing else: clock is
    // hh:mm:ss[.frac] so the first + or - after the first character is it
    let idx = rest
        .char_indices()
        .skip(1)
        .find(|(_, c)| *c == '+' || *c == '-')
        .map(|(i, _)| i)?;
    let (clock, offset) = rest.split_at(idx);
    let sign = if offset.starts_with('-') { -1 } else { 1 };
    let offset = &offset[1..];
    let (hours, minutes) = offset.split_once(':')?;
    Some((
        clock,
        Zone::Offset(sign, hours.parse().ok()?, minutes.parse().ok()?),
    ))
}

/// Days since 1970-01-01 for a proleptic Gregorian date. The common
/// days-from-civil trick, shifted so the year starts in march (which makes
/// the leap day the last day of the year and kills the special case).
///
/// `none` for a date that does not exist: month 13, day 0, or 31 february.
/// the arithmetic below would happily produce a number for those, and a
/// timestamp invented out of a typo is worse than an upload with no age.
fn days_from_civil(year: i64, month: u32, day: u32) -> Option<i64> {
    if !(1..=12).contains(&month) || day == 0 || day > days_in_month(year, month) {
        return None;
    }
    let year = if month <= 2 { year - 1 } else { year };
    let era = if year >= 0 { year } else { year - 399 } / 400;
    let year_of_era = year - era * 400; // [0, 399]
    let month = i64::from(month);
    let day = i64::from(day);
    let day_of_year = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    Some(era * 146_097 + day_of_era - 719_468)
}

/// Days in a proleptic Gregorian month. the leap rule is the whole point here:
/// 2100 is not a leap year and 2000 is.
fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 => 29,
        2 => 28,
        // the caller already rejected this month; a 0 here keeps the day
        // check honest instead of letting an impossible date through
        _ => 0,
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    fn secs(t: SystemTime) -> u64 {
        t.duration_since(SystemTime::UNIX_EPOCH).unwrap().as_secs()
    }

    #[test]
    fn parses_the_spellings_providers_actually_send() {
        // 2024-05-06T07:08:09Z
        let expected = 1_714_979_289;
        assert_eq!(
            secs(parse_rfc3339("2024-05-06T07:08:09Z").unwrap()),
            expected
        );
        assert_eq!(
            secs(parse_rfc3339("2024-05-06T07:08:09.000Z").unwrap()),
            expected
        );
        assert_eq!(
            secs(parse_rfc3339("2024-05-06T10:08:09+03:00").unwrap()),
            expected
        );
        assert_eq!(
            secs(parse_rfc3339(" 2024-05-06T07:08:09Z ").unwrap()),
            expected
        );
        // epoch itself
        assert_eq!(secs(parse_rfc3339("1970-01-01T00:00:00Z").unwrap()), 0);
    }

    #[test]
    fn rejects_garbage_instead_of_guessing() {
        for bad in [
            "",
            "yesterday",
            "2024-05-06",
            "2024-05-06T07:08:09",
            "2024-13-06T07:08:09Z",
            "2024-05-06T25:08:09Z",
            "2024-05-06T07:08:09.Z",
            "2024-05-06T07:08:09+3Z",
            "1969-12-31T23:59:59Z",
        ] {
            assert!(parse_rfc3339(bad).is_none(), "{bad:?} should not parse");
        }
    }

    #[test]
    fn rejects_a_date_that_does_not_exist() {
        for bad in [
            "2024-02-31T00:00:00Z",
            "2024-04-31T00:00:00Z",
            "2100-02-29T00:00:00Z",
            "2024-00-10T00:00:00Z",
            "2024-01-00T00:00:00Z",
        ] {
            assert!(parse_rfc3339(bad).is_none(), "{bad:?} should not parse");
        }
        // the leap days that do exist stay
        assert!(parse_rfc3339("2024-02-29T00:00:00Z").is_some());
        assert!(parse_rfc3339("2000-02-29T00:00:00Z").is_some());
        assert!(parse_rfc3339("2024-01-31T00:00:00Z").is_some());
    }

    #[test]
    fn fraction_keeps_sub_second_precision() {
        // windows keeps SystemTime as FILETIME (100 ns ticks), so anything
        // finer than that gets cut off at the assignment. compare in
        // microseconds and the same assertion holds everywhere.
        let micros = |t: SystemTime| {
            t.duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .subsec_micros()
        };
        let t = parse_rfc3339("2024-05-06T07:08:09.123456789Z").unwrap();
        assert_eq!(micros(t), 123_456);
        let t = parse_rfc3339("2024-05-06T07:08:09.5Z").unwrap();
        assert_eq!(micros(t), 500_000);
    }
}
