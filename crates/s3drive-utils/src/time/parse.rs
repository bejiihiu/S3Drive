//! Reading an RFC 3339 stamp into an instant.
//!
//! The accepted shape and the reason there is no date crate behind it are on
//! [`parse_rfc3339`] and in the [module docs](self).

use std::time::{Duration, SystemTime};

use thiserror::Error;

/// Why a string is not a stamp this module will read.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Error)]
pub enum TimestampError {
    /// Nothing at all, or nothing but whitespace.
    ///
    /// Providers do send this, and it means "no date": not the epoch, and not
    /// something to guess at.
    #[error("the stamp is empty")]
    Empty,
    /// Not an RFC 3339 instant: the wrong shape, a field out of range, or a
    /// date that never existed.
    #[error("the string is not an RFC 3339 instant")]
    Malformed,
    /// A legal RFC 3339 instant that falls before `1970-01-01T00:00:00Z`.
    ///
    /// Every caller wants an age out of a stamp, and an age cannot be negative.
    #[error("the instant is before 1970-01-01T00:00:00Z")]
    BeforeEpoch,
}

/// Parse an RFC 3339 instant into a [`SystemTime`].
///
/// Accepts exactly what [`parse_rfc3339_strict`] accepts; the two never
/// disagree, this one just has nowhere to put the reason. A `None` means "age
/// unknown", and callers keep their hands off: an upload we cannot date is not
/// an upload we get to abort.
///
/// The accepted spelling is `YYYY-MM-DD` `T`or-space `hh:mm:ss[.fffffffff]` and
/// then a zone -- `Z`, `z`, or `±hh:mm`:
///
/// ```text
/// 2024-05-06T07:08:09Z
/// 2024-05-06T07:08:09.123Z
/// 2024-05-06T07:08:09+03:00
/// ```
///
/// The offset is folded into the instant, so all three of those are the same
/// `SystemTime`. Sub-second digits are kept (to nanosecond precision). A leap
/// second (`:60`) is accepted where a provider sends one, and lands on the
/// following minute. A zone is mandatory: a stamp without one is refused rather
/// than read as local time.
pub fn parse_rfc3339(text: &str) -> Option<SystemTime> {
    parse_rfc3339_strict(text).ok()
}

/// Parse an RFC 3339 instant, saying why a string was refused.
///
/// Same set of accepted inputs as [`parse_rfc3339`], which is written in terms
/// of this function; the difference is only that a refusal comes back as a
/// [`TimestampError`] instead of a bare `None`.
pub fn parse_rfc3339_strict(text: &str) -> Result<SystemTime, TimestampError> {
    use TimestampError::{BeforeEpoch, Malformed};

    let text = text.trim();
    if text.is_empty() {
        return Err(TimestampError::Empty);
    }
    let (date, rest) = text
        .split_once('T')
        .or_else(|| text.split_once(' '))
        .ok_or(Malformed)?;

    let mut parts = date.split('-');
    let year: i64 = field(parts.next())?;
    let month: u32 = field(parts.next())?;
    let day: u32 = field(parts.next())?;
    if parts.next().is_some() || !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return Err(Malformed);
    }

    // clock, optional fraction, then the zone
    let (clock, zone) = split_zone(rest).ok_or(Malformed)?;
    let mut clock_parts = clock.split(':');
    let hour: u32 = field(clock_parts.next())?;
    let minute: u32 = field(clock_parts.next())?;
    let second_text = clock_parts.next().ok_or(Malformed)?;
    if clock_parts.next().is_some() || hour > 23 || minute > 59 {
        return Err(Malformed);
    }
    let (second_text, fraction_text) = match second_text.split_once('.') {
        Some((seconds, fraction)) => (seconds, Some(fraction)),
        None => (second_text, None),
    };
    let second: u32 = second_text.parse().map_err(|_| Malformed)?;
    if second > 60 {
        // 60 is a leap second; anything larger is garbage
        return Err(Malformed);
    }
    let nanos = match fraction_text {
        None => 0,
        Some(fraction) => {
            if fraction.is_empty()
                || fraction.len() > 9
                || !fraction.bytes().all(|b| b.is_ascii_digit())
            {
                return Err(Malformed);
            }
            let padded = format!("{fraction:0<9}");
            padded.parse::<u32>().map_err(|_| Malformed)?
        }
    };

    let offset_secs = match zone {
        Zone::Utc => 0,
        Zone::Offset(sign, hours, minutes) => {
            if hours > 23 || minutes > 59 {
                return Err(Malformed);
            }
            let magnitude = i64::from(hours) * 3600 + i64::from(minutes) * 60;
            sign * magnitude
        }
    };

    let days = days_from_civil(year, month, day).ok_or(Malformed)?;
    let secs = days
        .checked_mul(86_400)
        .ok_or(Malformed)?
        .checked_add(i64::from(hour) * 3600 + i64::from(minute) * 60 + i64::from(second))
        .ok_or(Malformed)?
        .checked_sub(offset_secs)
        .ok_or(Malformed)?;
    // pre-1970 stamps are legal rfc 3339 but never an upload age
    let secs = u64::try_from(secs).map_err(|_| BeforeEpoch)?;
    SystemTime::UNIX_EPOCH
        .checked_add(Duration::new(secs, nanos))
        .ok_or(Malformed)
}

/// One decimal field of the stamp, or [`TimestampError::Malformed`].
///
/// A missing field and an unparsable one are the same refusal: neither is a
/// date.
fn field<T: std::str::FromStr>(text: Option<&str>) -> Result<T, TimestampError> {
    text.and_then(|text| text.parse().ok())
        .ok_or(TimestampError::Malformed)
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

    fn stamp(text: &str) -> SystemTime {
        parse_rfc3339(text).unwrap()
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

    #[test]
    fn a_zone_offset_lands_on_its_utc_twin() {
        // 12:38:09 at +05:30 is 07:08:09Z
        assert_eq!(secs(stamp("2024-05-06T12:38:09+05:30")), 1_714_979_289);
        // and west of greenwich the clock reads earlier, not later
        assert_eq!(secs(stamp("2024-05-06T02:08:09-05:00")), 1_714_979_289);
        // an offset still carries the fraction through
        assert_eq!(
            stamp("2024-05-06T12:38:09.25+05:30"),
            stamp("2024-05-06T07:08:09.25Z")
        );
    }

    #[test]
    fn a_leap_second_lands_on_the_minute_after_it() {
        assert_eq!(stamp("2016-12-31T23:59:60Z"), stamp("2017-01-01T00:00:00Z"));
        // sixty-one is not a leap second, it is a typo
        assert_eq!(
            parse_rfc3339_strict("2016-12-31T23:59:61Z"),
            Err(TimestampError::Malformed)
        );
    }

    #[test]
    fn a_stamp_before_the_epoch_is_refused_and_says_so() {
        assert_eq!(
            parse_rfc3339_strict("1969-12-31T23:59:59Z"),
            Err(TimestampError::BeforeEpoch)
        );
        assert_eq!(parse_rfc3339("1969-12-31T23:59:59Z"), None);
        // and the epoch itself is the first stamp that reads
        assert_eq!(
            parse_rfc3339("1970-01-01T00:00:00Z"),
            Some(SystemTime::UNIX_EPOCH)
        );
        // the same refusal covers any year before 1970, however early
        assert_eq!(
            parse_rfc3339_strict("0001-01-01T00:00:00Z"),
            Err(TimestampError::BeforeEpoch)
        );
    }

    #[test]
    fn empty_and_garbage_are_refused_with_a_reason() {
        for blank in ["", " ", "\t\n ", "\r\n"] {
            assert_eq!(
                parse_rfc3339_strict(blank),
                Err(TimestampError::Empty),
                "{blank:?}"
            );
            assert_eq!(parse_rfc3339(blank), None, "{blank:?}");
        }
        for garbage in [
            "yesterday",
            "not-a-date",
            "2024-05-06",
            "2024-05-06T07:08:09",
            "2024-05-06T07:08:09.Z",
            "2024-05-06T07:08:09+3Z",
            "2024-05-06T07:08:09.1234567890Z",
            "2024-13-06T07:08:09Z",
            "2024-05-06T25:08:09Z",
        ] {
            assert_eq!(
                parse_rfc3339_strict(garbage),
                Err(TimestampError::Malformed),
                "{garbage:?}"
            );
            assert_eq!(parse_rfc3339(garbage), None, "{garbage:?}");
        }
    }
}
