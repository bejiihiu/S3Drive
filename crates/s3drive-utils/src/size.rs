//! Parsing of human-friendly byte sizes like `32MiB` or `100GB`, and of
//! bandwidth rates like `50MB/s`.
//!
//! Binary suffixes (`KiB`, `MiB`, ...) are powers of 1024, decimal suffixes
//! (`KB`, `MB`, ...) are powers of 1000 -- config files in the wild use both,
//! so both are supported and the distinction is not papered over. A bare
//! number means bytes. Fractions are allowed only when the result is a whole
//! number of bytes (`1.5KiB` is fine, `1.5B` is not). All arithmetic is
//! integer-based; no floats, no rounding surprises.
//!
//! A bandwidth is a byte size per second: `50MB/s`, `50MiB/s`, `50MB` (the
//! `/s` is optional) or a bare byte count. Zero is refused -- a zero rate is
//! not "unlimited", it is a typo or a stopped throttle.
//!
//! This lives here instead of pulling in a dedicated size-parsing crate: the
//! workspace crate selection has no such dependency, and this parser is about
//! eighty lines with a full test table below.

use thiserror::Error;

/// Why a byte-size string could not be parsed.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ParseSizeError {
    #[error("byte size is empty")]
    Empty,
    #[error("invalid byte size number: {0:?}")]
    InvalidNumber(String),
    #[error("unknown byte size suffix in {0:?}")]
    UnknownSuffix(String),
    #[error("byte size {0:?} is not a whole number of bytes")]
    NotWholeBytes(String),
    #[error("byte size {0:?} overflows u64")]
    Overflow(String),
}

/// Why a bandwidth string could not be parsed.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum ParseBandwidthError {
    #[error("bandwidth is empty")]
    Empty,
    #[error("bandwidth {0:?} must be greater than zero")]
    Zero(String),
    #[error("invalid bandwidth number: {0:?}")]
    InvalidNumber(String),
    #[error("unknown bandwidth unit in {0:?}")]
    UnknownUnit(String),
    #[error("bandwidth {0:?} is not a whole number of bytes per second")]
    NotWholeBytes(String),
    #[error("bandwidth {0:?} overflows u64 bytes per second")]
    Overflow(String),
}

fn suffix_multiplier(suffix: &str) -> Option<u128> {
    // matched case-insensitively by the caller lower-casing the suffix.
    Some(match suffix {
        "" | "b" => 1,
        "kib" => 1024,
        "mib" => 1024u128.pow(2),
        "gib" => 1024u128.pow(3),
        "tib" => 1024u128.pow(4),
        "pib" => 1024u128.pow(5),
        "kb" => 1000,
        "mb" => 1000u128.pow(2),
        "gb" => 1000u128.pow(3),
        "tb" => 1000u128.pow(4),
        "pb" => 1000u128.pow(5),
        _ => return None,
    })
}

/// Parse a human byte size such as `32MiB`, `100GB`, `1.5GiB` or `512`.
pub fn parse_byte_size(input: &str) -> Result<u64, ParseSizeError> {
    parse_byte_size_trimmed(input.trim()).map_err(|error| match error {
        ParseSizeError::Empty => ParseSizeError::Empty,
        ParseSizeError::InvalidNumber(_) => ParseSizeError::InvalidNumber(input.to_owned()),
        ParseSizeError::UnknownSuffix(_) => ParseSizeError::UnknownSuffix(input.to_owned()),
        ParseSizeError::NotWholeBytes(_) => ParseSizeError::NotWholeBytes(input.to_owned()),
        ParseSizeError::Overflow(_) => ParseSizeError::Overflow(input.to_owned()),
    })
}

fn parse_byte_size_trimmed(trimmed: &str) -> Result<u64, ParseSizeError> {
    if trimmed.is_empty() {
        return Err(ParseSizeError::Empty);
    }

    // split into leading numeric part (digits with at most one '.') and suffix.
    let split = trimmed
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(trimmed.len());
    let (number, suffix) = trimmed.split_at(split);
    if number.is_empty() || number == "." {
        return Err(ParseSizeError::InvalidNumber(trimmed.to_owned()));
    }
    let multiplier = suffix_multiplier(&suffix.to_ascii_lowercase())
        .ok_or_else(|| ParseSizeError::UnknownSuffix(trimmed.to_owned()))?;
    let (whole, fraction) = match number.split_once('.') {
        Some((whole, fraction)) => {
            if fraction.contains('.') {
                return Err(ParseSizeError::InvalidNumber(trimmed.to_owned()));
            }
            (whole, fraction)
        }
        None => (number, ""),
    };
    if whole.is_empty() && fraction.is_empty() {
        return Err(ParseSizeError::InvalidNumber(trimmed.to_owned()));
    }

    // value = digits / 10^frac_len * multiplier, computed exactly with u128.
    let digits = format!("{whole}{fraction}");
    let numerator: u128 = digits
        .parse()
        .map_err(|_| ParseSizeError::InvalidNumber(trimmed.to_owned()))?;
    let denominator = 10u128.checked_pow(u32::try_from(fraction.len()).unwrap_or(u32::MAX));
    let denominator = denominator.ok_or_else(|| ParseSizeError::Overflow(trimmed.to_owned()))?;
    let scaled = numerator
        .checked_mul(multiplier)
        .ok_or_else(|| ParseSizeError::Overflow(trimmed.to_owned()))?;
    if !scaled.is_multiple_of(denominator) {
        return Err(ParseSizeError::NotWholeBytes(trimmed.to_owned()));
    }
    let value = scaled / denominator;
    u64::try_from(value).map_err(|_| ParseSizeError::Overflow(trimmed.to_owned()))
}

/// Parse a bandwidth rate in bytes per second.
///
/// Accepts `50MB/s`, `50MiB/s`, `50MB` (per second is implied), `1024` or
/// `1024B/s`. Units are the same families as [`parse_byte_size`], matched
/// case-insensitively, with optional spaces around the unit and the `/s`.
/// Zero, overflow and anything else are refused with a typed error.
pub fn parse_bandwidth(input: &str) -> Result<u64, ParseBandwidthError> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err(ParseBandwidthError::Empty);
    }
    let body = strip_per_second(trimmed);
    let body = body.trim_end();
    if body.is_empty() {
        return Err(ParseBandwidthError::Empty);
    }

    // split the number from the unit at the first non-numeric character, then
    // trim the unit so "50 MiB /s" works like "50MiB/s".
    let split = body
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(body.len());
    let (number, unit) = body.split_at(split);
    let unit = unit.trim();
    if number.is_empty() || number == "." {
        return Err(ParseBandwidthError::InvalidNumber(input.to_owned()));
    }

    let compact = format!("{number}{unit}");
    let bytes = parse_byte_size_trimmed(&compact).map_err(|error| match error {
        ParseSizeError::Empty => ParseBandwidthError::Empty,
        ParseSizeError::InvalidNumber(_) => ParseBandwidthError::InvalidNumber(input.to_owned()),
        ParseSizeError::UnknownSuffix(_) => ParseBandwidthError::UnknownUnit(input.to_owned()),
        ParseSizeError::NotWholeBytes(_) => ParseBandwidthError::NotWholeBytes(input.to_owned()),
        ParseSizeError::Overflow(_) => ParseBandwidthError::Overflow(input.to_owned()),
    })?;
    if bytes == 0 {
        return Err(ParseBandwidthError::Zero(input.to_owned()));
    }
    Ok(bytes)
}

/// Drop a trailing `/s` (any case); the `/` and `s` are ASCII, so slicing the
/// last two bytes is safe for any UTF-8 input.
fn strip_per_second(text: &str) -> &str {
    let bytes = text.as_bytes();
    if bytes.len() >= 2
        && bytes[bytes.len() - 2] == b'/'
        && matches!(bytes[bytes.len() - 1], b's' | b'S')
    {
        &text[..text.len() - 2]
    } else {
        text
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn parses_binary_and_decimal_sizes() {
        assert_eq!(parse_byte_size("32MiB").unwrap(), 32 * 1024 * 1024);
        assert_eq!(parse_byte_size("100GB").unwrap(), 100 * 1000u64.pow(3));
        assert_eq!(parse_byte_size("512").unwrap(), 512);
        assert_eq!(parse_byte_size("512B").unwrap(), 512);
        assert_eq!(parse_byte_size("1KiB").unwrap(), 1024);
        assert_eq!(parse_byte_size("1KB").unwrap(), 1000);
        assert_eq!(parse_byte_size("2TiB").unwrap(), 2 * 1024u64.pow(4));
        assert_eq!(parse_byte_size("0").unwrap(), 0);
    }

    #[test]
    fn parses_fractions_and_case_and_whitespace() {
        assert_eq!(parse_byte_size("1.5KiB").unwrap(), 1536);
        assert_eq!(parse_byte_size("1.5MiB").unwrap(), 1_572_864);
        assert_eq!(parse_byte_size(" 32mib ").unwrap(), 32 * 1024 * 1024);
        assert_eq!(parse_byte_size("2.0KB").unwrap(), 2000);
    }

    #[test]
    fn rejects_garbage() {
        assert_eq!(parse_byte_size(""), Err(ParseSizeError::Empty));
        assert_eq!(parse_byte_size("   "), Err(ParseSizeError::Empty));
        assert_eq!(
            parse_byte_size("1.5B"),
            Err(ParseSizeError::NotWholeBytes("1.5B".into()))
        );
        assert_eq!(
            parse_byte_size("-5"),
            Err(ParseSizeError::InvalidNumber("-5".into()))
        );
        assert!(matches!(
            parse_byte_size("10XB"),
            Err(ParseSizeError::UnknownSuffix(_))
        ));
        assert!(matches!(
            parse_byte_size("1.2.3KiB"),
            Err(ParseSizeError::InvalidNumber(_))
        ));
        assert!(matches!(
            parse_byte_size("99999999999999999999PiB"),
            Err(ParseSizeError::Overflow(_))
        ));
        assert!(matches!(
            parse_byte_size("MiB"),
            Err(ParseSizeError::InvalidNumber(_))
        ));
    }

    #[test]
    fn parses_bandwidth_with_and_without_per_second() {
        assert_eq!(parse_bandwidth("50MB/s").unwrap(), 50_000_000);
        assert_eq!(parse_bandwidth("50MiB/s").unwrap(), 50 * 1024 * 1024);
        assert_eq!(parse_bandwidth("50MB").unwrap(), 50_000_000);
        assert_eq!(parse_bandwidth("1KB/s").unwrap(), 1000);
        assert_eq!(parse_bandwidth("1KiB/s").unwrap(), 1024);
        assert_eq!(parse_bandwidth("2GB/s").unwrap(), 2_000_000_000);
        assert_eq!(parse_bandwidth("1GiB/s").unwrap(), 1 << 30);
        assert_eq!(parse_bandwidth("10B/s").unwrap(), 10);
        assert_eq!(parse_bandwidth("10b/s").unwrap(), 10);
        assert_eq!(parse_bandwidth("1024").unwrap(), 1024);
        assert_eq!(parse_bandwidth("1.5MiB/s").unwrap(), 1_572_864);
    }

    #[test]
    fn bandwidth_ignores_case_and_whitespace() {
        assert_eq!(parse_bandwidth(" 50 mib /S ").unwrap(), 50 * 1024 * 1024);
        assert_eq!(parse_bandwidth("50mb/s").unwrap(), 50_000_000);
        assert_eq!(parse_bandwidth("  1KB/S  ").unwrap(), 1000);
        assert_eq!(
            parse_bandwidth("8 MB / s").unwrap_err(),
            ParseBandwidthError::UnknownUnit("8 MB / s".into())
        );
    }

    #[test]
    fn rejects_empty_zero_and_garbage_bandwidth() {
        assert_eq!(parse_bandwidth(""), Err(ParseBandwidthError::Empty));
        assert_eq!(parse_bandwidth("   "), Err(ParseBandwidthError::Empty));
        assert_eq!(parse_bandwidth("/s"), Err(ParseBandwidthError::Empty));
        for zero in ["0", "0B/s", "0MB/s", "0.0MiB"] {
            assert_eq!(
                parse_bandwidth(zero),
                Err(ParseBandwidthError::Zero(zero.to_owned())),
                "{zero} must be refused, not read as unlimited"
            );
        }
        assert_eq!(
            parse_bandwidth("-5MB/s"),
            Err(ParseBandwidthError::InvalidNumber("-5MB/s".into()))
        );
        assert_eq!(
            parse_bandwidth("MB/s"),
            Err(ParseBandwidthError::InvalidNumber("MB/s".into()))
        );
        assert_eq!(
            parse_bandwidth("50XB/s"),
            Err(ParseBandwidthError::UnknownUnit("50XB/s".into()))
        );
        assert_eq!(
            parse_bandwidth("50MBs"),
            Err(ParseBandwidthError::UnknownUnit("50MBs".into()))
        );
        assert_eq!(
            parse_bandwidth("50MB/s/x"),
            Err(ParseBandwidthError::UnknownUnit("50MB/s/x".into()))
        );
        assert_eq!(
            parse_bandwidth("1.5B/s"),
            Err(ParseBandwidthError::NotWholeBytes("1.5B/s".into()))
        );
        assert_eq!(
            parse_bandwidth("99999999999999999999PiB/s"),
            Err(ParseBandwidthError::Overflow(
                "99999999999999999999PiB/s".into()
            ))
        );
    }
}
