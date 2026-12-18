//! Parsing of human-friendly byte sizes like `32MiB` or `100GB`.
//!
//! Binary suffixes (`KiB`, `MiB`, ...) are powers of 1024, decimal suffixes
//! (`KB`, `MB`, ...) are powers of 1000 -- config files in the wild use both,
//! so both are supported and the distinction is not papered over. A bare
//! number means bytes. Fractions are allowed only when the result is a whole
//! number of bytes (`1.5KiB` is fine, `1.5B` is not). All arithmetic is
//! integer-based; no floats, no rounding surprises.
//!
//! This lives here instead of pulling in a dedicated size-parsing crate: the
//! workspace crate selection has no such dependency, and this parser is about
//! sixty lines with a full test table below.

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
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err(ParseSizeError::Empty);
    }

    // split into leading numeric part (digits with at most one '.') and suffix.
    let split = trimmed
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(trimmed.len());
    let (number, suffix) = trimmed.split_at(split);
    if number.is_empty() || number == "." {
        return Err(ParseSizeError::InvalidNumber(input.to_owned()));
    }
    let multiplier = suffix_multiplier(&suffix.to_ascii_lowercase())
        .ok_or_else(|| ParseSizeError::UnknownSuffix(input.to_owned()))?;
    let (whole, fraction) = match number.split_once('.') {
        Some((whole, fraction)) => {
            if fraction.contains('.') {
                return Err(ParseSizeError::InvalidNumber(input.to_owned()));
            }
            (whole, fraction)
        }
        None => (number, ""),
    };
    if whole.is_empty() && fraction.is_empty() {
        return Err(ParseSizeError::InvalidNumber(input.to_owned()));
    }

    // value = digits / 10^frac_len * multiplier, computed exactly with u128.
    let digits = format!("{whole}{fraction}");
    let numerator: u128 = digits
        .parse()
        .map_err(|_| ParseSizeError::InvalidNumber(input.to_owned()))?;
    let denominator = 10u128.checked_pow(u32::try_from(fraction.len()).unwrap_or(u32::MAX));
    let denominator = denominator.ok_or_else(|| ParseSizeError::Overflow(input.to_owned()))?;
    let scaled = numerator
        .checked_mul(multiplier)
        .ok_or_else(|| ParseSizeError::Overflow(input.to_owned()))?;
    if !scaled.is_multiple_of(denominator) {
        return Err(ParseSizeError::NotWholeBytes(input.to_owned()));
    }
    let value = scaled / denominator;
    u64::try_from(value).map_err(|_| ParseSizeError::Overflow(input.to_owned()))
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
}
