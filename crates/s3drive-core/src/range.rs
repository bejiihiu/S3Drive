//! Inclusive byte ranges, matching the HTTP `Range` header syntax the
//! provider expects: `bytes=<start>-<end>`, end omitted means to EOF.

use serde::{Deserialize, Serialize};

use crate::error::CoreError;

/// An inclusive byte range of an object. `end_inclusive == None` is an
/// open-ended range (`bytes=<start>-`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ByteRange {
    start: u64,
    end_inclusive: Option<u64>,
}

impl ByteRange {
    pub fn new(start: u64, end_inclusive: u64) -> Result<Self, CoreError> {
        if end_inclusive < start {
            return Err(CoreError::InvalidByteRange(format!(
                "end {end_inclusive} is before start {start}"
            )));
        }
        Ok(Self {
            start,
            end_inclusive: Some(end_inclusive),
        })
    }

    /// Range from `start` with `len` bytes; `len` must be non-zero.
    pub fn from_start_len(start: u64, len: u64) -> Result<Self, CoreError> {
        if len == 0 {
            return Err(CoreError::InvalidByteRange(
                "length must be non-zero".to_owned(),
            ));
        }
        let end = start.checked_add(len - 1).ok_or_else(|| {
            CoreError::InvalidByteRange(format!("start {start} + length {len} overflows u64"))
        })?;
        Self::new(start, end)
    }

    pub fn open_ended(start: u64) -> Self {
        Self {
            start,
            end_inclusive: None,
        }
    }

    pub fn start(self) -> u64 {
        self.start
    }

    pub fn end_inclusive(self) -> Option<u64> {
        self.end_inclusive
    }

    /// Number of bytes, unknown for open-ended ranges.
    pub fn len(self) -> Option<u64> {
        self.end_inclusive.map(|end| end - self.start + 1)
    }

    /// True only for a (not constructible through the validating
    /// constructors) zero-length range; kept for the usual len/is_empty pair.
    pub fn is_empty(self) -> bool {
        self.len() == Some(0)
    }

    pub fn is_open_ended(self) -> bool {
        self.end_inclusive.is_none()
    }

    pub fn contains(&self, offset: u64) -> bool {
        offset >= self.start && self.end_inclusive.is_none_or(|end| offset <= end)
    }

    /// Header value for the provider, e.g. `bytes=100-199` or `bytes=100-`.
    pub fn to_header_value(self) -> String {
        match self.end_inclusive {
            Some(end) => format!("bytes={}-{}", self.start, end),
            None => format!("bytes={}-", self.start),
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn builds_headers() {
        assert_eq!(
            ByteRange::new(100, 199).unwrap().to_header_value(),
            "bytes=100-199"
        );
        assert_eq!(ByteRange::open_ended(100).to_header_value(), "bytes=100-");
        assert_eq!(
            ByteRange::from_start_len(100, 100).unwrap().len(),
            Some(100)
        );
        assert_eq!(ByteRange::open_ended(100).len(), None);
    }

    #[test]
    fn rejects_bad_ranges() {
        assert!(ByteRange::new(10, 9).is_err());
        assert!(ByteRange::from_start_len(10, 0).is_err());
        assert!(ByteRange::from_start_len(u64::MAX, 2).is_err());
        assert!(ByteRange::new(5, 5).is_ok());
        assert_eq!(ByteRange::new(5, 5).unwrap().len(), Some(1));
    }

    #[test]
    fn contains_checks_bounds() {
        let range = ByteRange::new(10, 19).unwrap();
        assert!(range.contains(10) && range.contains(19) && range.contains(15));
        assert!(!range.contains(9) && !range.contains(20));
        assert!(ByteRange::open_ended(10).contains(u64::MAX));
    }
}
