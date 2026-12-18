//! Multipart outcome types: a finished part and a listed part.

use serde::{Deserialize, Serialize};

use crate::Checksum;
use crate::error::CoreError;
use crate::ids::{Etag, PartNumber};

/// One part of a completed multipart upload, as reported back at complete time.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletedPart {
    pub part_number: PartNumber,
    pub etag: Etag,
}

impl CompletedPart {
    pub fn new(part_number: PartNumber, etag: Etag) -> Self {
        Self { part_number, etag }
    }
}

/// One part as returned by listing an in-progress upload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartInfo {
    pub part_number: PartNumber,
    pub etag: Option<Etag>,
    pub size: u64,
    pub checksum: Option<Checksum>,
}

/// Validate the part list handed to a complete call: non-empty and in
/// strictly ascending part-number order (duplicates are a caller bug, and
/// providers reject unordered lists anyway).
pub fn validate_completed_parts(parts: &[CompletedPart]) -> Result<(), CoreError> {
    if parts.is_empty() {
        return Err(CoreError::EmptyCompletedParts);
    }
    for pair in parts.windows(2) {
        if let [a, b] = pair
            && b.part_number <= a.part_number
        {
            return Err(CoreError::UnorderedCompletedParts(format!(
                "part {} follows part {}",
                b.part_number, a.part_number
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn part(n: u32) -> CompletedPart {
        CompletedPart::new(
            PartNumber::new(n).unwrap(),
            Etag::new(format!("\"e{n}\"")).unwrap(),
        )
    }

    #[test]
    fn accepts_ordered_parts() {
        assert!(validate_completed_parts(&[part(1)]).is_ok());
        assert!(validate_completed_parts(&[part(1), part(2), part(7)]).is_ok());
    }

    #[test]
    fn rejects_empty_unordered_and_duplicate() {
        assert_eq!(
            validate_completed_parts(&[]),
            Err(CoreError::EmptyCompletedParts)
        );
        assert!(matches!(
            validate_completed_parts(&[part(2), part(1)]),
            Err(CoreError::UnorderedCompletedParts(_))
        ));
        assert!(matches!(
            validate_completed_parts(&[part(1), part(1)]),
            Err(CoreError::UnorderedCompletedParts(_))
        ));
    }
}
