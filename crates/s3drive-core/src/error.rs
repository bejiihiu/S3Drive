use thiserror::Error;

/// Validation failures for the core value types. Construction of a value
/// type fails with one of these instead of producing a half-valid object.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum CoreError {
    #[error("object key is empty")]
    EmptyObjectKey,
    #[error("object key contains a NUL byte")]
    ObjectKeyContainsNul,
    #[error("object key must be relative, not an absolute path: {0:?}")]
    AbsoluteObjectKey(String),
    #[error(
        "object key has an empty, dot or dot-dot segment, a backslash, or a control character: {0:?}"
    )]
    InvalidObjectKeySegment(String),
    #[error("invalid etag: {0:?}")]
    InvalidEtag(String),
    #[error("invalid version id: {0:?}")]
    InvalidVersionId(String),
    #[error("invalid upload id: {0:?}")]
    InvalidUploadId(String),
    #[error("part number {0} is out of range, must be between 1 and 10000")]
    InvalidPartNumber(u32),
    #[error("invalid byte range: {0}")]
    InvalidByteRange(String),
    #[error("matching a revision requires it to carry an etag")]
    MissingEtagForMatch,
    #[error("invalid checksum value: {0:?}")]
    InvalidChecksum(String),
    /// A digest spelled in a shape its algorithm does not use. Two spellings of one
    /// digest must never be compared as strings, so the mismatch is refused where it
    /// is created, naming both the value and the wire form it had to have.
    #[error("checksum {value:?} is not the wire form of its algorithm: expected {expected}")]
    ChecksumShape {
        /// What the caller supplied, verbatim.
        value: String,
        /// What a value for that algorithm looks like.
        expected: String,
    },
    #[error("completed multipart part list is empty")]
    EmptyCompletedParts,
    #[error("completed multipart parts must be in strictly ascending part-number order: {0}")]
    UnorderedCompletedParts(String),
}
