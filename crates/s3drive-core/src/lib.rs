//! Core value types shared by every layer.
//!
//! Nothing in here knows about a provider SDK, a filesystem, or a disk: just
//! validated identifiers (`ObjectKey`, `FileId`), revision tokens, byte
//! ranges, conditional-write conditions, multipart types and object metadata.
//! Upper layers validate once at the boundary through these types instead of
//! passing raw strings around and hoping.

pub mod checksum;
pub mod conditional;
pub mod encoding;
pub mod error;
pub mod ids;
pub mod key;
pub mod metadata;
pub mod multipart;
pub mod range;

pub use checksum::{Checksum, ChecksumAlgorithm, algorithm_of_tag};
pub use conditional::{ReadCondition, WriteCondition};
pub use error::CoreError;
pub use ids::{Etag, FileId, MAX_PART_NUMBER, PartNumber, Revision, UploadId};
pub use key::ObjectKey;
pub use metadata::{CopyOutcome, ListPageOutcome, ObjectMetadata, PutOutcome};
pub use multipart::{CompletedPart, PartInfo, validate_completed_parts};
pub use range::ByteRange;
