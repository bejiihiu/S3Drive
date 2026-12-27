//! The `ObjectStore` contract: one bucket of file objects, nothing else.
//!
//! The trait speaks in core types only -- byte ranges, revisions, write
//! conditions, checksums, a cancellation token on every call -- and never in
//! provider SDK types. A provider adapter (built on an S3 SDK) is the only
//! place that translates between the two.
//!
//! Methods return boxed futures on purpose: that keeps the trait usable as
//! `Arc<dyn ObjectStore>` for sharing one store across filesystem handles,
//! without another async-trait dependency layer. The boxing cost is noise
//! next to a network round trip.

pub mod capabilities;
pub mod error;
pub mod multipart;
pub mod objects;
pub mod prefixed;
pub mod store;

pub use capabilities::{Capabilities, ConditionalWriteSupport};
pub use error::StorageError;
pub use multipart::{
    AbortMultipartRequest, CompleteMultipartOutcome, CompleteMultipartRequest,
    CreateMultipartOutcome, CreateMultipartRequest, ListPartsOutcome, ListPartsRequest,
    ListUploadsOutcome, ListUploadsRequest, ListedUpload, UploadPartOutcome, UploadPartRequest,
};
pub use objects::{
    CopyOutcome, CopyRequest, DeleteRequest, GetRangeOutcome, GetRangeRequest, HeadRequest,
    ListPageOutcome, ListRequest, PutOutcome, PutRequest,
};
pub use prefixed::PrefixedStore;
pub use s3drive_core::{ByteRange, Checksum, ObjectMetadata, Revision};
pub use store::{BoxFuture, ObjectStore, ensure_not_cancelled};
