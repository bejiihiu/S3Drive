//! Multipart uploads across the seam, with the member carried in the upload id.
//!
//! Not implemented yet — this module documents the contract its owner builds.
//!
//! The seam's multipart calls carry `(key, upload_id, part_number)` and no member, so
//! the pool encodes the member in the id it hands upward:
//! `fed1:<member-id>:<raw-upload-id>`. The codec lives in
//! [`s3drive_catalog::federation`] (`encode_upload_id` / `decode_upload_id`) and
//! splits on the first two colons only, so a raw id that contains colons round-trips.
//!
//! ## What each call owns
//!
//! - **create**: admission for the *first* part's bytes, placement, then the member's
//!   own create; the catalog row in `multipart` carries member, physical key, layout
//!   and the expected version, and the id returned upward is the encoded one. Part
//!   ceilings are checked against the member's `max_parts` **before** the member is
//!   asked.
//! - **upload_part**: decode, reserve *that part's* bytes on the member, call the
//!   member, update `multipart.bytes_reserved`. A failed part releases its own
//!   reservation and keeps the upload — the repository's rule is that a part failure
//!   is a retry, not an abort.
//! - **complete**: the write condition is checked against the **catalog** version;
//!   the member's complete runs with the member's own recorded etag condition; then
//!   one `commit_put` transaction bumps the version, upserts the location and
//!   releases every part reservation. A refused complete releases every reservation,
//!   forgets the `multipart` row and returns the typed error.
//! - **abort**: release the reservations, drop the row, forward the abort.
//! - **list_parts**: decode and forward. **list_uploads**: fan out to every member
//!   under the prefix and merge — used by orphan sweeps and recovery, never on a read
//!   path.
//!
//! An upload the member no longer knows is not a pool error: `NoSuchUpload` means the
//! resume restarts from the staged bytes, with no reservation left behind.
//!
//! ## The signatures this module is expected to provide
//!
//! ```ignore
//! pub async fn create_multipart(
//!     store: &FederatedStore,
//!     request: CreateMultipartRequest,
//!     cancel: CancellationToken,
//! ) -> Result<CreateMultipartOutcome, StorageError>;
//!
//! pub async fn upload_part(
//!     store: &FederatedStore,
//!     request: UploadPartRequest,
//!     cancel: CancellationToken,
//! ) -> Result<UploadPartOutcome, StorageError>;
//!
//! pub async fn complete_multipart(
//!     store: &FederatedStore,
//!     request: CompleteMultipartRequest,
//!     cancel: CancellationToken,
//! ) -> Result<CompleteMultipartOutcome, StorageError>;
//!
//! pub async fn abort_multipart(
//!     store: &FederatedStore,
//!     request: AbortMultipartRequest,
//!     cancel: CancellationToken,
//! ) -> Result<(), StorageError>;
//!
//! pub async fn list_parts(
//!     store: &FederatedStore,
//!     request: ListPartsRequest,
//!     cancel: CancellationToken,
//! ) -> Result<ListPartsOutcome, StorageError>;
//!
//! pub async fn list_uploads(
//!     store: &FederatedStore,
//!     request: ListUploadsRequest,
//!     cancel: CancellationToken,
//! ) -> Result<ListUploadsOutcome, StorageError>;
//! ```
