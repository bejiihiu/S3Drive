//! The upload map: which multipart upload belongs to which member, and the
//! `fed1:<member>:<raw>` codec the `ObjectStore` seam sees.
//!
//! An upload id is a provider id inside one member; it does not survive a member
//! change, so the member is carried in the upload key and pinned for the life of
//! the upload. This file owns `encode_upload_id`/`decode_upload_id` (split on the
//! first two colons, refuse a member id holding one, let a raw id hold as many as
//! it likes), `multipart_begin`/`touch`/`end`/`get`, and the `bytes_reserved`
//! accounting that keeps an unfinished upload's bytes out of the free number.
//!
//! The rows are in [`crate::federation::model`] (`MultipartRow`). Empty on
//! purpose: the schema and the row types are settled, the upload paths are not
//! written yet.
