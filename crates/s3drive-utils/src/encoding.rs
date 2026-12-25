//! Base64, re-exported from [`s3drive_core::encoding`].
//!
//! The codec moved down to `s3drive-core` because a checksum's wire form *is* its
//! base64 spelling: `Checksum` cannot say what a sha256 value looks like without
//! a decoder, and the workspace will not keep two alphabets. This module stays so
//! that `s3drive_utils::base64_encode` keeps its callers.

pub use s3drive_core::encoding::{base64_decode, base64_encode};
