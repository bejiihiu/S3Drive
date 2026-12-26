//! Seam multipart uploads: the chunk-model rows behind `create_multipart`,
//! `upload_part`, `list_parts`, `list_uploads`, `complete_multipart` and
//! `abort_multipart`.
//!
//! Three tables, one lifecycle:
//!
//! - `chunk_uploads` — one row per seam upload (`upload_id = "chk1:<uuid v7>"`),
//!   carrying the target file, base/new generation, chunk size, protection and
//!   the running counters (`bytes_received`, `chunks_finalized`);
//! - `chunk_upload_parts` — one row per received part (`part_number`
//!   1..=10000), with the synthetic part etag and checksum the fs resume compares;
//! - `chunk_upload_chunks` — one row per chunk finalized out of the contiguous
//!   part prefix, so GC sees what an open upload already wrote.
//!
//! ## What this file owns, and what it does not
//!
//! The catalog rows only. Bytes live in the spool (`spool_dir`), the pieces land
//! through the piece protocol, and the upload's bytes are reserved piece by piece
//! in `reservations` — so a request here is a few short sqlite statements and
//! never a member call or a spool write.
//!
//! A part may be re-sent (the seam retries): the upsert replaces the row and
//! adjusts `bytes_received` by the size difference, so replaying a part does not
//! inflate the counter. Chunks finalize strictly in order — a `chunk_index` past
//! `chunks_finalized` is a gap refusal, one below is idempotent when identical
//! and a conflict when different.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use s3drive_utils::time::format_rfc3339_secs;

use super::model::ChunkUploadRow;

mod ops;
mod parts;
mod plumbing;
mod types;

pub use ops::*;
pub use parts::*;
pub use types::*;

/// The prefix every upload id this catalog writes carries (`chk1:<uuid v7>`).
pub const UPLOAD_ID_PREFIX: &str = "chk1:";

/// The largest page a seam listing may ask for (same bound as key listings).
pub const MAX_UPLOAD_PAGE: u32 = 1000;

/// Mint a fresh upload id: `chk1:` followed by a uuid v7.
#[must_use]
pub fn new_upload_id() -> String {
    format!("{UPLOAD_ID_PREFIX}{}", uuid::Uuid::now_v7())
}

/// The synthetic part etag the seam stores and resume compares: `p-<hex16>`,
/// derived from the part checksum so a retry of the same bytes gets the same
/// tag.
#[must_use]
pub fn synthetic_part_etag(checksum: &super::model::Checksum) -> String {
    let digest = blake3::hash(checksum.to_string().as_bytes()).to_hex();
    format!("p-{}", &digest[..16])
}

/// When an upload was initiated, as RFC 3339 UTC (seconds resolution) — the
/// string `list_uploads` puts in `initiated`.
#[must_use]
pub fn initiated_rfc3339(upload: &ChunkUploadRow) -> String {
    let at = UNIX_EPOCH
        .checked_add(Duration::from_millis(upload.created_at_ms))
        .unwrap_or(SystemTime::UNIX_EPOCH);
    format_rfc3339_secs(at)
}
