//! EC 4+2 reads: direct data-shard slice, else reconstruct from four verified
//! shards.
//!
//! Filled in by the second half of the piece reader work.

use bytes::Bytes;
use s3drive_catalog::pool::PieceRow;
use tokio_util::sync::CancellationToken;

use crate::errors::ChunkError;

use super::PieceReader;
use super::shape::ChunkShape;

/// Fetch one EC block through the direct-then-reconstruct ladder.
pub(super) async fn fetch_ec_block(
    _reader: &PieceReader,
    _shape: &ChunkShape,
    _ordered: &[PieceRow],
    _block_index: usize,
    _cancel: &CancellationToken,
) -> Result<Bytes, ChunkError> {
    Err(ChunkError::Unsupported(
        "ec-4-2 reads are not wired up in this tree yet".to_owned(),
    ))
}
