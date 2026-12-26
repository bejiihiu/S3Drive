//! Systematic Reed-Solomon 4+2 over six equal shards.
//!
//! One chunk becomes four data shards (plain slices of the content, zero-padded
//! to `4 * shard_size`) and two parity shards; any four of the six rebuild the
//! content. The codec is `reed-solomon-simd` (Leopard-RS).
//!
//! What this crate does not do: it does not hash shards. Reed-Solomon undoes
//! erasures, not errors inside a shard, so a corrupted shard fed to
//! [`reconstruct`] comes back as wrong bytes instead of an error. The caller
//! keeps a per-shard digest, drops every shard that fails it, and only then
//! calls [`reconstruct`] with the survivors.
//!
//! Geometry: `shard_size = ceil(content_len / 4)` rounded up to the next even
//! number, and never below 2 - the codec refuses zero-sized shards, so empty
//! content gets six 2-byte zero shards. Content is capped at
//! [`MAX_CONTENT_BYTES`] (the 64 MiB chunk ceiling).
//!
//! ```
//! use s3drive_erasure::{encode, reconstruct};
//!
//! let content = b"hello erasure";
//! let set = encode(content)?;
//! let len = content.len() as u32;
//! let present: Vec<(u8, &[u8])> = vec![
//!     (0, set.shards[0].as_slice()),
//!     (1, set.shards[1].as_slice()),
//!     (4, set.shards[4].as_slice()),
//!     (5, set.shards[5].as_slice()),
//! ];
//! assert_eq!(reconstruct(&present, len)?, content);
//! # Ok::<(), s3drive_erasure::ErasureError>(())
//! ```

#![warn(missing_docs)]

use reed_solomon_simd as rs;

/// Number of data shards.
pub const K: u8 = 4;

/// Number of parity shards.
pub const M: u8 = 2;

/// Total shards in one set: data shards `0..4`, parity shards `4` and `5`.
pub const SHARDS: u8 = 6;

/// Largest content this crate accepts: the 64 MiB chunk ceiling.
pub const MAX_CONTENT_BYTES: u64 = 64 * 1024 * 1024;

/// Why an encode or reconstruct was refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ErasureError {
    /// Content is larger than [`MAX_CONTENT_BYTES`].
    #[error("content of {content_len} bytes exceeds the {limit}-byte limit")]
    TooLarge {
        /// Size the caller asked to encode or rebuild.
        content_len: u64,
        /// Ceiling this crate accepts.
        limit: u64,
    },

    /// A shard does not have the length the geometry asks for. Truncated,
    /// oversized, odd and empty shards all land here.
    #[error("shard is {got} bytes, expected {expected}")]
    BadShardSize {
        /// `shard_size_for(content_len)`.
        expected: usize,
        /// What the caller handed over.
        got: usize,
    },

    /// Fewer than [`K`] shards were supplied, so nothing can be rebuilt.
    #[error("need at least {required} shards, got {got}")]
    TooFewShards {
        /// Always [`K`].
        required: usize,
        /// How many the caller supplied.
        got: usize,
    },

    /// A shard index is outside `0..6`.
    #[error("shard index {index} is outside 0..{SHARDS}")]
    BadShardIndex {
        /// The offending index.
        index: u8,
    },

    /// The same shard index appeared more than once in the input.
    #[error("shard index {index} appears more than once")]
    DuplicateShard {
        /// The repeated index.
        index: u8,
    },

    /// The underlying codec refused the request; should not happen once the
    /// geometry has been checked, kept so a codec surprise is not a panic.
    #[error("reed-solomon codec: {0}")]
    Codec(String),
}

/// Shard size for `content_len` bytes of content: `ceil(len / 4)` rounded up to
/// the next even number, with a floor of 2.
///
/// Returns [`ErasureError::TooLarge`] above [`MAX_CONTENT_BYTES`].
pub fn shard_size_for(content_len: u64) -> Result<u32, ErasureError> {
    if content_len > MAX_CONTENT_BYTES {
        return Err(ErasureError::TooLarge {
            content_len,
            limit: MAX_CONTENT_BYTES,
        });
    }
    // content_len is bounded by 64 MiB, so this stays well inside u32.
    let ceil = content_len.div_ceil(u64::from(K));
    let even = (ceil + 1) & !1;
    Ok(even.max(2) as u32)
}

/// Six equal shards of one 4+2 set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardSet {
    /// `0..4` are data slices of the content (systematic), `4` and `5` are
    /// parity. Every shard is `shard_size_for(content_len)` bytes long.
    pub shards: [Vec<u8>; 6],
}

/// Split `content` into four zero-padded data shards and two parity shards.
///
/// The data shards are the content slices: byte `i` of the content lives at
/// offset `i % shard_size` of data shard `i / shard_size`, and the tail of the
/// last data shard is zero. The returned parity shards sit at indexes 4 and 5.
pub fn encode(content: &[u8]) -> Result<ShardSet, ErasureError> {
    let shard_size = shard_size_for(content.len() as u64)? as usize;
    let mut data: [Vec<u8>; 4] = std::array::from_fn(|_| vec![0u8; shard_size]);
    for (shard_index, shard) in data.iter_mut().enumerate() {
        let start = shard_index * shard_size;
        if let Some(rest) = content.get(start..) {
            let take = rest.len().min(shard_size);
            shard[..take].copy_from_slice(&rest[..take]);
        }
    }

    let parity = rs::encode(
        usize::from(K),
        usize::from(M),
        data.iter().map(Vec::as_slice),
    )
    .map_err(codec_error)?;
    let mut parity = parity.into_iter();
    let parity_0 = parity
        .next()
        .ok_or_else(|| ErasureError::Codec("codec returned no first parity shard".into()))?;
    let parity_1 = parity
        .next()
        .ok_or_else(|| ErasureError::Codec("codec returned no second parity shard".into()))?;
    let [data_0, data_1, data_2, data_3] = data;

    Ok(ShardSet {
        shards: [data_0, data_1, data_2, data_3, parity_0, parity_1],
    })
}

/// Rebuild the content from any four or more of its six shards.
///
/// `present` carries `(shard index, bytes)` pairs in any order; indexes are
/// `0..6` as returned by [`encode`], each at most once, every shard exactly
/// `shard_size_for(content_len)` bytes. The result is truncated to
/// `content_len` bytes, so the zero padding of the last data shard never
/// reaches the caller.
///
/// This function checks geometry, not integrity: it has no digests and cannot
/// tell a corrupted shard from a good one. Verify each shard's digest before
/// passing it in (see the crate docs).
pub fn reconstruct(present: &[(u8, &[u8])], content_len: u32) -> Result<Vec<u8>, ErasureError> {
    let shard_size = shard_size_for(u64::from(content_len))? as usize;
    if present.len() < usize::from(K) {
        return Err(ErasureError::TooFewShards {
            required: usize::from(K),
            got: present.len(),
        });
    }

    let mut data: [Option<&[u8]>; 4] = [None; 4];
    let mut recovery: Vec<(usize, &[u8])> = Vec::with_capacity(usize::from(M));
    let mut seen = 0u8;
    for &(index, bytes) in present {
        if index >= SHARDS {
            return Err(ErasureError::BadShardIndex { index });
        }
        let bit = 1u8 << index;
        if seen & bit != 0 {
            return Err(ErasureError::DuplicateShard { index });
        }
        seen |= bit;
        if bytes.len() != shard_size {
            return Err(ErasureError::BadShardSize {
                expected: shard_size,
                got: bytes.len(),
            });
        }
        if index < K {
            data[usize::from(index)] = Some(bytes);
        } else {
            recovery.push((usize::from(index - K), bytes));
        }
    }

    // all four data shards here means the content is already in hand; skip the
    // codec entirely. otherwise let it rebuild whatever data shards are missing.
    let restored = if data.iter().all(Option::is_some) {
        None
    } else {
        let originals = data
            .iter()
            .enumerate()
            .filter_map(|(shard_index, shard)| shard.map(|bytes| (shard_index, bytes)));
        Some(rs::decode(usize::from(K), usize::from(M), originals, recovery).map_err(codec_error)?)
    };

    let mut content = Vec::with_capacity(shard_size * usize::from(K));
    for (shard_index, shard) in data.iter().enumerate() {
        let Some(bytes) = *shard else {
            let restored_shard = restored
                .as_ref()
                .and_then(|map| map.get(&shard_index))
                .ok_or_else(|| {
                    ErasureError::Codec(format!("codec did not restore data shard {shard_index}"))
                })?;
            if restored_shard.len() != shard_size {
                return Err(ErasureError::Codec(format!(
                    "codec restored data shard {shard_index} with {} bytes, expected {shard_size}",
                    restored_shard.len()
                )));
            }
            content.extend_from_slice(restored_shard);
            continue;
        };
        content.extend_from_slice(bytes);
    }
    content.truncate(content_len as usize);
    Ok(content)
}

fn codec_error(err: rs::Error) -> ErasureError {
    ErasureError::Codec(err.to_string())
}
