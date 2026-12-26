//! What a chunk costs and what the pool's chunks add up to.
//!
//! Three views on the same bytes, each with one source:
//!
//! - [`footprint`] is what storing one chunk under a protection writes: a single
//!   raw piece, two mirror copies, or six EC 4+2 shards (each `ceil(len/4)`
//!   rounded up to even, so a short last chunk pays the padding);
//! - [`usage_of`] sums catalog rows: live file rows give `logical`, distinct
//!   reachable chunk rows give `unique`, `data_stored`, `parity_stored` and their
//!   sum `physical` (which should equal the bytes on `chunk_pieces`);
//! - [`allocation_of`] turns free bytes into usable bytes under a protection:
//!   `single = free`, `mirror-2 = free/2`, `ec-4-2 = free*4/6`. A protection
//!   whose declared domains fall short allocates nothing
//!   ([`allocation_of_with_domains`]), and [`ChunkCapacity`] keeps every source
//!   visible instead of inventing a total the provider never stated.
//!
//! `Protection` and `ChunkEncoding` live here for now because this crate cannot
//! depend on the manifest crate yet; the wire names (`single`, `mirror-2`,
//! `ec-4-2`, `raw`) are the catalog's, so a later re-export is a rename, not a
//! migration.

use serde::{Deserialize, Serialize};

use crate::error::CapacityError;
use crate::totals::PoolTotals;

/// The largest logical chunk the catalog accepts, in bytes (64 MiB).
///
/// Mirrors the `chunks.size` check in the schema and the largest chunk profile;
/// a caller that hands a bigger length to [`footprint`] gets a typed refusal
/// rather than arithmetic on a chunk that cannot exist.
pub const MAX_CHUNK_BYTES: u64 = 64 * 1024 * 1024;

/// Systematic Reed-Solomon 4+2 geometry: four data shards, two parity shards.
const DATA_SHARDS: u64 = 4;
const PARITY_SHARDS: u64 = 2;
const EC_SHARDS: u64 = DATA_SHARDS + PARITY_SHARDS;

/// How a chunk is protected on the members.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Protection {
    /// One raw piece.
    #[serde(rename = "single")]
    Single,
    /// Two raw copies on distinct failure domains.
    #[serde(rename = "mirror-2")]
    Mirror2,
    /// Six systematic RS shards (four data, two parity) on distinct domains.
    #[serde(rename = "ec-4-2")]
    Ec42,
}

impl Protection {
    /// The catalog and config spelling.
    pub const fn as_str(self) -> &'static str {
        match self {
            Protection::Single => "single",
            Protection::Mirror2 => "mirror-2",
            Protection::Ec42 => "ec-4-2",
        }
    }

    /// How many pieces one chunk writes under this protection.
    pub const fn pieces(self) -> u8 {
        match self {
            Protection::Single => 1,
            Protection::Mirror2 => 2,
            Protection::Ec42 => 6,
        }
    }

    /// How many distinct declared failure domains the protection needs: one per
    /// piece (two mirror copies, six EC shards), so a pool with fewer domains
    /// cannot satisfy it and allocates nothing.
    pub const fn required_domains(self) -> u8 {
        self.pieces()
    }
}

/// How a chunk is encoded in the catalog (`chunks.encoding`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ChunkEncoding {
    /// Whole content as raw bytes (single or mirror copies).
    #[serde(rename = "raw")]
    Raw,
    /// Reed-Solomon 4+2 shards.
    #[serde(rename = "ec-4-2")]
    Ec42,
}

impl ChunkEncoding {
    /// The catalog spelling.
    pub const fn as_str(self) -> &'static str {
        match self {
            ChunkEncoding::Raw => "raw",
            ChunkEncoding::Ec42 => "ec-4-2",
        }
    }
}

/// `ceil(content_len / 4)` rounded up to an even number of bytes.
///
/// Kept in `u64` so the saturating usage sums can feed it any row size without
/// a panic; the real chunk ceiling is enforced by [`footprint`].
fn even_quarter(content_len: u64) -> u64 {
    let quarter = content_len.div_ceil(DATA_SHARDS);
    quarter + (quarter & 1)
}

/// The shard size for `ec-4-2`: `ceil(content_len / 4)` rounded up to even.
///
/// Exact for every legal chunk (`content_len <= MAX_CHUNK_BYTES`, where the
/// result is at most 16 MiB). Absurd inputs above 16 GiB saturate at `u32::MAX`
/// instead of wrapping; [`footprint`] refuses those lengths before calling this.
pub fn shard_size_for(content_len: u64) -> u32 {
    let value = even_quarter(content_len);
    if value > u64::from(u32::MAX) {
        u32::MAX
    } else {
        // safe: checked against u32::MAX just above
        value as u32
    }
}

/// The bytes one chunk writes, split so every output has one meaning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Footprint {
    /// logical content bytes.
    pub logical: u64,
    /// physical bytes written to members (`data_stored + parity_stored`).
    pub stored: u64,
    /// data pieces: raw copies × size, or four EC data shards.
    pub data_stored: u64,
    /// parity pieces: two EC shards, zero for raw protections.
    pub parity_stored: u64,
    /// `stored - logical`: redundancy plus EC padding.
    pub overhead: u64,
    /// shard size for `ec-4-2`, `None` for raw protections.
    pub shard_size: Option<u32>,
    pieces: [u64; 6],
    piece_count: u8,
}

impl Footprint {
    /// The size of each piece in write order: one raw piece, two mirror copies,
    /// or the six EC shards 0..=5.
    pub fn piece_sizes(&self) -> &[u64] {
        &self.pieces[..usize::from(self.piece_count)]
    }

    /// The size of the piece at `index`, `None` when the protection has no such
    /// piece.
    pub fn piece_size(&self, index: u8) -> Option<u64> {
        self.piece_sizes().get(usize::from(index)).copied()
    }

    /// How many pieces the protection writes (1, 2 or 6).
    pub fn piece_count(&self) -> u8 {
        self.piece_count
    }
}

/// What storing one chunk of `content_len` bytes costs under `protection`.
///
/// Refuses a length over [`MAX_CHUNK_BYTES`] with [`CapacityError::ChunkTooLarge`]
/// and any checked-arithmetic overflow with [`CapacityError::FootprintOverflow`];
/// it never clamps and never panics.
pub fn footprint(content_len: u64, protection: Protection) -> Result<Footprint, CapacityError> {
    if content_len > MAX_CHUNK_BYTES {
        return Err(CapacityError::ChunkTooLarge {
            bytes: content_len,
            limit: MAX_CHUNK_BYTES,
        });
    }
    let overflow = || CapacityError::FootprintOverflow { bytes: content_len };
    let mut pieces = [0u64; 6];

    let (stored, data_stored, parity_stored, shard_size, piece_count) = match protection {
        Protection::Single => {
            pieces[0] = content_len;
            (content_len, content_len, 0, None, 1)
        }
        Protection::Mirror2 => {
            let stored = content_len.checked_mul(2).ok_or_else(overflow)?;
            pieces[0] = content_len;
            pieces[1] = content_len;
            (stored, stored, 0, None, 2)
        }
        Protection::Ec42 => {
            let shard = even_quarter(content_len);
            let shard_u32 = u32::try_from(shard).map_err(|_| overflow())?;
            let data_stored = shard.checked_mul(DATA_SHARDS).ok_or_else(overflow)?;
            let parity_stored = shard.checked_mul(PARITY_SHARDS).ok_or_else(overflow)?;
            let stored = data_stored
                .checked_add(parity_stored)
                .ok_or_else(overflow)?;
            pieces = [shard; 6];
            (
                stored,
                data_stored,
                parity_stored,
                Some(shard_u32),
                EC_SHARDS as u8,
            )
        }
    };
    let overhead = stored.checked_sub(content_len).ok_or_else(overflow)?;

    Ok(Footprint {
        logical: content_len,
        stored,
        data_stored,
        parity_stored,
        overhead,
        shard_size,
        pieces,
        piece_count,
    })
}

/// The physical bytes one chunk writes under `protection`; the `stored` number
/// of [`footprint`] with the same checks.
pub fn protection_footprint(
    content_bytes: u64,
    protection: Protection,
) -> Result<u64, CapacityError> {
    Ok(footprint(content_bytes, protection)?.stored)
}

/// One row [`usage_of`] sums.
///
/// Rows come from the catalog already projected: a `File` row is one live
/// `chunk_files` row and a `Chunk` row is one *distinct* chunk reachable from a
/// live generation or an active snapshot (deduplicated by chunk id, not one row
/// per reference). Keeping the two apart is what makes `logical` a property of
/// files and `unique`/`physical` a property of chunks: dedup makes them differ.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChunkUsageRow {
    /// One live logical file.
    File {
        /// logical size in bytes (`chunk_files.size`).
        size: u64,
    },
    /// One distinct reachable chunk (`chunks.size`, `encoding`, `copies`).
    Chunk {
        /// logical content size in bytes.
        size: u64,
        /// raw or EC 4+2.
        encoding: ChunkEncoding,
        /// raw copies (1 or 2; the catalog checks this); ignored for EC, whose
        /// pieces are counted from the shard geometry.
        copies: u8,
    },
}

impl ChunkUsageRow {
    /// A live file row.
    pub const fn file(size: u64) -> Self {
        ChunkUsageRow::File { size }
    }

    /// A distinct reachable chunk row.
    pub const fn chunk(size: u64, encoding: ChunkEncoding, copies: u8) -> Self {
        ChunkUsageRow::Chunk {
            size,
            encoding,
            copies,
        }
    }
}

/// The four chunk numbers plus the two storage halves they are made of.
///
/// All sums saturate: a corrupt row with `u64::MAX` shrinks the arithmetic to
/// zero free rather than wrapping to a tiny number.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkUsage {
    /// `Σ chunk_files.size` over live files.
    pub logical: u64,
    /// `Σ chunks.size` over distinct reachable chunks.
    pub unique: u64,
    /// stored data bytes: raw `copies * size`, EC `4 * shard_size(size)`.
    pub data_stored: u64,
    /// stored parity bytes: EC `2 * shard_size(size)`, zero otherwise.
    pub parity_stored: u64,
    /// `data_stored + parity_stored`; should equal the piece bytes on members.
    pub physical: u64,
}

/// Sum the catalog rows into the chunk numbers.
///
/// `logical` and `unique` are never mixed: `logical` comes only from file rows,
/// `unique` only from chunk rows. EC rows count four data shards and two parity
/// shards at the even-rounded shard size; raw rows count `copies` times the
/// chunk size. Everything saturates and nothing allocates.
pub fn usage_of(rows: impl Iterator<Item = ChunkUsageRow>) -> ChunkUsage {
    let mut usage = ChunkUsage::default();
    for row in rows {
        match row {
            ChunkUsageRow::File { size } => {
                usage.logical = usage.logical.saturating_add(size);
            }
            ChunkUsageRow::Chunk {
                size,
                encoding,
                copies,
            } => {
                usage.unique = usage.unique.saturating_add(size);
                match encoding {
                    ChunkEncoding::Raw => {
                        let stored = size.saturating_mul(u64::from(copies));
                        usage.data_stored = usage.data_stored.saturating_add(stored);
                    }
                    ChunkEncoding::Ec42 => {
                        let shard = even_quarter(size);
                        let data = shard.saturating_mul(DATA_SHARDS);
                        let parity = shard.saturating_mul(PARITY_SHARDS);
                        usage.data_stored = usage.data_stored.saturating_add(data);
                        usage.parity_stored = usage.parity_stored.saturating_add(parity);
                    }
                }
            }
        }
    }
    usage.physical = usage.data_stored.saturating_add(usage.parity_stored);
    usage
}

/// How many usable logical bytes `free` physical bytes are worth under
/// `protection`: `single = free`, `mirror-2 = free/2`, `ec-4-2 = free*4/6`.
///
/// The EC factor is computed as `floor(2 * free / 3)` with division first, so
/// `u64::MAX` does not overflow a saturated multiply. This function is the
/// factor alone; use [`allocation_of_with_domains`] when the number of declared
/// failure domains is known.
pub fn allocation_of(free: u64, protection: Protection) -> u64 {
    match protection {
        Protection::Single => free,
        Protection::Mirror2 => free / 2,
        Protection::Ec42 => {
            let thirds = free / 3;
            let remainder = free % 3;
            thirds * 2 + if remainder == 2 { 1 } else { 0 }
        }
    }
}

/// [`allocation_of`], but zero when fewer than the protection's required
/// distinct domains are declared.
///
/// `mirror-2` needs two domains and `ec-4-2` needs six; a pool short of them is
/// refused at config load, and if a caller asks anyway the honest allocation is
/// zero rather than promising durability the pool cannot place.
pub fn allocation_of_with_domains(free: u64, protection: Protection, domains: usize) -> u64 {
    if domains < usize::from(protection.required_domains()) {
        0
    } else {
        allocation_of(free, protection)
    }
}

/// The usable-bytes figure for a pool total: `allocation_of(total, protection)`.
///
/// `None` is a pool that states no total at all (provider mode with a silent
/// member): no total is invented, and the allocation is zero, the same rule
/// [`crate::free_of`] follows.
pub fn total_alloc(pool_total: Option<u64>, protection: Protection) -> u64 {
    pool_total.map_or(0, |total| allocation_of(total, protection))
}

/// The usable-bytes figure for the pool's free budget:
/// `allocation_of(pool_free, protection)`.
pub fn free_alloc(pool_free: u64, protection: Protection) -> u64 {
    allocation_of(pool_free, protection)
}

/// The chunk capacity picture: usage sums plus the allocation numbers Windows
/// and `pool status` print.
///
/// Every field keeps its source visible: `pool_total` is the pool's own total
/// (`None` when nothing states one — never invented), `pool_free` is the
/// admission budget from [`crate::pool_totals`], and both allocation numbers are
/// those two passed through `protection` with the declared-domain guard.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkCapacity {
    /// logical / unique / data / parity / physical sums.
    pub usage: ChunkUsage,
    /// the default protection the allocation numbers were computed for.
    pub protection: Protection,
    /// how many distinct declared failure domains the pool has.
    pub declared_domains: usize,
    /// the pool's total, `None` when no mode states one.
    pub pool_total: Option<u64>,
    /// the pool's free admission budget.
    pub pool_free: u64,
    /// usable total: `allocation_of_with_domains(pool_total, protection, domains)`.
    pub total_alloc: u64,
    /// usable free: `allocation_of_with_domains(pool_free, protection, domains)`.
    pub free_alloc: u64,
}

impl ChunkCapacity {
    /// Build the view from the pool totals, the usage sums, the default
    /// protection and the declared domain count.
    pub fn of(
        totals: &PoolTotals,
        usage: ChunkUsage,
        protection: Protection,
        declared_domains: usize,
    ) -> Self {
        let total_alloc = totals.total.map_or(0, |total| {
            allocation_of_with_domains(total, protection, declared_domains)
        });
        Self {
            usage,
            protection,
            declared_domains,
            pool_total: totals.total,
            pool_free: totals.free,
            total_alloc,
            free_alloc: allocation_of_with_domains(totals.free, protection, declared_domains),
        }
    }
}
