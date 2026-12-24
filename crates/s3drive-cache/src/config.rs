//! Cache configuration. Byte limits are mandatory constructor arguments,
//! not optional tuning knobs with a silent default: an unbounded cache is
//! how a mount eats the user's disk, and we would rather fail to open than
//! nobody noticing until the volume is full.
//!
//! Mode policies (what a read-through fetch stores):
//!
//! - [`CacheMode::Minimal`] -- fetched blocks live in L1 only. Hot data is
//!   still served from RAM, but nothing read-through is persisted, so disk
//!   footprint tracks only what callers explicitly staged via `put_block`.
//! - [`CacheMode::Standard`] -- fetched blocks are stored in L1 + L2, so
//!   they survive restarts. This is the default shape.
//! - [`CacheMode::AggressivePrefetch`] -- standard storage plus read-ahead:
//!   after a network fetch, the next `read_ahead_blocks` neighbours are
//!   fetched inline (still bounded by the same byte budgets) before the
//!   call returns. Callers who want warming without latency on the read
//!   path should use the explicit `prefetch` API instead.
//! - [`CacheMode::Offline`] -- never touches the network. Hits serve,
//!   misses fail with a typed `OfflineMiss`. Offline promises access to
//!   what was already downloaded; it does NOT promise that anything queued
//!   locally will sync later -- conflicts stay visible to the caller.

use crate::error::CacheError;

/// Sanity cap on read-ahead so a config typo cannot turn one read into a
/// thousand fetches.
pub const MAX_READ_AHEAD_BLOCKS: u32 = 256;

/// What a fetch-through stores.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CacheMode {
    Minimal,
    #[default]
    Standard,
    AggressivePrefetch,
    Offline,
}

/// Validated cache configuration. Build via [`CacheConfig::new`]; the `with_*`
/// setters re-validate so a config can never drift into an invalid state.
#[derive(Debug, Clone)]
pub struct CacheConfig {
    /// Block size in bytes. A block's byte range is
    /// `[index * block_size, (index + 1) * block_size)`.
    ///
    /// This is the unit of a fetch, an eviction and a dirty range. The value
    /// here only has to make the arithmetic work (non-zero, one block fits
    /// moka's `u32` weight); the *product* range a person may configure --
    /// 64 KiB to 4 MiB, a whole number of 4 KiB allocation units -- belongs
    /// to the configuration layer that owns the document, which is where it
    /// is validated and documented.
    pub block_size: u64,
    /// L1 (RAM) capacity in bytes. The effective moka capacity is 80% of
    /// this (see [`CacheConfig::effective_l1_capacity`]).
    pub l1_capacity_bytes: u64,
    /// L2 (disk) capacity in bytes. Hard for clean blocks, best effort under
    /// protection: inserts evict clean blocks until the tracked size fits
    /// again, while dirty and pinned blocks are never evicted -- protected
    /// data can hold the total over budget, loudly, by design.
    pub l2_capacity_bytes: u64,
    pub mode: CacheMode,
    /// Neighbour blocks fetched after each network fetch in aggressive mode.
    pub read_ahead_blocks: u32,
    /// Max concurrent fetches inside one `prefetch` call (semaphore permits).
    pub prefetch_concurrency: usize,
    /// Max block fetches in flight for one `get_range`. A range is assembled
    /// from whole blocks, and the blocks are independent: this is how many of
    /// them may be on the wire at once. It is also the RAM bound on a range
    /// read's in-flight blocks (`fetch_concurrency * block_size`) on top of the
    /// bytes the caller asked for.
    pub fetch_concurrency: usize,
}

impl CacheConfig {
    pub fn new(
        block_size: u64,
        l1_capacity_bytes: u64,
        l2_capacity_bytes: u64,
        mode: CacheMode,
    ) -> Result<Self, CacheError> {
        let config = Self {
            block_size,
            l1_capacity_bytes,
            l2_capacity_bytes,
            mode,
            read_ahead_blocks: 2,
            prefetch_concurrency: 4,
            fetch_concurrency: 4,
        };
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<(), CacheError> {
        let bad = |msg: String| Err(CacheError::InvalidConfig(msg));
        if self.block_size == 0 {
            return bad("block_size must be non-zero".into());
        }
        if self.block_size > u32::MAX as u64 {
            return bad(format!(
                "block_size {} exceeds the moka weigher range (u32 weights)",
                self.block_size
            ));
        }
        if self.l1_capacity_bytes == 0 {
            return bad(
                "l1_capacity_bytes must be non-zero (a cache with no byte limit is not a cache)"
                    .into(),
            );
        }
        if self.l2_capacity_bytes == 0 {
            return bad(
                "l2_capacity_bytes must be non-zero (a cache with no byte limit is not a cache)"
                    .into(),
            );
        }
        if self.prefetch_concurrency == 0 {
            return bad("prefetch_concurrency must be at least 1".into());
        }
        if self.fetch_concurrency == 0 {
            return bad("fetch_concurrency must be at least 1".into());
        }
        if self.read_ahead_blocks > MAX_READ_AHEAD_BLOCKS {
            return bad(format!(
                "read_ahead_blocks {} exceeds sanity cap {MAX_READ_AHEAD_BLOCKS}",
                self.read_ahead_blocks
            ));
        }
        Ok(())
    }

    /// moka's weighted capacity is a best-effort bound under concurrent
    /// inserts (upstream wording), so the configured L1 budget is spent at
    /// 80% to absorb overshoot, per the crate-selection research.
    pub fn effective_l1_capacity(&self) -> u64 {
        ((self.l1_capacity_bytes / 5) * 4).max(1)
    }

    pub fn with_read_ahead(mut self, blocks: u32) -> Result<Self, CacheError> {
        self.read_ahead_blocks = blocks;
        self.validate()?;
        Ok(self)
    }

    /// Override the block size. See the field docs for who owns the product
    /// range.
    pub fn with_block_size(mut self, block_size: u64) -> Result<Self, CacheError> {
        self.block_size = block_size;
        self.validate()?;
        Ok(self)
    }

    pub fn with_prefetch_concurrency(mut self, concurrency: usize) -> Result<Self, CacheError> {
        self.prefetch_concurrency = concurrency;
        self.validate()?;
        Ok(self)
    }

    /// Override how many block fetches of one range may be in flight.
    pub fn with_fetch_concurrency(mut self, concurrency: usize) -> Result<Self, CacheError> {
        self.fetch_concurrency = concurrency;
        self.validate()?;
        Ok(self)
    }

    /// Byte range of block `index`, overflow-checked.
    pub fn block_range(&self, index: u64) -> Result<s3drive_core::ByteRange, CacheError> {
        let start = index
            .checked_mul(self.block_size)
            .ok_or_else(|| CacheError::InvalidRequest(format!("block index {index} overflows")))?;
        let end = start
            .checked_add(self.block_size - 1)
            .ok_or_else(|| CacheError::InvalidRequest(format!("block index {index} overflows")))?;
        Ok(s3drive_core::ByteRange::new(start, end)?)
    }
}
