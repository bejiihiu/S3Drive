//! `[pool.chunks]`: the chunk storage policy, always part of a pool.
//!
//! Chunks are the only storage model of a pool volume, so this table is not a
//! feature switch -- there is no `enabled`, and a document without the section
//! gets the defaults below. The section owns the two vocabularies the engine
//! speaks (`protection` and `dedup`), the size/limit knobs, and the
//! per-directory protection rules.
//!
//! Validation lives here because these refusals are document refusals: every
//! one names the key the person has to edit, and the domain shortfall explains
//! that failure domains are declared labels (or provider-derived), not verified
//! facts.

use s3drive_pool::{DomainScope, MemberSet, RuleListError, validate_rule_paths};
use serde::{Deserialize, Serialize};

use crate::byte_size::ByteSize;
use crate::error::ConfigError;

use super::check_rule_path;

/// Chunk size profiles accepted by the engine, in bytes.
pub const ALLOWED_CHUNK_SIZES: [u64; 5] = [
    4 * 1024 * 1024,
    8 * 1024 * 1024,
    16 * 1024 * 1024,
    32 * 1024 * 1024,
    64 * 1024 * 1024,
];

/// Default chunk size: 16 MiB.
pub const DEFAULT_CHUNK_SIZE: u64 = 16 * 1024 * 1024;
/// Default manifest size cap: 64 MiB.
pub const DEFAULT_MAX_MANIFEST_BYTES: u64 = 64 * 1024 * 1024;
/// Lower bound of `max_manifest_bytes`: 1 MiB.
pub const MIN_MANIFEST_BYTES: u64 = 1024 * 1024;
/// Upper bound of `max_manifest_bytes`: 256 MiB.
pub const MAX_MANIFEST_BYTES: u64 = 256 * 1024 * 1024;
/// Upper bound of `block_cache_mb`, in MiB.
pub const MAX_BLOCK_CACHE_MB: u32 = 4096;
/// Upper bound of `read_concurrency`.
pub const MAX_READ_CONCURRENCY: u32 = 16;
/// Upper bound of `write_concurrency`.
pub const MAX_WRITE_CONCURRENCY: u32 = 8;
/// Upper bound of `gc_grace_hours`.
pub const MAX_GC_GRACE_HOURS: u32 = 720;

fn default_chunk_size() -> ByteSize {
    ByteSize(DEFAULT_CHUNK_SIZE)
}

fn default_block_cache_mb() -> u32 {
    64
}

fn default_read_concurrency() -> u32 {
    4
}

fn default_write_concurrency() -> u32 {
    2
}

fn default_gc_grace_hours() -> u32 {
    24
}

fn default_max_manifest_bytes() -> ByteSize {
    ByteSize(DEFAULT_MAX_MANIFEST_BYTES)
}

/// How many pieces one chunk is written as, and where they may sit.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ChunkProtection {
    /// One raw piece; the default.
    #[default]
    #[serde(rename = "single")]
    Single,
    /// Two raw pieces in distinct failure domains.
    #[serde(rename = "mirror-2")]
    Mirror2,
    /// Six systematic Reed-Solomon 4+2 shard pieces in six distinct domains.
    #[serde(rename = "ec-4-2")]
    Ec42,
}

impl ChunkProtection {
    /// The label used in the document.
    pub fn as_str(self) -> &'static str {
        match self {
            ChunkProtection::Single => "single",
            ChunkProtection::Mirror2 => "mirror-2",
            ChunkProtection::Ec42 => "ec-4-2",
        }
    }

    /// How many distinct failure domains a write of this protection needs.
    pub fn required_domains(self) -> u32 {
        match self {
            ChunkProtection::Single => 1,
            ChunkProtection::Mirror2 => 2,
            ChunkProtection::Ec42 => 6,
        }
    }
}

/// Whether identical content inside one pool is stored once.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ChunkDedup {
    /// Random chunk ids; no content addressing; the default.
    #[default]
    Off,
    /// Keyed content ids scoped to this pool only.
    Pool,
}

impl ChunkDedup {
    /// The label used in the document.
    pub fn as_str(self) -> &'static str {
        match self {
            ChunkDedup::Off => "off",
            ChunkDedup::Pool => "pool",
        }
    }
}

/// `[[pool.chunks.rules]]`: one directory's protection; longest prefix wins.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChunksRuleSection {
    /// normalized pool-relative prefix, e.g. `media/`.
    pub path: String,
    /// `single`, `mirror-2` or `ec-4-2`.
    pub protection: ChunkProtection,
}

/// `[pool.chunks]`: the permanent chunk storage policy of a pool.
///
/// Unknown keys are refused (`deny_unknown_fields`), including `enabled`: the
/// section is not a feature switch and never was. The defaults are the
/// designed profile, so an existing document loads without the table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChunksSection {
    /// one of 4MiB, 8MiB, 16MiB (default), 32MiB, 64MiB.
    #[serde(default = "default_chunk_size")]
    pub chunk_size: ByteSize,
    /// default protection when no rule matches.
    #[serde(default)]
    pub protection: ChunkProtection,
    /// `off` (default) or `pool`.
    #[serde(default)]
    pub dedup: ChunkDedup,
    /// in-process 1 MiB block cache, in MiB: 0..=4096 (default 64, 0 disables).
    #[serde(default = "default_block_cache_mb")]
    pub block_cache_mb: u32,
    /// concurrent piece reads: 1..=16 (default 4).
    #[serde(default = "default_read_concurrency")]
    pub read_concurrency: u32,
    /// concurrent piece writes: 1..=8 (default 2).
    #[serde(default = "default_write_concurrency")]
    pub write_concurrency: u32,
    /// GC grace period in hours: 0..=720 (default 24; 0 is allowed, doctor warns).
    #[serde(default = "default_gc_grace_hours")]
    pub gc_grace_hours: u32,
    /// manifest size cap: 1MiB..=256MiB (default 64MiB).
    #[serde(default = "default_max_manifest_bytes")]
    pub max_manifest_bytes: ByteSize,
    /// optional per-directory protection; longest prefix wins.
    #[serde(default)]
    pub rules: Vec<ChunksRuleSection>,
}

impl Default for ChunksSection {
    fn default() -> Self {
        Self {
            chunk_size: default_chunk_size(),
            protection: ChunkProtection::Single,
            dedup: ChunkDedup::Off,
            block_cache_mb: default_block_cache_mb(),
            read_concurrency: default_read_concurrency(),
            write_concurrency: default_write_concurrency(),
            gc_grace_hours: default_gc_grace_hours(),
            max_manifest_bytes: default_max_manifest_bytes(),
            rules: Vec::new(),
        }
    }
}

impl ChunksSection {
    /// Check every key; every refusal names the key it is about.
    pub fn validate(&self, members: &MemberSet) -> Result<(), ConfigError> {
        if !ALLOWED_CHUNK_SIZES.contains(&self.chunk_size.as_bytes()) {
            return Err(ConfigError::invalid(
                "pool.chunks.chunk_size",
                format!(
                    "chunk_size is {} bytes, which is not one of the supported profiles: use \
                     4MiB, 8MiB, 16MiB, 32MiB or 64MiB",
                    self.chunk_size.as_bytes()
                ),
            ));
        }
        if self.block_cache_mb > MAX_BLOCK_CACHE_MB {
            return Err(ConfigError::invalid(
                "pool.chunks.block_cache_mb",
                format!(
                    "block_cache_mb is {}, outside 0..={MAX_BLOCK_CACHE_MB}; the cache is an \
                     in-process 1 MiB block cache and its size must stay in this range",
                    self.block_cache_mb
                ),
            ));
        }
        if !(1..=MAX_READ_CONCURRENCY).contains(&self.read_concurrency) {
            return Err(ConfigError::invalid(
                "pool.chunks.read_concurrency",
                format!(
                    "read_concurrency is {}, outside 1..={MAX_READ_CONCURRENCY}",
                    self.read_concurrency
                ),
            ));
        }
        if !(1..=MAX_WRITE_CONCURRENCY).contains(&self.write_concurrency) {
            return Err(ConfigError::invalid(
                "pool.chunks.write_concurrency",
                format!(
                    "write_concurrency is {}, outside 1..={MAX_WRITE_CONCURRENCY}",
                    self.write_concurrency
                ),
            ));
        }
        if self.gc_grace_hours > MAX_GC_GRACE_HOURS {
            return Err(ConfigError::invalid(
                "pool.chunks.gc_grace_hours",
                format!(
                    "gc_grace_hours is {}, outside 0..={MAX_GC_GRACE_HOURS}",
                    self.gc_grace_hours
                ),
            ));
        }
        if !(MIN_MANIFEST_BYTES..=MAX_MANIFEST_BYTES).contains(&self.max_manifest_bytes.as_bytes())
        {
            return Err(ConfigError::invalid(
                "pool.chunks.max_manifest_bytes",
                format!(
                    "max_manifest_bytes is {} bytes, outside the supported 1MiB..=256MiB range",
                    self.max_manifest_bytes.as_bytes()
                ),
            ));
        }
        self.check_protection("pool.chunks.protection", self.protection, members)?;

        for (index, rule) in self.rules.iter().enumerate() {
            check_rule_path(&rule.path, format!("pool.chunks.rules.{index}.path"))?;
            self.check_protection(
                &format!("pool.chunks.rules.{index}.protection"),
                rule.protection,
                members,
            )?;
        }
        let paths: Vec<&str> = self.rules.iter().map(|rule| rule.path.as_str()).collect();
        if let Err(error) = validate_rule_paths(paths.iter().copied()) {
            let (field, message) = match &error {
                RuleListError::Duplicate { path } => {
                    let index = self
                        .rules
                        .iter()
                        .enumerate()
                        .filter(|(_, rule)| rule.path == *path)
                        .nth(1)
                        .map_or(0, |(index, _)| index);
                    (
                        format!("pool.chunks.rules.{index}.path"),
                        format!(
                            "rule path {path:?} appears more than once; the longest-prefix \
                             match would be ambiguous"
                        ),
                    )
                }
                RuleListError::Path(_) => ("pool.chunks.rules".to_owned(), error.to_string()),
            };
            return Err(ConfigError::invalid(field, message));
        }
        Ok(())
    }

    fn check_protection(
        &self,
        field: &str,
        protection: ChunkProtection,
        members: &MemberSet,
    ) -> Result<(), ConfigError> {
        let needed = protection.required_domains();
        if needed <= 1 {
            return Ok(());
        }
        // `DomainScope::Provider` distinct keys are exactly the derived failure
        // domains: a member's declared `failure_domain` label wins, otherwise
        // it falls back to its provider. Only write-eligible members count,
        // because a member that refuses new pieces satisfies no protection.
        let declared = members.domain_count(DomainScope::Provider);
        if declared < needed {
            return Err(ConfigError::invalid(
                field,
                format!(
                    "`{}` needs at least {needed} distinct failure domains among write-eligible \
                     members (members with `conditional_writes = \"confirmed\"`), but the pool \
                     declares {declared}. Failure domains are a member's declared \
                     `failure_domain`, or its provider when none is declared; these labels are \
                     declared, not verified. Declare another domain or add a member in a \
                     different domain",
                    protection.as_str()
                ),
            ));
        }
        Ok(())
    }
}
