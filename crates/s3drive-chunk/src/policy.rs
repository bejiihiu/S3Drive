//! `[pool.chunks]` turned into the engine's policy value.
//!
//! A [`ChunkPolicy`] owns the chunk size profile, the default protection, the
//! per-directory protection rules (longest prefix wins, no globs), the dedup
//! switch and the resource limits. Every knob is validated here, so a policy
//! that reaches the writer is one the manifest format and the config schema
//! both accept.
//!
//! Protection and encoding speak the manifest vocabulary
//! ([`s3drive_manifest::Protection`], [`s3drive_manifest::ChunkEncoding`]).
//! The capacity and config crates still carry their own copies until the
//! cutover; the small adapters at the bottom translate between them without
//! editing those crates.

use s3drive_capacity::{ChunkEncoding as CapacityEncoding, Protection as CapacityProtection};
use s3drive_config::pool::{ChunkDedup, ChunkProtection, ChunksSection};
use s3drive_manifest::{ALLOWED_CHUNK_SIZES, ChunkEncoding, Protection};

use crate::errors::ChunkError;

/// Default chunk size: 16 MiB.
pub const DEFAULT_CHUNK_SIZE: u64 = 16 << 20;

/// Default in-process 1 MiB block cache budget: 64 MiB.
pub const DEFAULT_BLOCK_CACHE_BYTES: usize = 64 << 20;

/// Largest accepted block cache budget: 4096 MiB.
pub const MAX_BLOCK_CACHE_BYTES: usize = 4096 << 20;

/// Default concurrent piece reads.
pub const DEFAULT_READ_CONCURRENCY: usize = 4;

/// Highest accepted concurrent piece reads.
pub const MAX_READ_CONCURRENCY: usize = 16;

/// Default concurrent piece writes.
pub const DEFAULT_WRITE_CONCURRENCY: usize = 2;

/// Highest accepted concurrent piece writes.
pub const MAX_WRITE_CONCURRENCY: usize = 8;

/// Default manifest size cap: 64 MiB.
pub const DEFAULT_MAX_MANIFEST_BYTES: usize = 64 << 20;

/// Smallest accepted manifest size cap: 1 MiB.
pub const MIN_MANIFEST_BYTES: usize = 1 << 20;

/// Largest accepted manifest size cap: 256 MiB.
pub const MAX_MANIFEST_BYTES: usize = 256 << 20;

/// Longest accepted rule path or logical path, in bytes.
pub const MAX_RULE_PATH_LEN: usize = 1024;

/// One directory's protection. `path` is a normalized pool-relative prefix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkRule {
    /// Normalized directory prefix: no leading slash, no dot segments, ends
    /// with `/`; the empty string is the pool root.
    pub path: String,
    /// Protection applied to files under this prefix.
    pub protection: Protection,
}

impl ChunkRule {
    /// Build a rule from a raw path, normalizing it.
    ///
    /// # Errors
    ///
    /// [`ChunkError::InvalidPolicy`] when the path looks like a glob, is not
    /// pool-relative, has a backslash/control character, a `.`/`..`/empty
    /// segment or is over [`MAX_RULE_PATH_LEN`].
    pub fn new(path: impl AsRef<str>, protection: Protection) -> Result<Self, ChunkError> {
        let raw = path.as_ref();
        refuse_glob(raw)?;
        Ok(Self {
            path: normalize_rule_path(raw)?,
            protection,
        })
    }
}

/// The resolved chunk storage policy of a pool.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkPolicy {
    /// Chunk size profile: one of 4, 8, 16, 32 or 64 MiB.
    pub chunk_size: u64,
    /// Default protection when no rule matches.
    pub protection: Protection,
    /// Per-directory protection rules; the longest matching prefix wins.
    pub rules: Vec<ChunkRule>,
    /// Pool-scoped keyed dedup (random ids when false).
    pub dedup: bool,
    /// In-process block cache budget in bytes (0 disables the cache).
    pub block_cache_bytes: usize,
    /// Concurrent piece reads: 1..=16.
    pub read_concurrency: usize,
    /// Concurrent piece writes: 1..=8.
    pub write_concurrency: usize,
    /// Manifest size cap: 1 MiB..=256 MiB.
    pub max_manifest_bytes: usize,
}

impl Default for ChunkPolicy {
    fn default() -> Self {
        Self {
            chunk_size: DEFAULT_CHUNK_SIZE,
            protection: Protection::Single,
            rules: Vec::new(),
            dedup: false,
            block_cache_bytes: DEFAULT_BLOCK_CACHE_BYTES,
            read_concurrency: DEFAULT_READ_CONCURRENCY,
            write_concurrency: DEFAULT_WRITE_CONCURRENCY,
            max_manifest_bytes: DEFAULT_MAX_MANIFEST_BYTES,
        }
    }
}

impl ChunkPolicy {
    /// Build the policy from a config section (values are validated by
    /// [`ChunkPolicy::validate`], not here).
    pub fn from_section(section: &ChunksSection) -> Self {
        Self {
            chunk_size: section.chunk_size.as_bytes(),
            protection: protection_from_config(section.protection),
            rules: section
                .rules
                .iter()
                .map(|rule| ChunkRule {
                    path: rule.path.clone(),
                    protection: protection_from_config(rule.protection),
                })
                .collect(),
            dedup: section.dedup == ChunkDedup::Pool,
            block_cache_bytes: usize::try_from(section.block_cache_mb)
                .unwrap_or(usize::MAX)
                .saturating_mul(1 << 20),
            read_concurrency: usize::try_from(section.read_concurrency).unwrap_or(usize::MAX),
            write_concurrency: usize::try_from(section.write_concurrency).unwrap_or(usize::MAX),
            max_manifest_bytes: usize::try_from(section.max_manifest_bytes.as_bytes())
                .unwrap_or(usize::MAX),
        }
    }

    /// Check every knob and rule; every refusal names the offending value.
    ///
    /// # Errors
    ///
    /// [`ChunkError::InvalidPolicy`] for a chunk size outside the five
    /// profiles, limits out of range, a glob or non-normalized rule path and
    /// duplicate rule paths.
    pub fn validate(&self) -> Result<(), ChunkError> {
        if !ALLOWED_CHUNK_SIZES.contains(&self.chunk_size) {
            return Err(ChunkError::InvalidPolicy(format!(
                "chunk_size {} is not one of the allowed profiles: 4MiB, 8MiB, 16MiB, 32MiB or 64MiB",
                self.chunk_size
            )));
        }
        if self.block_cache_bytes > MAX_BLOCK_CACHE_BYTES {
            return Err(ChunkError::InvalidPolicy(format!(
                "block_cache_bytes {} is outside 0..={MAX_BLOCK_CACHE_BYTES}",
                self.block_cache_bytes
            )));
        }
        if !(1..=MAX_READ_CONCURRENCY).contains(&self.read_concurrency) {
            return Err(ChunkError::InvalidPolicy(format!(
                "read_concurrency {} is outside 1..={MAX_READ_CONCURRENCY}",
                self.read_concurrency
            )));
        }
        if !(1..=MAX_WRITE_CONCURRENCY).contains(&self.write_concurrency) {
            return Err(ChunkError::InvalidPolicy(format!(
                "write_concurrency {} is outside 1..={MAX_WRITE_CONCURRENCY}",
                self.write_concurrency
            )));
        }
        if !(MIN_MANIFEST_BYTES..=MAX_MANIFEST_BYTES).contains(&self.max_manifest_bytes) {
            return Err(ChunkError::InvalidPolicy(format!(
                "max_manifest_bytes {} is outside the supported {MIN_MANIFEST_BYTES}..={MAX_MANIFEST_BYTES} range",
                self.max_manifest_bytes
            )));
        }
        for (index, rule) in self.rules.iter().enumerate() {
            validate_rule_path(&rule.path).map_err(|error| match error {
                ChunkError::InvalidPolicy(message) => {
                    ChunkError::InvalidPolicy(format!("rule {index}: {message}"))
                }
                other => other,
            })?;
            if self.rules[..index]
                .iter()
                .any(|seen| seen.path == rule.path)
            {
                return Err(ChunkError::InvalidPolicy(format!(
                    "rule {index}: path {:?} appears more than once; longest-prefix matching would be ambiguous",
                    rule.path
                )));
            }
        }
        Ok(())
    }

    /// Consume the policy after checking it.
    ///
    /// # Errors
    ///
    /// Whatever [`ChunkPolicy::validate`] refuses.
    pub fn validated(self) -> Result<Self, ChunkError> {
        self.validate()?;
        Ok(self)
    }

    /// Protection for a file at `logical_path` (pool-relative, e.g.
    /// `media/clip.mkv`): the longest matching rule prefix wins; no path, no
    /// match or an unnormalizable path gets the default protection.
    ///
    /// A rule path is a directory prefix ending in `/`, so `media/` matches
    /// `media/clip.mkv` but not `media` (a file named `media` in the root).
    pub fn protection_for(&self, logical_path: Option<&str>) -> Protection {
        let Some(raw) = logical_path else {
            return self.protection;
        };
        let Some(path) = normalize_logical_path(raw) else {
            return self.protection;
        };
        let mut best: Option<&ChunkRule> = None;
        for rule in &self.rules {
            let matches = rule.path.is_empty() || path.starts_with(rule.path.as_str());
            if matches && best.is_none_or(|current| rule.path.len() > current.path.len()) {
                best = Some(rule);
            }
        }
        best.map_or(self.protection, |rule| rule.protection)
    }

    /// Chunk encoding implied by the protection at `logical_path`: `ec-4-2`
    /// chunks are stored as six shards, everything else as raw pieces.
    pub fn encoding_for(&self, logical_path: Option<&str>) -> ChunkEncoding {
        match self.protection_for(logical_path) {
            Protection::Ec42 => ChunkEncoding::Ec42,
            Protection::Single | Protection::Mirror2 => ChunkEncoding::Raw,
        }
    }
}

/// Reject a rule path that looks like a glob: rules are literal prefixes, so
/// a glob would silently never match.
fn refuse_glob(path: &str) -> Result<(), ChunkError> {
    if path.contains(['*', '?', '[', ']']) {
        return Err(ChunkError::InvalidPolicy(format!(
            "rule path {path:?} looks like a glob; chunk rules match a literal prefix, so it would never apply"
        )));
    }
    Ok(())
}

/// Put a rule path into its one accepted shape: pool-relative, no leading
/// slash, no `.`/`..`/empty segments, no backslash or control characters,
/// exactly one trailing `/` (the empty string stays the pool root).
///
/// Whitespace is not trimmed: a prefix ending in a space is a different key.
pub fn normalize_rule_path(raw: &str) -> Result<String, ChunkError> {
    let refuse = |reason: String| ChunkError::InvalidPolicy(format!("rule path {raw:?} {reason}"));
    if raw.len() > MAX_RULE_PATH_LEN {
        return Err(refuse(format!(
            "is {} bytes, the limit is {MAX_RULE_PATH_LEN}",
            raw.len()
        )));
    }
    if raw.is_empty() {
        return Ok(String::new());
    }
    if raw.chars().any(char::is_control) {
        return Err(refuse("contains a control character".to_owned()));
    }
    if raw.contains('\\') {
        return Err(refuse("contains a backslash".to_owned()));
    }
    if raw.starts_with('/') {
        return Err(refuse(
            "must be pool-relative, without a leading slash".to_owned(),
        ));
    }
    let body = raw.trim_end_matches('/');
    if body.is_empty() {
        return Err(refuse("must not be just slashes".to_owned()));
    }
    for segment in body.split('/') {
        if segment.is_empty() || segment == "." {
            return Err(refuse("has an empty or '.' segment".to_owned()));
        }
        if segment == ".." {
            return Err(refuse("has a '..' segment".to_owned()));
        }
    }
    let mut normalized = String::with_capacity(body.len() + 1);
    normalized.push_str(body);
    normalized.push('/');
    Ok(normalized)
}

/// Check that a rule path is well-formed and already normalized.
///
/// # Errors
///
/// [`ChunkError::InvalidPolicy`] for a glob, a bad path or a path that is not
/// equal to its normalized form.
pub fn validate_rule_path(path: &str) -> Result<(), ChunkError> {
    refuse_glob(path)?;
    let normalized = normalize_rule_path(path)?;
    if normalized != path {
        return Err(ChunkError::InvalidPolicy(format!(
            "rule path {path:?} is not normalized; write {normalized:?} instead"
        )));
    }
    Ok(())
}

/// Normalize a logical file path for rule matching; `None` when the path is
/// not a plain pool-relative shape (those match no rule).
fn normalize_logical_path(raw: &str) -> Option<String> {
    if raw.is_empty() || raw.len() > MAX_RULE_PATH_LEN {
        return None;
    }
    if raw.chars().any(char::is_control) || raw.contains('\\') || raw.starts_with('/') {
        return None;
    }
    let body = raw.trim_end_matches('/');
    if body.is_empty() {
        return None;
    }
    for segment in body.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return None;
        }
    }
    Some(raw.to_owned())
}

/// Map the config crate's protection enum into the manifest vocabulary.
pub fn protection_from_config(protection: ChunkProtection) -> Protection {
    match protection {
        ChunkProtection::Single => Protection::Single,
        ChunkProtection::Mirror2 => Protection::Mirror2,
        ChunkProtection::Ec42 => Protection::Ec42,
    }
}

/// Map the capacity crate's protection enum into the manifest vocabulary.
pub fn protection_from_capacity(protection: CapacityProtection) -> Protection {
    match protection {
        CapacityProtection::Single => Protection::Single,
        CapacityProtection::Mirror2 => Protection::Mirror2,
        CapacityProtection::Ec42 => Protection::Ec42,
    }
}

/// Map the manifest protection into the capacity crate's vocabulary (the
/// capacity functions T24 calls still take their local enum until cutover).
pub fn protection_to_capacity(protection: Protection) -> CapacityProtection {
    match protection {
        Protection::Single => CapacityProtection::Single,
        Protection::Mirror2 => CapacityProtection::Mirror2,
        Protection::Ec42 => CapacityProtection::Ec42,
    }
}

/// Map the capacity crate's encoding into the manifest vocabulary.
pub fn encoding_from_capacity(encoding: CapacityEncoding) -> ChunkEncoding {
    match encoding {
        CapacityEncoding::Raw => ChunkEncoding::Raw,
        CapacityEncoding::Ec42 => ChunkEncoding::Ec42,
    }
}

/// Map the manifest encoding into the capacity crate's vocabulary.
pub fn encoding_to_capacity(encoding: ChunkEncoding) -> CapacityEncoding {
    match encoding {
        ChunkEncoding::Raw => CapacityEncoding::Raw,
        ChunkEncoding::Ec42 => CapacityEncoding::Ec42,
    }
}
