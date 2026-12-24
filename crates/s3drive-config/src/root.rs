//! Root config document: `[global]`, `[cache]`, `[mounts.<name>]` tables,
//! validation and environment overrides.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::byte_size::{ByteSize, parse_env};
use crate::error::ConfigError;
use crate::mount::MountConfig;

fn default_log_level() -> String {
    "info".to_owned()
}

fn default_max_concurrent_requests() -> u32 {
    64
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GlobalConfig {
    /// tracing filter directive, e.g. `info` or `s3drive=debug`.
    #[serde(default = "default_log_level")]
    pub log_level: String,
    /// Cap on simultaneous provider requests across the whole process.
    #[serde(default = "default_max_concurrent_requests")]
    pub max_concurrent_requests: u32,
}

impl Default for GlobalConfig {
    fn default() -> Self {
        Self {
            log_level: default_log_level(),
            max_concurrent_requests: default_max_concurrent_requests(),
        }
    }
}

fn default_cache_directory() -> PathBuf {
    // relative default; installers/service setup point this at a per-machine
    // data directory -- an empty or relative value is a deployment choice,
    // not something the config layer invents a platform path for.
    PathBuf::from("cache")
}

fn default_cache_max_size() -> ByteSize {
    ByteSize::from_bytes(10 * 1024 * 1024 * 1024)
}

fn default_metadata_cache_ttl_secs() -> u64 {
    60
}

/// Smallest cache block a mount may ask for. Below this a block is a handful
/// of allocation units and every cold read pays a whole round trip for a few
/// kilobytes.
pub const MIN_CACHE_BLOCK_BYTES: u64 = 64 * 1024;

/// Largest cache block: one block is one fetch, so the block is also the
/// smallest thing worth a round trip -- and the RAM held per in-flight fetch
/// grows with it.
pub const MAX_CACHE_BLOCK_BYTES: u64 = 4 * 1024 * 1024;

/// The allocation unit Windows sees on a mounted volume. A block is a whole
/// number of these, so `allocation_size` still describes real clusters.
pub const ALLOCATION_UNIT_BYTES: u64 = 4 * 1024;

fn default_cache_block_size() -> ByteSize {
    // one fetch per 256 KiB: a 1 MiB sequential read is four GETs instead of
    // 256, while a small file still costs one fetch of a bounded size
    ByteSize::from_bytes(256 * 1024)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CacheConfig {
    #[serde(default = "default_cache_directory")]
    pub directory: PathBuf,
    #[serde(default = "default_cache_max_size")]
    pub max_size: ByteSize,
    #[serde(default = "default_metadata_cache_ttl_secs")]
    pub metadata_cache_ttl_secs: u64,
    /// Bytes per cached block: the unit of a fetch, an eviction and a dirty
    /// range. Changing it invalidates the on-disk cache (blocks are keyed by
    /// index, and an index means a different offset at a different size), so
    /// the disk layer wipes itself when this does not match what it was
    /// written with.
    #[serde(default = "default_cache_block_size")]
    pub block_size: ByteSize,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            directory: default_cache_directory(),
            max_size: default_cache_max_size(),
            metadata_cache_ttl_secs: default_metadata_cache_ttl_secs(),
            block_size: default_cache_block_size(),
        }
    }
}

impl CacheConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        let size = self.block_size.as_bytes();
        if !(MIN_CACHE_BLOCK_BYTES..=MAX_CACHE_BLOCK_BYTES).contains(&size) {
            return Err(ConfigError::invalid(
                "cache.block_size",
                format!(
                    "block size {size} bytes is outside {MIN_CACHE_BLOCK_BYTES}..={MAX_CACHE_BLOCK_BYTES}"
                ),
            ));
        }
        if !size.is_multiple_of(ALLOCATION_UNIT_BYTES) {
            return Err(ConfigError::invalid(
                "cache.block_size",
                format!(
                    "block size {size} bytes is not a whole number of {ALLOCATION_UNIT_BYTES}-byte allocation units"
                ),
            ));
        }
        Ok(())
    }
}

/// The whole configuration document.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Config {
    #[serde(default)]
    pub global: GlobalConfig,
    #[serde(default)]
    pub cache: CacheConfig,
    #[serde(default)]
    pub mounts: BTreeMap<String, MountConfig>,
}

impl Config {
    pub fn from_toml_str(text: &str) -> Result<Self, ConfigError> {
        let config: Self = toml::from_str(text)?;
        config.validate()?;
        Ok(config)
    }

    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_path_buf(),
            source,
        })?;
        Self::from_toml_str(&text)
    }

    /// Serialize back to TOML (for `doctor`/export surfaces; secrets are
    /// never part of this document, so the output is safe to show).
    pub fn to_toml_string(&self) -> Result<String, ConfigError> {
        toml::to_string(self).map_err(|e| ConfigError::InvalidValue {
            field: "config".to_owned(),
            message: format!("failed to serialize configuration: {e}"),
        })
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.global.log_level.trim().is_empty() {
            return Err(ConfigError::invalid(
                "global.log_level",
                "log level is empty",
            ));
        }
        if self.global.max_concurrent_requests == 0 {
            return Err(ConfigError::invalid(
                "global.max_concurrent_requests",
                "must be at least 1",
            ));
        }
        if self.cache.directory.as_os_str().is_empty() {
            return Err(ConfigError::invalid(
                "cache.directory",
                "cache directory is empty",
            ));
        }
        if self.cache.max_size.as_bytes() == 0 {
            return Err(ConfigError::invalid(
                "cache.max_size",
                "cache size must be non-zero",
            ));
        }
        self.cache.validate()?;
        let mut drive_letters: BTreeMap<String, String> = BTreeMap::new();
        for (name, mount) in &self.mounts {
            validate_mount_name(name)?;
            mount.validate(name)?;
            let letter = mount.normalized_drive_letter();
            if let Some(other) = drive_letters.insert(letter.clone(), name.clone()) {
                return Err(ConfigError::invalid(
                    "mounts",
                    format!("drive letter {letter} is used by both {other:?} and {name:?}"),
                ));
            }
        }
        Ok(())
    }

    /// Apply `S3DRIVE_*` environment overrides on top of file values.
    /// Recognized names: `S3DRIVE_LOG_LEVEL`,
    /// `S3DRIVE_MAX_CONCURRENT_REQUESTS`, `S3DRIVE_CACHE_DIRECTORY`,
    /// `S3DRIVE_CACHE_MAX_SIZE`, `S3DRIVE_METADATA_CACHE_TTL_SECS`.
    /// Anything else in the environment is ignored.
    pub fn apply_env_overrides(&mut self) -> Result<(), ConfigError> {
        if let Some(value) = env_var("S3DRIVE_LOG_LEVEL") {
            self.global.log_level = value;
        }
        if let Some(value) = env_var("S3DRIVE_MAX_CONCURRENT_REQUESTS") {
            self.global.max_concurrent_requests =
                parse_env_u32("S3DRIVE_MAX_CONCURRENT_REQUESTS", &value)?;
        }
        if let Some(value) = env_var("S3DRIVE_CACHE_DIRECTORY") {
            self.cache.directory = PathBuf::from(value);
        }
        if let Some(value) = env_var("S3DRIVE_CACHE_MAX_SIZE") {
            self.cache.max_size = parse_env("S3DRIVE_CACHE_MAX_SIZE", &value)?;
        }
        if let Some(value) = env_var("S3DRIVE_METADATA_CACHE_TTL_SECS") {
            self.cache.metadata_cache_ttl_secs =
                parse_env_u64("S3DRIVE_METADATA_CACHE_TTL_SECS", &value)?;
        }
        self.validate()
    }
}

fn env_var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

fn parse_env_u32(name: &str, value: &str) -> Result<u32, ConfigError> {
    value.parse().map_err(|_| ConfigError::InvalidEnv {
        name: name.to_owned(),
        value: value.to_owned(),
        message: "expected an unsigned integer".to_owned(),
    })
}

fn parse_env_u64(name: &str, value: &str) -> Result<u64, ConfigError> {
    value.parse().map_err(|_| ConfigError::InvalidEnv {
        name: name.to_owned(),
        value: value.to_owned(),
        message: "expected an unsigned integer".to_owned(),
    })
}

fn validate_mount_name(name: &str) -> Result<(), ConfigError> {
    let ok = !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'));
    if ok {
        Ok(())
    } else {
        Err(ConfigError::invalid(
            "mounts",
            format!("mount name {name:?} must be alphanumeric plus '-' '_' '.'"),
        ))
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

    use super::*;

    const EXAMPLE: &str = r#"
[global]
log_level = "info"
max_concurrent_requests = 64

[cache]
directory = "C:/ProgramData/S3Drive/cache"
max_size = "100GB"
metadata_cache_ttl_secs = 60

[mounts.production]
endpoint = "https://s3.example.com"
region = "auto"
bucket = "my-projects"
prefix = "workspace"
drive_letter = "S:"
namespace = "managed"
consistency = "optimistic"
cache_mode = "standard"

[mounts.production.multipart]
part_size = "32MiB"
max_concurrency = 8

[mounts.production.retry]
max_attempts = 5
initial_backoff_ms = 250
max_backoff_ms = 30000
"#;

    #[test]
    fn parses_full_example() {
        let config = Config::from_toml_str(EXAMPLE).unwrap();
        assert_eq!(config.global.log_level, "info");
        assert_eq!(config.global.max_concurrent_requests, 64);
        assert_eq!(config.cache.max_size.as_bytes(), 100 * 1000u64.pow(3));
        assert_eq!(config.cache.metadata_cache_ttl_secs, 60);
        let mount = &config.mounts["production"];
        assert_eq!(mount.bucket, "my-projects");
        assert_eq!(mount.prefix, "workspace");
        assert_eq!(mount.namespace, crate::mount::NamespaceMode::Managed);
        assert_eq!(mount.consistency, crate::mount::ConsistencyMode::Optimistic);
        assert_eq!(mount.cache_mode, crate::mount::CacheMode::Standard);
        assert_eq!(mount.multipart.part_size.as_bytes(), 32 * 1024 * 1024);
        assert_eq!(mount.retry.max_attempts, 5);
    }

    #[test]
    fn empty_document_yields_defaults() {
        let config = Config::from_toml_str("").unwrap();
        assert_eq!(config, Config::default());
        assert!(config.mounts.is_empty());
        assert_eq!(config.cache.max_size.as_bytes(), 10 * 1024 * 1024 * 1024);
    }

    #[test]
    fn rejects_duplicate_drive_letters_and_bad_names() {
        let text = r#"
[mounts.one]
endpoint = "https://a.example.com"
bucket = "b1"
drive_letter = "S:"

[mounts.two]
endpoint = "https://b.example.com"
bucket = "b2"
drive_letter = "s:"
"#;
        assert!(Config::from_toml_str(text).is_err());
        let bad_name = r#"
[mounts."bad name"]
endpoint = "https://a.example.com"
bucket = "b1"
"#;
        assert!(Config::from_toml_str(bad_name).is_err());
    }

    #[test]
    fn rejects_invalid_documents() {
        assert!(Config::from_toml_str("[global]\nmax_concurrent_requests = 0\n").is_err());
        assert!(Config::from_toml_str("[cache]\ndirectory = \"x\"\nmax_size = \"0B\"\n").is_err());
        assert!(Config::from_toml_str("this is = not toml [").is_err());
        assert!(
            Config::from_toml_str("[cache]\ndirectory = \"x\"\nmax_size = \"huge\"\n").is_err()
        );
    }

    #[test]
    fn the_cache_block_size_has_a_product_range() {
        let bare = Config::from_toml_str("").unwrap();
        assert_eq!(bare.cache.block_size.as_bytes(), 256 * 1024);

        let parsed = Config::from_toml_str("[cache]\nblock_size = \"1MiB\"\n").unwrap();
        assert_eq!(parsed.cache.block_size.as_bytes(), 1024 * 1024);

        // the range is the product's, not the block type's: a block is a
        // fetch, and a fetch below 64 KiB or above 4 MiB is a bad trade
        for bad in [
            MIN_CACHE_BLOCK_BYTES - ALLOCATION_UNIT_BYTES,
            MAX_CACHE_BLOCK_BYTES + ALLOCATION_UNIT_BYTES,
            // inside the range but not a whole number of allocation units
            MIN_CACHE_BLOCK_BYTES + 512,
            0,
        ] {
            let text = format!("[cache]\nblock_size = \"{bad}B\"\n");
            let error = Config::from_toml_str(&text).unwrap_err();
            assert!(error.to_string().contains("block_size"), "{error}");
        }
        // both ends are legal
        for good in [MIN_CACHE_BLOCK_BYTES, MAX_CACHE_BLOCK_BYTES] {
            let text = format!("[cache]\nblock_size = \"{good}B\"\n");
            assert!(Config::from_toml_str(&text).is_ok(), "{good} must be legal");
        }
    }

    #[test]
    fn roundtrips_through_toml() {
        let config = Config::from_toml_str(EXAMPLE).unwrap();
        let text = config.to_toml_string().unwrap();
        let reparsed = Config::from_toml_str(&text).unwrap();
        assert_eq!(reparsed, config);
    }

    #[test]
    fn env_overrides_apply_and_validate() {
        // single test touching these vars: env mutation is process-global.
        let names = [
            "S3DRIVE_LOG_LEVEL",
            "S3DRIVE_MAX_CONCURRENT_REQUESTS",
            "S3DRIVE_CACHE_MAX_SIZE",
        ];
        for name in names {
            unsafe { std::env::remove_var(name) };
        }
        unsafe {
            std::env::set_var("S3DRIVE_LOG_LEVEL", "debug");
            std::env::set_var("S3DRIVE_MAX_CONCURRENT_REQUESTS", "7");
            std::env::set_var("S3DRIVE_CACHE_MAX_SIZE", "1GiB");
        }
        let mut config = Config::default();
        let result = config.apply_env_overrides();
        for name in names {
            unsafe { std::env::remove_var(name) };
        }
        result.unwrap();
        assert_eq!(config.global.log_level, "debug");
        assert_eq!(config.global.max_concurrent_requests, 7);
        assert_eq!(config.cache.max_size.as_bytes(), 1024 * 1024 * 1024);

        unsafe { std::env::set_var("S3DRIVE_MAX_CONCURRENT_REQUESTS", "not-a-number") };
        let mut config = Config::default();
        let result = config.apply_env_overrides();
        unsafe { std::env::remove_var("S3DRIVE_MAX_CONCURRENT_REQUESTS") };
        assert!(matches!(result, Err(ConfigError::InvalidEnv { .. })));
    }
}
