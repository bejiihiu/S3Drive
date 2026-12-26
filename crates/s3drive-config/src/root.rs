//! Root config document: `[global]`, `[cache]`, `[mounts.<name>]` tables,
//! validation and environment overrides.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use s3drive_core::ChecksumAlgorithm;
use serde::{Deserialize, Serialize};

use crate::byte_size::{ByteSize, parse_env};
use crate::capability::{Addressing, CapabilityState, checksum_by_name};
use crate::error::ConfigError;
use crate::mount::MountConfig;
use crate::pool::PoolConfig;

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

/// Sanity cap on the read-ahead window, matching the cache crate's own bound:
/// a typo in the document must not turn one read into a thousand fetches.
pub const MAX_READ_AHEAD_BLOCKS: u32 = 256;

fn default_read_ahead_blocks() -> u32 {
    2
}

/// The cache section: where the disk layer lives, how big it may get, the block
/// it works in, and how far `cache_mode = "aggressive"` reads ahead.
///
/// Unknown keys are refused here (`deny_unknown_fields`): the document is
/// hand-written, so a setting this build does not read is a typo or a leftover
/// -- either way, pretending to honour it is the one thing a config must not do.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CacheConfig {
    #[serde(default = "default_cache_directory")]
    pub directory: PathBuf,
    #[serde(default = "default_cache_max_size")]
    pub max_size: ByteSize,
    /// Bytes per cached block: the unit of a fetch, an eviction and a dirty
    /// range. Changing it invalidates the on-disk cache (blocks are keyed by
    /// index, and an index means a different offset at a different size), so
    /// the disk layer wipes itself when this does not match what it was
    /// written with.
    #[serde(default = "default_cache_block_size")]
    pub block_size: ByteSize,
    /// Neighbour blocks fetched after each network fetch when
    /// `cache_mode = "aggressive"`: the inline read-ahead window. `0` turns it
    /// off, the cap is [`MAX_READ_AHEAD_BLOCKS`]. The window runs inside the
    /// permit the read already holds, so it costs latency on that one read and
    /// no extra concurrency; `s3drive cache prefetch` is the way to warm
    /// without paying it.
    #[serde(default = "default_read_ahead_blocks")]
    pub read_ahead_blocks: u32,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            directory: default_cache_directory(),
            max_size: default_cache_max_size(),
            block_size: default_cache_block_size(),
            read_ahead_blocks: default_read_ahead_blocks(),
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
        if self.read_ahead_blocks > MAX_READ_AHEAD_BLOCKS {
            return Err(ConfigError::invalid(
                "cache.read_ahead_blocks",
                format!(
                    "{} neighbours is past the sanity cap of {MAX_READ_AHEAD_BLOCKS}",
                    self.read_ahead_blocks
                ),
            ));
        }
        Ok(())
    }
}

/// The whole configuration document.
///
/// `[pool]` is one pooled volume: the members, the placement and chunk
/// protection policy and the control member, described once. It is optional, so
/// every document written before the pool existed still loads unchanged, and it is a
/// single table rather than a map because one machine mounts one pool today --
/// see [`crate::pool`] for what several would change.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Config {
    #[serde(default)]
    pub global: GlobalConfig,
    #[serde(default)]
    pub cache: CacheConfig,
    #[serde(default)]
    pub mounts: BTreeMap<String, MountConfig>,
    #[serde(default)]
    pub pool: Option<PoolConfig>,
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
        if let Some(pool) = &self.pool {
            pool.validate()?;
            // the name is the pool's identity in the drive-letter table and in
            // its catalog directory, so it may not also be a mount's.
            if let Some(volume) = self.mounts.get(&pool.name) {
                return Err(ConfigError::invalid(
                    "pool.name",
                    format!(
                        "pool name {:?} is also a [mounts.<name>] table (bucket {:?}); the name \
                         identifies the volume in the drive-letter table and the catalog \
                         directory, so it has to be unique",
                        pool.name, volume.bucket
                    ),
                ));
            }
            let letter = pool.normalized_drive_letter();
            if let Some(other) = drive_letters.get(&letter) {
                return Err(ConfigError::invalid(
                    "mounts",
                    format!(
                        "drive letter {letter} is used by both the mount {other:?} and the pool \
                         {:?}",
                        pool.name
                    ),
                ));
            }
        }
        Ok(())
    }

    /// Apply `S3DRIVE_*` environment overrides on top of file values.
    /// Recognized names: `S3DRIVE_LOG_LEVEL`,
    /// `S3DRIVE_MAX_CONCURRENT_REQUESTS`, `S3DRIVE_CACHE_DIRECTORY`,
    /// `S3DRIVE_CACHE_MAX_SIZE`.
    ///
    /// Mount-level names apply to *every* mount of the document, because a
    /// machine is normally set up against one provider family: an operator
    /// patching a broken install from a script should not have to rewrite each
    /// table. `S3DRIVE_CAP_CONDITIONAL_WRITES`,
    /// `S3DRIVE_CAP_CONDITIONAL_COMPLETE`, `S3DRIVE_CAP_MULTIPART`,
    /// `S3DRIVE_CAP_CHECKSUMS` (comma-separated names), `S3DRIVE_CAP_ADDRESSING`,
    /// `S3DRIVE_UNCONDITIONAL_COMMITS`, `S3DRIVE_USE_INSTALLER_CREDENTIALS`,
    /// `S3DRIVE_CREDENTIALS_FILE`. Anything else in the environment is ignored.
    ///
    /// Mount-level names reach `[mounts.<name>]` and nothing else: a pool's
    /// member set is not an environment decision. Which buckets a pool writes to
    /// is the threat model's T4 (an endpoint the attacker controls gets the
    /// member's signature), so it is decided by the document, and a variable
    /// that quietly re-pointed a member would be the exact hole the endpoint
    /// policy exists to close.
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
        self.apply_mount_overrides()?;
        self.validate()
    }

    /// The provider-profile and credential overrides, which every mount shares.
    fn apply_mount_overrides(&mut self) -> Result<(), ConfigError> {
        let conditional_writes = env_state("S3DRIVE_CAP_CONDITIONAL_WRITES")?;
        let conditional_complete = env_state("S3DRIVE_CAP_CONDITIONAL_COMPLETE")?;
        let multipart = env_state("S3DRIVE_CAP_MULTIPART")?;
        let addressing = env_addressing("S3DRIVE_CAP_ADDRESSING")?;
        let checksums = env_checksums("S3DRIVE_CAP_CHECKSUMS")?;
        let unconditional_commits = env_bool("S3DRIVE_UNCONDITIONAL_COMMITS")?;
        let use_installer_credentials = env_bool("S3DRIVE_USE_INSTALLER_CREDENTIALS")?;
        let credentials_file = env_var("S3DRIVE_CREDENTIALS_FILE").map(PathBuf::from);

        for mount in self.mounts.values_mut() {
            if let Some(value) = conditional_writes {
                mount.capabilities.conditional_writes = value;
            }
            if let Some(value) = conditional_complete {
                mount.capabilities.conditional_complete = value;
            }
            if let Some(value) = multipart {
                mount.capabilities.multipart = value;
            }
            if let Some(value) = addressing {
                mount.capabilities.addressing = value;
            }
            if let Some(value) = &checksums {
                mount.capabilities.checksums = value.clone();
            }
            if let Some(value) = unconditional_commits {
                mount.unconditional_commits = value;
            }
            if let Some(value) = use_installer_credentials {
                mount.use_installer_credentials = value;
            }
            if let Some(value) = &credentials_file {
                mount.credentials_file = Some(value.clone());
            }
        }
        Ok(())
    }
}

fn env_state(name: &str) -> Result<Option<CapabilityState>, ConfigError> {
    let Some(value) = env_var(name) else {
        return Ok(None);
    };
    match CapabilityState::parse(&value) {
        Some(state) => Ok(Some(state)),
        None => Err(ConfigError::InvalidEnv {
            name: name.to_owned(),
            value,
            message: "expected confirmed, unavailable or unknown".to_owned(),
        }),
    }
}

fn env_addressing(name: &str) -> Result<Option<Addressing>, ConfigError> {
    let Some(value) = env_var(name) else {
        return Ok(None);
    };
    match Addressing::parse(&value) {
        Some(addressing) => Ok(Some(addressing)),
        None => Err(ConfigError::InvalidEnv {
            name: name.to_owned(),
            value,
            message: "expected auto or path".to_owned(),
        }),
    }
}

fn env_checksums(name: &str) -> Result<Option<Vec<ChecksumAlgorithm>>, ConfigError> {
    let Some(value) = env_var(name) else {
        return Ok(None);
    };
    let mut out: Vec<ChecksumAlgorithm> = Vec::new();
    for word in value.split(',') {
        let word = word.trim().to_owned();
        let Some(algorithm) = checksum_by_name(&word) else {
            return Err(ConfigError::InvalidEnv {
                name: name.to_owned(),
                value,
                message: format!("{word:?} is not a checksum algorithm"),
            });
        };
        if !out.contains(&algorithm) {
            out.push(algorithm);
        }
    }
    Ok(Some(out))
}

fn env_bool(name: &str) -> Result<Option<bool>, ConfigError> {
    let Some(value) = env_var(name) else {
        return Ok(None);
    };
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(Some(true)),
        "0" | "false" | "no" | "off" => Ok(Some(false)),
        _ => Err(ConfigError::InvalidEnv {
            name: name.to_owned(),
            value,
            message: "expected true or false".to_owned(),
        }),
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

    /// [`Config::apply_env_overrides`] reads process-global variables and the
    /// two tests that exercise it write them, so they take turns: cargo runs a
    /// crate's tests in one process, in parallel, and a `S3DRIVE_CAP_*` value
    /// set by one is a parse error in the other.
    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// A test that panicked while holding the lock must not poison the rest.
    fn env_lock() -> std::sync::MutexGuard<'static, ()> {
        ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    const EXAMPLE: &str = r#"
[global]
log_level = "info"
max_concurrent_requests = 64

[cache]
directory = "C:/ProgramData/S3Drive/cache"
max_size = "100GB"

[mounts.production]
endpoint = "https://s3.example.com"
region = "auto"
bucket = "my-projects"
prefix = "workspace"
drive_letter = "S:"
namespace = "managed"
consistency = "exclusive"
cache_mode = "standard"

[mounts.production.capabilities]
conditional_writes = "confirmed"

[mounts.production.multipart]
part_size = "128MiB"
max_concurrency = 2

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
        let mount = &config.mounts["production"];
        assert_eq!(mount.bucket, "my-projects");
        assert_eq!(mount.prefix, "workspace");
        assert_eq!(mount.namespace, crate::mount::NamespaceMode::Managed);
        assert_eq!(mount.consistency, crate::mount::ConsistencyMode::Exclusive);
        assert_eq!(mount.cache_mode, crate::mount::CacheMode::Standard);
        assert_eq!(mount.multipart.part_size.as_bytes(), 128 * 1024 * 1024);
        assert_eq!(mount.retry.max_attempts, 5);
    }

    /// Pins are a plain list of logical paths: no table, no per-entry knobs. A
    /// path is validated like a path (relative, forward slashes), because a
    /// pin that matches nothing is a promise the volume silently breaks.
    /// The read-ahead window is a document value with a default and a sanity
    /// cap: aggressive mode is the only reader, and a typo must not turn one
    /// read into a thousand fetches.
    #[test]
    fn the_read_ahead_window_has_a_default_and_a_cap() {
        let bare = Config::from_toml_str("").unwrap();
        assert_eq!(bare.cache.read_ahead_blocks, 2);

        let four = Config::from_toml_str("[cache]\nread_ahead_blocks = 4\n").unwrap();
        assert_eq!(four.cache.read_ahead_blocks, 4);

        let off = Config::from_toml_str("[cache]\nread_ahead_blocks = 0\n").unwrap();
        assert_eq!(off.cache.read_ahead_blocks, 0);

        let too_far = Config::from_toml_str("[cache]\nread_ahead_blocks = 257\n").unwrap_err();
        assert!(
            too_far.to_string().contains("read_ahead_blocks"),
            "{too_far}"
        );
    }

    #[test]
    fn pins_parse_and_are_validated_as_paths() {
        let text = r#"
[mounts.work]
endpoint = "https://s3.example.com"
bucket = "b"
namespace = "native"
pins = ["photos/2024", "docs/report.pdf"]
"#;
        let config = Config::from_toml_str(text).unwrap();
        assert_eq!(
            config.mounts["work"].pins,
            vec!["photos/2024".to_owned(), "docs/report.pdf".to_owned()]
        );

        for bad in [
            r#"pins = [""]"#,
            r#"pins = ["/absolute"]"#,
            r#"pins = ["S:/photos"]"#,
            r#"pins = ["photos\\2024"]"#,
            r#"pins = ["../outside"]"#,
        ] {
            let document = format!(
                "[mounts.work]\nendpoint = \"https://s3.example.com\"\n\
                 bucket = \"b\"\nnamespace = \"native\"\n{bad}\n"
            );
            let error = Config::from_toml_str(&document)
                .expect_err("a pin that is not a logical path has to be refused");
            assert!(error.to_string().contains("pins"), "{bad} produced {error}");
        }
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
namespace = "native"

[mounts.two]
endpoint = "https://b.example.com"
bucket = "b2"
drive_letter = "s:"
namespace = "native"
"#;
        assert!(Config::from_toml_str(text).is_err());
        let bad_name = r#"
[mounts."bad name"]
endpoint = "https://a.example.com"
bucket = "b1"
namespace = "native"
"#;
        assert!(Config::from_toml_str(bad_name).is_err());
    }

    /// The document is where a mount's table is actually read, so the
    /// managed/optimistic refusal has to reach this layer with the mount and the
    /// field in the message -- a document written by an older installer is
    /// exactly the one that carries the pair.
    #[test]
    fn the_document_refuses_a_managed_mount_with_optimistic_writers() {
        let text = r#"
[mounts.production]
endpoint = "https://s3.example.com"
bucket = "my-projects"
namespace = "managed"
consistency = "optimistic"
"#;
        let error = Config::from_toml_str(text).unwrap_err();
        let message = error.to_string();
        assert!(
            message.contains("mounts.production.consistency"),
            "{message}"
        );
        assert!(message.contains("managed"), "{message}");
        assert!(message.contains("exclusive"), "{message}");

        // the same table with one writer is the document the installer writes
        let fixed = text.replace("\"optimistic\"", "\"exclusive\"").replace(
            "bucket = \"my-projects\"\n",
            "bucket = \"my-projects\"\nprefix = \"s3drive\"\n",
        );
        let config = Config::from_toml_str(&fixed).unwrap_err();
        assert!(
            config.to_string().contains("conditional_writes"),
            "one writer still needs the confirmed profile: {config}"
        );
        let with_profile = format!(
            "{fixed}[mounts.production.capabilities]\nconditional_writes = \"confirmed\"\n"
        );
        assert!(Config::from_toml_str(&with_profile).is_ok());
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

    /// The cache section refuses what it does not know. This is where the
    /// removed `metadata_cache_ttl_secs` went: a document that still sets it
    /// fails at load with the name in the message, instead of parsing into a
    /// value nothing reads.
    #[test]
    fn an_unknown_cache_key_is_refused_by_name() {
        let error = Config::from_toml_str(
            "[cache]\ndirectory = \"x\"\nmax_size = \"1GiB\"\nmetadata_cache_ttl_secs = 60\n",
        )
        .unwrap_err();
        assert!(
            error.to_string().contains("metadata_cache_ttl_secs"),
            "{error}"
        );
        // the keys that are still read are fine, including a bare section
        assert!(Config::from_toml_str("[cache]\nblock_size = \"1MiB\"\n").is_ok());
        assert!(Config::from_toml_str("[cache]\n").is_ok());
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
        let _env = env_lock();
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

    /// The profile names apply to every mount, and a wrong word is an error
    /// rather than a silently ignored variable.
    #[test]
    fn mount_overrides_apply_to_every_mount_and_refuse_nonsense() {
        let _env = env_lock();
        // single test touching these vars: env mutation is process-global
        let names = [
            "S3DRIVE_CAP_CONDITIONAL_WRITES",
            "S3DRIVE_CAP_CONDITIONAL_COMPLETE",
            "S3DRIVE_CAP_MULTIPART",
            "S3DRIVE_CAP_CHECKSUMS",
            "S3DRIVE_CAP_ADDRESSING",
            "S3DRIVE_UNCONDITIONAL_COMMITS",
            "S3DRIVE_USE_INSTALLER_CREDENTIALS",
            "S3DRIVE_CREDENTIALS_FILE",
        ];
        let clear = || {
            for name in names {
                unsafe { std::env::remove_var(name) };
            }
        };
        clear();

        let two_mounts = r#"
[mounts.one]
endpoint = "https://s3.example.com"
bucket = "b1"
namespace = "native"

[mounts.two]
endpoint = "https://s3.example.com"
bucket = "b2"
drive_letter = "T:"
namespace = "native"
"#;
        unsafe {
            std::env::set_var("S3DRIVE_CAP_CONDITIONAL_WRITES", "confirmed");
            std::env::set_var("S3DRIVE_CAP_MULTIPART", "confirmed");
            std::env::set_var("S3DRIVE_CAP_CHECKSUMS", "sha256, sha256,crc32");
            std::env::set_var("S3DRIVE_CAP_ADDRESSING", "path");
            std::env::set_var("S3DRIVE_UNCONDITIONAL_COMMITS", "no");
            std::env::set_var("S3DRIVE_USE_INSTALLER_CREDENTIALS", "false");
        }
        let mut config = Config::from_toml_str(two_mounts).unwrap();
        let result = config.apply_env_overrides();
        clear();
        result.unwrap();
        for name in ["one", "two"] {
            let mount = &config.mounts[name];
            assert_eq!(
                mount.capabilities.conditional_writes,
                CapabilityState::Confirmed
            );
            assert_eq!(mount.capabilities.multipart, CapabilityState::Confirmed);
            assert_eq!(mount.capabilities.addressing, Addressing::Path);
            // a repeated name collapses instead of becoming a validation error
            assert_eq!(
                mount.capabilities.checksums,
                vec![ChecksumAlgorithm::Sha256, ChecksumAlgorithm::Crc32]
            );
            assert!(!mount.unconditional_commits);
            assert!(!mount.use_installer_credentials);
        }

        unsafe { std::env::set_var("S3DRIVE_CAP_MULTIPART", "probably") };
        let mut config = Config::from_toml_str(two_mounts).unwrap();
        let result = config.apply_env_overrides();
        clear();
        assert!(matches!(result, Err(ConfigError::InvalidEnv { .. })));

        unsafe { std::env::set_var("S3DRIVE_CAP_CHECKSUMS", "sha256,blake3") };
        let mut config = Config::from_toml_str(two_mounts).unwrap();
        let result = config.apply_env_overrides();
        clear();
        assert!(matches!(result, Err(ConfigError::InvalidEnv { .. })));
    }
}
