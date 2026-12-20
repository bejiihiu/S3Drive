//! Per-mount configuration: one bucket, one drive letter, namespace and
//! consistency modes, plus the multipart and retry sub-sections.

use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::byte_size::ByteSize;
use crate::error::ConfigError;

/// Smallest multipart part size any provider accepts (AWS: 5 MiB; the last
/// part of an upload is exempt, the configured regular part size is not).
pub const MIN_PART_SIZE_BYTES: u64 = 5 * 1024 * 1024;
/// Largest multipart part size any provider accepts.
pub const MAX_PART_SIZE_BYTES: u64 = 5 * 1024 * 1024 * 1024;
/// Smallest volume size a mount may claim. Below this a virtual volume is
/// useless enough that the number is almost certainly a typo.
pub const MIN_VOLUME_SIZE_BYTES: u64 = 1024 * 1024;

/// How bucket keys map onto the Windows namespace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NamespaceMode {
    /// Keys are shown as-is; no extra metadata objects in the bucket.
    Native,
    /// Managed structure with stable ids and explicit directories. The
    /// internal metadata layout is owned by the namespace layer, not here.
    #[default]
    Managed,
}

/// How concurrent writers on one bucket are treated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ConsistencyMode {
    /// One writer at a time; other mounts read-only.
    Exclusive,
    /// Many writers, conflicts detected via revision checks at commit.
    #[default]
    Optimistic,
    /// No writes at all.
    Readonly,
}

/// Disk-cache behaviour for the mount.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CacheMode {
    Minimal,
    #[default]
    Standard,
    Aggressive,
    Offline,
}

fn default_part_size() -> ByteSize {
    ByteSize::from_bytes(32 * 1024 * 1024)
}

fn default_max_concurrency() -> u32 {
    8
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultipartConfig {
    #[serde(default = "default_part_size")]
    pub part_size: ByteSize,
    #[serde(default = "default_max_concurrency")]
    pub max_concurrency: u32,
}

impl Default for MultipartConfig {
    fn default() -> Self {
        Self {
            part_size: default_part_size(),
            max_concurrency: default_max_concurrency(),
        }
    }
}

impl MultipartConfig {
    pub fn validate(&self, field_prefix: &str) -> Result<(), ConfigError> {
        let size = self.part_size.as_bytes();
        if !(MIN_PART_SIZE_BYTES..=MAX_PART_SIZE_BYTES).contains(&size) {
            return Err(ConfigError::invalid(
                format!("{field_prefix}.part_size"),
                format!(
                    "part size {size} bytes is outside {MIN_PART_SIZE_BYTES}..={MAX_PART_SIZE_BYTES}"
                ),
            ));
        }
        if self.max_concurrency == 0 {
            return Err(ConfigError::invalid(
                format!("{field_prefix}.max_concurrency"),
                "must be at least 1",
            ));
        }
        Ok(())
    }
}

fn default_max_attempts() -> u32 {
    5
}

fn default_initial_backoff_ms() -> u64 {
    250
}

fn default_max_backoff_ms() -> u64 {
    30_000
}

/// Retry section. Total attempts per logical operation across *all* layers
/// (this policy is the only retrying layer; provider SDK retries underneath
/// must be disabled so attempts cannot multiply).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetryConfig {
    #[serde(default = "default_max_attempts")]
    pub max_attempts: u32,
    #[serde(default = "default_initial_backoff_ms")]
    pub initial_backoff_ms: u64,
    #[serde(default = "default_max_backoff_ms")]
    pub max_backoff_ms: u64,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_attempts: default_max_attempts(),
            initial_backoff_ms: default_initial_backoff_ms(),
            max_backoff_ms: default_max_backoff_ms(),
        }
    }
}

impl RetryConfig {
    pub fn validate(&self, field_prefix: &str) -> Result<(), ConfigError> {
        if self.max_attempts == 0 {
            return Err(ConfigError::invalid(
                format!("{field_prefix}.max_attempts"),
                "must be at least 1",
            ));
        }
        if self.max_backoff_ms < self.initial_backoff_ms {
            return Err(ConfigError::invalid(
                format!("{field_prefix}.max_backoff_ms"),
                format!(
                    "max backoff {}ms is below initial backoff {}ms",
                    self.max_backoff_ms, self.initial_backoff_ms
                ),
            ));
        }
        Ok(())
    }

    /// Convert to the shared retry policy used by the storage layer.
    pub fn to_policy(&self) -> s3drive_utils::RetryPolicy {
        s3drive_utils::RetryPolicy {
            max_attempts: self.max_attempts,
            initial_backoff: Duration::from_millis(self.initial_backoff_ms),
            max_backoff: Duration::from_millis(self.max_backoff_ms),
            multiplier: 2,
        }
    }
}

fn default_region() -> String {
    // "auto" is what S3-compatible providers that do not model regions use;
    // a missing region in an AWS config is caught by the provider layer.
    "auto".to_owned()
}

fn default_drive_letter() -> String {
    "S:".to_owned()
}

/// Size a mount reports to the OS when the document does not say otherwise.
///
/// Public because the installer writes whole documents and must fill the field
/// with the same claim this layer would default to.
pub fn default_volume_size() -> ByteSize {
    // a claim, not a measurement: the adapter reports this to Windows and
    // never asks the bucket how big it is.
    ByteSize::from_bytes(1024 * 1024 * 1024 * 1024)
}

/// One mounted bucket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MountConfig {
    /// Endpoint base URL, `http://` or `https://` and no trailing slash.
    pub endpoint: String,
    #[serde(default = "default_region")]
    pub region: String,
    pub bucket: String,
    /// Key prefix inside the bucket. A trailing `/` separator is allowed,
    /// matching listing-prefix usage.
    #[serde(default)]
    pub prefix: String,
    #[serde(default = "default_drive_letter")]
    pub drive_letter: String,
    /// Size the mounted volume reports to the OS. The bucket is never asked,
    /// so this is a documented claim about capacity, not a measurement.
    #[serde(default = "default_volume_size")]
    pub volume_size: ByteSize,
    #[serde(default)]
    pub namespace: NamespaceMode,
    #[serde(default)]
    pub consistency: ConsistencyMode,
    #[serde(default)]
    pub cache_mode: CacheMode,
    #[serde(default)]
    pub multipart: MultipartConfig,
    #[serde(default)]
    pub retry: RetryConfig,
}

impl MountConfig {
    /// Drive letter normalized to upper case (`s:` -> `S:`), for comparing
    /// mounts and for handing to the mount layer.
    pub fn normalized_drive_letter(&self) -> String {
        self.drive_letter.to_ascii_uppercase()
    }

    pub fn validate(&self, name: &str) -> Result<(), ConfigError> {
        let field = |suffix: &str| format!("mounts.{name}.{suffix}");
        if !(self.endpoint.starts_with("https://") || self.endpoint.starts_with("http://")) {
            return Err(ConfigError::invalid(
                field("endpoint"),
                format!(
                    "endpoint {:?} must start with http:// or https://",
                    self.endpoint
                ),
            ));
        }
        if self.endpoint.ends_with('/') || self.endpoint.chars().any(char::is_whitespace) {
            return Err(ConfigError::invalid(
                field("endpoint"),
                format!(
                    "endpoint {:?} must not end with '/' or contain whitespace",
                    self.endpoint
                ),
            ));
        }
        if self.region.trim().is_empty() {
            return Err(ConfigError::invalid(field("region"), "region is empty"));
        }
        if self.bucket.is_empty()
            || self.bucket.contains('/')
            || self.bucket.contains('\\')
            || self.bucket.chars().any(char::is_whitespace)
        {
            return Err(ConfigError::invalid(
                field("bucket"),
                format!("bucket name {:?} is not a plain bucket name", self.bucket),
            ));
        }
        validate_prefix(&self.prefix)
            .map_err(|message| ConfigError::invalid(field("prefix"), message))?;
        validate_drive_letter(&self.drive_letter)
            .map_err(|message| ConfigError::invalid(field("drive_letter"), message))?;
        if self.volume_size.as_bytes() < MIN_VOLUME_SIZE_BYTES {
            return Err(ConfigError::invalid(
                field("volume_size"),
                format!(
                    "volume size {} bytes is below the {MIN_VOLUME_SIZE_BYTES}-byte minimum",
                    self.volume_size.as_bytes()
                ),
            ));
        }
        self.multipart.validate(&field("multipart"))?;
        self.retry.validate(&field("retry"))?;
        Ok(())
    }
}

fn validate_prefix(prefix: &str) -> Result<(), String> {
    if prefix.starts_with('/') || prefix.starts_with('\\') || prefix.contains('\0') {
        return Err(format!("prefix {prefix:?} must be relative and NUL-free"));
    }
    if prefix.split('/').any(|segment| segment == "..") {
        return Err(format!("prefix {prefix:?} must not contain '..' segments"));
    }
    Ok(())
}

fn validate_drive_letter(letter: &str) -> Result<(), String> {
    let bytes = letter.as_bytes();
    if bytes.len() == 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        Ok(())
    } else {
        Err(format!("drive letter {letter:?} must look like \"S:\""))
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn valid_mount() -> MountConfig {
        MountConfig {
            endpoint: "https://s3.example.com".to_owned(),
            region: "auto".to_owned(),
            bucket: "my-projects".to_owned(),
            prefix: "workspace".to_owned(),
            drive_letter: "S:".to_owned(),
            volume_size: default_volume_size(),
            namespace: NamespaceMode::Managed,
            consistency: ConsistencyMode::Optimistic,
            cache_mode: CacheMode::Standard,
            multipart: MultipartConfig::default(),
            retry: RetryConfig::default(),
        }
    }

    #[test]
    fn volume_size_defaults_to_one_tib_and_parses_human_sizes() {
        let mount: MountConfig = toml::from_str(
            "endpoint = \"https://s3.example.com\"\nbucket = \"b\"\nvolume_size = \"500GiB\"\n",
        )
        .unwrap();
        assert_eq!(mount.volume_size.as_bytes(), 500 * 1024 * 1024 * 1024);
        let bare: MountConfig =
            toml::from_str("endpoint = \"https://s3.example.com\"\nbucket = \"b\"\n").unwrap();
        assert_eq!(bare.volume_size.as_bytes(), 1024 * 1024 * 1024 * 1024);
        assert_eq!(default_volume_size().as_bytes(), 1024 * 1024 * 1024 * 1024);
    }

    #[test]
    fn tiny_volume_size_is_rejected() {
        let mut mount = valid_mount();
        mount.volume_size = ByteSize::from_bytes(MIN_VOLUME_SIZE_BYTES - 1);
        let error = mount.validate("m").unwrap_err();
        assert!(error.to_string().contains("volume_size"), "{error}");
        mount.volume_size = ByteSize::from_bytes(MIN_VOLUME_SIZE_BYTES);
        assert!(mount.validate("m").is_ok());
    }

    #[test]
    fn valid_mount_passes() {
        assert!(valid_mount().validate("production").is_ok());
        let mut mount = valid_mount();
        mount.drive_letter = "s:".to_owned();
        assert_eq!(mount.normalized_drive_letter(), "S:");
        assert!(mount.validate("production").is_ok());
    }

    #[test]
    fn invalid_mounts_are_rejected() {
        let mut mount = valid_mount();
        mount.endpoint = "s3.example.com".to_owned();
        assert!(mount.validate("m").is_err());
        mount = valid_mount();
        mount.endpoint = "https://s3.example.com/".to_owned();
        assert!(mount.validate("m").is_err());
        mount = valid_mount();
        mount.bucket = "bad/name".to_owned();
        assert!(mount.validate("m").is_err());
        mount = valid_mount();
        mount.prefix = "/absolute".to_owned();
        assert!(mount.validate("m").is_err());
        mount = valid_mount();
        mount.prefix = "a/../b".to_owned();
        assert!(mount.validate("m").is_err());
        mount = valid_mount();
        mount.drive_letter = "S".to_owned();
        assert!(mount.validate("m").is_err());
        mount = valid_mount();
        mount.multipart.part_size = ByteSize::from_bytes(1024);
        assert!(mount.validate("m").is_err());
        mount = valid_mount();
        mount.multipart.max_concurrency = 0;
        assert!(mount.validate("m").is_err());
        mount = valid_mount();
        mount.retry.max_attempts = 0;
        assert!(mount.validate("m").is_err());
        mount = valid_mount();
        mount.retry.max_backoff_ms = 1;
        assert!(mount.validate("m").is_err());
    }

    #[test]
    fn defaults_match_documented_policy() {
        let multipart = MultipartConfig::default();
        assert_eq!(multipart.part_size.as_bytes(), 32 * 1024 * 1024);
        assert_eq!(multipart.max_concurrency, 8);
        let retry = RetryConfig::default();
        assert_eq!(retry.max_attempts, 5);
        let policy = retry.to_policy();
        assert_eq!(policy.max_attempts, 5);
        assert_eq!(policy.initial_backoff, Duration::from_millis(250));
    }
}
