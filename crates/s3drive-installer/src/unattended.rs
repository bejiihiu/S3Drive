//! The unattended file: the same plan the wizard collects, written down.
//!
//! Meant for imaging and fleet work: nothing is asked, everything is read, and
//! a typo is an error rather than a default (`deny_unknown_fields`). S3 keys do
//! not live here either -- the file names a credentials file, which the same
//! DPAPI writer then protects.

use std::path::{Path, PathBuf};

use s3drive_config::{ByteSize, CapabilitiesConfig};
use serde::Deserialize;

use crate::error::InstallerError;
use crate::plan::{
    AutostartMode, Credentials, InstallPlan, consistency_for, namespace_name, parse_autostart,
    parse_bucket, parse_cache_dir, parse_cache_mode, parse_consistency, parse_drive_letter,
    parse_endpoint, parse_mount_name, parse_namespace, parse_prefix, parse_region, parse_telemetry,
};

fn default_mount_name() -> String {
    crate::plan::DEFAULT_MOUNT_NAME.to_owned()
}

fn default_region() -> String {
    "auto".to_owned()
}

fn default_drive_letter() -> String {
    "S:".to_owned()
}

fn default_namespace() -> String {
    namespace_name(s3drive_config::NamespaceMode::Managed).to_owned()
}

fn default_autostart() -> String {
    // the only mode that puts a drive letter back, so a file that says nothing
    // gets a working machine
    AutostartMode::default().as_str().to_owned()
}

fn default_telemetry() -> String {
    crate::plan::TelemetryLevel::Info.as_filter().to_owned()
}

fn default_cache_size() -> ByteSize {
    ByteSize::from_bytes(10 * 1024 * 1024 * 1024)
}

fn default_cache_mode() -> String {
    "standard".to_owned()
}

fn default_part_size() -> ByteSize {
    ByteSize::from_bytes(crate::plan::DEFAULT_PART_SIZE_BYTES)
}

fn default_concurrency() -> u32 {
    crate::plan::DEFAULT_PART_CONCURRENCY
}

fn default_retry_attempts() -> u32 {
    5
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct UnattendedFile {
    #[serde(default = "default_mount_name")]
    mount: String,
    endpoint: String,
    #[serde(default = "default_region")]
    region: String,
    bucket: String,
    #[serde(default)]
    prefix: Option<String>,
    #[serde(default = "default_drive_letter")]
    drive_letter: String,
    #[serde(default = "default_namespace")]
    namespace: String,
    /// One writer, no writers or many. Absent means "whatever the namespace
    /// implies": managed -> exclusive, native -> optimistic.
    #[serde(default)]
    consistency: Option<String>,
    #[serde(default = "default_autostart")]
    autostart: String,
    #[serde(default = "default_telemetry")]
    telemetry: String,
    /// Measure the endpoint during the install. Off by default: an imaging job
    /// that reaches the network on its own is a surprise.
    #[serde(default)]
    probe: bool,
    /// The profile, when the fleet already knows it. Mutually exclusive with
    /// `probe`: one of them fills the table.
    #[serde(default)]
    capabilities: Option<CapabilitiesConfig>,
    #[serde(default)]
    cache: CacheSection,
    #[serde(default)]
    transfer: TransferSection,
    credentials: CredentialsSection,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CacheSection {
    directory: Option<PathBuf>,
    #[serde(default = "default_cache_size")]
    max_size: ByteSize,
    #[serde(default = "default_cache_mode")]
    mode: String,
}

impl Default for CacheSection {
    fn default() -> Self {
        Self {
            directory: None,
            max_size: default_cache_size(),
            mode: default_cache_mode(),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TransferSection {
    #[serde(default = "default_part_size")]
    part_size: ByteSize,
    #[serde(default = "default_concurrency")]
    concurrency: u32,
    #[serde(default = "default_retry_attempts")]
    retry_attempts: u32,
}

impl Default for TransferSection {
    fn default() -> Self {
        Self {
            part_size: default_part_size(),
            concurrency: default_concurrency(),
            retry_attempts: default_retry_attempts(),
        }
    }
}

/// Keys come from a separate file, or inline for a throwaway machine. A file
/// wins when both are given, because that is the one with the tight ACL.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct CredentialsSection {
    file: Option<PathBuf>,
    access_key: Option<String>,
    secret_key: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CredentialsFile {
    access_key: String,
    secret_key: String,
}

/// A parsed unattended setup: the plan plus the keys it points at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unattended {
    pub plan: InstallPlan,
    pub credentials: Credentials,
}

/// Read and validate a file from disk. `default_cache_dir` is where the cache
/// goes when the file does not name a folder.
pub fn load(path: &Path, default_cache_dir: &Path) -> Result<Unattended, InstallerError> {
    let text = std::fs::read_to_string(path)
        .map_err(|e| InstallerError::io("could not read the unattended file", path, e))?;
    let base = path.parent().unwrap_or_else(|| Path::new("."));
    parse(&text, base, default_cache_dir).map_err(|error| match error {
        InstallerError::Unattended { message, .. } => InstallerError::Unattended {
            path: path.to_path_buf(),
            message,
        },
        other => other,
    })
}

/// `base_dir` is where a relative `credentials.file` is resolved from: the
/// folder the unattended file itself sits in, so a shipped bundle moves as one.
pub fn parse(
    text: &str,
    base_dir: &Path,
    default_cache_dir: &Path,
) -> Result<Unattended, InstallerError> {
    let file: UnattendedFile =
        toml::from_str(text).map_err(|source| InstallerError::Unattended {
            path: base_dir.to_path_buf(),
            message: source.to_string(),
        })?;

    if file.probe && file.capabilities.is_some() {
        return Err(InstallerError::Unattended {
            path: base_dir.to_path_buf(),
            message: "`probe = true` measures the endpoint and writes what it finds, so a \
                      [capabilities] table next to it would be overwritten. Keep one: `probe = \
                      true` to measure, or the table to state the answer yourself"
                .to_owned(),
        });
    }

    let namespace = parse_namespace(&file.namespace)?;
    let consistency = match &file.consistency {
        Some(word) => parse_consistency(word)?,
        None => consistency_for(namespace),
    };

    let prefix = match file.prefix {
        Some(raw) => parse_prefix(&raw)?,
        None if namespace == s3drive_config::NamespaceMode::Managed => {
            s3drive_config::DEFAULT_MANAGED_PREFIX.to_owned()
        }
        None => String::new(),
    };

    let plan = InstallPlan {
        mount_name: parse_mount_name(&file.mount)?,
        endpoint: parse_endpoint(&file.endpoint)?,
        region: parse_region(&file.region)?,
        bucket: parse_bucket(&file.bucket)?,
        prefix,
        drive_letter: parse_drive_letter(&file.drive_letter)?,
        namespace,
        consistency,
        cache_dir: match &file.cache.directory {
            Some(dir) => parse_cache_dir(&dir.to_string_lossy())?,
            None => default_cache_dir.to_path_buf(),
        },
        cache_size: file.cache.max_size,
        cache_mode: parse_cache_mode(&file.cache.mode)?,
        part_size: file.transfer.part_size,
        part_concurrency: file.transfer.concurrency,
        retry_attempts: file.transfer.retry_attempts,
        autostart: parse_autostart(&file.autostart)?,
        telemetry: parse_telemetry(&file.telemetry)?,
        capabilities: file.capabilities.unwrap_or_default(),
        probe: file.probe,
    };
    plan.validate()?;

    let credentials = credentials_from(&file.credentials, base_dir)?;
    Ok(Unattended { plan, credentials })
}

fn credentials_from(
    section: &CredentialsSection,
    base_dir: &Path,
) -> Result<Credentials, InstallerError> {
    if let Some(file) = &section.file {
        let path = if file.is_absolute() {
            file.clone()
        } else {
            base_dir.join(file)
        };
        let text = std::fs::read_to_string(&path)
            .map_err(|e| InstallerError::io("could not read the credentials file", &path, e))?;
        let parsed: CredentialsFile =
            toml::from_str(&text).map_err(|source| InstallerError::Unattended {
                path: path.clone(),
                message: source.to_string(),
            })?;
        let credentials = Credentials::new(parsed.access_key, parsed.secret_key);
        credentials.validate()?;
        return Ok(credentials);
    }
    match (&section.access_key, &section.secret_key) {
        (Some(access), Some(secret)) => {
            let credentials = Credentials::new(access.clone(), secret.clone());
            credentials.validate()?;
            Ok(credentials)
        }
        _ => Err(InstallerError::Unattended {
            path: base_dir.to_path_buf(),
            message: "credentials: name a credentials file with `file = \"...\"`, or give both \
                      `access_key` and `secret_key`"
                .to_owned(),
        }),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use std::path::PathBuf;

    const FULL: &str = r#"
mount = "work"
endpoint = "https://account.r2.cloudflarestorage.com"
region = "auto"
bucket = "my-bucket"
prefix = "workspace/"
drive_letter = "w"
namespace = "native"
autostart = "logon-task"
telemetry = "warn"

[cache]
directory = "D:\\s3drive\\cache"
max_size = "100GiB"
mode = "aggressive"

[transfer]
part_size = "128MiB"
concurrency = 4
retry_attempts = 3

[credentials]
access_key = "AKIAEXAMPLE"
secret_key = "shhh"
"#;

    fn default_cache() -> PathBuf {
        PathBuf::from("C:\\ProgramData\\S3Drive\\cache")
    }

    #[test]
    fn a_full_file_parses_into_the_same_plan_the_wizard_builds() {
        let unattended = parse(FULL, Path::new("C:\\setup"), &default_cache()).unwrap();
        let plan = unattended.plan;
        assert_eq!(plan.mount_name, "work");
        assert_eq!(plan.endpoint, "https://account.r2.cloudflarestorage.com");
        assert_eq!(plan.region, "auto");
        assert_eq!(plan.bucket, "my-bucket");
        assert_eq!(plan.prefix, "workspace/");
        assert_eq!(plan.drive_letter, "W:");
        assert_eq!(plan.namespace, s3drive_config::NamespaceMode::Native);
        assert_eq!(plan.autostart, AutostartMode::LogonTask);
        assert_eq!(plan.telemetry, crate::plan::TelemetryLevel::Warn);
        assert_eq!(plan.cache_dir, PathBuf::from("D:\\s3drive\\cache"));
        assert_eq!(plan.cache_size.as_bytes(), 100 * 1024 * 1024 * 1024);
        assert_eq!(plan.part_size.as_bytes(), 128 * 1024 * 1024);
        assert_eq!(plan.part_concurrency, 4);
        assert_eq!(plan.retry_attempts, 3);
        assert_eq!(unattended.credentials.access_key(), "AKIAEXAMPLE");
        assert_eq!(unattended.credentials.secret_key(), "shhh");
    }

    /// Everything the file leaves out has a default -- and the defaults are a
    /// plan, not yet a document: `namespace` defaults to managed, whose writers
    /// mode is the lock, and the lock needs a confirmed profile. A file that
    /// measures nothing and states nothing therefore cannot install a managed
    /// mount, and is told which field is missing instead of quietly getting a
    /// volume that diverges from the next one. `probe = true` (or a stated
    /// `[capabilities]`, or `consistency = "readonly"`) is the way through.
    #[test]
    fn omitted_sections_fall_back_to_the_safe_defaults() {
        let minimal = r#"
endpoint = "https://s3.example.com"
bucket = "b"

[credentials]
access_key = "k"
secret_key = "s"
"#;
        match parse(minimal, Path::new("C:\\setup"), &default_cache()) {
            Err(InstallerError::InvalidField { field, message }) => {
                assert_eq!(field, "provider profile");
                assert!(message.contains("probe"), "{message}");
            }
            other => panic!("expected a field error, got {other:?}"),
        }

        let measuring = format!("probe = true\n{minimal}");
        let unattended = parse(&measuring, Path::new("C:\\setup"), &default_cache()).unwrap();
        let plan = unattended.plan;
        assert_eq!(plan.mount_name, "default");
        assert_eq!(plan.region, "auto");
        assert_eq!(plan.drive_letter, "S:");
        assert_eq!(plan.namespace, s3drive_config::NamespaceMode::Managed);
        assert_eq!(plan.consistency, s3drive_config::ConsistencyMode::Exclusive);
        assert_eq!(plan.cache_dir, default_cache());
        assert_eq!(plan.cache_mode, s3drive_config::CacheMode::Standard);
        assert_eq!(plan.autostart, AutostartMode::LogonTask);
        assert_eq!(
            plan.part_size.as_bytes(),
            crate::plan::DEFAULT_PART_SIZE_BYTES
        );
        assert_eq!(plan.part_concurrency, crate::plan::DEFAULT_PART_CONCURRENCY);
        // and the plan is a document the mount accepts: the check settles the
        // writers mode before it is written
        plan.validate().unwrap();
    }

    /// The writers mode follows the namespace unless the file says otherwise,
    /// and the pair that diverges silently is refused by name.
    #[test]
    fn the_writers_mode_is_the_namespace_one_unless_the_file_says_otherwise() {
        let base = r#"
endpoint = "https://s3.example.com"
bucket = "b"
probe = true

[credentials]
access_key = "k"
secret_key = "s"
"#;
        let managed = parse(base, Path::new("C:\\setup"), &default_cache())
            .unwrap()
            .plan;
        assert_eq!(managed.namespace, s3drive_config::NamespaceMode::Managed);
        assert_eq!(
            managed.consistency,
            s3drive_config::ConsistencyMode::Exclusive
        );

        let native = parse(
            &format!("namespace = \"native\"\n{base}"),
            Path::new("C:\\setup"),
            &default_cache(),
        )
        .unwrap()
        .plan;
        assert_eq!(
            native.consistency,
            s3drive_config::ConsistencyMode::Optimistic
        );

        let readonly = parse(
            &format!("consistency = \"readonly\"\n{base}"),
            Path::new("C:\\setup"),
            &default_cache(),
        )
        .unwrap()
        .plan;
        assert_eq!(
            readonly.consistency,
            s3drive_config::ConsistencyMode::Readonly
        );

        match parse(
            &format!("consistency = \"optimistic\"\n{base}"),
            Path::new("C:\\setup"),
            &default_cache(),
        ) {
            Err(InstallerError::InvalidField { field, message }) => {
                assert_eq!(field, "consistency");
                assert!(message.contains("entry id"), "{message}");
            }
            other => panic!("expected a field error, got {other:?}"),
        }

        // a word nobody defined is a parse error, not a fallback
        match parse(
            &format!("consistency = \"sometimes\"\n{base}"),
            Path::new("C:\\setup"),
            &default_cache(),
        ) {
            Err(InstallerError::InvalidField { field, .. }) => assert_eq!(field, "writers"),
            other => panic!("expected a field error, got {other:?}"),
        }
    }

    #[test]
    fn each_autostart_value_parses_and_a_typo_is_named() {
        for (text, expected) in [
            ("logon-task", AutostartMode::LogonTask),
            ("service", AutostartMode::Service),
            ("none", AutostartMode::None),
        ] {
            let file = format!(
                "endpoint = \"https://s3.example.com\"\nbucket = \"b\"\nautostart = \"{text}\"\n\
                 probe = true\n\n[credentials]\naccess_key = \"k\"\nsecret_key = \"s\"\n"
            );
            let plan = parse(&file, Path::new("C:\\setup"), &default_cache())
                .unwrap()
                .plan;
            assert_eq!(plan.autostart, expected, "{text}");
        }

        let bad = "endpoint = \"https://s3.example.com\"\nbucket = \"b\"\n\
                   autostart = \"sometimes\"\nprobe = true\n\n\
                   [credentials]\naccess_key = \"k\"\nsecret_key = \"s\"\n";
        match parse(bad, Path::new("C:\\setup"), &default_cache()).unwrap_err() {
            InstallerError::InvalidField { field, .. } => assert_eq!(field, "autostart"),
            other => panic!("expected a field error, got {other}"),
        }
    }

    #[test]
    fn a_fleet_that_knows_its_provider_state_the_profile_and_one_that_asks_the_probe_does_not() {
        let stated = r#"
endpoint = "https://s3.example.com"
bucket = "b"

[capabilities]
conditional_writes = "confirmed"
conditional_delete = "confirmed"
multipart = "confirmed"
checksums = ["sha256"]
addressing = "path"

[credentials]
access_key = "k"
secret_key = "s"
"#;
        let unattended = parse(stated, Path::new("C:\\setup"), &default_cache()).unwrap();
        let plan = unattended.plan;
        assert_eq!(
            plan.capabilities.conditional_writes,
            s3drive_config::CapabilityState::Confirmed
        );
        assert_eq!(
            plan.capabilities.conditional_delete,
            s3drive_config::CapabilityState::Confirmed
        );
        assert_eq!(
            plan.capabilities.addressing,
            s3drive_config::Addressing::Path
        );
        assert!(!plan.capabilities.is_unproven());
        assert!(!plan.probe, "a file that states the profile does not probe");

        // asking the probe is the other way round
        let asking = format!(
            "probe = true\n{}",
            stated.replace(
                "[capabilities]\nconditional_writes = \"confirmed\"\nconditional_delete = \"confirmed\"\nmultipart = \"confirmed\"\nchecksums = [\"sha256\"]\naddressing = \"path\"\n\n",
                "",
            )
        );
        let unattended = parse(&asking, Path::new("C:\\setup"), &default_cache()).unwrap();
        assert!(unattended.plan.probe);
        assert!(unattended.plan.capabilities.is_unproven());
    }

    #[test]
    fn stating_the_profile_and_asking_the_probe_is_a_contradiction() {
        let both = r#"
probe = true
endpoint = "https://s3.example.com"
bucket = "b"

[capabilities]
conditional_writes = "confirmed"

[credentials]
access_key = "k"
secret_key = "s"
"#;
        let error = parse(both, Path::new("C:\\setup"), &default_cache()).unwrap_err();
        assert!(error.to_string().contains("probe"), "{error}");
    }

    #[test]
    fn a_typo_is_an_error_not_a_silent_default() {
        let typo = r#"
endpiont = "https://s3.example.com"
bucket = "b"

[credentials]
access_key = "k"
secret_key = "s"
"#;
        let error = parse(typo, Path::new("C:\\setup"), &default_cache()).unwrap_err();
        assert!(
            matches!(error, InstallerError::Unattended { .. }),
            "{error}"
        );
    }

    #[test]
    fn a_bad_value_names_the_field() {
        let bad = r#"
endpoint = "ftp://s3.example.com"
bucket = "b"

[credentials]
access_key = "k"
secret_key = "s"
"#;
        let error = parse(bad, Path::new("C:\\setup"), &default_cache()).unwrap_err();
        match error {
            InstallerError::InvalidField { field, .. } => assert_eq!(field, "endpoint"),
            other => panic!("expected a field error, got {other}"),
        }
    }

    #[test]
    fn missing_credentials_are_refused_with_a_hint() {
        let no_creds = r#"
endpoint = "https://s3.example.com"
bucket = "b"
probe = true

[credentials]
"#;
        let error = parse(no_creds, Path::new("C:\\setup"), &default_cache()).unwrap_err();
        assert!(error.to_string().contains("credentials"), "{error}");
    }

    #[test]
    fn a_credentials_file_is_read_from_next_to_the_unattended_file() {
        let dir = std::env::temp_dir().join("s3drive-installer-unattended-creds");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("keys.toml"),
            "access_key = \"from-file\"\nsecret_key = \"from-file-secret\"\n",
        )
        .unwrap();
        let text = r#"
endpoint = "https://s3.example.com"
bucket = "b"
probe = true

[credentials]
file = "keys.toml"
"#;
        let unattended = parse(text, &dir, &default_cache()).unwrap();
        assert_eq!(unattended.credentials.access_key(), "from-file");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
