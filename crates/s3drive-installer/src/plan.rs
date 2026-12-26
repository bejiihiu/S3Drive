//! The install plan: every answer the wizard collects, in one value.
//!
//! This module is pure -- no file system, no registry, no console. It validates
//! the plan field by field (so the wizard can point at the exact answer that is
//! wrong and re-ask), then renders it as the TOML document the service already
//! reads. The document goes through [`s3drive_config::Config::validate`] as a
//! backstop, so a plan that is accepted here is a document the service accepts.

use std::fmt;
use std::path::PathBuf;

use s3drive_config::mount::{
    BUCKET_ROOT_PLACEHOLDER, DEFAULT_MANAGED_PREFIX, MAX_PART_SIZE_BYTES, MIN_PART_SIZE_BYTES,
};
use s3drive_config::root::{CacheConfig, GlobalConfig};
use s3drive_config::{
    ByteSize, CacheMode, CapabilitiesConfig, CapabilityState, Config, ConsistencyMode, MountConfig,
    MultipartConfig, NamespaceMode, RetryConfig,
};

use crate::error::InstallerError;

/// Name the wizard gives the single mount it creates.
pub const DEFAULT_MOUNT_NAME: &str = "default";

/// Part size the wizard offers. 128 MiB is what makes the volume the installer
/// writes (1 TiB) actually fillable: providers take 10 000 parts, and
/// `128 MiB * 10000` is 1.22 TiB. The 32 MiB this used to be covered 312.5 GiB,
/// so a file bigger than that failed the upload after 10 000 parts.
pub const DEFAULT_PART_SIZE_BYTES: u64 = 128 * 1024 * 1024;

/// Parts a commit may have in flight at once. With 128 MiB parts this is the
/// same 256 MiB of buffers that eight 32 MiB parts were, and a part is large
/// enough that two in the pipe keep a fast link busy.
pub const DEFAULT_PART_CONCURRENCY: u32 = 2;

/// Who brings the mount back after a reboot.
///
/// The logon task is the default because it is the only mode that puts a drive
/// letter back: a drive belongs to a session, and the service runs in session 0,
/// where no letter exists. The service stays for what it will grow into (mounts
/// for every session); until then picking it is a deliberate "no drive at boot".
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum AutostartMode {
    /// Task Scheduler entry with a logon trigger, per user, no elevation.
    #[default]
    LogonTask,
    /// SCM service, system-wide, starts at boot; needs an elevated install.
    /// Registers and runs the service; it does not mount a drive yet.
    Service,
    /// Nothing is registered; the drive comes back when a person mounts it.
    None,
}

impl AutostartMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LogonTask => "logon-task",
            Self::Service => "service",
            Self::None => "none",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "logon-task" | "logon" | "task" => Some(Self::LogonTask),
            "service" => Some(Self::Service),
            "none" => Some(Self::None),
            _ => None,
        }
    }

    /// What this choice does to the drive, in the words the screens use. The
    /// name of the mode means nothing to a person; this is the sentence that
    /// answers "will my drive be there after a reboot".
    pub const fn description(self) -> &'static str {
        match self {
            Self::LogonTask => "logon task: the drive mounts when you sign in",
            Self::Service => "service: starts at boot, mounts no drive yet",
            Self::None => "none: you start the mount yourself",
        }
    }
}

impl fmt::Display for AutostartMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// How much the product is allowed to write into the event log. `off` is a
/// valid tracing filter, so silence needs no special case downstream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TelemetryLevel {
    Off,
    Error,
    Warn,
    Info,
    Debug,
}

impl TelemetryLevel {
    pub const ALL: [Self; 5] = [Self::Off, Self::Error, Self::Warn, Self::Info, Self::Debug];

    pub const fn as_filter(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Error => "error",
            Self::Warn => "warn",
            Self::Info => "info",
            Self::Debug => "debug",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "off" => Some(Self::Off),
            "error" => Some(Self::Error),
            "warn" | "warning" => Some(Self::Warn),
            "info" => Some(Self::Info),
            "debug" => Some(Self::Debug),
            _ => None,
        }
    }
}

impl fmt::Display for TelemetryLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_filter())
    }
}

/// The S3 keys. They never reach the TOML document and never reach a log line:
/// the `Debug` impl is redacted on purpose. Owned by `s3drive-credentials`, so
/// the installer and the mount path agree on the file they exchange.
pub use s3drive_credentials::Keys as Credentials;

/// Everything the installer needs to know. Secrets are deliberately absent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstallPlan {
    pub mount_name: String,
    pub endpoint: String,
    pub region: String,
    pub bucket: String,
    pub prefix: String,
    pub drive_letter: String,
    pub namespace: NamespaceMode,
    /// What writers of the same bucket are allowed to do. Follows the
    /// namespace: `managed` addresses objects by entry id from this mount's
    /// own index, so a second writer maps the same path to another key and the
    /// volumes diverge with nothing to report. One writer (`exclusive`) or none
    /// (`readonly`) for managed; `native` keeps `optimistic`, where the path is
    /// the key and a commit carries a write condition.
    pub consistency: ConsistencyMode,
    pub cache_dir: PathBuf,
    pub cache_size: ByteSize,
    pub cache_mode: CacheMode,
    pub part_size: ByteSize,
    pub part_concurrency: u32,
    pub retry_attempts: u32,
    pub autostart: AutostartMode,
    pub telemetry: TelemetryLevel,
    /// What this endpoint supports. The mount refuses every conditional write a
    /// profile does not confirm, so an install that leaves this empty hands over
    /// a volume that mounts and cannot save -- which is what [`Self::probe`] is
    /// for.
    pub capabilities: CapabilitiesConfig,
    /// Measure the endpoint before the document is written, and record what it
    /// answers here. On by default for an install; off in an unattended file
    /// unless it says `probe = true`, because a fleet job that talks to the
    /// network on its own is a surprise nobody asked for.
    pub probe: bool,
}

impl InstallPlan {
    /// Starting point for the wizard: everything that has a safe default filled
    /// in, the two answers only the user knows (endpoint, bucket) empty.
    pub fn blank(cache_dir: PathBuf, autostart: AutostartMode) -> Self {
        Self {
            mount_name: DEFAULT_MOUNT_NAME.to_owned(),
            endpoint: String::new(),
            region: "auto".to_owned(),
            bucket: String::new(),
            // managed is the default namespace and cannot live at the bucket
            // root; native clears this to the empty string for the root
            prefix: DEFAULT_MANAGED_PREFIX.to_owned(),
            drive_letter: "S:".to_owned(),
            namespace: NamespaceMode::Managed,
            consistency: ConsistencyMode::Exclusive,
            cache_dir,
            cache_size: ByteSize::from_bytes(10 * 1024 * 1024 * 1024),
            cache_mode: CacheMode::Standard,
            part_size: ByteSize::from_bytes(DEFAULT_PART_SIZE_BYTES),
            part_concurrency: DEFAULT_PART_CONCURRENCY,
            retry_attempts: 5,
            autostart,
            telemetry: TelemetryLevel::Info,
            capabilities: CapabilitiesConfig::default(),
            // an install that nobody scripted measures its endpoint: leaving
            // this off is how the first save turns into a support ticket
            probe: true,
        }
    }

    pub fn validate(&self) -> Result<(), InstallerError> {
        parse_mount_name(&self.mount_name)?;
        parse_endpoint(&self.endpoint)?;
        parse_region(&self.region)?;
        parse_bucket(&self.bucket)?;
        self.normalized_prefix()?;
        parse_drive_letter(&self.drive_letter)?;
        if self.cache_dir.as_os_str().is_empty() {
            return Err(InstallerError::invalid("cache folder", "must not be empty"));
        }
        if !self.cache_dir.is_absolute() {
            return Err(InstallerError::invalid(
                "cache folder",
                "must be a full path such as C:\\ProgramData\\S3Drive\\cache",
            ));
        }
        if self.cache_size.as_bytes() == 0 {
            return Err(InstallerError::invalid("cache size", "must not be zero"));
        }
        let part = self.part_size.as_bytes();
        if !(MIN_PART_SIZE_BYTES..=MAX_PART_SIZE_BYTES).contains(&part) {
            return Err(InstallerError::invalid(
                "part size",
                format!(
                    "must be between {} and {}",
                    format_bytes(MIN_PART_SIZE_BYTES),
                    format_bytes(MAX_PART_SIZE_BYTES)
                ),
            ));
        }
        if self.part_concurrency == 0 {
            return Err(InstallerError::invalid(
                "concurrent uploads",
                "must be at least 1",
            ));
        }
        // the wizard always writes the default volume, so a part size that
        // cannot fill it is a document the mount would refuse. these are the
        // same two numbers the config layer compares, said in the wizard's
        // words and with a size a person can type.
        let volume = s3drive_config::mount::default_volume_size().as_bytes();
        let needed = s3drive_config::mount::minimum_part_size_bytes(volume);
        if part < needed {
            return Err(InstallerError::invalid(
                "part size",
                format!(
                    "{} parts top out at {} (10000 parts per upload), which cannot fill the {} \
                     volume this install writes; use at least {}",
                    format_bytes(part),
                    format_bytes(s3drive_config::mount::max_object_size_bytes(part)),
                    format_bytes(volume),
                    format_bytes(needed),
                ),
            ));
        }
        if self.retry_attempts == 0 {
            return Err(InstallerError::invalid(
                "retry attempts",
                "must be at least 1",
            ));
        }
        self.validate_writers()?;
        // the document is the real contract; the checks above only exist to
        // name the field in the user's own words.
        self.to_config()?.validate()?;
        Ok(())
    }

    /// Who may write the bucket. The four combinations a person can produce by
    /// picking a namespace and a consistency are not four valid setups: managed
    /// addresses objects by entry id from this mount's own index, so two writers
    /// map one path onto two keys and no commit ever sees a conflict. The
    /// mode that makes a shared namespace safe is the lock `exclusive` takes,
    /// and the lock is a conditional create, so it needs a confirmed profile --
    /// an endpoint that ignores the condition would hand the namespace to two
    /// machines and never say so.
    fn validate_writers(&self) -> Result<(), InstallerError> {
        if self.namespace == NamespaceMode::Managed
            && self.consistency == ConsistencyMode::Optimistic
        {
            return Err(InstallerError::invalid(
                "consistency",
                "a managed namespace is addressed by entry id from this mount's own index: a second \
                 writer maps the same file to a different key, so the two volumes drift apart with \
                 no conflict to report. Pick one writer (exclusive), no writers (readonly), or the \
                 native namespace, whose paths are the keys",
            ));
        }
        if self.consistency == ConsistencyMode::Exclusive
            && self.capabilities.conditional_writes != CapabilityState::Confirmed
            && !self.probe
        {
            return Err(InstallerError::invalid(
                "provider profile",
                "one writer needs a lock object, and the lock is a conditional create: this \
                 endpoint has not confirmed conditional writes. Run the endpoint check \
                 (probe = true) or state the profile, or pick readonly / the native namespace",
            ));
        }
        Ok(())
    }

    /// The writers mode the document will actually carry. A plan whose profile
    /// is not confirmed cannot claim the lock -- the config layer refuses
    /// `exclusive` without `conditional_writes = "confirmed"`, and rightly: a
    /// lock the endpoint ignores is no lock. Such a plan is written `readonly`,
    /// which is the same answer the endpoint check gives when it does not
    /// confirm writes (`without_writer_lock`), so the document is valid whether
    /// or not the check ran.
    fn settled_consistency(&self) -> ConsistencyMode {
        if self.consistency == ConsistencyMode::Exclusive
            && self.capabilities.conditional_writes != CapabilityState::Confirmed
        {
            return ConsistencyMode::Readonly;
        }
        self.consistency
    }

    /// Whether the endpoint check left the plan able to honour its writers mode.
    /// `exclusive` is a conditional create, so an endpoint that did not confirm
    /// one cannot take the lock: the plan drops to `readonly` rather than
    /// hand the namespace to two machines. The dedicated managed layout stays,
    /// because changing it would re-address every object in the bucket.
    pub fn without_writer_lock(&mut self) {
        if self.consistency == ConsistencyMode::Exclusive {
            self.consistency = ConsistencyMode::Readonly;
        }
    }

    /// The prefix the document will carry, after normalizing the wizard's
    /// display label back to the empty string. Managed keeps its metadata in a
    /// named prefix and cannot be the bucket root: say so on the prefix field,
    /// like the config layer does, instead of letting a blank answer travel
    /// all the way to a mount that refuses to start.
    fn normalized_prefix(&self) -> Result<String, InstallerError> {
        let prefix = parse_prefix(&self.prefix)?;
        if self.namespace == NamespaceMode::Managed && prefix.is_empty() {
            return Err(InstallerError::invalid(
                "prefix",
                format!(
                    "managed keeps its metadata in a named prefix; give one (for example \
                     \"{DEFAULT_MANAGED_PREFIX}\") or pick the native namespace, which mounts \
                     the bucket root"
                ),
            ));
        }
        Ok(prefix)
    }

    /// The TOML document, in the shape the service and the CLI already read.
    pub fn to_config(&self) -> Result<Config, InstallerError> {
        let prefix = self.normalized_prefix()?;
        let mount = MountConfig {
            endpoint: self.endpoint.clone(),
            region: self.region.clone(),
            bucket: self.bucket.clone(),
            prefix,
            // an install that just wrote the document means the mount to come
            // up at logon
            enabled: true,
            drive_letter: self.drive_letter.clone(),
            volume_size: s3drive_config::mount::default_volume_size(),
            namespace: self.namespace,
            consistency: self.settled_consistency(),
            cache_mode: self.cache_mode,
            dispatcher_threads: s3drive_config::mount::DEFAULT_DISPATCHER_THREADS,
            deadlines: s3drive_config::DeadlineConfig::default(),
            multipart: MultipartConfig {
                part_size: self.part_size,
                max_concurrency: self.part_concurrency,
            },
            retry: RetryConfig {
                max_attempts: self.retry_attempts,
                ..RetryConfig::default()
            },
            // the measured profile, or nothing. A probe that never ran or never
            // got an answer leaves the honest default in place: the mount
            // warns, and the first commit refuses with the reason instead of
            // overwriting somebody else's version
            capabilities: self.capabilities.clone(),
            unconditional_commits: false,
            revalidate_on_open: true,
            revalidate_ttl_ms: s3drive_config::mount::DEFAULT_REVALIDATE_TTL_MS,
            use_installer_credentials: true,
            credentials_file: None,
            pins: Vec::new(),
            on_conflict: s3drive_config::OnConflict::Manual,
        };
        let mut mounts = std::collections::BTreeMap::new();
        mounts.insert(self.mount_name.clone(), mount);
        Ok(Config {
            global: GlobalConfig {
                log_level: self.telemetry.as_filter().to_owned(),
                ..GlobalConfig::default()
            },
            cache: CacheConfig {
                directory: self.cache_dir.clone(),
                max_size: self.cache_size,
                ..CacheConfig::default()
            },
            mounts,
            ..Config::default()
        })
    }

    /// Rebuild a plan from a document already on the machine, so reconfigure
    /// starts from what is installed instead of from defaults. `None` when the
    /// document holds no mount to prefill from.
    pub fn from_config(config: &Config, mount_name: Option<&str>) -> Option<Self> {
        let (name, mount) = match mount_name {
            Some(name) => (name.to_owned(), config.mounts.get(name)?),
            None => {
                let (name, mount) = config.mounts.iter().next()?;
                (name.clone(), mount)
            }
        };
        Some(Self {
            mount_name: name,
            endpoint: mount.endpoint.clone(),
            region: mount.region.clone(),
            bucket: mount.bucket.clone(),
            prefix: mount.prefix.clone(),
            drive_letter: mount.normalized_drive_letter(),
            namespace: mount.namespace,
            consistency: mount.consistency,
            cache_dir: config.cache.directory.clone(),
            cache_size: config.cache.max_size,
            cache_mode: mount.cache_mode,
            part_size: mount.multipart.part_size,
            part_concurrency: mount.multipart.max_concurrency,
            retry_attempts: mount.retry.max_attempts,
            // the caller refines the autostart from the install manifest; until
            // it does, the default is the mode that brings a drive back
            autostart: AutostartMode::LogonTask,
            telemetry: TelemetryLevel::parse(&config.global.log_level)
                .unwrap_or(TelemetryLevel::Info),
            // what the machine already recorded: a reconfigure that dropped it
            // would turn a working volume back into a read-only one
            capabilities: mount.capabilities.clone(),
            probe: true,
        })
    }

    /// What the confirmation screen shows. Everything here is safe to print:
    /// no secret, and the access key is masked by the caller.
    pub fn summary(&self, credentials: &Credentials) -> Vec<(String, String)> {
        vec![
            ("Endpoint".to_owned(), self.endpoint.clone()),
            ("Region".to_owned(), self.region.clone()),
            ("Bucket".to_owned(), self.bucket.clone()),
            (
                "Prefix".to_owned(),
                if self.prefix.is_empty() {
                    BUCKET_ROOT_PLACEHOLDER.to_owned()
                } else {
                    self.prefix.clone()
                },
            ),
            ("Drive letter".to_owned(), self.drive_letter.clone()),
            ("Mount name".to_owned(), self.mount_name.clone()),
            (
                "Namespace".to_owned(),
                namespace_name(self.namespace).to_owned(),
            ),
            (
                "Writers".to_owned(),
                consistency_name(self.consistency).to_owned(),
            ),
            (
                "Cache".to_owned(),
                format!(
                    "{} ({} max, {})",
                    self.cache_dir.display(),
                    format_bytes(self.cache_size.as_bytes()),
                    cache_mode_name(self.cache_mode)
                ),
            ),
            (
                "Uploads".to_owned(),
                format!(
                    "{} parts, {} at a time",
                    format_bytes(self.part_size.as_bytes()),
                    self.part_concurrency
                ),
            ),
            ("Retries".to_owned(), self.retry_attempts.to_string()),
            (
                "Autostart".to_owned(),
                self.autostart.description().to_owned(),
            ),
            ("Telemetry".to_owned(), self.telemetry.to_string()),
            ("Provider".to_owned(), self.provider_summary()),
            ("Access key".to_owned(), credentials.masked_access_key()),
        ]
    }

    /// What the confirmation screen has to say beyond the summary: the catch in
    /// the chosen autostart. Empty when the choice needs no warning, which is
    /// the usual case now that the default mounts a drive.
    pub fn warnings(&self) -> Vec<String> {
        match self.autostart {
            AutostartMode::LogonTask => Vec::new(),
            AutostartMode::Service => vec![
                "The service starts with Windows but mounts no drive: a service runs outside \
                 your session, where a drive letter does not exist. The drive appears only \
                 when you run `s3drive mount` yourself. Pick the logon task if you want it \
                 back at sign-in."
                    .to_owned(),
            ],
            AutostartMode::None => vec![
                "Nothing starts the mount automatically: after a reboot run \
                 `s3drive mount --all` yourself."
                    .to_owned(),
            ],
        }
    }

    /// One line about what the endpoint is known to support, in the words the
    /// confirmation screen has room for.
    pub fn provider_summary(&self) -> String {
        if !self.capabilities.is_unproven() {
            return format!(
                "conditional writes {} ({}), conditional delete {}",
                self.capabilities.conditional_writes.as_str(),
                if self.probe { "measured" } else { "stated" },
                self.capabilities.conditional_delete.as_str()
            );
        }
        if self.probe {
            "not measured yet: a read-only volume unless the check passes".to_owned()
        } else {
            "not probed: the volume will mount and refuse to write".to_owned()
        }
    }
}

/// Mount name rule, same as the config document's: alphanumerics plus `-_.`.
pub fn parse_mount_name(value: &str) -> Result<String, InstallerError> {
    let trimmed = value.trim();
    let ok = !trimmed.is_empty()
        && trimmed
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'));
    if ok {
        Ok(trimmed.to_owned())
    } else {
        Err(InstallerError::invalid(
            "mount name",
            "use letters, digits, '-' '_' '.' only",
        ))
    }
}

pub fn parse_endpoint(value: &str) -> Result<String, InstallerError> {
    let trimmed = value.trim();
    if !(trimmed.starts_with("https://") || trimmed.starts_with("http://")) {
        return Err(InstallerError::invalid(
            "endpoint",
            "must start with https:// or http://",
        ));
    }
    if trimmed.ends_with('/') || trimmed.chars().any(char::is_whitespace) {
        return Err(InstallerError::invalid(
            "endpoint",
            "must not end with '/' or contain spaces",
        ));
    }
    if trimmed.len() <= "https://".len() {
        return Err(InstallerError::invalid(
            "endpoint",
            "is empty after the scheme",
        ));
    }
    Ok(trimmed.to_owned())
}

pub fn parse_region(value: &str) -> Result<String, InstallerError> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(InstallerError::invalid(
            "region",
            "must not be empty; use auto for providers without regions",
        ));
    }
    if trimmed.chars().any(char::is_whitespace) {
        return Err(InstallerError::invalid("region", "must not contain spaces"));
    }
    Ok(trimmed.to_owned())
}

pub fn parse_bucket(value: &str) -> Result<String, InstallerError> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(InstallerError::invalid("bucket", "must not be empty"));
    }
    if trimmed.contains('/') || trimmed.contains('\\') || trimmed.chars().any(char::is_whitespace) {
        return Err(InstallerError::invalid(
            "bucket",
            "must be a plain bucket name, without '/' or spaces",
        ));
    }
    Ok(trimmed.to_owned())
}

/// Prefix may be empty (bucket root), otherwise a relative key path.
///
/// The wizard shows [`BUCKET_ROOT_PLACEHOLDER`] when the prefix is empty and
/// keeps the shown text when the answer is empty, so pasting that label back
/// means "the bucket root", not a folder named after the placeholder: it is
/// stored as the empty string. Whether the namespace allows an empty prefix is
/// the config layer's call (managed needs a named prefix, native allows the
/// root).
pub fn parse_prefix(value: &str) -> Result<String, InstallerError> {
    let trimmed = value.trim();
    if trimmed.eq_ignore_ascii_case(BUCKET_ROOT_PLACEHOLDER) {
        return Ok(String::new());
    }
    if trimmed.starts_with('/') || trimmed.starts_with('\\') {
        return Err(InstallerError::invalid(
            "prefix",
            "must be relative: drop the leading separator",
        ));
    }
    if trimmed.chars().any(char::is_control) {
        return Err(InstallerError::invalid(
            "prefix",
            "must not contain control characters",
        ));
    }
    if trimmed.chars().any(char::is_whitespace) {
        return Err(InstallerError::invalid("prefix", "must not contain spaces"));
    }
    if trimmed.split('/').any(|segment| segment == "..") {
        return Err(InstallerError::invalid(
            "prefix",
            "must not contain '..' segments",
        ));
    }
    Ok(trimmed.to_owned())
}

/// `S`, `s:`, `s` -- all end up as `S:`.
pub fn parse_drive_letter(value: &str) -> Result<String, InstallerError> {
    let trimmed = value.trim();
    let letter = trimmed.trim_end_matches(':');
    let mut chars = letter.chars();
    let (Some(letter), None) = (chars.next(), chars.next()) else {
        return Err(InstallerError::invalid(
            "drive letter",
            "must be one letter from A to Z",
        ));
    };
    if !letter.is_ascii_alphabetic() {
        return Err(InstallerError::invalid(
            "drive letter",
            "must be one letter from A to Z",
        ));
    }
    Ok(format!("{}:", letter.to_ascii_uppercase()))
}

pub fn parse_cache_dir(value: &str) -> Result<PathBuf, InstallerError> {
    let trimmed = value.trim().trim_matches('"');
    if trimmed.is_empty() {
        return Err(InstallerError::invalid("cache folder", "must not be empty"));
    }
    let path = PathBuf::from(trimmed);
    if !path.is_absolute() {
        return Err(InstallerError::invalid(
            "cache folder",
            "must be a full path such as C:\\ProgramData\\S3Drive\\cache",
        ));
    }
    Ok(path)
}

/// Byte size from what a person types: `"10GiB"`, `"10 GB"`, `"1024MiB"`.
/// Spaces inside the value are dropped so `10 GB` is not a trap.
pub fn parse_size(value: &str) -> Result<ByteSize, InstallerError> {
    let compact: String = value.chars().filter(|c| !c.is_whitespace()).collect();
    s3drive_utils::parse_byte_size(&compact)
        .map(ByteSize::from_bytes)
        .map_err(|source| InstallerError::invalid("size", source.to_string()))
}

/// Count with a floor and a ceiling, so a typo cannot ask for 4 billion parts.
pub fn parse_count(value: &str, field: &'static str, max: u32) -> Result<u32, InstallerError> {
    let parsed: u32 = value
        .trim()
        .parse()
        .map_err(|_| InstallerError::invalid(field, "must be a whole number"))?;
    if parsed == 0 {
        return Err(InstallerError::invalid(field, "must be at least 1"));
    }
    if parsed > max {
        return Err(InstallerError::invalid(
            field,
            format!("must not be more than {max}"),
        ));
    }
    Ok(parsed)
}

/// `10737418240` -> `"10 GiB"`, for screens a person reads.
pub fn format_bytes(bytes: u64) -> String {
    const UNITS: [(&str, u64); 4] = [
        ("GiB", 1024 * 1024 * 1024),
        ("MiB", 1024 * 1024),
        ("KiB", 1024),
        ("B", 1),
    ];
    for (unit, scale) in UNITS {
        if bytes >= scale && bytes.is_multiple_of(scale) {
            return format!("{} {unit}", bytes / scale);
        }
    }
    format!("{bytes} B")
}

/// Lower-case name of a cache mode, for screens and the unattended file.
pub const fn cache_mode_name(mode: CacheMode) -> &'static str {
    match mode {
        CacheMode::Minimal => "minimal",
        CacheMode::Standard => "standard",
        CacheMode::Aggressive => "aggressive",
        CacheMode::Offline => "offline",
    }
}

pub fn parse_cache_mode(value: &str) -> Result<CacheMode, InstallerError> {
    match value.trim().to_ascii_lowercase().as_str() {
        "minimal" => Ok(CacheMode::Minimal),
        "standard" => Ok(CacheMode::Standard),
        "aggressive" => Ok(CacheMode::Aggressive),
        "offline" => Ok(CacheMode::Offline),
        _ => Err(InstallerError::invalid(
            "cache mode",
            "pick minimal, standard, aggressive or offline",
        )),
    }
}

/// Who starts the mount after a reboot.
pub fn parse_autostart(value: &str) -> Result<AutostartMode, InstallerError> {
    AutostartMode::parse(value)
        .ok_or_else(|| InstallerError::invalid("autostart", "pick logon-task, service or none"))
}

pub fn parse_telemetry(value: &str) -> Result<TelemetryLevel, InstallerError> {
    TelemetryLevel::parse(value)
        .ok_or_else(|| InstallerError::invalid("telemetry", "pick off, error, warn, info or debug"))
}

pub const fn namespace_name(mode: NamespaceMode) -> &'static str {
    match mode {
        NamespaceMode::Native => "native",
        NamespaceMode::Managed => "managed",
    }
}

pub fn parse_namespace(value: &str) -> Result<NamespaceMode, InstallerError> {
    match value.trim().to_ascii_lowercase().as_str() {
        "native" => Ok(NamespaceMode::Native),
        "managed" => Ok(NamespaceMode::Managed),
        _ => Err(InstallerError::invalid(
            "namespace mode",
            "pick native or managed",
        )),
    }
}

/// The consistency word a person (or the unattended file) writes.
pub const fn consistency_name(mode: ConsistencyMode) -> &'static str {
    match mode {
        ConsistencyMode::Exclusive => "exclusive",
        ConsistencyMode::Optimistic => "optimistic",
        ConsistencyMode::Readonly => "readonly",
    }
}

pub fn parse_consistency(value: &str) -> Result<ConsistencyMode, InstallerError> {
    match value.trim().to_ascii_lowercase().as_str() {
        "exclusive" => Ok(ConsistencyMode::Exclusive),
        "optimistic" => Ok(ConsistencyMode::Optimistic),
        "readonly" => Ok(ConsistencyMode::Readonly),
        _ => Err(InstallerError::invalid(
            "writers",
            "pick exclusive (one writer), readonly (no writers) or optimistic (native only)",
        )),
    }
}

/// The consistency a namespace implies when nobody picked one: the dedicated,
/// id-addressed layout gets one writer, the path-keyed one keeps optimistic.
pub const fn consistency_for(namespace: NamespaceMode) -> ConsistencyMode {
    match namespace {
        NamespaceMode::Managed => ConsistencyMode::Exclusive,
        NamespaceMode::Native => ConsistencyMode::Optimistic,
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn plan() -> InstallPlan {
        InstallPlan {
            mount_name: DEFAULT_MOUNT_NAME.to_owned(),
            endpoint: "https://account.r2.cloudflarestorage.com".to_owned(),
            region: "auto".to_owned(),
            bucket: "my-bucket".to_owned(),
            prefix: "workspace".to_owned(),
            drive_letter: "S:".to_owned(),
            namespace: NamespaceMode::Managed,
            consistency: ConsistencyMode::Exclusive,
            cache_dir: PathBuf::from("C:\\ProgramData\\S3Drive\\cache"),
            cache_size: ByteSize::from_bytes(100 * 1024 * 1024 * 1024),
            cache_mode: CacheMode::Standard,
            part_size: ByteSize::from_bytes(DEFAULT_PART_SIZE_BYTES),
            part_concurrency: DEFAULT_PART_CONCURRENCY,
            retry_attempts: 5,
            autostart: AutostartMode::Service,
            telemetry: TelemetryLevel::Info,
            capabilities: CapabilitiesConfig {
                conditional_writes: s3drive_config::CapabilityState::Confirmed,
                ..CapabilitiesConfig::default()
            },
            probe: true,
        }
    }

    #[test]
    fn a_complete_plan_becomes_a_document_the_config_layer_accepts() {
        let plan = plan();
        plan.validate().unwrap();
        let config = plan.to_config().unwrap();
        let text = config.to_toml_string().unwrap();
        let reparsed = Config::from_toml_str(&text).unwrap();
        assert_eq!(reparsed, config);
        assert_eq!(reparsed.global.log_level, "info");
        let mount = &reparsed.mounts[DEFAULT_MOUNT_NAME];
        assert_eq!(mount.endpoint, plan.endpoint);
        assert_eq!(mount.bucket, "my-bucket");
        assert_eq!(mount.drive_letter, "S:");
        assert_eq!(mount.multipart.part_size.as_bytes(), 128 * 1024 * 1024);
        assert_eq!(mount.retry.max_attempts, 5);
        assert_eq!(reparsed.cache.max_size.as_bytes(), 100 * 1024 * 1024 * 1024);
    }

    #[test]
    fn telemetry_levels_map_to_filter_directives() {
        for (level, filter) in [
            (TelemetryLevel::Off, "off"),
            (TelemetryLevel::Error, "error"),
            (TelemetryLevel::Warn, "warn"),
            (TelemetryLevel::Info, "info"),
            (TelemetryLevel::Debug, "debug"),
        ] {
            assert_eq!(level.as_filter(), filter);
            assert_eq!(TelemetryLevel::parse(filter), Some(level));
            let mut plan = plan();
            plan.telemetry = level;
            assert!(plan.validate().is_ok(), "{level}");
        }
        assert_eq!(TelemetryLevel::parse("loud"), None);
    }

    /// The wizard writes a 1 TiB volume, so the part size it offers has to be
    /// able to fill it. A smaller one is refused while the user is still on the
    /// question, with the size that would work -- not at the first big save
    /// after install, as an upload that dies on part 10001.
    #[test]
    fn a_part_size_that_cannot_fill_the_volume_is_named() {
        let mut plan = InstallPlan::blank(
            PathBuf::from("C:\\ProgramData\\S3Drive\\cache"),
            AutostartMode::Service,
        );
        plan.endpoint = "https://account.r2.cloudflarestorage.com".to_owned();
        plan.bucket = "my-bucket".to_owned();
        assert!(
            plan.validate().is_ok(),
            "the part size the wizard offers fills the volume it writes"
        );

        plan.part_size = ByteSize::from_bytes(32 * 1024 * 1024);
        match plan.validate() {
            Err(InstallerError::InvalidField { field, message }) => {
                assert_eq!(field, "part size");
                assert!(message.contains("10000"), "{message}");
                assert!(message.contains("cannot fill"), "{message}");
                assert!(message.contains("at least"), "{message}");
            }
            other => panic!("expected a field error, got {other:?}"),
        }
    }

    #[test]
    fn the_document_the_wizard_writes_by_default_is_valid() {
        // the plan a fresh install starts from, with the endpoint and bucket
        // nobody else can know filled in and the profile the check records
        let mut plan = InstallPlan::blank(
            PathBuf::from("C:\\ProgramData\\S3Drive\\cache"),
            AutostartMode::LogonTask,
        );
        plan.endpoint = "https://account.r2.cloudflarestorage.com".to_owned();
        plan.bucket = "my-bucket".to_owned();
        plan.capabilities = CapabilitiesConfig {
            conditional_writes: s3drive_config::CapabilityState::Confirmed,
            ..CapabilitiesConfig::default()
        };
        assert_eq!(plan.namespace, NamespaceMode::Managed);
        assert_eq!(plan.consistency, ConsistencyMode::Exclusive);
        plan.validate().unwrap();
        let text = plan.to_config().unwrap().to_toml_string().unwrap();
        let parsed = Config::from_toml_str(&text).expect("the written document loads");
        assert_eq!(
            parsed.mounts[DEFAULT_MOUNT_NAME].consistency,
            ConsistencyMode::Exclusive
        );
    }

    /// A shared bucket needs one writer or none: managed keys are entry ids from
    /// this mount's own index, so two writers map one path onto two keys and the
    /// volumes drift apart with no conflict to report. All four combinations
    /// are checked here because the wizard can produce any of them.
    #[test]
    fn the_writers_mode_follows_the_namespace() {
        // managed + optimistic: the pair the audit found in the document
        let mut optimistic = plan();
        optimistic.consistency = ConsistencyMode::Optimistic;
        match optimistic.validate() {
            Err(InstallerError::InvalidField { field, message }) => {
                assert_eq!(field, "consistency");
                assert!(message.contains("entry id"), "{message}");
                assert!(message.contains("exclusive"), "{message}");
                assert!(message.contains("readonly"), "{message}");
                assert!(message.contains("native"), "{message}");
            }
            other => panic!("expected a field error, got {other:?}"),
        }

        // managed + exclusive + a confirmed profile is what the wizard writes
        let confirmed = plan();
        assert!(confirmed.validate().is_ok());

        // managed + readonly needs no lock, so no profile
        let mut readonly = confirmed.clone();
        readonly.consistency = ConsistencyMode::Readonly;
        readonly.capabilities = CapabilitiesConfig::default();
        assert!(readonly.validate().is_ok());

        // native keeps the many-writer mode
        let mut native = confirmed.clone();
        native.namespace = NamespaceMode::Native;
        native.consistency = ConsistencyMode::Optimistic;
        native.capabilities = CapabilitiesConfig::default();
        assert!(native.validate().is_ok());

        // and exclusive without the lock, in a plan that will not measure the
        // endpoint either, is refused in the wizard's own words
        let mut unproven = confirmed;
        unproven.capabilities = CapabilitiesConfig::default();
        unproven.probe = false;
        match unproven.validate() {
            Err(InstallerError::InvalidField { field, message }) => {
                assert_eq!(field, "provider profile");
                assert!(message.contains("conditional"), "{message}");
            }
            other => panic!("expected a field error, got {other:?}"),
        }
    }

    /// The endpoint check decides whether the lock can be taken: an endpoint
    /// that did not confirm conditional writes leaves a managed mount with no
    /// writer, not with two.
    #[test]
    fn a_failed_check_leaves_a_managed_plan_read_only() {
        let mut plan = plan();
        plan.capabilities = CapabilitiesConfig::default();
        plan.without_writer_lock();
        assert_eq!(plan.consistency, ConsistencyMode::Readonly);
        assert!(plan.validate().is_ok());

        // a native plan keeps optimistic: its commits still carry a condition,
        // they are just refused until the endpoint is probed
        let mut native = plan;
        native.namespace = NamespaceMode::Native;
        native.consistency = ConsistencyMode::Optimistic;
        native.without_writer_lock();
        assert_eq!(native.consistency, ConsistencyMode::Optimistic);
    }

    /// Before the endpoint check runs, nobody knows whether the lock can be
    /// taken. The plan still has to be a plan, so the document it would write
    /// is the read-only one: valid either way, and never a lock the provider
    /// would ignore.
    #[test]
    fn a_plan_written_before_the_check_is_read_only_not_invalid() {
        let mut plan = plan();
        plan.capabilities = CapabilitiesConfig::default();
        assert!(plan.probe, "this plan will measure the endpoint");
        plan.validate().unwrap();
        let config = plan.to_config().unwrap();
        assert_eq!(
            config.mounts[DEFAULT_MOUNT_NAME].consistency,
            ConsistencyMode::Readonly
        );

        // once the check records the profile, the same plan writes the lock
        plan.capabilities = CapabilitiesConfig {
            conditional_writes: s3drive_config::CapabilityState::Confirmed,
            ..CapabilitiesConfig::default()
        };
        let config = plan.to_config().unwrap();
        assert_eq!(
            config.mounts[DEFAULT_MOUNT_NAME].consistency,
            ConsistencyMode::Exclusive
        );
    }

    #[test]
    fn each_bad_field_is_named() {
        let mut bad = plan();
        bad.endpoint = "s3.example.com".to_owned();
        assert_eq!(field_of(&bad), Some("endpoint"));

        let mut bad = plan();
        bad.bucket = "has/slash".to_owned();
        assert_eq!(field_of(&bad), Some("bucket"));

        let mut bad = plan();
        bad.drive_letter = "SS".to_owned();
        assert_eq!(field_of(&bad), Some("drive letter"));

        let mut bad = plan();
        bad.cache_dir = PathBuf::from("cache");
        assert_eq!(field_of(&bad), Some("cache folder"));

        let mut bad = plan();
        bad.part_size = ByteSize::from_bytes(1024);
        assert_eq!(field_of(&bad), Some("part size"));

        let mut bad = plan();
        bad.retry_attempts = 0;
        assert_eq!(field_of(&bad), Some("retry attempts"));

        let mut bad = plan();
        bad.prefix = "a/../../b".to_owned();
        assert_eq!(field_of(&bad), Some("prefix"));
    }

    fn field_of(plan: &InstallPlan) -> Option<&'static str> {
        match plan.validate() {
            Err(InstallerError::InvalidField { field, .. }) => Some(field),
            other => panic!("expected a field error, got {other:?}"),
        }
    }

    #[test]
    fn the_bucket_root_label_is_never_stored_as_a_prefix() {
        assert_eq!(parse_prefix("").unwrap(), "");
        assert_eq!(parse_prefix("(bucket root)").unwrap(), "");
        assert_eq!(parse_prefix("  (BUCKET ROOT)  ").unwrap(), "");
        assert_eq!(parse_prefix("photos").unwrap(), "photos");

        for bad in [
            "a/../b",
            "/photos",
            "\\photos",
            "my photos",
            "bad\tprefix",
            "nul\0prefix",
            "ctrl\x1fprefix",
        ] {
            match parse_prefix(bad) {
                Err(InstallerError::InvalidField { field, .. }) => {
                    assert_eq!(field, "prefix", "{bad:?}");
                }
                other => panic!("{bad:?} should be refused, got {other:?}"),
            }
        }
    }

    /// Managed keeps its metadata in a named prefix, so the bucket root is not
    /// a mount it can build. The refusal names the field; the default the
    /// wizard starts from and the native root both land in the written TOML.
    #[test]
    fn managed_needs_a_named_prefix_while_native_can_use_the_root() {
        let mut managed = plan();
        managed.prefix = String::new();
        match managed.validate() {
            Err(InstallerError::InvalidField { field, message }) => {
                assert_eq!(field, "prefix");
                assert!(message.contains("managed"), "{message}");
                assert!(message.contains("named prefix"), "{message}");
                assert!(message.contains("native"), "{message}");
            }
            other => panic!("expected a field error, got {other:?}"),
        }

        // the label the wizard shows for an empty prefix is the root, and for
        // managed that is refused too
        managed.prefix = "(bucket root)".to_owned();
        assert_eq!(field_of(&managed), Some("prefix"));

        // managed with the default name validates and reaches the document
        let mut named = plan();
        named.prefix = DEFAULT_MANAGED_PREFIX.to_owned();
        named.validate().unwrap();
        let text = named.to_config().unwrap().to_toml_string().unwrap();
        let parsed = Config::from_toml_str(&text).unwrap();
        assert_eq!(
            parsed.mounts[DEFAULT_MOUNT_NAME].prefix,
            DEFAULT_MANAGED_PREFIX
        );

        // native accepts the bucket root and writes the empty string, not the
        // label it was typed as
        let mut native = plan();
        native.namespace = NamespaceMode::Native;
        native.consistency = ConsistencyMode::Optimistic;
        native.capabilities = CapabilitiesConfig::default();
        native.prefix = "(bucket root)".to_owned();
        native.validate().unwrap();
        let text = native.to_config().unwrap().to_toml_string().unwrap();
        assert!(text.contains("prefix = \"\""), "{text}");
        assert!(!text.contains("(bucket root)"), "{text}");
        let parsed = Config::from_toml_str(&text).unwrap();
        assert_eq!(parsed.mounts[DEFAULT_MOUNT_NAME].prefix, "");
    }

    #[test]
    fn drive_letters_and_sizes_are_normalized() {
        assert_eq!(parse_drive_letter("s").unwrap(), "S:");
        assert_eq!(parse_drive_letter("d:").unwrap(), "D:");
        assert!(parse_drive_letter("1:").is_err());
        assert!(parse_drive_letter("").is_err());
        assert_eq!(parse_size("32MiB").unwrap().as_bytes(), 32 * 1024 * 1024);
        assert_eq!(parse_size(" 10 GB ").unwrap().as_bytes(), 10_000_000_000);
        assert!(parse_size("lots").is_err());
        assert_eq!(parse_count("8", "concurrent uploads", 64).unwrap(), 8);
        assert!(parse_count("0", "concurrent uploads", 64).is_err());
        assert!(parse_count("65", "concurrent uploads", 64).is_err());
    }

    #[test]
    fn the_mode_that_mounts_a_drive_is_the_default() {
        assert_eq!(AutostartMode::default(), AutostartMode::LogonTask);
        let blank = InstallPlan::blank(
            PathBuf::from("C:\\ProgramData\\S3Drive\\cache"),
            AutostartMode::default(),
        );
        assert_eq!(blank.autostart, AutostartMode::LogonTask);
        // a document read back from disk cannot name a mode it does not hold:
        // the prefill must not fall back to the service
        let config = plan().to_config().unwrap();
        let prefilled = InstallPlan::from_config(&config, None).unwrap();
        assert_eq!(prefilled.autostart, AutostartMode::LogonTask);
    }

    #[test]
    fn each_mode_says_what_it_does_to_the_drive_and_only_two_warn() {
        for (mode, text, warns) in [
            (
                AutostartMode::LogonTask,
                "logon task: the drive mounts when you sign in",
                false,
            ),
            (
                AutostartMode::Service,
                "service: starts at boot, mounts no drive yet",
                true,
            ),
            (
                AutostartMode::None,
                "none: you start the mount yourself",
                true,
            ),
        ] {
            assert_eq!(mode.description(), text);
            let mut plan = plan();
            plan.autostart = mode;
            assert!(plan.validate().is_ok(), "{mode}");
            let warnings = plan.warnings();
            assert_eq!(!warnings.is_empty(), warns, "{mode}");
            for warning in &warnings {
                assert!(warning.contains("drive"), "{warning}");
            }
            // the summary carries the same sentence, not the bare mode name
            let summary = plan.summary(&Credentials::new("AKIAEXAMPLE", "shhh"));
            let autostart = summary
                .iter()
                .find(|(name, _)| name == "Autostart")
                .map(|(_, value)| value.clone())
                .unwrap();
            assert_eq!(autostart, text);
        }
        assert_eq!(parse_autostart("NONE").unwrap(), AutostartMode::None);
        assert!(parse_autostart("sometimes").is_err());
    }

    #[test]
    fn a_measured_profile_lands_in_the_document_and_a_reconfigure_keeps_it() {
        let plan = plan();
        let config = plan.to_config().unwrap();
        assert_eq!(
            config.mounts[DEFAULT_MOUNT_NAME].capabilities,
            plan.capabilities
        );
        assert!(!config.mounts[DEFAULT_MOUNT_NAME].capabilities.is_unproven());

        // a reconfigure reads the document back: dropping the profile there
        // would turn a working volume into a read-only one
        let rebuilt = InstallPlan::from_config(&config, None).unwrap();
        assert_eq!(rebuilt.capabilities, plan.capabilities);
        assert!(rebuilt.probe, "a reconfigure measures the endpoint again");
    }

    #[test]
    fn the_provider_line_says_what_is_known_and_how() {
        let mut stated = plan();
        stated.probe = false;
        assert!(stated.provider_summary().contains("stated"));
        assert!(stated.provider_summary().contains("confirmed"));
        assert!(
            stated
                .provider_summary()
                .contains("conditional delete unknown"),
            "the line must show the delete answer as it is: {}",
            stated.provider_summary()
        );

        let measured = plan();
        assert!(measured.provider_summary().contains("measured"));
        let mut measured_delete = plan();
        measured_delete.capabilities.conditional_delete = CapabilityState::Confirmed;
        assert!(
            measured_delete
                .provider_summary()
                .contains("conditional delete confirmed"),
            "{}",
            measured_delete.provider_summary()
        );

        // a plan that has not been measured yet is not the same promise as one
        // that opted out of measuring
        let mut unproven = plan();
        unproven.capabilities = CapabilitiesConfig::default();
        assert!(
            unproven.provider_summary().contains("read-only"),
            "{}",
            unproven.provider_summary()
        );
        unproven.probe = false;
        assert!(
            unproven.provider_summary().contains("refuse to write"),
            "{}",
            unproven.provider_summary()
        );
    }

    #[test]
    fn summary_hides_the_secret() {
        let credentials = Credentials::new("AKIAEXAMPLEKEY", "shhh-do-not-print");
        let text = format!("{:?}", credentials);
        assert!(!text.contains("shhh"), "{text}");
        assert!(!text.contains("AKIAEXAMPLEKEY"), "{text}");
        let summary = plan().summary(&credentials);
        let flat: String = summary
            .iter()
            .map(|(name, value)| format!("{name}: {value}\n"))
            .collect();
        assert!(flat.contains("Access key: AKIA"), "{flat}");
        assert!(!flat.contains("shhh"), "{flat}");
        assert!(flat.contains("S:"), "{flat}");
        assert!(flat.contains("100 GiB"), "{flat}");
    }

    #[test]
    fn credentials_reject_whitespace_and_emptiness() {
        assert!(Credentials::new("key", "secret").validate().is_ok());
        assert!(Credentials::new("", "secret").validate().is_err());
        assert!(Credentials::new("key", "sec ret").validate().is_err());
        assert!(Credentials::new("key\n", "secret").validate().is_err());
    }

    #[test]
    fn bytes_are_printed_in_whole_units() {
        assert_eq!(format_bytes(1024 * 1024 * 1024), "1 GiB");
        assert_eq!(format_bytes(5 * 1024 * 1024), "5 MiB");
        assert_eq!(format_bytes(512), "512 B");
        assert_eq!(format_bytes(1536), "1536 B");
    }
}
