//! Per-mount configuration: one bucket, one drive letter, namespace and
//! consistency modes, plus the multipart and retry sub-sections.

use std::path::PathBuf;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::byte_size::ByteSize;
use crate::capability::{CapabilitiesConfig, CapabilityState};
use crate::error::ConfigError;

/// Smallest multipart part size any provider accepts (AWS: 5 MiB; the last
/// part of an upload is exempt, the configured regular part size is not).
pub const MIN_PART_SIZE_BYTES: u64 = 5 * 1024 * 1024;
/// Largest multipart part size any provider accepts.
pub const MAX_PART_SIZE_BYTES: u64 = 5 * 1024 * 1024 * 1024;
/// Most parts of one commit that may be uploaded at once. A part is a buffer
/// in memory before it is a request, so this is a RAM bound, not taste.
pub const MAX_PART_CONCURRENCY: u32 = 16;
/// Smallest volume size a mount may claim. Below this a virtual volume is
/// useless enough that the number is almost certainly a typo.
pub const MIN_VOLUME_SIZE_BYTES: u64 = 1024 * 1024;

/// What the wizard shows for an empty prefix, so the prefix screen is never
/// blank. It is a label, never a key prefix: the wizard turns it back into the
/// empty string, and a document that carries the literal text is refused.
pub const BUCKET_ROOT_PLACEHOLDER: &str = "(bucket root)";

/// Sensible default key prefix for a managed mount, which cannot live at the
/// bucket root: its metadata sits under this named prefix.
pub const DEFAULT_MANAGED_PREFIX: &str = "s3drive";

/// Largest object a volume can commit at this part size.
///
/// Providers stop at part number 10 000, so `part_size * 10000` is the
/// ceiling of the multipart lifecycle whatever the volume advertises: a bigger
/// file needs a part the provider will not take. 128 MiB parts reach 1.22 TiB;
/// 32 MiB parts only reach 312.5 GiB.
pub fn max_object_size_bytes(part_size: u64) -> u64 {
    part_size.saturating_mul(u64::from(s3drive_core::MAX_PART_NUMBER))
}

/// Smallest part size that keeps a volume of `volume_size` inside the
/// part-number limit -- the number a document should raise `part_size` to.
pub fn minimum_part_size_bytes(volume_size: u64) -> u64 {
    volume_size.div_ceil(u64::from(s3drive_core::MAX_PART_NUMBER))
}

/// How bucket keys map onto the Windows namespace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NamespaceMode {
    /// Keys are shown as-is; no extra metadata objects in the bucket.
    Native,
    /// Managed structure with stable ids and explicit directories. The
    /// internal metadata layout is owned by the namespace layer, not here.
    ///
    /// Ids come from the mount's own index, so this layout belongs to one
    /// mount of a bucket: [`ConsistencyMode::Exclusive`] or
    /// [`ConsistencyMode::Readonly`], never `optimistic`.
    #[default]
    Managed,
}

/// How concurrent writers on one bucket are treated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ConsistencyMode {
    /// One writer at a time; other mounts read-only.
    Exclusive,
    /// Many writers, conflicts detected via revision checks at commit. Only a
    /// `native` namespace, whose keys are the paths, can detect them: a managed
    /// namespace's ids come from the local index and are not comparable across
    /// mounts, so the pair is refused by `MountConfig::validate`.
    #[default]
    Optimistic,
    /// No writes at all.
    Readonly,
}

/// What a commit does when the bucket rejects it because somebody else moved
/// the object first (a 412 or 409 on the conditional write).
///
/// Every branch copies the local bytes into the mount's `conflicts` area
/// before anything is overwritten or dropped, so no edit disappears without a
/// copy on disk. What differs is who wins without asking:
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OnConflict {
    /// Park the file: keep the local copy, hold the staging bytes, and wait
    /// for `s3drive conflicts resolve` to pick a side. The default, because a
    /// conflict is a human decision, not a guess.
    #[default]
    Manual,
    /// Keep the local edit. The bucket's version is downloaded into the
    /// conflict area first, then the local bytes overwrite it under the
    /// freshly seen revision.
    Local,
    /// Keep the bucket's version. The local bytes go to the conflict area and
    /// the entry adopts what the object holds now.
    Remote,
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
    // 128 MiB, not 32: 32 MiB x 10000 parts covers only 312.5 GiB, and the
    // default document advertises a 1 TiB volume. 128 MiB reaches 1.22 TiB.
    ByteSize::from_bytes(128 * 1024 * 1024)
}

fn default_max_concurrency() -> u32 {
    // two parts of 128 MiB is the 256 MiB of part buffers that eight 32 MiB
    // parts used to be: the part size grew, the commit's RAM bill did not
    2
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
        if self.max_concurrency > MAX_PART_CONCURRENCY {
            return Err(ConfigError::invalid(
                format!("{field_prefix}.max_concurrency"),
                format!(
                    "{} parts in flight exceeds the {MAX_PART_CONCURRENCY} sane maximum (each one is a buffer in memory)",
                    self.max_concurrency
                ),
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

fn default_metadata_deadline_ms() -> u64 {
    30_000
}
fn default_io_deadline_ms() -> u64 {
    120_000
}

fn default_commit_deadline_ms() -> u64 {
    300_000
}

/// Shortest deadline that still covers an index call on a cold machine.
pub const MIN_DEADLINE_MS: u64 = 1_000;
/// Longest deadline: past this an operation is a hang with extra steps.
pub const MAX_DEADLINE_MS: u64 = 3_600_000;

/// How long one adapter operation of each class may take before the callback
/// gives up and the application sees `STATUS_IO_TIMEOUT`.
///
/// Three classes because one number cannot serve both a metadata lookup and a
/// multipart commit: the short one keeps a stuck index call from parking a
/// dispatcher thread for minutes, the long one covers a legitimate upload on a
/// slow link.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeadlineConfig {
    /// Lookup, listing, file info: a couple of index calls at most.
    #[serde(default = "default_metadata_deadline_ms")]
    pub metadata_ms: u64,
    /// One read or write of file content.
    #[serde(default = "default_io_deadline_ms")]
    pub io_ms: u64,
    /// Commit or delete: the class that talks to the object store.
    #[serde(default = "default_commit_deadline_ms")]
    pub commit_ms: u64,
}

impl Default for DeadlineConfig {
    fn default() -> Self {
        Self {
            metadata_ms: default_metadata_deadline_ms(),
            io_ms: default_io_deadline_ms(),
            commit_ms: default_commit_deadline_ms(),
        }
    }
}

impl DeadlineConfig {
    pub fn validate(&self, field_prefix: &str) -> Result<(), ConfigError> {
        for (name, value) in [
            ("metadata_ms", self.metadata_ms),
            ("io_ms", self.io_ms),
            ("commit_ms", self.commit_ms),
        ] {
            if !(MIN_DEADLINE_MS..=MAX_DEADLINE_MS).contains(&value) {
                return Err(ConfigError::invalid(
                    format!("{field_prefix}.{name}"),
                    format!("{value}ms is outside {MIN_DEADLINE_MS}..={MAX_DEADLINE_MS}ms"),
                ));
            }
        }
        if self.metadata_ms > self.io_ms || self.io_ms > self.commit_ms {
            return Err(ConfigError::invalid(
                field_prefix,
                format!(
                    "deadlines must not shrink from metadata to io to commit \
                     ({} / {} / {} ms)",
                    self.metadata_ms, self.io_ms, self.commit_ms
                ),
            ));
        }
        Ok(())
    }
}

fn default_dispatcher_threads() -> u32 {
    DEFAULT_DISPATCHER_THREADS
}

/// Dispatcher threads a mount gets when the document does not say otherwise:
/// one per in-flight synchronous callback, and a synchronous callback parks for
/// the length of a store call. Eight keeps a handful of concurrent openers
/// moving without an unexplained thread count in idle.
pub const DEFAULT_DISPATCHER_THREADS: u32 = 8;

/// Most dispatcher threads a mount may ask WinFsp for.
pub const MAX_DISPATCHER_THREADS: u32 = 64;

fn default_region() -> String {
    // "auto" is what S3-compatible providers that do not model regions use;
    // a missing region in an AWS config is caught by the provider layer.
    "auto".to_owned()
}

fn default_drive_letter() -> String {
    "S:".to_owned()
}

fn default_use_installer_credentials() -> bool {
    true
}

fn default_enabled() -> bool {
    true
}

/// Five seconds: shorter than a person notices a stale size, longer than a
/// burst of opens during one program start — which is the traffic the check
/// exists for.
pub const DEFAULT_REVALIDATE_TTL_MS: u64 = 5_000;

fn default_revalidate_on_open() -> bool {
    true
}

fn default_revalidate_ttl_ms() -> u64 {
    DEFAULT_REVALIDATE_TTL_MS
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
///
/// Unknown keys are refused (`deny_unknown_fields`), like the cache section and
/// for the same reason: this table is hand-written and has grown (`enabled`,
/// `pins`, `revalidate_on_open`), so a key this build does not read is a typo
/// or a leftover -- `enable = false` must fail at load, not mount the volume
/// anyway and leave the operator wondering why it keeps starting. No field here
/// is filled from a dynamic name; every key is one of the fields below.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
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
    /// Whether `s3drive mount --all` mounts this one.
    ///
    /// Off keeps the mount configured — its letter is still reserved, its index
    /// and cache are still there — without starting it at logon. `s3drive mount
    /// <name>` mounts it either way, so a volume can be flipped on for one
    /// session without editing the document twice.
    #[serde(default = "default_enabled")]
    pub enabled: bool,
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
    /// How many WinFsp dispatcher threads the mount starts. Explicit, never
    /// the crate default: a synchronous callback parks its dispatcher thread
    /// for the length of a store call, so this number is the concurrency the
    /// volume can actually serve.
    #[serde(default = "default_dispatcher_threads")]
    pub dispatcher_threads: u32,
    /// Per-class ceilings for one adapter operation.
    #[serde(default)]
    pub deadlines: DeadlineConfig,
    #[serde(default)]
    pub multipart: MultipartConfig,
    #[serde(default)]
    pub retry: RetryConfig,
    /// What this endpoint was confirmed to support. Empty means "nobody
    /// checked", which the engine treats as "no conditional writes" -- so a
    /// mount warns, and the first commit refuses with the reason.
    #[serde(default)]
    pub capabilities: CapabilitiesConfig,
    /// Commit without a write condition on an endpoint that never confirmed
    /// one. Documented escape hatch, off by default: it trades optimistic
    /// concurrency (two clients cannot silently overwrite each other) for the
    /// provider's last-writer-wins behaviour.
    #[serde(default)]
    pub unconditional_commits: bool,
    /// Ask the bucket what a file looks like the first time it is opened (or
    /// asked about), instead of trusting the index until the next write.
    /// On by default. Off is the cheap mode: no `head` on open, and an
    /// external change is found at the next commit, as a conflict.
    #[serde(default = "default_revalidate_on_open")]
    pub revalidate_on_open: bool,
    /// How long one such look stands before the next open asks again. `0`
    /// asks every time (one `head` per open, which is the honest cost); the
    /// default value is short enough that a person never sees a stale size and
    /// long enough that a burst of opens during one program start costs one
    /// call.
    #[serde(default = "default_revalidate_ttl_ms")]
    pub revalidate_ttl_ms: u64,
    /// Read the keys from the DPAPI file the installer wrote. Off means "use
    /// whatever the SDK's default chain finds" (environment, shared config,
    /// IMDS), which is how a hand-configured machine or a dev box signs
    /// requests.
    #[serde(default = "default_use_installer_credentials")]
    pub use_installer_credentials: bool,
    /// Where that DPAPI file is. `None` is the machine default
    /// (`%ProgramData%\S3Drive\credentials.dpapi`), resolved by the CLI
    /// because this layer has no business inventing a platform path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credentials_file: Option<PathBuf>,
    /// Paths (files or directories) whose blocks stay in the cache. A pinned
    /// block is never evicted, and a mount warms the path it was pointed at so
    /// the first read is a local one. A directory means every file under it,
    /// for as long as the cache budget covers them.
    ///
    /// Paths are relative to the mount root and use `/`: `"photos/2024"`. The
    /// cost is disk held by design, so an entry that does not fit the cache
    /// budget is reported at mount, not silently half-applied.
    #[serde(default)]
    pub pins: Vec<String>,
    /// What a commit does when the bucket says the object moved (412/409).
    /// `manual` (the default) parks the file in the conflict area until a
    /// person decides; `local` and `remote` decide on the spot. Every branch
    /// copies the local bytes into the area before anything is lost.
    #[serde(default)]
    pub on_conflict: OnConflict,
}

impl MountConfig {
    /// Drive letter normalized to upper case (`s:` -> `S:`), for comparing
    /// mounts and for handing to the mount layer.
    pub fn normalized_drive_letter(&self) -> String {
        self.drive_letter.to_ascii_uppercase()
    }

    /// The adapter-facing shape of this mount: what a volume over one bucket
    /// needs, with the endpoint-specific parts (which a pool does not have) left
    /// behind.
    ///
    /// The label is the mount name -- the `[mounts.<name>]` table key -- so it is
    /// not part of the shape; the serial inputs are this mount's bucket and
    /// prefix, so two mounts of different buckets never share a serial.
    #[must_use]
    pub fn shape(&self) -> crate::shape::VolumeShape {
        crate::shape::VolumeShape {
            volume_size: self.volume_size.as_bytes(),
            read_only: matches!(self.consistency, ConsistencyMode::Readonly),
            // a native namespace shows keys as paths and keeps them case-sensitive
            case_sensitive: matches!(self.namespace, NamespaceMode::Native),
            serial_scope: self.bucket.clone(),
            serial_prefix: self.prefix.clone(),
        }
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
        self.validate_part_budget(&field)?;
        self.retry.validate(&field("retry"))?;
        self.deadlines.validate(&field("deadlines"))?;
        self.capabilities.validate(&field("capabilities"))?;
        if !(1..=MAX_DISPATCHER_THREADS).contains(&self.dispatcher_threads) {
            return Err(ConfigError::invalid(
                field("dispatcher_threads"),
                format!(
                    "{} is outside 1..={MAX_DISPATCHER_THREADS}",
                    self.dispatcher_threads
                ),
            ));
        }
        self.validate_credentials(&field)?;
        self.validate_namespace(&field)?;
        self.validate_consistency(&field)?;
        self.validate_prefix_mode(&field)?;
        self.validate_pins(&field)?;
        Ok(())
    }

    /// The prefix has to be usable in the namespace the mount runs. Both modes
    /// validate the prefix with the same rules the namespace mapper applies
    /// when a volume is built; managed additionally cannot be the bucket root,
    /// because it keeps its metadata under a named prefix. Doing this here is
    /// what lets `s3drive config validate` catch a document that would fail at
    /// mount with "not a usable service prefix".
    fn validate_prefix_mode(&self, field: &impl Fn(&str) -> String) -> Result<(), ConfigError> {
        match self.namespace {
            NamespaceMode::Native => {
                s3drive_namespace::NativeConfig::new(&self.prefix).map_err(|error| {
                    ConfigError::invalid(
                        field("prefix"),
                        format!(
                            "prefix {:?} is not a usable native prefix: {error}",
                            self.prefix
                        ),
                    )
                })?;
            }
            NamespaceMode::Managed => {
                if self.prefix.is_empty() {
                    return Err(ConfigError::invalid(
                        field("prefix"),
                        format!(
                            "namespace = \"managed\" keeps its metadata in a named key prefix, \
                             so it needs a non-empty prefix (for example \"{DEFAULT_MANAGED_PREFIX}\"); \
                             give one or use namespace = \"native\" to mount the bucket root"
                        ),
                    ));
                }
                s3drive_namespace::ManagedConfig::new(&self.prefix).map_err(|error| {
                    ConfigError::invalid(
                        field("prefix"),
                        format!(
                            "prefix {:?} is not a usable managed service prefix: {error}",
                            self.prefix
                        ),
                    )
                })?;
            }
        }
        Ok(())
    }

    /// A pin is a logical path inside the mount, so it is checked like one: no
    /// absolute or drive-letter path (the mount root is the root), no `..`, no
    /// backslashes. A document that names a Windows path here would pin
    /// nothing at all and say nothing about it, which is the failure mode this
    /// whole configuration layer exists to refuse.
    fn validate_pins(&self, field: &impl Fn(&str) -> String) -> Result<(), ConfigError> {
        for (index, pin) in self.pins.iter().enumerate() {
            let problem = if pin.trim().is_empty() {
                Some("path is empty".to_owned())
            } else if pin.contains('\0') {
                Some("path contains a NUL byte".to_owned())
            } else if pin.starts_with('/') || pin.starts_with('\\') {
                Some(format!("{pin:?} must be relative to the mount root"))
            } else if pin.contains('\\') {
                Some(format!("{pin:?} uses a backslash; logical paths use '/'"))
            } else if pin.contains(':') {
                Some(format!(
                    "{pin:?} looks like a drive-letter path; pins are relative to the mount root"
                ))
            } else if pin.split('/').any(|segment| segment == "..") {
                Some(format!("{pin:?} must not contain '..' segments"))
            } else {
                None
            };
            if let Some(problem) = problem {
                return Err(ConfigError::invalid(
                    field(&format!("pins.{index}")),
                    problem,
                ));
            }
        }
        Ok(())
    }

    /// A volume can only be as big as its part size can fill. Providers stop at
    /// part number 10 000, so a document that advertises a volume past
    /// `part_size * 10000` promises writes the engine cannot finish: the commit
    /// would upload 10 000 parts and die on the next one. Refused at load, with
    /// both numbers and the way out, instead of on the day the first big file
    /// is saved.
    fn validate_part_budget(&self, field: &impl Fn(&str) -> String) -> Result<(), ConfigError> {
        let part = self.multipart.part_size.as_bytes();
        let volume = self.volume_size.as_bytes();
        let ceiling = max_object_size_bytes(part);
        if volume <= ceiling {
            return Ok(());
        }
        Err(ConfigError::invalid(
            field("volume_size"),
            format!(
                "a {volume}-byte volume is past what multipart.part_size = {part} can commit: \
                 {part} x {} parts = {ceiling} bytes, and providers reject part number {}. \
                 Raise multipart.part_size to at least {} bytes or lower volume_size to {ceiling}",
                s3drive_core::MAX_PART_NUMBER,
                s3drive_core::MAX_PART_NUMBER + 1,
                minimum_part_size_bytes(volume),
            ),
        ))
    }

    /// Managed mode addresses objects by entry id, and the ids come from this
    /// mount's own index: `.s3drive/data/<entry-id>`, never the path. Two mounts
    /// of one bucket each build their own index, so the same path becomes two
    /// different keys -- nothing collides, nothing conflicts, and the volumes
    /// recount the tree differently from the first write. `optimistic` promises
    /// the opposite ("conflicts detected via revision checks"), so the pair is
    /// refused: a shared namespace needs one writer (`exclusive`) or no writer
    /// at all (`readonly`). `namespace = "native"` keeps `optimistic`, because
    /// there the path *is* the key and a second writer is caught by the commit's
    /// write condition.
    fn validate_namespace(&self, field: &impl Fn(&str) -> String) -> Result<(), ConfigError> {
        if self.namespace != NamespaceMode::Managed
            || self.consistency != ConsistencyMode::Optimistic
        {
            return Ok(());
        }
        Err(ConfigError::invalid(
            field("consistency"),
            "namespace = \"managed\" addresses objects by entry id from this mount's own index, \
             so a second writer on the same bucket maps the same path to a different key and the \
             two volumes diverge with no conflict to report. Use consistency = \"exclusive\" \
             (one writer, guarded by the namespace lock) or \"readonly\"; \"optimistic\" belongs \
             to namespace = \"native\", where the path is the key and the commit carries a write \
             condition",
        ))
    }

    /// `exclusive` is enforced by a conditional create of the namespace lock, so
    /// an endpoint that never confirmed conditional writes cannot provide it.
    ///
    /// A document that asks for it anyway is refused here rather than at the
    /// second mount: the adapter would refuse the create, and a lock that
    /// cannot be taken is exactly the silent lie this mode used to be.
    fn validate_consistency(&self, field: &impl Fn(&str) -> String) -> Result<(), ConfigError> {
        if self.consistency != ConsistencyMode::Exclusive {
            return Ok(());
        }
        if self.capabilities.conditional_writes == CapabilityState::Confirmed {
            return Ok(());
        }
        Err(ConfigError::invalid(
            field("consistency"),
            "exclusive needs capabilities.conditional_writes = \"confirmed\": the mount lock is \
             a conditional create, and an endpoint that ignores the condition would hand one \
             namespace to two machines at once. Probe the endpoint and record the answer, or use \
             consistency = \"readonly\", or consistency = \"optimistic\" with namespace = \"native\"",
        ))
    }

    /// The key file only exists on the path that reads it. A `credentials_file`
    /// next to `use_installer_credentials = false` is a document that argues
    /// with itself, and a relative path would resolve against whatever
    /// directory the service happened to start in.
    fn validate_credentials(&self, field: &impl Fn(&str) -> String) -> Result<(), ConfigError> {
        let Some(path) = &self.credentials_file else {
            return Ok(());
        };
        if !self.use_installer_credentials {
            return Err(ConfigError::invalid(
                field("credentials_file"),
                "only applies when use_installer_credentials is true; set that to true or drop \
                 the path",
            ));
        }
        if path.as_os_str().is_empty() {
            return Err(ConfigError::invalid(
                field("credentials_file"),
                "path is empty",
            ));
        }
        if !path.is_absolute() {
            return Err(ConfigError::invalid(
                field("credentials_file"),
                format!(
                    "{:?} must be a full path such as \
                     C:\\ProgramData\\S3Drive\\credentials.dpapi",
                    path.display()
                ),
            ));
        }
        Ok(())
    }
}

fn validate_prefix(prefix: &str) -> Result<(), String> {
    if prefix.trim() == BUCKET_ROOT_PLACEHOLDER {
        return Err(format!(
            "prefix {prefix:?} is the wizard's label for the bucket root, not a key prefix; \
             write prefix = \"\" for the bucket root or name a real prefix"
        ));
    }
    if prefix.starts_with('/') || prefix.starts_with('\\') {
        return Err(format!("prefix {prefix:?} must be relative"));
    }
    if prefix.chars().any(char::is_control) {
        return Err(format!(
            "prefix {prefix:?} must not contain control characters"
        ));
    }
    if prefix.chars().any(char::is_whitespace) {
        return Err(format!("prefix {prefix:?} must not contain whitespace"));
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
        // the combination the installer writes: a dedicated managed namespace,
        // one writer, and the profile that makes the lock takeable
        MountConfig {
            endpoint: "https://s3.example.com".to_owned(),
            region: "auto".to_owned(),
            bucket: "my-projects".to_owned(),
            prefix: "workspace".to_owned(),
            enabled: true,
            drive_letter: "S:".to_owned(),
            volume_size: default_volume_size(),
            namespace: NamespaceMode::Managed,
            consistency: ConsistencyMode::Exclusive,
            cache_mode: CacheMode::Standard,
            dispatcher_threads: default_dispatcher_threads(),
            deadlines: DeadlineConfig::default(),
            multipart: MultipartConfig::default(),
            retry: RetryConfig::default(),
            capabilities: CapabilitiesConfig {
                conditional_writes: CapabilityState::Confirmed,
                ..CapabilitiesConfig::default()
            },
            unconditional_commits: false,
            revalidate_on_open: true,
            revalidate_ttl_ms: default_revalidate_ttl_ms(),
            use_installer_credentials: true,
            credentials_file: None,
            pins: Vec::new(),
            on_conflict: OnConflict::Manual,
        }
    }

    /// A key this build does not read is a typo, not a preference: `enable`
    /// instead of `enabled`, `driveletter` instead of `drive_letter`. Reading
    /// past them would mount a volume the document asked not to start, or on a
    /// letter nobody chose, and say nothing.
    #[test]
    fn a_mount_key_this_build_does_not_read_is_refused_by_name() {
        let bare = "endpoint = \"https://s3.example.com\"\nbucket = \"b\"\n";
        for (bad, named) in [
            ("enable = false\n", "enable"),
            ("driveletter = \"T:\"\n", "driveletter"),
            ("metadata_cache_ttl_secs = 60\n", "metadata_cache_ttl_secs"),
        ] {
            let document = format!("{bare}{bad}");
            let error = toml::from_str::<MountConfig>(&document)
                .expect_err("an unknown key under a mount has to be refused");
            assert!(error.to_string().contains(named), "{bad} -> {error}");
        }

        // and every key the layer does read still parses, sub-tables included
        let full = format!(
            "{bare}enabled = false\npins = [\"photos\"]\nrevalidate_ttl_ms = 0\n\
             [multipart]\npart_size = \"16MiB\"\n[retry]\nmax_attempts = 3\n\
             [deadlines]\ncommit_ms = 600000\n[capabilities]\nmultipart = \"confirmed\"\n"
        );
        let mount = toml::from_str::<MountConfig>(&full).expect("a full table still parses");
        assert!(!mount.enabled);
        assert_eq!(mount.pins, vec!["photos".to_owned()]);
        assert_eq!(mount.multipart.part_size.as_bytes(), 16 * 1024 * 1024);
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

    /// Part size and volume size are one decision, not two: a provider rejects
    /// part 10001, so `part_size * MAX_PART_NUMBER` is the largest object any
    /// volume can ever commit. A document that advertises more than that is a
    /// promise the engine cannot keep, and the failure it used to get was a
    /// commit that uploaded 10000 parts and died on the next one.
    #[test]
    fn a_volume_bigger_than_the_part_count_covers_is_refused() {
        let mut mount = valid_mount();
        mount.volume_size = default_volume_size(); // 1 TiB
        mount.multipart.part_size = ByteSize::from_bytes(32 * 1024 * 1024);
        let error = mount.validate("m").unwrap_err();
        let text = error.to_string();
        assert!(text.contains("volume_size"), "{text}");
        assert!(text.contains("part_size"), "{text}");
        assert!(text.contains("10000"), "{text}");
        assert!(text.contains("multipart.part_size"), "{text}");

        // the default cut covers the default volume
        mount.multipart.part_size = ByteSize::from_bytes(128 * 1024 * 1024);
        assert!(mount.validate("m").is_ok(), "128 MiB x 10000 fits 1 TiB");
    }

    /// The ceiling is the product, to the byte.
    #[test]
    fn the_volume_ceiling_is_the_part_size_times_the_part_count() {
        let part = 8 * 1024 * 1024;
        let ceiling = part * u64::from(s3drive_core::MAX_PART_NUMBER);
        let mut mount = valid_mount();
        mount.multipart.part_size = ByteSize::from_bytes(part);
        mount.volume_size = ByteSize::from_bytes(ceiling);
        assert!(mount.validate("m").is_ok(), "exactly the ceiling fits");
        mount.volume_size = ByteSize::from_bytes(ceiling + 1);
        assert!(mount.validate("m").is_err(), "one byte more does not");
    }

    /// Whatever the document leaves out has to pass its own validation -- but
    /// the one thing it cannot leave out is which namespace it means: managed
    /// (the default) plus optimistic (the default) is the silent-divergence
    /// pair, so a bare table is refused and the sizes are checked on a document
    /// that says `native`.
    #[test]
    fn a_bare_mount_is_refused_by_the_defaults_it_would_inherit() {
        let bare: MountConfig =
            toml::from_str("endpoint = \"https://s3.example.com\"\nbucket = \"b\"\n").unwrap();
        assert_eq!(bare.namespace, NamespaceMode::Managed);
        assert_eq!(bare.consistency, ConsistencyMode::Optimistic);
        let error = bare.validate("m").unwrap_err();
        let text = error.to_string();
        assert!(text.contains("namespace"), "{text}");
        assert!(text.contains("exclusive"), "{text}");

        let native: MountConfig = toml::from_str(
            "endpoint = \"https://s3.example.com\"\nbucket = \"b\"\nnamespace = \"native\"\n",
        )
        .unwrap();
        assert!(native.validate("m").is_ok());
        assert_eq!(native.multipart.part_size.as_bytes(), 128 * 1024 * 1024);
        assert_eq!(native.multipart.max_concurrency, 2);
        assert!(
            max_object_size_bytes(native.multipart.part_size.as_bytes())
                >= native.volume_size.as_bytes(),
            "the default part size covers the default volume"
        );
        // and the small-size path is unaffected: a 1 MiB volume needs no
        // special cut
        let small: MountConfig = toml::from_str(
            "endpoint = \"https://s3.example.com\"\nbucket = \"b\"\nnamespace = \"native\"\n\
             volume_size = \"1MiB\"\n[multipart]\npart_size = \"5MiB\"\n",
        )
        .unwrap();
        assert!(small.validate("m").is_ok());
    }

    #[test]
    fn valid_mount_passes() {
        assert!(valid_mount().validate("production").is_ok());
        let mut mount = valid_mount();
        mount.drive_letter = "s:".to_owned();
        assert_eq!(mount.normalized_drive_letter(), "S:");
        assert!(mount.validate("production").is_ok());
    }

    /// The adapter shape carries exactly the volume values, no endpoint: a pool
    /// has to be able to build one without a single mount's bucket/prefix.
    #[test]
    fn the_shape_carries_the_volume_values_and_no_endpoint() {
        let mount = valid_mount();
        let shape = mount.shape();
        assert_eq!(shape.volume_size, mount.volume_size.as_bytes());
        assert!(!shape.read_only, "exclusive is a writer");
        assert!(!shape.case_sensitive, "managed is case-insensitive");
        assert_eq!(shape.serial_scope, "my-projects");
        assert_eq!(shape.serial_prefix, "workspace");

        let mut readonly_native = valid_mount();
        readonly_native.consistency = ConsistencyMode::Readonly;
        readonly_native.namespace = NamespaceMode::Native;
        let shape = readonly_native.shape();
        assert!(shape.read_only);
        assert!(shape.case_sensitive);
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
        mount.prefix = BUCKET_ROOT_PLACEHOLDER.to_owned();
        assert!(mount.validate("m").is_err());
        mount = valid_mount();
        mount.prefix = "my folder".to_owned();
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

    /// Managed keeps its metadata in a named prefix, so an empty one (the
    /// bucket root) is not a mount it can build: the mount path refused it with
    /// "empty path: a non-root path was required". The config layer now refuses
    /// it at validation, naming the field, and native still allows the root.
    #[test]
    fn managed_refuses_the_bucket_root_and_native_allows_it() {
        let mut managed = valid_mount();
        managed.prefix = String::new();
        let error = managed.validate("m").unwrap_err();
        let text = error.to_string();
        assert!(text.contains("mounts.m.prefix"), "{text}");
        assert!(text.contains("managed"), "{text}");
        assert!(text.contains("named key prefix"), "{text}");
        assert!(text.contains("native"), "{text}");
        assert!(text.contains(DEFAULT_MANAGED_PREFIX), "{text}");

        // the suggested default validates and reaches the document
        managed.prefix = DEFAULT_MANAGED_PREFIX.to_owned();
        managed.validate("m").unwrap();
        let parsed = crate::Config::from_toml_str(
            "[mounts.m]\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\n\
             prefix = \"s3drive\"\nnamespace = \"managed\"\nconsistency = \"exclusive\"\n\
             [mounts.m.capabilities]\nconditional_writes = \"confirmed\"\n",
        )
        .unwrap();
        assert_eq!(parsed.mounts["m"].prefix, "s3drive");

        // native may sit at the bucket root, and its prefix rules are the
        // namespace's own (a doubled separator is not a native prefix)
        let mut native = valid_mount();
        native.namespace = NamespaceMode::Native;
        native.consistency = ConsistencyMode::Optimistic;
        native.capabilities = CapabilitiesConfig::default();
        native.prefix = String::new();
        native.validate("m").unwrap();
        native.prefix = "a//b".to_owned();
        let error = native.validate("m").unwrap_err();
        assert!(error.to_string().contains("mounts.m.prefix"), "{error}");
        assert!(error.to_string().contains("native prefix"), "{error}");
    }

    #[test]
    fn an_open_rechecks_the_bucket_unless_the_document_says_otherwise() {
        let bare: MountConfig =
            toml::from_str("endpoint = \"https://s3.example.com\"\nbucket = \"b\"\n").unwrap();
        assert!(
            bare.revalidate_on_open,
            "a fresh mount asks before it trusts"
        );
        assert_eq!(bare.revalidate_ttl_ms, 5_000);

        let tuned: MountConfig = toml::from_str(
            "endpoint = \"https://s3.example.com\"\nbucket = \"b\"\nnamespace = \"native\"\n\
             revalidate_on_open = false\nrevalidate_ttl_ms = 0\n",
        )
        .unwrap();
        assert!(!tuned.revalidate_on_open);
        assert_eq!(tuned.revalidate_ttl_ms, 0, "zero means every open");
        assert!(tuned.validate("m").is_ok());
    }

    #[test]
    fn a_mount_is_enabled_unless_the_document_says_otherwise() {
        let bare: MountConfig =
            toml::from_str("endpoint = \"https://s3.example.com\"\nbucket = \"b\"\n").unwrap();
        assert!(
            bare.enabled,
            "a mount nobody mentioned still mounts at logon"
        );

        let off: MountConfig = toml::from_str(
            "endpoint = \"https://s3.example.com\"\nbucket = \"b\"\nnamespace = \"native\"\n\
             enabled = false\n",
        )
        .unwrap();
        assert!(!off.enabled);
        // a disabled mount is still a valid mount: the flag decides what
        // `--all` starts, never whether the document parses
        assert!(off.validate("archive").is_ok());
    }

    #[test]
    fn defaults_match_documented_policy() {
        let multipart = MultipartConfig::default();
        // 128 MiB x 10000 parts = 1.22 TiB, which covers the 1 TiB the default
        // document advertises; 32 MiB covered only 312.5 GiB
        assert_eq!(multipart.part_size.as_bytes(), 128 * 1024 * 1024);
        // and the RAM bill of a commit stays where it was: 2 * 128 MiB is the
        // 256 MiB that 8 * 32 MiB used to be
        assert_eq!(multipart.max_concurrency, 2);
        let retry = RetryConfig::default();
        assert_eq!(retry.max_attempts, 5);
        let policy = retry.to_policy();
        assert_eq!(policy.max_attempts, 5);
        assert_eq!(policy.initial_backoff, Duration::from_millis(250));
        let deadlines = DeadlineConfig::default();
        assert_eq!(deadlines.metadata_ms, 30_000);
        assert_eq!(deadlines.io_ms, 120_000);
        assert_eq!(deadlines.commit_ms, 300_000);
        assert_eq!(default_dispatcher_threads(), 8);
    }

    #[test]
    fn deadlines_parse_from_their_own_table_and_default_when_absent() {
        let mount: MountConfig = toml::from_str(
            "endpoint = \"https://s3.example.com\"\nbucket = \"b\"\nnamespace = \"native\"\n\
             [deadlines]\nmetadata_ms = 5000\nio_ms = 60000\ncommit_ms = 600000\n",
        )
        .unwrap();
        assert_eq!(mount.deadlines.metadata_ms, 5_000);
        assert!(mount.validate("m").is_ok());

        let bare: MountConfig =
            toml::from_str("endpoint = \"https://s3.example.com\"\nbucket = \"b\"\n").unwrap();
        assert_eq!(bare.deadlines, DeadlineConfig::default());
        assert_eq!(bare.dispatcher_threads, 8);
    }

    #[test]
    fn deadlines_outside_the_floor_or_out_of_order_are_rejected() {
        let mut mount = valid_mount();
        mount.deadlines.commit_ms = MIN_DEADLINE_MS - 1;
        assert!(mount.validate("m").is_err());
        mount = valid_mount();
        mount.deadlines.commit_ms = MAX_DEADLINE_MS + 1;
        assert!(mount.validate("m").is_err());
        // a commit budget shorter than a metadata budget is a typo that would
        // time out exactly the operation that needs the longest leash
        mount = valid_mount();
        mount.deadlines.commit_ms = mount.deadlines.metadata_ms - 1;
        assert!(mount.validate("m").is_err());
        // equal is fine: nothing says the classes must differ
        mount = valid_mount();
        mount.deadlines.io_ms = mount.deadlines.metadata_ms;
        mount.deadlines.commit_ms = mount.deadlines.metadata_ms;
        assert!(mount.validate("m").is_ok());
    }

    #[test]
    fn the_dispatcher_thread_count_is_bounded() {
        let mut mount = valid_mount();
        mount.dispatcher_threads = 0;
        assert!(mount.validate("m").is_err());
        mount.dispatcher_threads = MAX_DISPATCHER_THREADS + 1;
        assert!(mount.validate("m").is_err());
        mount.dispatcher_threads = 1;
        assert!(mount.validate("m").is_ok());
    }

    #[test]
    fn a_capability_profile_parses_from_its_own_table() {
        let mount: MountConfig = toml::from_str(
            "endpoint = \"https://s3.example.com\"\nbucket = \"b\"\nnamespace = \"native\"\n\
             [capabilities]\n\
             conditional_writes = \"confirmed\"\n\
             conditional_complete = \"unavailable\"\n\
             multipart = \"confirmed\"\n\
             checksums = [\"sha256\", \"crc32\"]\n\
             addressing = \"path\"\n",
        )
        .unwrap();
        assert!(mount.validate("m").is_ok());
        assert_eq!(
            mount.capabilities.conditional_writes,
            crate::capability::CapabilityState::Confirmed
        );
        assert_eq!(
            mount.capabilities.conditional_complete,
            crate::capability::CapabilityState::Unavailable
        );
        assert_eq!(
            mount.capabilities.addressing,
            crate::capability::Addressing::Path
        );
        assert_eq!(mount.capabilities.checksums.len(), 2);
        assert!(!mount.capabilities.is_unproven());

        // the defaults are the honest ones: nothing confirmed, nothing claimed
        let bare: MountConfig =
            toml::from_str("endpoint = \"https://s3.example.com\"\nbucket = \"b\"\n").unwrap();
        assert!(bare.capabilities.is_unproven());
        assert!(!bare.unconditional_commits);
        assert!(bare.use_installer_credentials);
        assert_eq!(bare.credentials_file, None);
    }

    #[test]
    fn tomorrows_wording_of_a_capability_is_a_parse_error() {
        let parsed: Result<MountConfig, _> = toml::from_str(
            "endpoint = \"https://s3.example.com\"\nbucket = \"b\"\n\
             [capabilities]\nconditional_writes = \"probably\"\n",
        );
        assert!(parsed.is_err(), "a fourth state is not a state");
    }

    #[test]
    fn a_credentials_path_is_absolute_and_belongs_to_the_installer_file() {
        let mut mount = valid_mount();
        mount.credentials_file = Some(PathBuf::from("relative/credentials.dpapi"));
        assert!(mount.validate("m").is_err());

        mount.credentials_file = Some(PathBuf::from("C:/ProgramData/S3Drive/keys.dpapi"));
        assert!(mount.validate("m").is_ok());

        // the file is only read when the installer path is on
        mount.use_installer_credentials = false;
        let error = mount.validate("m").unwrap_err();
        assert!(
            error.to_string().contains("use_installer_credentials"),
            "{error}"
        );

        // and no path at all is fine on either path
        mount.credentials_file = None;
        assert!(mount.validate("m").is_ok());
    }

    /// An exclusive mount is enforced by a conditional create, so a document
    /// that asks for one on an endpoint nobody confirmed is refused here --
    /// with the field and the way out named, not at the second writer.
    #[test]
    fn exclusive_needs_confirmed_conditional_writes() {
        let mut mount = valid_mount();
        mount.capabilities.conditional_writes = CapabilityState::Unknown;
        let error = mount.validate("m").unwrap_err();
        let text = error.to_string();
        assert!(text.contains("consistency"), "{text}");
        assert!(text.contains("conditional_writes"), "{text}");

        // "we probed it and it does not do this" is an answer, but not the one
        // exclusive needs
        mount.capabilities.conditional_writes = CapabilityState::Unavailable;
        assert!(mount.validate("m").is_err());

        mount.capabilities.conditional_writes = CapabilityState::Confirmed;
        assert!(mount.validate("m").is_ok());
    }

    /// Managed mode's ids come from the mount's own index, so two mounts of one
    /// bucket write the same path to two keys and nothing reports a conflict.
    /// That is the silent divergence the pair used to allow, and it is refused
    /// with both ways out named.
    #[test]
    fn managed_refuses_optimistic_and_says_why() {
        let mut mount = valid_mount();
        mount.consistency = ConsistencyMode::Optimistic;
        let error = mount.validate("m").unwrap_err();
        let text = error.to_string();
        assert!(text.contains("mounts.m.consistency"), "{text}");
        assert!(text.contains("managed"), "{text}");
        assert!(text.contains("entry id"), "{text}");
        assert!(text.contains("exclusive"), "{text}");
        assert!(text.contains("readonly"), "{text}");
        assert!(text.contains("native"), "{text}");

        // readonly on the same dedicated layout is a legitimate setup: no
        // writer, nothing to diverge
        mount.consistency = ConsistencyMode::Readonly;
        assert!(mount.validate("m").is_ok());

        // and the paths that are the keys keep the many-writer mode
        let mut native = valid_mount();
        native.namespace = NamespaceMode::Native;
        native.consistency = ConsistencyMode::Optimistic;
        assert!(native.validate("m").is_ok());
        native.capabilities.conditional_writes = CapabilityState::Unknown;
        assert!(
            native.validate("m").is_ok(),
            "native optimistic never asked for the lock"
        );
    }

    /// A conflict is a human decision unless the document says otherwise, and
    /// a policy this build does not know is a parse error, not a silent
    /// default: the whole point of the key is to decide where an edit goes.
    #[test]
    fn on_conflict_defaults_to_manual_and_refuses_a_word_it_does_not_know() {
        // native, because a conflict needs a shared key to be about: a managed
        // namespace has no second writer to conflict with (its consistency is
        // exclusive or readonly), so the fixtures say native
        let bare: MountConfig = toml::from_str(
            "endpoint = \"https://s3.example.com\"\nbucket = \"b\"\nnamespace = \"native\"\n",
        )
        .unwrap();
        assert_eq!(
            bare.on_conflict,
            OnConflict::Manual,
            "nobody decided for you"
        );
        assert!(bare.validate("m").is_ok());

        for (word, expected) in [
            ("manual", OnConflict::Manual),
            ("local", OnConflict::Local),
            ("remote", OnConflict::Remote),
        ] {
            let mount: MountConfig = toml::from_str(&format!(
                "endpoint = \"https://s3.example.com\"\nbucket = \"b\"\nnamespace = \"native\"\n\
                 on_conflict = \"{word}\"\n"
            ))
            .unwrap();
            assert_eq!(mount.on_conflict, expected, "{word}");
            assert!(mount.validate("m").is_ok(), "{word}");
        }

        let error = toml::from_str::<MountConfig>(
            "endpoint = \"https://s3.example.com\"\nbucket = \"b\"\nnamespace = \"native\"\n\
             on_conflict = \"merge\"\n",
        )
        .expect_err("a fourth policy is not a policy");
        assert!(error.to_string().contains("on_conflict"), "{error}");
    }
}
