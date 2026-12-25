//! Volume parameters and volume info, both derived from configuration.
//!
//! nothing here asks the bucket anything. the size a volume reports is the
//! configured claim, the label is the mount name, and the serial number is a
//! hash of (bucket, prefix) so Explorer's cache survives a remount and two
//! volumes never collide.
//!
//! the values follow the table in the adapter plan: 512-byte sectors with 8
//! sectors per allocation unit (4 KiB clusters, which a cache block is a whole
//! number of), 255-character components (the namespace's own limit), 256 IRPs
//! and the crate's maximum IRP timeout. listings are never cached, file info is
//! cached for a second, volume info and the security descriptor are static for
//! the life of the mount.

use std::time::SystemTime;

use s3drive_config::{ConsistencyMode, MountConfig, NamespaceMode};

use crate::state::filetime_from_system_time;

/// Bytes per sector, matching every real disk Windows talks to.
pub const SECTOR_SIZE: u16 = 512;
/// Sectors in an allocation unit: 4 KiB, what Windows sees as a cluster. A
/// cache block is a whole number of these, so `allocation_size` still
/// describes real clusters.
pub const SECTORS_PER_ALLOCATION_UNIT: u16 = 8;
/// Allocation unit in bytes, the granularity `allocation_size` rounds up to.
pub const ALLOCATION_UNIT: u64 = SECTOR_SIZE as u64 * SECTORS_PER_ALLOCATION_UNIT as u64;
/// Longest single name the namespace accepts, advertised so we do not promise
/// names we would then refuse.
pub const MAX_COMPONENT_LENGTH: u16 = 255;
/// WinFsp truncates volume labels past 32 UTF-16 units; we do it ourselves so
/// the label we log and the label Explorer shows are the same string.
pub const MAX_LABEL_UNITS: usize = 32;
/// What `fsutil` and the registry show for the volume.
pub const FILESYSTEM_NAME: &str = "S3DRIVE";
/// Bounded admission at the driver: within the crate's 100..=1000 range.
pub const IRP_CAPACITY: u32 = 256;
/// The crate's maximum IRP timeout. a synchronous callback can legitimately
/// spend seconds in the store, and the adapter's own deadlines are shorter.
pub const IRP_TIMEOUT_MS: u32 = 600_000;
/// How long Windows may reuse file info after an operation that touched it.
///
/// zero, for the same reason listings are: a stale size outlives the write that
/// changed it, and the driver has no way to be told otherwise. WinFsp caches
/// file info in the file node for this long and invalidates it only on a reparse
/// write or a `FspFileSystemNotify` by name, and neither is reachable from this
/// crate (the host keeps its `FSP_FILE_SYSTEM` private, and `Notifier` has no
/// public constructor), while the file-info the interface returns from a write
/// is not what refreshes that cache. so the volume never lets the driver answer
/// a metadata query from its own memory: an application that writes a file and
/// immediately maps it gets the length it just wrote, not the length from a
/// second ago.
pub const FILE_INFO_TIMEOUT_MS: u32 = 0;
/// Listings are never cached: a stale listing hides a delete.
pub const DIR_INFO_TIMEOUT_MS: u32 = 0;
/// Volume info and the security descriptor are static per mount, so they are
/// cached for as long as the mount lives.
pub const STATIC_TIMEOUT_MS: u32 = u32::MAX;

/// The handful of values the adapter derives from a mount configuration and
/// then only reads back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeSettings {
    label: String,
    total_size: u64,
    free_size: u64,
    serial_number: u32,
    creation_time: u64,
    read_only: bool,
    case_sensitive: bool,
}

impl VolumeSettings {
    /// Derive every volume value from one mount's configuration.
    #[must_use]
    pub fn from_mount(config: &MountConfig, mount_name: &str, root_created: SystemTime) -> Self {
        let total_size = config.volume_size.as_bytes();
        Self {
            label: truncate_label(mount_name),
            total_size,
            // the index could subtract what it accounts for; the plan allows
            // the simpler claim, and a wrong-but-stable number beats a scan
            free_size: total_size,
            serial_number: volume_serial(&config.bucket, &config.prefix),
            creation_time: filetime_from_system_time(root_created),
            read_only: matches!(config.consistency, ConsistencyMode::Readonly),
            case_sensitive: matches!(config.namespace, NamespaceMode::Native),
        }
    }

    /// The label Windows shows for the volume, at most 32 UTF-16 units.
    #[must_use]
    pub fn label(&self) -> &str {
        &self.label
    }

    /// Claimed capacity in bytes.
    #[must_use]
    pub fn total_size(&self) -> u64 {
        self.total_size
    }

    /// Claimed free space in bytes.
    #[must_use]
    pub fn free_size(&self) -> u64 {
        self.free_size
    }

    /// Stable across mounts, distinct across volumes.
    #[must_use]
    pub fn serial_number(&self) -> u32 {
        self.serial_number
    }

    /// Volume creation time as FILETIME.
    #[must_use]
    pub fn creation_time(&self) -> u64 {
        self.creation_time
    }

    /// True when the mount writes nothing at all.
    #[must_use]
    pub fn read_only(&self) -> bool {
        self.read_only
    }

    /// True when lookups are case-sensitive (native mounts).
    #[must_use]
    pub fn case_sensitive(&self) -> bool {
        self.case_sensitive
    }
}

/// Truncate a name to what a volume label can hold, counting UTF-16 units
/// because that is what WinFsp counts, and never splitting a character.
#[must_use]
pub fn truncate_label(name: &str) -> String {
    let mut units = 0;
    let mut end = 0;
    for (index, character) in name.char_indices() {
        units += character.len_utf16();
        if units > MAX_LABEL_UNITS {
            break;
        }
        end = index + character.len_utf8();
    }
    name[..end].to_owned()
}

/// Round a file size up to the allocation unit, never below the size. a
/// directory reports `0`, which is the caller's decision, not this function's.
#[must_use]
pub fn allocation_size(file_size: u64) -> u64 {
    file_size.div_ceil(ALLOCATION_UNIT) * ALLOCATION_UNIT
}

/// FNV-1a over (bucket, prefix): stable across mounts and processes, no
/// dependency for 20 lines of arithmetic.
#[must_use]
pub fn volume_serial(bucket: &str, prefix: &str) -> u32 {
    let mut hash: u32 = 0x811c_9dc5;
    for byte in bucket.bytes().chain([0]).chain(prefix.bytes()) {
        hash ^= u32::from(byte);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    hash
}

#[cfg(feature = "winfsp-host")]
mod host {
    use winfsp::U16CStr;
    use winfsp::filesystem::VolumeInfo;
    use winfsp::host::VolumeParams;

    use crate::context::MountState;
    use crate::ntstatus::{self, AdapterError};
    use crate::volume::{
        DIR_INFO_TIMEOUT_MS, FILE_INFO_TIMEOUT_MS, FILESYSTEM_NAME, IRP_CAPACITY, IRP_TIMEOUT_MS,
        MAX_COMPONENT_LENGTH, SECTOR_SIZE, SECTORS_PER_ALLOCATION_UNIT, STATIC_TIMEOUT_MS,
        VolumeSettings,
    };

    impl VolumeSettings {
        /// Write these values into the driver-facing parameter block.
        ///
        /// everything the volume does not implement is declared off instead of
        /// left at a default: a capability we do not advertise is a call we are
        /// never asked to refuse.
        pub fn apply(&self, params: &mut VolumeParams) {
            params
                .sector_size(SECTOR_SIZE)
                .sectors_per_allocation_unit(SECTORS_PER_ALLOCATION_UNIT)
                .max_component_length(MAX_COMPONENT_LENGTH)
                .volume_creation_time(self.creation_time())
                .volume_serial_number(self.serial_number())
                .irp_capacity(IRP_CAPACITY)
                .irp_timeout(IRP_TIMEOUT_MS)
                .file_info_timeout(FILE_INFO_TIMEOUT_MS)
                .dir_info_timeout(DIR_INFO_TIMEOUT_MS)
                .volume_info_timeout(STATIC_TIMEOUT_MS)
                .security_timeout(STATIC_TIMEOUT_MS)
                .post_cleanup_when_modified_only(true)
                .flush_and_purge_on_cleanup(true)
                .post_disposition_only_when_necessary(true)
                .case_sensitive_search(self.case_sensitive())
                .case_preserved_names(true)
                .unicode_on_disk(true)
                .persistent_acls(true)
                .pass_query_directory_pattern(false)
                .pass_query_directory_filename(true)
                .directory_marker_as_next_offset(false)
                .read_only_volume(self.read_only())
                .supports_posix_unlink_rename(false)
                .reparse_points(false)
                .named_streams(false)
                .extended_attributes(false)
                .device_control(false)
                .wsl_features(false)
                .fsext_control_code(0)
                .filesystem_name(FILESYSTEM_NAME);
        }

        /// Fill the volume info block the driver hands back to applications.
        pub fn fill(&self, out: &mut VolumeInfo) {
            out.total_size = self.total_size();
            out.free_size = self.free_size();
            out.set_volume_label(self.label());
        }
    }

    impl MountState {
        /// Claimed size and the configured label. never a bucket query.
        pub(crate) fn get_volume_info(
            &self,
            out_volume_info: &mut VolumeInfo,
        ) -> winfsp::Result<()> {
            self.state().volume().fill(out_volume_info);
            Ok(())
        }

        /// The label is configuration, not a file: refuse the write, and say
        /// which kind of refusal it is.
        pub(crate) fn set_volume_label(
            &self,
            _volume_label: &U16CStr,
            _volume_info: &mut VolumeInfo,
        ) -> winfsp::Result<()> {
            let error = if self.state().volume().read_only() {
                AdapterError::Unsupported {
                    what: "set_volume_label on a read-only volume",
                }
            } else {
                AdapterError::Unsupported {
                    what: "set_volume_label (the label is mount configuration)",
                }
            };
            Err(ntstatus::fsp(ntstatus::status_for_adapter(&error)))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::UNIX_EPOCH;

    use s3drive_config::{ByteSize, MountConfig, MultipartConfig, RetryConfig};

    use super::*;

    fn mount(bucket: &str, prefix: &str) -> MountConfig {
        MountConfig {
            endpoint: "https://s3.example.com".to_owned(),
            region: "auto".to_owned(),
            bucket: bucket.to_owned(),
            prefix: prefix.to_owned(),
            enabled: true,
            drive_letter: "S:".to_owned(),
            volume_size: ByteSize::from_bytes(2 * 1024 * 1024 * 1024 * 1024),
            namespace: NamespaceMode::Managed,
            consistency: ConsistencyMode::Optimistic,
            cache_mode: s3drive_config::CacheMode::Standard,
            dispatcher_threads: s3drive_config::mount::DEFAULT_DISPATCHER_THREADS,
            deadlines: s3drive_config::DeadlineConfig::default(),
            multipart: MultipartConfig::default(),
            retry: RetryConfig::default(),
            capabilities: s3drive_config::CapabilitiesConfig::default(),
            unconditional_commits: false,
            revalidate_on_open: true,
            revalidate_ttl_ms: s3drive_config::mount::DEFAULT_REVALIDATE_TTL_MS,
            use_installer_credentials: true,
            credentials_file: None,
            pins: Vec::new(),
            on_conflict: s3drive_config::OnConflict::Manual,
        }
    }

    #[test]
    fn size_comes_from_the_configuration() {
        let settings = VolumeSettings::from_mount(&mount("b", "p"), "work", UNIX_EPOCH);
        assert_eq!(settings.total_size(), 2 * 1024 * 1024 * 1024 * 1024);
        assert_eq!(settings.free_size(), settings.total_size());
        assert_eq!(settings.label(), "work");
        assert_eq!(settings.creation_time(), crate::state::FILETIME_UNIX_EPOCH);
        assert!(!settings.read_only());
        assert!(!settings.case_sensitive());
    }

    #[test]
    fn read_only_and_case_mode_follow_the_mount_modes() {
        let mut config = mount("b", "p");
        config.consistency = ConsistencyMode::Readonly;
        config.namespace = NamespaceMode::Native;
        let settings = VolumeSettings::from_mount(&config, "n", UNIX_EPOCH);
        assert!(settings.read_only());
        assert!(settings.case_sensitive());
    }

    #[test]
    fn labels_are_cut_at_32_units() {
        assert_eq!(truncate_label("short"), "short");
        let long = "abcdefghijklmnopqrstuvwxyz0123456789";
        assert_eq!(truncate_label(long), "abcdefghijklmnopqrstuvwxyz012345");
        assert_eq!(truncate_label(long).len(), 32);
        // 1 code unit per char here, 2 per char there: the limit is UTF-16 units
        let wide = "я".repeat(40);
        let cut = truncate_label(&wide);
        assert_eq!(cut.chars().count(), 32);
        assert_eq!(cut.encode_utf16().count(), 32);
        let emoji = "\u{1F600}".repeat(20);
        let cut = truncate_label(&emoji);
        assert!(cut.encode_utf16().count() <= 32);
        assert_eq!(cut.encode_utf16().count(), 32);
        assert!(emoji.starts_with(&cut));
    }

    #[test]
    fn serials_are_stable_and_distinct() {
        let a = volume_serial("bucket-a", "prefix/");
        assert_eq!(a, volume_serial("bucket-a", "prefix/"));
        assert_ne!(a, volume_serial("bucket-b", "prefix/"));
        assert_ne!(a, volume_serial("bucket-a", "other/"));
        assert_ne!(volume_serial("ab", "c"), volume_serial("a", "bc"));
    }

    #[test]
    fn geometry_matches_the_plan() {
        assert_eq!(SECTOR_SIZE, 512);
        assert_eq!(ALLOCATION_UNIT, 4096);
        assert_eq!(MAX_COMPONENT_LENGTH, 255);
    }
}
