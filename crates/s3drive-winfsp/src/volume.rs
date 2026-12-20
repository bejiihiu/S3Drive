//! Volume values derived from configuration.
//!
//! nothing here asks the bucket anything. the size a volume reports is the
//! configured claim, the label is the mount name, and the serial number is a
//! hash of (bucket, prefix) so Explorer's cache survives a remount and two
//! volumes never collide.
//!
//! the geometry follows the adapter plan: 512-byte sectors with 8 sectors per
//! allocation unit, so `allocation_size` matches the cache block granularity,
//! and 255-character components, which is the namespace's own limit. declaring
//! a larger number would advertise names we would then refuse.

use std::time::SystemTime;

use s3drive_config::{ConsistencyMode, MountConfig, NamespaceMode};

use crate::state::filetime_from_system_time;

/// Bytes per sector, matching every real disk Windows talks to.
pub const SECTOR_SIZE: u16 = 512;
/// Sectors in an allocation unit: 4 KiB, the cache's block size.
pub const SECTORS_PER_ALLOCATION_UNIT: u16 = 8;
/// Allocation unit in bytes, the granularity `allocation_size` rounds up to.
pub const ALLOCATION_UNIT: u64 = SECTOR_SIZE as u64 * SECTORS_PER_ALLOCATION_UNIT as u64;
/// Longest single name the namespace accepts.
pub const MAX_COMPONENT_LENGTH: u16 = 255;
/// WinFsp truncates volume labels past 32 UTF-16 units; we do it ourselves so
/// the label we log and the label Explorer shows are the same string.
pub const MAX_LABEL_UNITS: usize = 32;
/// What `fsutil` and the registry show for the volume.
pub const FILESYSTEM_NAME: &str = "S3DRIVE";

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

    use crate::context::MountState;
    use crate::ntstatus::unsupported;

    impl MountState {
        /// Size and label the driver shows for the volume.
        pub(crate) fn get_volume_info(
            &self,
            _out_volume_info: &mut VolumeInfo,
        ) -> winfsp::Result<()> {
            Err(unsupported("get_volume_info"))
        }

        /// The label is configuration, not a file.
        pub(crate) fn set_volume_label(
            &self,
            _volume_label: &U16CStr,
            _volume_info: &mut VolumeInfo,
        ) -> winfsp::Result<()> {
            Err(unsupported("set_volume_label"))
        }
    }
}
