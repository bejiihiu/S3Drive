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

use std::sync::Arc;
use std::time::SystemTime;

use s3drive_config::{MountConfig, VolumeShape};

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
/// How long Windows may reuse volume info when the numbers can change under the
/// mount (a pool over several members).
///
/// Short enough that Explorer's "x free of y" refreshes on its own, long enough
/// that a burst of queries is not a burst of ledger reads. A single mount keeps
/// [`STATIC_TIMEOUT_MS`] instead, because its numbers never move.
pub const POOL_VOLUME_INFO_TIMEOUT_MS: u32 = 2_000;

/// Where a volume's total and free numbers come from.
///
/// A single mount wraps its configured size in [`FixedCapacity`], so the numbers
/// never move. A pool answers from its capacity ledger, so the same two values
/// change under a mounted volume and Windows has to be able to ask again.
///
/// Implementations are called on every `GetVolumeInfo`, so they must be a pure
/// memory read: no lock that can park a dispatcher thread, no bucket call.
pub trait VolumeCapacity: Send + Sync {
    /// Total capacity in bytes.
    fn total(&self) -> u64;
    /// Free capacity in bytes.
    fn free(&self) -> u64;
    /// Whether these numbers are constant for the life of the mount.
    ///
    /// When this is false the volume advertises a finite
    /// [`POOL_VOLUME_INFO_TIMEOUT_MS`] so Windows re-asks; when true it caches
    /// the info for the whole mount, which is what a single mount has always
    /// done.
    fn is_fixed(&self) -> bool {
        false
    }
}

/// A capacity source whose numbers never change: total equals free, both the
/// configured volume size. This is what a single mount reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FixedCapacity {
    total: u64,
}

impl FixedCapacity {
    /// A fixed capacity of `total` bytes, reported as both total and free.
    #[must_use]
    pub fn new(total: u64) -> Self {
        Self { total }
    }
}

impl VolumeCapacity for FixedCapacity {
    fn total(&self) -> u64 {
        self.total
    }

    fn free(&self) -> u64 {
        self.total
    }

    fn is_fixed(&self) -> bool {
        true
    }
}

/// Where a volume's total and free numbers come from, as the mount layer hands
/// them over.
///
/// The adapter needs nothing else from the document a volume was configured in:
/// the shape carries what it has to advertise, and this says whether Windows may
/// ask again. A single mount is [`VolumeNumbers::Fixed`] and behaves exactly as
/// it always has; a pool is [`VolumeNumbers::Live`] because its numbers are the
/// ledger's, and a frozen free figure on a pool would be a lie Explorer keeps
/// telling.
#[derive(Clone)]
pub enum VolumeNumbers {
    /// The document's claim: total equals free equals the configured size, and
    /// neither moves for the life of the mount.
    Fixed(VolumeShape),
    /// A live source: the numbers are asked on every query, so a pool reports
    /// what its ledger holds now instead of what it held at mount time.
    Live(VolumeShape, Arc<dyn VolumeCapacity>),
}

impl VolumeNumbers {
    /// The adapter-facing values either way.
    #[must_use]
    pub fn shape(&self) -> &VolumeShape {
        match self {
            Self::Fixed(shape) | Self::Live(shape, _) => shape,
        }
    }

    /// The settings this volume reports under `label`.
    #[must_use]
    pub fn settings(&self, label: &str, root_created: SystemTime) -> VolumeSettings {
        match self {
            Self::Fixed(shape) => VolumeSettings::from_parts(
                shape,
                Arc::new(FixedCapacity::new(shape.volume_size)),
                label,
                root_created,
            ),
            Self::Live(shape, capacity) => {
                VolumeSettings::from_parts(shape, Arc::clone(capacity), label, root_created)
            }
        }
    }
}

impl std::fmt::Debug for VolumeNumbers {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // a live source is a trait object with no Debug bound; the shape is the
        // part a bug report needs
        match self {
            Self::Fixed(shape) => f.debug_tuple("Fixed").field(shape).finish(),
            Self::Live(shape, _) => f.debug_tuple("Live").field(shape).finish(),
        }
    }
}

/// The handful of values the adapter derives from a volume shape and then reads
/// back -- except the capacity, which it asks the source for every time so a
/// pool can report a live number.
#[derive(Clone)]
pub struct VolumeSettings {
    label: String,
    capacity: Arc<dyn VolumeCapacity>,
    serial_number: u32,
    creation_time: u64,
    read_only: bool,
    case_sensitive: bool,
}

impl std::fmt::Debug for VolumeSettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // the capacity source is a trait object with no Debug bound, so print
        // the numbers it answers with now rather than the source itself
        f.debug_struct("VolumeSettings")
            .field("label", &self.label)
            .field("total_size", &self.total_size())
            .field("free_size", &self.free_size())
            .field("serial_number", &self.serial_number)
            .field("creation_time", &self.creation_time)
            .field("read_only", &self.read_only)
            .field("case_sensitive", &self.case_sensitive)
            .finish()
    }
}

impl VolumeSettings {
    /// Derive every volume value from one mount's configuration.
    ///
    /// The numbers a single mount reports are fixed: total equals free and both
    /// are the configured volume size, exactly what this reported before a
    /// capacity source existed. The signature and the values are unchanged.
    #[must_use]
    pub fn from_mount(config: &MountConfig, mount_name: &str, root_created: SystemTime) -> Self {
        VolumeNumbers::Fixed(config.shape()).settings(mount_name, root_created)
    }

    /// Build from a volume shape and a live capacity source.
    ///
    /// This is what a pool volume uses: the [`VolumeShape`] carries the
    /// adapter-facing values a pool can supply without inventing an endpoint,
    /// and `capacity` answers total/free on every query, so the number Windows
    /// shows follows the ledger instead of a config constant.
    #[must_use]
    pub fn from_parts(
        shape: &VolumeShape,
        capacity: Arc<dyn VolumeCapacity>,
        mount_name: &str,
        root_created: SystemTime,
    ) -> Self {
        Self {
            label: truncate_label(mount_name),
            capacity,
            serial_number: volume_serial(&shape.serial_scope, &shape.serial_prefix),
            creation_time: filetime_from_system_time(root_created),
            read_only: shape.read_only,
            case_sensitive: shape.case_sensitive,
        }
    }

    /// The label Windows shows for the volume, at most 32 UTF-16 units.
    #[must_use]
    pub fn label(&self) -> &str {
        &self.label
    }

    /// Claimed total capacity in bytes, asked of the source each call.
    #[must_use]
    pub fn total_size(&self) -> u64 {
        self.capacity.total()
    }

    /// Claimed free space in bytes, asked of the source each call.
    #[must_use]
    pub fn free_size(&self) -> u64 {
        self.capacity.free()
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

    /// How long Windows may reuse the volume info before asking again.
    ///
    /// A fixed source keeps [`STATIC_TIMEOUT_MS`] -- the info never changes, so
    /// there is nothing to re-ask. A live source returns the finite
    /// [`POOL_VOLUME_INFO_TIMEOUT_MS`] so a pool volume's free number is not
    /// frozen at the value it had when the mount started.
    #[must_use]
    pub fn volume_info_timeout(&self) -> u32 {
        if self.capacity.is_fixed() {
            STATIC_TIMEOUT_MS
        } else {
            POOL_VOLUME_INFO_TIMEOUT_MS
        }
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
                .volume_info_timeout(self.volume_info_timeout())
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

    use s3drive_config::{
        ByteSize, ConsistencyMode, MountConfig, MultipartConfig, NamespaceMode, RetryConfig,
    };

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

    /// A capacity source whose free number drops by one on every read, the way
    /// a pool's free space moves between two Explorer refreshes. `total` stays
    /// put so the test reads which number changed.
    struct DrainingCapacity {
        total: u64,
        reads: std::sync::atomic::AtomicU64,
    }

    impl DrainingCapacity {
        fn new(total: u64) -> Arc<Self> {
            Arc::new(Self {
                total,
                reads: std::sync::atomic::AtomicU64::new(0),
            })
        }
    }

    impl VolumeCapacity for DrainingCapacity {
        fn total(&self) -> u64 {
            self.total
        }

        fn free(&self) -> u64 {
            let read = self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.total.saturating_sub(read)
        }

        // not fixed: this is exactly the live-source case
    }

    fn pool_shape(volume_size: u64, serial_scope: &str) -> VolumeShape {
        VolumeShape {
            volume_size,
            read_only: false,
            case_sensitive: false,
            serial_scope: serial_scope.to_owned(),
            serial_prefix: String::new(),
        }
    }

    /// A live source is asked on every call, which is what `fill`/
    /// `get_volume_info` do: the number a pool reports moves under the mount
    /// instead of being frozen at construction. (The `get_volume_info` shim
    /// itself is behind `winfsp-host`, so this pins the mechanism it copies.)
    #[test]
    fn a_live_capacity_source_is_asked_every_time() {
        let capacity = DrainingCapacity::new(100);
        let settings =
            VolumeSettings::from_parts(&pool_shape(100, "pool"), capacity, "pool", UNIX_EPOCH);
        assert_eq!(settings.total_size(), 100);
        assert_eq!(settings.free_size(), 100, "first read");
        assert_eq!(settings.free_size(), 99, "the source was asked again");
        assert_eq!(settings.free_size(), 98, "and again");
    }

    /// The timeout follows the source kind: a fixed source keeps the static
    /// timeout (nothing to re-ask), a live one gets the finite pool timeout so
    /// Windows refreshes.
    #[test]
    fn volume_info_timeout_depends_on_the_source_kind() {
        let fixed = VolumeSettings::from_mount(&mount("b", "p"), "work", UNIX_EPOCH);
        assert_eq!(fixed.volume_info_timeout(), STATIC_TIMEOUT_MS);

        let live = VolumeSettings::from_parts(
            &pool_shape(10, "pool"),
            DrainingCapacity::new(10),
            "pool",
            UNIX_EPOCH,
        );
        assert_eq!(live.volume_info_timeout(), POOL_VOLUME_INFO_TIMEOUT_MS);
        assert_eq!(POOL_VOLUME_INFO_TIMEOUT_MS, 2_000);
    }

    /// The handover the adapter takes instead of a `MountConfig`: the shape and
    /// the source decide everything, so a volume with no `[mounts.<name>]` table
    /// (a pool) can be mounted without inventing an endpoint for it.
    #[test]
    fn the_numbers_say_where_total_and_free_come_from() {
        let shape = pool_shape(64, "pool");
        let fixed = VolumeNumbers::Fixed(shape.clone());
        assert_eq!(fixed.shape().volume_size, 64);
        let settings = fixed.settings("work", UNIX_EPOCH);
        assert_eq!(settings.total_size(), 64);
        assert_eq!(settings.free_size(), 64, "fixed: total == free");
        assert_eq!(settings.volume_info_timeout(), STATIC_TIMEOUT_MS);
        assert_eq!(settings.serial_number(), volume_serial("pool", ""));

        let live = VolumeNumbers::Live(shape, DrainingCapacity::new(64));
        let settings = live.settings("pool", UNIX_EPOCH);
        assert_eq!(settings.total_size(), 64);
        assert_eq!(settings.free_size(), 64, "the source is asked");
        assert_eq!(settings.free_size(), 63, "and asked again");
        assert_eq!(settings.volume_info_timeout(), POOL_VOLUME_INFO_TIMEOUT_MS);
        // the label is still the volume's name, not the shape's scope
        assert_eq!(settings.label(), "pool");
    }

    /// The shape is a carrier that refuses nothing (a zero-byte volume with
    /// empty serial inputs still builds), the serial comes from its inputs, and
    /// the label is the name the caller passed -- not a shape field.
    #[test]
    fn the_shape_carries_the_serial_and_the_name_carries_the_label() {
        let base = pool_shape(0, "bucket-a");
        let one =
            VolumeSettings::from_parts(&base, Arc::new(FixedCapacity::new(0)), "one", UNIX_EPOCH);
        assert_eq!(one.label(), "one");
        assert_eq!(one.total_size(), 0);
        assert_eq!(one.free_size(), 0);
        assert_eq!(one.serial_number(), volume_serial("bucket-a", ""));

        // a different bucket in the shape is a different serial
        let other = VolumeSettings::from_parts(
            &pool_shape(0, "bucket-b"),
            Arc::new(FixedCapacity::new(0)),
            "one",
            UNIX_EPOCH,
        );
        assert_ne!(one.serial_number(), other.serial_number());

        // a different name is the same serial, a different label: the serial
        // is the volume's identity, the label is its name
        let two =
            VolumeSettings::from_parts(&base, Arc::new(FixedCapacity::new(0)), "two", UNIX_EPOCH);
        assert_eq!(two.serial_number(), one.serial_number());
        assert_eq!(two.label(), "two");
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
