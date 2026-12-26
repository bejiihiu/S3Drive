//! S3Drive configuration: `[global]`, `[cache]` and one `[mounts.<name>]`
//! table per mount, each mount carrying its own `[mounts.<name>.multipart]`,
//! `[mounts.<name>.retry]` and `[mounts.<name>.capabilities]` sections.
//!
//! Layering is defaults -> file -> environment -> CLI overrides applied by
//! the caller; this crate owns the first three steps. Secrets never live in
//! the TOML file -- credentials come from the OS credential store / DPAPI
//! at runtime, so the only thing here is the *path* of the key file.

pub mod byte_size;
pub mod capability;
pub mod edit;
pub mod error;
pub mod mount;
pub mod pool;
pub mod root;
pub mod shape;

pub use byte_size::ByteSize;
pub use capability::{Addressing, CapabilitiesConfig, CapabilityState, checksum_by_name};
pub use edit::{render_capabilities_table, upsert_capabilities};
pub use error::ConfigError;
pub use mount::{
    BUCKET_ROOT_PLACEHOLDER, CacheMode, ConsistencyMode, DEFAULT_MANAGED_PREFIX, DeadlineConfig,
    MountConfig, MultipartConfig, NamespaceMode, OnConflict, RetryConfig,
};
pub use pool::{
    CapacitySection, CostSection, MetadataSection, Micros, PlacementRuleSection, PlacementSection,
    PoolConfig, PoolMember, ReplicationRuleSection, ReplicationSection, UsageSection, UsageSource,
};
pub use root::Config;
pub use shape::VolumeShape;
