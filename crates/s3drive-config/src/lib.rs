//! S3Drive configuration: `[global]`, `[cache]` and one `[mounts.<name>]`
//! table per mount, each mount carrying its own `[mounts.<name>.multipart]`
//! and `[mounts.<name>.retry]` sections.
//!
//! Layering is defaults -> file -> environment -> CLI overrides applied by
//! the caller; this crate owns the first three steps. Secrets never live in
//! the TOML file -- credentials come from the OS credential store / DPAPI
//! at runtime, so there is deliberately no credential field anywhere here.

pub mod byte_size;
pub mod error;
pub mod mount;
pub mod root;

pub use byte_size::ByteSize;
pub use error::ConfigError;
pub use mount::{
    CacheMode, ConsistencyMode, DeadlineConfig, MountConfig, MultipartConfig, NamespaceMode,
    RetryConfig,
};
pub use root::Config;
