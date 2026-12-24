//! One `[mounts.<name>]` table wired into a live engine.
//!
//! the composition root of a mount, and the only place a configuration value
//! becomes an engine setting: the index file, the cache directory, its size and
//! mode, the staging directory, the multipart part size, the store ceiling, the
//! retry budget and the concurrency cap all come from the document. nothing
//! below here has a budget of its own, which is what makes
//! `s3drive config show` an honest description of what a mount will do.
//!
//! the engine is opened over the *same* shared index and store the cache fetcher
//! holds -- two indexes over one bucket would be two different namespaces.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::SystemTime;

use s3drive_cache::{CacheConfig, CacheEngine, CacheMode as EngineCacheMode};
use s3drive_config::{CacheMode, Config, MountConfig};
use s3drive_fs::{EngineConfig, FileEngine, SharedIndex, block_fetcher, shared_index};
use s3drive_metadata::MetadataDb;
use s3drive_namespace::{EntryId, ManagedConfig, NamespaceMode, NativeConfig};
use s3drive_provider_s3::S3StoreConfig;
use s3drive_storage::ObjectStore;
use tokio_util::sync::CancellationToken;

use crate::error::CliError;

/// Cache block size. matches the volume's allocation unit, so a cached block
/// and an allocated cluster are the same 4 KiB and `allocation_size` stays
/// meaningful.
pub const CACHE_BLOCK_BYTES: u64 = 4096;

/// How much of the disk budget the RAM tier gets: a tenth, bounded so a small
/// cache still has a usable L1 and a large one does not hold a gigabyte of RAM
/// for one volume.
pub const L1_FLOOR_BYTES: u64 = 64 * 1024 * 1024;
/// Upper bound on the RAM tier.
pub const L1_CEILING_BYTES: u64 = 256 * 1024 * 1024;

/// Where a mount keeps the things that are not the bucket.
#[derive(Debug, Clone)]
pub struct Layout {
    root: PathBuf,
}

impl Layout {
    /// A layout under an explicit directory (tests, portable installs).
    pub fn under(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    /// The machine-wide layout: `%ProgramData%\S3Drive`.
    #[must_use]
    pub fn machine() -> Self {
        Self::under(crate::paths::data_dir())
    }

    /// The per-mount directory: index, staging, and nothing else.
    #[must_use]
    pub fn mount_dir(&self, name: &str) -> PathBuf {
        self.root.join("mounts").join(name)
    }

    /// The SQLite index for one mount.
    #[must_use]
    pub fn index(&self, name: &str) -> PathBuf {
        self.mount_dir(name).join("index.db")
    }

    /// Where staged (not yet committed) bytes live for one mount.
    #[must_use]
    pub fn staging(&self, name: &str) -> PathBuf {
        self.mount_dir(name).join("staging")
    }

    /// Where conflict records and their preserved copies live for one mount.
    /// `s3drive status` and `doctor` read it; the resolver writes it.
    #[must_use]
    pub fn conflicts(&self, name: &str) -> PathBuf {
        self.mount_dir(name).join("conflicts")
    }
}

/// A live engine, plus the token that takes it down.
pub struct LiveEngine {
    /// The engine the adapter drives.
    pub engine: Arc<FileEngine>,
    /// Tripped by unmount; store calls stop at their next checkpoint.
    pub cancel: CancellationToken,
    /// The root entry's creation time, which becomes the volume date.
    pub root_created: SystemTime,
}

/// Open the index, the bucket client, the cache and the engine for one mount.
///
/// # Errors
///
/// a directory that cannot be created, an index that cannot be opened or is
/// from a newer schema, an unwritable cache directory, a provider configuration
/// the store refuses, or an engine configuration the engine refuses.
pub async fn open(
    name: &str,
    config: &Config,
    mount: &MountConfig,
    layout: &Layout,
) -> Result<LiveEngine, CliError> {
    let mount_dir = layout.mount_dir(name);
    std::fs::create_dir_all(&mount_dir)?;

    let mode = namespace_mode(name, mount)?;
    let index = shared_index(MetadataDb::open(
        &layout.index(name),
        mode,
        SystemTime::now(),
    )?);

    let store = open_store(mount, config)?;
    let cache = open_cache(name, config, mount, index.clone(), Arc::clone(&store)).await?;
    let cancel = CancellationToken::new();

    let engine = FileEngine::with_shared_index(
        index,
        store,
        cache,
        engine_config(name, mount, layout),
        cancel.clone(),
    )
    .await?;

    // the volume date Windows shows is the root entry's creation time, which is
    // a real value and not a magic constant
    let root_created = engine.getattr_by_id(EntryId::root()).await?.created_at;

    Ok(LiveEngine {
        engine: Arc::new(engine),
        cancel,
        root_created,
    })
}

/// The bucket client for one mount: endpoint, region, credentials from the SDK
/// chain, one retry budget and the global concurrency cap.
fn open_store(mount: &MountConfig, config: &Config) -> Result<Arc<dyn ObjectStore>, CliError> {
    let limit = usize::try_from(config.global.max_concurrent_requests).unwrap_or(usize::MAX);
    let store = S3StoreConfig::new(&mount.bucket)
        .with_region(&mount.region)
        .with_endpoint_url(&mount.endpoint)
        // no provider profile in the document: conditional writes stay
        // unconfirmed, so a commit refuses instead of overwriting somebody
        // else's version. that is the honest default until a conformance probe
        // flips it.
        .with_max_concurrent_requests(limit.max(1))
        .with_retry_policy(mount.retry.to_policy())
        .build()?;
    Ok(Arc::new(store))
}

/// The block cache for one mount, over the same index and store as the engine.
async fn open_cache(
    name: &str,
    config: &Config,
    mount: &MountConfig,
    index: SharedIndex,
    store: Arc<dyn ObjectStore>,
) -> Result<Arc<CacheEngine>, CliError> {
    let disk_budget = config.cache.max_size.as_bytes();
    let cache_config = CacheConfig::new(
        CACHE_BLOCK_BYTES,
        l1_budget(disk_budget),
        disk_budget,
        engine_cache_mode(mount.cache_mode),
    )?;
    let fetcher: Arc<dyn s3drive_cache::BlockFetcher> = block_fetcher(index, store);
    let root = config.cache.directory.join(name);
    Ok(Arc::new(
        CacheEngine::open(&root, cache_config, fetcher).await?,
    ))
}

/// The engine's own settings: staging, part size, and the ceiling on one store
/// call.
fn engine_config(name: &str, mount: &MountConfig, layout: &Layout) -> EngineConfig {
    EngineConfig::new(layout.staging(name))
        .with_part_size(mount.multipart.part_size.as_bytes())
        // the commit class is the one that talks to the store for the longest,
        // so its deadline is the right ceiling for one store call
        .with_store_timeout(std::time::Duration::from_millis(mount.deadlines.commit_ms))
    // conditional writes stay on (the honest default); a provider that never
    // confirmed them refuses the commit instead of overwriting
}

/// The RAM tier: a tenth of the disk budget, kept between the floor and the
/// ceiling so both a tiny and a huge cache stay reasonable.
#[must_use]
pub fn l1_budget(disk_budget: u64) -> u64 {
    (disk_budget / 10).clamp(L1_FLOOR_BYTES, L1_CEILING_BYTES)
}

/// The cache mode from the document, with the one name that differs.
#[must_use]
pub fn engine_cache_mode(mode: CacheMode) -> EngineCacheMode {
    match mode {
        CacheMode::Minimal => EngineCacheMode::Minimal,
        CacheMode::Standard => EngineCacheMode::Standard,
        CacheMode::Aggressive => EngineCacheMode::AggressivePrefetch,
        CacheMode::Offline => EngineCacheMode::Offline,
    }
}

/// The namespace mode from the document, with this mount's prefix.
pub(crate) fn namespace_mode(name: &str, mount: &MountConfig) -> Result<NamespaceMode, CliError> {
    match mount.namespace {
        s3drive_config::NamespaceMode::Native => NativeConfig::new(&mount.prefix)
            .map(NamespaceMode::Native)
            .map_err(|error| {
                CliError::message(format!(
                    "mounts.{name}.prefix is not a usable native prefix: {error}"
                ))
            }),
        s3drive_config::NamespaceMode::Managed => ManagedConfig::new(&mount.prefix)
            .map(NamespaceMode::Managed)
            .map_err(|error| {
                CliError::message(format!(
                    "mounts.{name}.prefix is not a usable service prefix: {error}"
                ))
            }),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use std::time::Duration;

    use super::*;

    fn document(root: &std::path::Path) -> Config {
        Config::from_toml_str(&format!(
            r#"
[global]
max_concurrent_requests = 6

[cache]
directory = {}
max_size = "2GiB"

[mounts.work]
endpoint = "https://s3.example.com"
region = "auto"
bucket = "my-projects"
prefix = "workspace"
drive_letter = "S:"
cache_mode = "aggressive"

[mounts.work.multipart]
part_size = "16MiB"
max_concurrency = 4

[mounts.work.deadlines]
metadata_ms = 5000
io_ms = 60000
commit_ms = 900000
"#,
            format_args!("{:?}", root.join("cache").to_string_lossy())
        ))
        .unwrap()
    }

    #[test]
    fn the_engine_gets_the_values_the_document_names() {
        let root = std::env::temp_dir().join(format!("s3drive-cli-engine-{}", uuid_like()));
        let config = document(&root);
        let mount = config.mounts["work"].clone();
        let layout = Layout::under(&root);

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let live = runtime
            .block_on(open("work", &config, &mount, &layout))
            .unwrap();

        let engine = live.engine.config();
        assert_eq!(engine.staging_dir, layout.staging("work"));
        assert_eq!(engine.part_size, 16 * 1024 * 1024);
        assert_eq!(engine.store_timeout, Some(Duration::from_secs(900)));
        assert!(!engine.unconditional_commits);
        assert!(layout.index("work").is_file(), "the index was not opened");

        drop(live);
        // the index and cache hold handles until they drop; a cleanup that
        // races them is not what this test is about
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn the_cache_budgets_and_modes_come_from_the_document() {
        let config = Config::from_toml_str(
            "[cache]\nmax_size = \"2GiB\"\n\
             [mounts.work]\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\n\
             cache_mode = \"aggressive\"\n",
        )
        .unwrap();
        let mount = &config.mounts["work"];
        assert_eq!(
            engine_cache_mode(mount.cache_mode),
            EngineCacheMode::AggressivePrefetch
        );
        assert_eq!(
            l1_budget(2 * 1024 * 1024 * 1024),
            2 * 1024 * 1024 * 1024 / 10
        );
        assert_eq!(l1_budget(64 * 1024 * 1024), L1_FLOOR_BYTES);
        assert_eq!(l1_budget(8 * 1024 * 1024 * 1024), L1_CEILING_BYTES);
        assert_eq!(CACHE_BLOCK_BYTES, 4096);
    }

    #[test]
    fn a_prefix_the_namespace_refuses_is_a_configuration_message() {
        // an empty prefix is fine for the file and meaningless as a service
        // prefix; a doubled separator is fine for the file and not a native
        // prefix either
        let mut mount = Config::from_toml_str(
            "[mounts.work]\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\nprefix = \"\"\n",
        )
        .unwrap()
        .mounts
        .remove("work")
        .unwrap();
        mount.namespace = s3drive_config::NamespaceMode::Managed;
        let error = namespace_mode("work", &mount).unwrap_err();
        assert!(error.to_string().contains("mounts.work"), "{error}");

        let mut native = Config::from_toml_str(
            "[mounts.work]\nendpoint = \"https://s3.example.com\"\nbucket = \"b\"\nprefix = \"a//b\"\n",
        )
        .unwrap()
        .mounts
        .remove("work")
        .unwrap();
        native.namespace = s3drive_config::NamespaceMode::Native;
        let error = namespace_mode("work", &native).unwrap_err();
        assert!(error.to_string().contains("native prefix"), "{error}");
    }

    /// No dependency for a unique temp name: the clock plus a counter is
    /// enough for tests that only need different directories.
    fn uuid_like() -> String {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        format!("{nanos}-{}", NEXT.fetch_add(1, Ordering::Relaxed))
    }
}
