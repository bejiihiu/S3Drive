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
use s3drive_config::{CacheMode, Config, MountConfig, OnConflict};
use s3drive_consistency::conflict::ConflictPolicy;
use s3drive_fs::{EngineConfig, FileEngine, SharedIndex, block_fetcher, shared_index};
use s3drive_metadata::MetadataDb;
use s3drive_namespace::{EntryId, ManagedConfig, NamespaceMode, NativeConfig};
use s3drive_provider_s3::S3StoreConfig;
use s3drive_storage::ObjectStore;
use tokio_util::sync::CancellationToken;

use crate::error::CliError;
use crate::exclusive;
use crate::provider;
use crate::recovery::{Recovery, StartupReport};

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
    /// The exclusive lock this mount holds, when its document asked for one.
    /// Released by the unmount path -- never dropped on the floor: an object
    /// left behind keeps the namespace locked until its TTL runs out.
    pub lock: Option<exclusive::MountLock>,
    /// Everything the operator has to hear before using the volume (a provider
    /// nobody confirmed, a dead mount's lock taken over). Empty when the
    /// document left nothing to say.
    pub notices: Vec<String>,
}

/// An engine and what the start-up passes did before it existed.
pub struct Opened {
    /// The engine the adapter drives.
    pub live: LiveEngine,
    /// What recovery found and settled, ready to be printed.
    pub startup: StartupReport,
}

/// Everything `open` needs that the mount work below only reads.
struct Wiring<'a> {
    name: &'a str,
    config: &'a Config,
    mount: &'a MountConfig,
    layout: &'a Layout,
    recovery: Recovery,
    rebuild_index: bool,
    now: SystemTime,
}

/// Open the index, the bucket client, the cache and the engine for one mount.
///
/// The order is the whole point: the journal an earlier process left open is
/// settled on the raw index *before* the index is shared with the cache and
/// the engine, and the engine's own scan runs once the engine exists. A volume
/// therefore never appears on top of a half-settled journal, which is what
/// makes the size Windows shows the size a user wrote. `rebuild_index` runs
/// first of all: a bucket walk imports what the index does not know yet, and
/// settling a journal against a tree that is still being discovered would
/// answer for entries the pass has not reached.
///
/// An `exclusive` mount takes its namespace lock before any of that: a second
/// writer has to be turned away before it settles a journal that is not its
/// own. A failed mount gives the lock back -- a namespace locked by a volume
/// that never appeared would be the same lie as no lock at all -- and a release
/// that fails on the way out is announced on stderr rather than dropped: the
/// object stays in the bucket and keeps the namespace locked until its TTL
/// runs out.
///
/// # Errors
///
/// a directory that cannot be created, an index that cannot be opened or is
/// from a newer schema, an unwritable cache directory, a provider configuration
/// the store refuses, an engine configuration the engine refuses, a namespace
/// an exclusive mount may not have ([`exclusive::LockError`]), an index
/// whose journal cannot be read (a mount would be a volume that lies about
/// what is durable), or a requested bucket walk that failed.
pub async fn open(
    name: &str,
    config: &Config,
    mount: &MountConfig,
    layout: &Layout,
    recovery: Recovery,
    rebuild_index: bool,
) -> Result<Opened, CliError> {
    let mount_dir = layout.mount_dir(name);
    std::fs::create_dir_all(&mount_dir)?;

    let now = SystemTime::now();
    let mode = namespace_mode(name, mount)?;
    let index = MetadataDb::open(&layout.index(name), mode.clone(), now)?;

    // the store comes before the pass: settling a stale multipart upload and
    // the upload half of the orphan report both need a bucket handle, and a
    // bucket that does not answer degrades inside `settle` rather than here
    let store = open_store(name, mount, config)?;
    let cancel = CancellationToken::new();

    // `consistency = "exclusive"` is a claim about the whole namespace, so it
    // is checked before a single journal row is read
    let taken = exclusive::take_for(name, mount, Arc::clone(&store)).await?;

    let wiring = Wiring {
        name,
        config,
        mount,
        layout,
        recovery,
        rebuild_index,
        now,
    };
    match build(&wiring, index, store, mode, cancel).await {
        Ok(mut opened) => {
            if let Some(taken) = taken {
                if let Some(stale) = taken.stale {
                    opened.live.notices.push(stale);
                }
                opened.live.lock = Some(taken.lock);
            }
            Ok(opened)
        }
        Err(error) => {
            // the lock goes back on the way out, and a release that does not
            // come off is said out loud: the object keeps the namespace locked
            // until its TTL runs out, which is the same lie as no lock at all
            if let Some(note) = exclusive::give_back(taken).await {
                eprintln!("{note}");
            }
            Err(error)
        }
    }
}

/// The rest of `open`: discover, settle, cache, engine, scan. Kept apart so
/// the lock is given back when any of it fails.
async fn build(
    wiring: &Wiring<'_>,
    mut index: MetadataDb,
    store: Arc<dyn ObjectStore>,
    mode: NamespaceMode,
    cancel: CancellationToken,
) -> Result<Opened, CliError> {
    let Wiring {
        name,
        config,
        mount,
        layout,
        recovery,
        rebuild_index,
        now,
    } = *wiring;

    // a bucket walk comes first: it is a statement about what the volume is,
    // and settling a journal against a half-discovered tree would answer for
    // entries the pass has not reached yet
    let mut notices: Vec<String> = Vec::new();
    if rebuild_index {
        let report = crate::namespace::rebuild_into(
            &mut index,
            Arc::clone(&store),
            &mode,
            true,
            &cancel,
        )
        .await
        .map_err(|error| {
            CliError::message(format!(
                "--rebuild-index failed: {error}; mount without it to start from the index as it \
                 is, or run `s3drive namespace rebuild {name}` later"
            ))
        })?;
        notices.push(format!("{}\n", report.render()));
        if mode.is_managed() {
            notices.push(
                "  a managed mount imports nothing from a key walk; `s3drive namespace restore` \
                 is how its tree comes back\n"
                    .to_owned(),
            );
        }
    }

    // recovery is the owner of the raw index: it writes the journal and the
    // staging registry, and this is the last moment a `&mut` handle exists
    let startup = crate::recovery::settle(
        &mut index,
        Some(store.as_ref()),
        &layout.staging(name),
        recovery,
        now,
        &cancel,
    )
    .await?;

    let index = shared_index(index);
    let cache = open_cache(name, config, mount, index.clone(), Arc::clone(&store)).await?;

    let engine = FileEngine::with_shared_index(
        index.clone(),
        Arc::clone(&store),
        Arc::clone(&cache),
        engine_config(name, mount, layout),
        cancel.clone(),
    )
    .await?;
    // the catalog belongs to managed mounts: their data objects are named by
    // entry id, so the tree only lives where the index (and now the bucket's
    // catalog) says it does
    let engine = match &mode {
        NamespaceMode::Managed(managed) => {
            engine.with_catalog(Arc::new(s3drive_catalog::CatalogMirror::new(
                Arc::clone(&store),
                managed.clone(),
                cancel.clone(),
            )))?
        }
        NamespaceMode::Native(_) => engine,
    };

    // the engine's own scan finishes what the pass above handed back: a put
    // whose bytes are still staged is uploaded here, so the size a user sees
    // is the size they wrote. per-operation failures land in the report; only
    // an unreadable journal fails the mount.
    let mut startup = startup;
    if recovery.settles() {
        startup.record_scan(engine.recover().await?);
    }

    // a pinned path is warmed and then held: pins mean "keep this local", so
    // the mount is the one moment the cache can go and get it. Runs after
    // recovery, because a crash-settled journal is the more urgent work, and
    // before the letter exists, so a read never races the warm-up.
    notices.extend(crate::pins::apply(name, mount, config, &cache, &index, &cancel).await);
    notices.extend(provider::unproven_notice(name, mount));

    // the volume date Windows shows is the root entry's creation time, which is
    // a real value and not a magic constant
    let root_created = engine.getattr_by_id(EntryId::root()).await?.created_at;

    Ok(Opened {
        live: LiveEngine {
            engine: Arc::new(engine),
            cancel,
            root_created,
            lock: None,
            notices,
        },
        startup,
    })
}

/// Open the engine for a one-shot maintenance command: same index, store,
/// cache and engine settings a mount would use, without the start-up passes,
/// the pin warm-up or a drive letter.
///
/// This is what `s3drive conflicts resolve` needs: the decision is applied with
/// the commit machinery, but nothing about the mount is settled or warmed, and
/// no volume appears. The caller owns the runtime; the returned token cancels
/// the engine's store calls when the process is done.
///
/// # Errors
///
/// the index cannot be opened, the provider configuration is refused, the cache
/// or the engine cannot be built.
pub async fn open_maintenance(
    name: &str,
    config: &Config,
    mount: &MountConfig,
    layout: &Layout,
) -> Result<Arc<FileEngine>, CliError> {
    let mode = namespace_mode(name, mount)?;
    let index = MetadataDb::open(&layout.index(name), mode, SystemTime::now())?;
    let store = open_store(name, mount, config)?;
    let cancel = CancellationToken::new();
    let index = shared_index(index);
    let cache = open_cache(name, config, mount, index.clone(), Arc::clone(&store)).await?;
    let engine = FileEngine::with_shared_index(
        index,
        store,
        cache,
        engine_config(name, mount, layout),
        cancel,
    )
    .await?;
    Ok(Arc::new(engine))
}

/// The bucket client for one mount: endpoint, region, credentials, the stated
/// provider profile, one retry budget and the global concurrency cap.
/// The profile is not a detail: an endpoint nobody confirmed refuses every
/// write that needs a condition, so what the document says here decides
/// whether the volume can write at all.
pub(crate) fn open_store(
    name: &str,
    mount: &MountConfig,
    config: &Config,
) -> Result<Arc<dyn ObjectStore>, CliError> {
    let limit = usize::try_from(config.global.max_concurrent_requests).unwrap_or(usize::MAX);
    let mut builder = S3StoreConfig::new(&mount.bucket)
        .with_region(&mount.region)
        .with_endpoint_url(&mount.endpoint)
        .with_force_path_style(mount.capabilities.addressing.is_path_style())
        .with_capabilities(provider::capabilities(&mount.capabilities))
        .with_max_concurrent_requests(limit.max(1))
        .with_retry_policy(mount.retry.to_policy());
    if mount.use_installer_credentials {
        // the keys the install wrote; a missing file is an error, never a
        // silent fall back to the SDK chain -- that would sign as a different
        // identity than the machine was set up with
        let keys = crate::credentials::load(name, mount)?;
        builder = builder.with_static_credentials(keys.access_key(), keys.secret_key(), None);
    }
    Ok(Arc::new(builder.build()?))
}

/// The block cache for one mount, over the same index and store as the engine.
pub(crate) async fn open_cache(
    name: &str,
    config: &Config,
    mount: &MountConfig,
    index: SharedIndex,
    store: Arc<dyn ObjectStore>,
) -> Result<Arc<CacheEngine>, CliError> {
    let disk_budget = config.cache.max_size.as_bytes();
    // the document's read-ahead window: only `cache_mode = "aggressive"` uses
    // it, and the cache crate caps it again on its own side
    let cache_config = CacheConfig::new(
        config.cache.block_size.as_bytes(),
        l1_budget(disk_budget),
        disk_budget,
        engine_cache_mode(mount.cache_mode),
    )?
    .with_read_ahead(config.cache.read_ahead_blocks)?;
    let fetcher: Arc<dyn s3drive_cache::BlockFetcher> = block_fetcher(index, store);
    let root = config.cache.directory.join(name);
    Ok(Arc::new(
        CacheEngine::open(&root, cache_config, fetcher).await?,
    ))
}

/// The engine's own settings: staging, part size, part concurrency, the
/// ceiling on one store call, and where a commit conflict is catalogued.
fn engine_config(name: &str, mount: &MountConfig, layout: &Layout) -> EngineConfig {
    EngineConfig::new(layout.staging(name))
        .with_part_size(mount.multipart.part_size.as_bytes())
        .with_part_concurrency(
            usize::try_from(mount.multipart.max_concurrency).unwrap_or(usize::MAX),
        )
        // the commit class is the one that talks to the store for the longest,
        // so its deadline is the right ceiling for one store call
        .with_store_timeout(std::time::Duration::from_millis(mount.deadlines.commit_ms))
        // documented escape hatch, off by default: writing without a condition
        // on an endpoint that never confirmed one is last-writer-wins
        .with_unconditional_commits(mount.unconditional_commits)
        // a stale index hands out a stale size and an etag nobody holds;
        // the ttl is what keeps this from being one head per file open
        .with_revalidate_on_open(mount.revalidate_on_open)
        .with_revalidate_ttl(std::time::Duration::from_millis(mount.revalidate_ttl_ms))
        // a conflict is copied here before anything is dropped or overwritten,
        // and the document says who wins when nobody is asked
        .with_conflicts(layout.conflicts(name), conflict_policy(mount.on_conflict))
}

/// The document's conflict policy in the engine's terms.
#[must_use]
pub fn conflict_policy(mode: OnConflict) -> ConflictPolicy {
    match mode {
        OnConflict::Manual => ConflictPolicy::Manual,
        OnConflict::Local => ConflictPolicy::LocalWins,
        OnConflict::Remote => ConflictPolicy::RemoteWins,
    }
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
mod tests;
