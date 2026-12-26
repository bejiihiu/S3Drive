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

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

use s3drive_cache::{CacheConfig, CacheEngine, CacheMode as EngineCacheMode};
use s3drive_chunk::{ChunkStore, StaleUploadSweep};
use s3drive_config::{
    CacheMode, Config, ConsistencyMode, DeadlineConfig, MountConfig, MultipartConfig, OnConflict,
    PoolConfig, VolumeShape,
};
use s3drive_consistency::conflict::ConflictPolicy;
use s3drive_fs::{EngineConfig, FileEngine, SharedIndex, block_fetcher, shared_index};
use s3drive_metadata::MetadataDb;
use s3drive_namespace::{EntryId, ManagedConfig, NamespaceMode, NativeConfig};
use s3drive_provider_s3::S3StoreConfig;
use s3drive_storage::ObjectStore;
use s3drive_transaction::RecoveryReport;
use tokio_util::sync::CancellationToken;

use crate::error::CliError;
use crate::exclusive;
use crate::provider;
use crate::recovery::{Recovery, StartupReport};

pub(crate) mod pool;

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

    /// The root every volume's directory hangs under.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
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

    /// The per-pool directory: the pool's own catalog, and nothing else.
    ///
    /// A pool is not a mount: its index and staging belong to whichever mount is
    /// up, while the catalog is shared by every mount of that pool and outlives
    /// them (`pools/<name>/catalog.db`, the same path `s3drive pool status`
    /// reads).
    #[must_use]
    pub fn pool_dir(&self, name: &str) -> PathBuf {
        self.root.join("pools").join(name)
    }

    /// The pool's catalog file.
    #[must_use]
    pub fn pool_catalog(&self, name: &str) -> PathBuf {
        self.pool_dir(name).join("catalog.db")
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
    /// Set for a pool: the live numbers Windows shows and what the pool journal
    /// pass settled.
    pub pool: Option<PoolOpening>,
}

/// What a pool mount has that a single mount does not.
pub struct PoolOpening {
    /// The live total/free source; the adapter's volume settings are built
    /// around it.
    ///
    /// Read by the mount path, which is compiled only with the host linked in;
    /// in a build without it the volume never gets a drive letter, so there is
    /// nothing to build the settings for.
    #[cfg_attr(not(feature = "winfsp-host"), allow(dead_code))]
    pub(crate) capacity: Arc<pool::Capacity>,
    /// The chunk store itself: the clean close asks it for the signed chunk
    /// catalog snapshot, and the unmount reports how much journal is behind.
    #[cfg_attr(not(feature = "winfsp-host"), allow(dead_code))]
    pub(crate) store: Arc<ChunkStore>,
    /// The mount's cancellation token, so the close can stop an unreachable
    /// control member instead of parking the unmount.
    #[cfg_attr(not(feature = "winfsp-host"), allow(dead_code))]
    pub(crate) cancel: CancellationToken,
    /// The adapter-facing values of the volume: read-only, serial, and the
    /// configured claim the ledger replaces once it has reported.
    pub shape: VolumeShape,
    /// The chunk recovery pass, rendered. `None` when the mount settles nothing
    /// (`--no-recover`, or a read-only mount).
    pub recovery: Option<String>,
}

/// Everything `open` needs that the mount work below only reads.
struct Wiring<'a> {
    name: &'a str,
    config: &'a Config,
    layout: &'a Layout,
    recovery: Recovery,
    rebuild_index: bool,
    now: SystemTime,
    now_ms: u64,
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
    let stores = Stores::Mount(open_store(name, mount, config)?);
    open_volume(
        Volume::Mount(mount),
        stores,
        name,
        config,
        layout,
        recovery,
        rebuild_index,
    )
    .await
}

/// Open the engine for a pool: one managed namespace whose object plane is the
/// federated store.
///
/// A pool mount is a managed mount whose store happens to be federated, so the
/// whole path below is the mount path with three differences, each decided
/// before the drive letter exists:
///
/// * the pool's own journal is settled *first* (`federation::recovery`), because
///   the fs journal it is about to read describes objects in that catalog;
/// * the volume advertises the ledger's numbers, not a configured size, so
///   Explorer's "x free of y" follows the pool;
/// * `--readonly` settles nothing, takes no exclusive lock and refuses a catalog
///   that an earlier mount left half-written.
///
/// Everything else the pool does not state (part size, deadlines, the conflict
/// policy) is the default this build ships: `[pool]` refuses those keys rather
/// than pretending to honour them.
///
/// # Errors
///
/// [`CliError::PoolMount`] (exit 4) for anything the pool refuses: an unreadable
/// catalog, a member whose sealed keys will not decrypt, a store the pool will
/// not build, a capacity mode that cannot state a total. Plus everything
/// [`open`] refuses.
pub async fn open_pool(
    name: &str,
    document: &PoolConfig,
    config: &Config,
    layout: &Layout,
    recovery: Recovery,
    readonly: bool,
    config_path: &Path,
) -> Result<Opened, CliError> {
    let now_ms = crate::pool::now_ms();
    let prepared = Prepared::new(
        name,
        document,
        config,
        layout,
        readonly,
        now_ms,
        config_path,
    )?;
    let volume = prepared.volume;
    let stores = prepared.stores;
    // a read-only mount writes nothing, and settling the journal is a write
    let recovery = if readonly { Recovery::Off } else { recovery };
    open_volume(
        Volume::Pool(volume),
        stores,
        name,
        config,
        layout,
        recovery,
        false,
    )
    .await
}

/// What a volume takes from its document.
///
/// A single mount has a `[mounts.<name>]` table for everything. A pool has no
/// such table: its namespace is catalog-addressed, its numbers are the ledger's,
/// and the two knobs it does not state (part size, deadlines) fall back to the
/// defaults this build ships rather than to an invented mount table.
enum Volume<'a> {
    /// One `[mounts.<name>]`.
    Mount(&'a MountConfig),
    /// The pool.
    Pool(PoolVolume),
}

/// One volume's object plane: the bucket client, or the pool's chunk store.
enum Stores {
    /// One `[mounts.<name>]`: a single bucket client.
    Mount(Arc<dyn ObjectStore>),
    /// The pool: the chunk store, with the numbers it admits against and the
    /// control member's adapter (the pool lock is taken there).
    Pool {
        store: Arc<ChunkStore>,
        capacity: Arc<pool::Capacity>,
        control: Arc<dyn ObjectStore>,
    },
}

impl Stores {
    fn object_store(&self) -> Arc<dyn ObjectStore> {
        match self {
            Self::Mount(store) => Arc::clone(store),
            Self::Pool { store, .. } => {
                let concrete: Arc<ChunkStore> = Arc::clone(store);
                let store: Arc<dyn ObjectStore> = concrete;
                store
            }
        }
    }

    /// The pinned control member's adapter, for a pool's exclusive lock.
    fn control_store(&self) -> Option<Arc<dyn ObjectStore>> {
        match self {
            Self::Mount(_) => None,
            Self::Pool { control, .. } => Some(Arc::clone(control)),
        }
    }
}

/// A pool built up to the point where an engine can be put on it.
///
/// Everything here is decided before the index exists: the catalog, the members'
/// adapters, the capacity view and the store itself. The index only comes in for
/// the directory rules, which is why the resolver answers `None` until it is
/// shared.
struct Prepared {
    volume: PoolVolume,
    stores: Stores,
}

struct PoolVolume {
    shape: VolumeShape,
    paths: Arc<pool::IndexPaths>,
    /// `--readonly`: no lock, no recovery, and a volume Windows cannot write.
    readonly: bool,
}

impl Prepared {
    #[allow(clippy::too_many_arguments)]
    fn new(
        name: &str,
        document: &PoolConfig,
        config: &Config,
        layout: &Layout,
        readonly: bool,
        now_ms: u64,
        config_path: &Path,
    ) -> Result<Self, CliError> {
        if readonly {
            // a read-only mount cannot settle anything, so an open journal row
            // would be a volume showing sizes nobody can back up. The catalog is
            // read here, before the shared assembly opens it, because this is a
            // mount's question: a `pool` verb has no read-only mode to refuse.
            let catalog_path = layout.pool_catalog(name);
            let open = pool::open_intents(&catalog_path)?;
            if open > 0 {
                return Err(CliError::PoolMount(format!(
                    "the pool catalog at {} holds {open} unfinished operation(s) from a mount that \
                     did not finish. A read-only mount settles nothing and would show sizes no \
                     bytes back up, so it is refused: mount without --readonly first (that settles \
                     the journal), then mount it read-only",
                    catalog_path.display()
                )));
            }
            if document.consistency != ConsistencyMode::Readonly {
                return Err(CliError::PoolMount(format!(
                    "`--readonly` asks for a read-only volume, and [pool] consistency is {:?}: this \
                     build does not overrule the pool document from a command line. Set \
                     `consistency = \"readonly\"` under [pool], or drop --readonly",
                    document.consistency
                )));
            }
        }

        // the same assembly a `pool` verb opens: catalog, members, fleet, capacity,
        // index resolver and chunk store, built by one function so a volume and a verb
        // cannot end up with two ideas of what the pool is
        let assembly = pool::open(name, document, config, layout, now_ms, &pool::Providers)
            .map_err(|error| CliError::PoolMount(error.to_string()))?;
        // a running mount re-reads the document on the fleet's own window: a
        // `pool member add`/`update`/`remove` can reach the volume without a remount
        let reloader = Arc::new(pool::DocumentReloader::new(
            config_path.to_path_buf(),
            name,
            layout.clone(),
            Arc::new(pool::Providers),
        ));
        assembly.fleet().set_reloader(reloader);

        let mut shape = document.shape();
        shape.read_only |= readonly;
        Ok(Self {
            volume: PoolVolume {
                shape,
                paths: Arc::clone(assembly.paths()),
                readonly,
            },
            stores: Stores::Pool {
                store: Arc::clone(assembly.store()),
                capacity: Arc::clone(assembly.capacity()),
                control: assembly.control_store(),
            },
        })
    }
}

/// The adapter-facing shape of the volume: what it advertises before the
/// live numbers have reported.
impl Volume<'_> {
    fn mount_table(&self) -> Option<&MountConfig> {
        match self {
            Self::Mount(mount) => Some(mount),
            Self::Pool(_) => None,
        }
    }

    /// The namespace mode: a pool is always managed (its object keys are the
    /// catalog's), a mount says so in its own table.
    fn namespace_mode(&self, name: &str) -> Result<NamespaceMode, CliError> {
        match self {
            Self::Mount(mount) => namespace_mode(name, mount),
            Self::Pool(_) => pool::pool_namespace().map(NamespaceMode::Managed),
        }
    }

    /// The cache mode: a pool takes the build's default, because `[pool]` has no
    /// `cache_mode` key and the one cache budget is `[cache]`.
    fn cache_mode(&self) -> CacheMode {
        self.mount_table()
            .map_or(CacheMode::Standard, |mount| mount.cache_mode)
    }

    /// True when the volume writes nothing at all: a native or exclusive mount
    /// says so in its own table, a pool either in `[pool]` or for this mount
    /// with `--readonly`.
    fn readonly(&self) -> bool {
        match self {
            Self::Mount(mount) => mount.consistency == ConsistencyMode::Readonly,
            Self::Pool(pool) => pool.readonly,
        }
    }

    fn paths(&self) -> Option<&Arc<pool::IndexPaths>> {
        match self {
            Self::Mount(_) => None,
            Self::Pool(pool) => Some(&pool.paths),
        }
    }

    /// The adapter-facing shape of the volume: what it advertises before the
    /// live numbers have reported.
    fn shape(&self) -> VolumeShape {
        match self {
            Self::Mount(mount) => mount.shape(),
            Self::Pool(pool) => pool.shape.clone(),
        }
    }
}

/// The rest of `open_pool`: the engine over a prepared pool.
async fn open_volume(
    volume: Volume<'_>,
    stores: Stores,
    name: &str,
    config: &Config,
    layout: &Layout,
    recovery: Recovery,
    rebuild_index: bool,
) -> Result<Opened, CliError> {
    let mount_dir = layout.mount_dir(name);
    std::fs::create_dir_all(&mount_dir)?;

    let now = SystemTime::now();
    let now_ms = crate::pool::now_ms();
    let mode = volume.namespace_mode(name)?;
    let index = MetadataDb::open(&layout.index(name), mode.clone(), now)?;

    let store = stores.object_store();
    let cancel = CancellationToken::new();

    // `consistency = "exclusive"` is a claim about the whole namespace, so it
    // is checked before a single journal row is read
    let taken = take_lock(&volume, name, &stores).await?;

    let wiring = Wiring {
        name,
        config,
        layout,
        recovery,
        rebuild_index,
        now,
        now_ms,
    };
    match build(&wiring, &volume, &stores, index, store, mode, cancel).await {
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

/// The lock the volume's document asks for, if it asks for one.
///
/// A pool locks its own root on the pinned control member's adapter: the key is
/// the one the pool reserves for control objects, written straight to the
/// member that holds them -- the chunk store is not in the path of the lock.
async fn take_lock(
    volume: &Volume<'_>,
    name: &str,
    stores: &Stores,
) -> Result<Option<exclusive::Taken>, CliError> {
    match volume {
        Volume::Mount(mount) => exclusive::take_for(name, mount, stores.object_store()).await,
        Volume::Pool(pool) => {
            if pool.readonly {
                return Ok(None);
            }
            let control = stores.control_store().ok_or_else(|| {
                CliError::PoolMount(format!(
                    "pool {name:?} has no usable control member adapter to take its exclusive \
                     lock on"
                ))
            })?;
            exclusive::take_at(name, "", control)
                .await
                .map_err(|error| CliError::PoolMount(format!("pool {name:?}: {error}")))
        }
    }
}

/// The rest of `open`: discover, settle, cache, engine, scan. Kept apart so
/// the lock is given back when any of it fails.
async fn build(
    wiring: &Wiring<'_>,
    volume: &Volume<'_>,
    stores: &Stores,
    mut index: MetadataDb,
    store: Arc<dyn ObjectStore>,
    mode: NamespaceMode,
    cancel: CancellationToken,
) -> Result<Opened, CliError> {
    let Wiring {
        name,
        config,
        layout,
        recovery,
        rebuild_index,
        now,
        now_ms,
    } = *wiring;
    let mount = volume.mount_table();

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

    // a pool's chunk journal is the object plane this mount is about to read, so
    // it settles first and before the fs journal: a piece intent or transaction
    // that never landed describes bytes the fs side would otherwise ask for.
    // `--sweep` also clears stale chunk uploads and spool directories.
    let pool_recovery = match (stores, recovery.settles()) {
        (Stores::Pool { store, .. }, true) => {
            Some(pool_settle(store, now_ms, recovery.sweeps(), &cancel).await?)
        }
        _ => None,
    };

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
    // the pool's directory rules need the mount's tree, which only exists now
    if let Some(paths) = volume.paths() {
        paths.attach(index.clone());
    }
    let cache = open_cache(
        name,
        config,
        volume.cache_mode(),
        index.clone(),
        Arc::clone(&store),
    )
    .await?;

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
    if let Some(mount) = mount {
        notices.extend(crate::pins::apply(name, mount, config, &cache, &index, &cancel).await);
        notices.extend(provider::unproven_notice(name, mount));
    }

    // what a pool owes the operator before the letter exists: the capacity
    // mode's own refusals (a provider pool with a member that states no total
    // cannot answer at all), the allocation numbers under the default
    // protection, the declared domain count, and the warning about a total
    // nobody stated
    let pool = match stores {
        Stores::Pool {
            store, capacity, ..
        } => {
            notices.extend(pool_notices(name, capacity, volume.readonly(), now_ms)?);
            Some(PoolOpening {
                capacity: Arc::clone(capacity),
                store: Arc::clone(store),
                cancel: cancel.clone(),
                shape: volume.shape(),
                recovery: pool_recovery,
            })
        }
        Stores::Mount(_) => None,
    };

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
        pool,
    })
}

/// Settle the pool's chunk journal, before the fs journal is read.
///
/// One pass over the piece intents and chunk transactions an earlier process
/// left behind, with the stale-upload sweep first (T27). The pass never
/// deletes a member's bytes: it finishes intents, rolls back what never landed,
/// ends uploads nobody can resume and reports the rest.
async fn pool_settle(
    store: &ChunkStore,
    now_ms: u64,
    sweep: bool,
    cancel: &CancellationToken,
) -> Result<String, CliError> {
    // an intent older than a minute is one nobody is still working on, which is
    // the same grace the fs journal pass uses
    let stale_before = now_ms.saturating_sub(60_000);
    let swept = if sweep {
        // `--sweep` names the stale chunk uploads and spool directories to
        // remove; recovery sweeps stale uploads itself, so this is the explicit
        // pass whose counts the operator asked to see
        Some(
            store
                .sweep_stale_uploads(now_ms, stale_before, cancel.clone())
                .await
                .map_err(|error| {
                    CliError::PoolMount(format!(
                        "the stale chunk uploads could not be swept ({error}); nothing was mounted"
                    ))
                })?,
        )
    } else {
        None
    };
    let report = store
        .recover(now_ms, stale_before, cancel.clone())
        .await
        .map_err(|error| {
            CliError::PoolMount(format!(
                "the pool chunk journal could not be settled ({error}); nothing was mounted, \
                 because a volume on top of an unsettled journal shows sizes no bytes back up"
            ))
        })?;
    Ok(render_pool_recovery(&report, swept.as_ref()))
}

/// The chunk recovery pass in one line, plus the parts a person has to look at.
fn render_pool_recovery(report: &RecoveryReport, swept: Option<&StaleUploadSweep>) -> String {
    let mut line = format!(
        "pool chunk recovery: {} intent(s), {} transaction(s) seen; {} rolled forward, {} rolled \
         back, {} adopted, {} flagged, {} left pending, {} left for fs, {} conflict(s) lost; \
         journal behind {}",
        report.intents.len(),
        report.txns.len(),
        report.rolled_forward,
        report.rolled_back,
        report.adopted,
        report.flagged,
        report.left_pending,
        report.left_for_fs,
        report.conflicts_lost,
        report.journal_behind
    );
    if let Some(swept) = swept {
        line.push_str(&format!(
            "; stale upload sweep: {} examined, {} aborted, {} spool dir(s) removed",
            swept.examined, swept.aborted, swept.spool_removed
        ));
    }
    line.push('\n');
    line
}

/// What a pool mount has to say before the driver gets the letter.
///
/// Three answers, and each is a refusal or a warning rather than a number: a
/// capacity mode that cannot state a total is a mount error naming the members
/// (a provider pool is never degraded into a quota one); the allocation
/// numbers Windows will show are printed with the protection and the declared
/// domain count that produced them; a pool that states no total mounts with 0
/// free and says so once; and a read-only mount says that nothing was settled.
fn pool_notices(
    name: &str,
    capacity: &pool::Capacity,
    readonly: bool,
    now_ms: u64,
) -> Result<Vec<String>, CliError> {
    let limits = capacity.limits();
    let view = capacity.view(now_ms).map_err(|error| {
        CliError::PoolMount(format!(
            "the pool cannot state its capacity: {error}. Nothing was mounted: a volume whose \
             free space nobody can compute would refuse every write for a reason the user cannot \
             see"
        ))
    })?;
    let mut notices = Vec::new();
    if readonly {
        notices.push(
            "  read-only mount: nothing was settled and no exclusive lock was taken; the numbers \
             below are the ledger's last figure\n"
                .to_owned(),
        );
    }
    let protection = match view.protection {
        s3drive_capacity::Protection::Single => "single",
        s3drive_capacity::Protection::Mirror2 => "mirror-2",
        s3drive_capacity::Protection::Ec42 => "ec-4-2",
    };
    notices.push(format!(
        "  pool {name}: usable under {protection} protection: total {}, free {} ({} declared failure \
         domain(s); Windows shows these allocated numbers)\n",
        crate::cache::human_bytes(view.total_alloc),
        crate::cache::human_bytes(view.free_alloc),
        view.declared_domains
    ));
    if view.totals.total.is_none() {
        notices.push(format!(
            "  warning: no member of pool {name} states a capacity_limit, so the pool has no total \
             to promise and\n        Windows will show 0 bytes free. Writes are refused until this \
             is fixed: `s3drive pool member update {name} <id> --capacity-limit 500GB` (or set \
             `[pool.capacity] limit` with `mode = \"virtual\"`). This is said once, at mount\n"
        ));
    } else if !view.totals.members_without_limit.is_empty() {
        let names: Vec<&str> = view
            .totals
            .members_without_limit
            .iter()
            .map(s3drive_pool::MemberId::as_str)
            .collect();
        notices.push(format!(
            "  warning: {} member(s) of pool {name} state no capacity_limit ({}), so they take no \
             new pieces\n        until one is set; the pool's total is the sum of the others\n",
            names.len(),
            names.join(", ")
        ));
    }
    if limits.mode() == s3drive_capacity::CapacityMode::Virtual {
        notices.push(format!(
            "  note: the total below is the limit the operator picked, not what the providers \
             hold: {} bytes\n",
            view.totals.total.unwrap_or(0)
        ));
    }
    Ok(notices)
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
    let cache = open_cache(
        name,
        config,
        mount.cache_mode,
        index.clone(),
        Arc::clone(&store),
    )
    .await?;
    let engine = FileEngine::with_shared_index(
        index,
        store,
        cache,
        engine_config(name, Some(mount), layout),
        cancel,
    )
    .await?;
    Ok(Arc::new(engine))
}

/// The options every bucket client gets, whichever document described it.
///
/// A single mount and one pool member differ in exactly one thing: which keys
/// they sign with. Everything else -- endpoint, region, request style, the
/// stated provider profile, one retry budget, the global concurrency cap -- is
/// this function, so the two paths cannot drift into two different ideas of
/// what an adapter is configured with.
pub(crate) fn bucket_client(
    config: &Config,
    bucket: &str,
    region: &str,
    endpoint: &str,
    path_style: bool,
    capabilities: s3drive_storage::Capabilities,
    retry: s3drive_utils::RetryPolicy,
) -> S3StoreConfig {
    let limit = usize::try_from(config.global.max_concurrent_requests).unwrap_or(usize::MAX);
    S3StoreConfig::new(bucket)
        .with_region(region)
        .with_endpoint_url(endpoint)
        .with_force_path_style(path_style)
        .with_capabilities(capabilities)
        .with_max_concurrent_requests(limit.max(1))
        .with_retry_policy(retry)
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
    let mut builder = bucket_client(
        config,
        &mount.bucket,
        &mount.region,
        &mount.endpoint,
        mount.capabilities.addressing.is_path_style(),
        provider::capabilities(&mount.capabilities),
        mount.retry.to_policy(),
    );
    // conditional deletes are a separate axis from the put conditions: only an
    // explicit answer in the document overrides the adapter default (Amazon S3
    // confirmed, every other endpoint unknown until probed)
    if let Some(support) = provider::conditional_delete(&mount.capabilities) {
        builder = builder.with_conditional_delete(support);
    }
    if mount.use_installer_credentials {
        // the keys the install wrote; a missing file is an error, never a
        // silent fall back to the SDK chain -- that would sign as a different
        // identity than the machine was set up with
        let keys = crate::credentials::load(name, mount)?;
        builder = builder.with_static_credentials(keys.access_key(), keys.secret_key(), None);
    }
    Ok(Arc::new(builder.build()?))
}

/// The block cache for one volume, over the same index and store as the engine.
pub(crate) async fn open_cache(
    name: &str,
    config: &Config,
    cache_mode: CacheMode,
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
        engine_cache_mode(cache_mode),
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
///
/// A volume with no `[mounts.<name>]` table (a pool) gets the defaults this
/// build ships for everything the table would have said, because `[pool]`
/// refuses those keys instead of pretending to honour them.
fn engine_config(name: &str, mount: Option<&MountConfig>, layout: &Layout) -> EngineConfig {
    let multipart = mount.map_or_else(MultipartConfig::default, |mount| mount.multipart.clone());
    let deadlines = mount.map_or_else(DeadlineConfig::default, |mount| mount.deadlines);
    EngineConfig::new(layout.staging(name))
        .with_part_size(multipart.part_size.as_bytes())
        .with_part_concurrency(usize::try_from(multipart.max_concurrency).unwrap_or(usize::MAX))
        // the commit class is the one that talks to the store for the longest,
        // so its deadline is the right ceiling for one store call
        .with_store_timeout(std::time::Duration::from_millis(deadlines.commit_ms))
        // documented escape hatch, off by default: writing without a condition
        // on an endpoint that never confirmed one is last-writer-wins. a pool
        // never needs it -- every pool write carries a condition -- so it stays
        // off there whatever the document says
        .with_unconditional_commits(mount.is_some_and(|mount| mount.unconditional_commits))
        // a stale index hands out a stale size and an etag nobody holds;
        // the ttl is what keeps this from being one head per file open
        .with_revalidate_on_open(mount.is_none_or(|mount| mount.revalidate_on_open))
        .with_revalidate_ttl(std::time::Duration::from_millis(
            mount.map_or(s3drive_config::mount::DEFAULT_REVALIDATE_TTL_MS, |mount| {
                mount.revalidate_ttl_ms
            }),
        ))
        // a conflict is copied here before anything is dropped or overwritten,
        // and the document says who wins when nobody is asked
        .with_conflicts(
            layout.conflicts(name),
            conflict_policy(mount.map_or(OnConflict::Manual, |mount| mount.on_conflict)),
        )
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
