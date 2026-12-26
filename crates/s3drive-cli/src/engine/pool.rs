//! A pool, assembled into the two things a mount needs: one `ObjectStore` and
//! the total/free numbers Windows asks for.
//!
//! Three pieces, and each has exactly one reason to exist:
//!
//! * [`members`] turns `[[pool.members]]` plus the sealed key files into one
//!   adapter per member. It is the only place a member's keys are read, and it
//!   never falls back to the SDK chain when the document said the keys are in a
//!   file: signing as somebody else is a data-loss bug, not a convenience.
//! * [`Capacity`] is the pool's four numbers as an `Arc` of atomics with the
//!   catalog's ledger behind them. It implements both sides of the same
//!   question — [`CapacitySource`] for the store's admission and placement, and
//!   [`VolumeCapacity`] for the adapter — over one read, so a write and the
//!   number Explorer shows cannot disagree about how full a member is.
//! * [`IndexPaths`] answers the pool's directory rules: a logical path for a
//!   managed key, from the mount's own index. It answers `None` until the index
//!   is shared, which is honest ("no path known") rather than a guess.
//!
//! Nothing here reads a clock or starts a thread: `now_ms` is an argument and
//! the ledger is read when somebody asks.
//!
//! ## One assembly, two callers
//!
//! A mount and a pool verb open the same store the same way: [`open`] builds the
//! catalog, one adapter per member, the capacity view, the index resolver and the
//! federated store over them, and hands back an [`Assembly`]. There is no second
//! builder for the command line -- a verb that reported different free space than
//! the mount enforces would be a lie with a good exit code.
//!
//! The one thing a caller may replace is where the member adapters come from
//! ([`Adapters`]): production signs with each member's sealed keys, a test hands
//! in a fake fleet. Nothing above that trait can tell the difference.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

use s3drive_capacity::{CapacityError, CapacityPolicy, PoolLimits, PoolMember, PoolTotals};
use s3drive_catalog::federation::control::{ControlArea, MacKey};
use s3drive_catalog::federation::{PoolCatalog, PoolMeta};
use s3drive_config::pool::PoolMember as MemberEntry;
use s3drive_config::{Config, PoolConfig, RetryConfig};
use s3drive_core::ObjectKey;
use s3drive_federation::{
    CapacitySource, CatalogHandle, FederatedStore, FederatedStoreBuilder, ObjectPathResolver,
    PlacementFactory, PoolDocument, PoolReloader,
};
use s3drive_fs::SharedIndex;
use s3drive_namespace::{EntryId, ManagedConfig};
use s3drive_placement::PlacementEngine;
use s3drive_pool::{
    MemberHealth, MemberId, MemberLifecycle, MemberSpec, Placement, PlacementError, Pool,
};
use s3drive_storage::ObjectStore;
use s3drive_winfsp::volume::{POOL_VOLUME_INFO_TIMEOUT_MS, VolumeCapacity};

use crate::error::CliError;
use crate::provider;

/// How old the numbers Explorer sees may be before a query goes back to the
/// ledger.
///
/// The same window the adapter lets Windows cache volume info for: a burst of
/// `GetVolumeInfo` calls inside one refresh answers from memory, and the first
/// one after it costs one local sqlite read. No timer, no thread.
const REFRESH_MS: u64 = POOL_VOLUME_INFO_TIMEOUT_MS as u64;

/// The managed service prefix a pool's file tree lives under.
///
/// Deliberately *not* `.s3drive`: that is the prefix the pool reserves for its
/// own control objects (the lock, the journal records, the control area), and
/// the pool's own rules route every key under it to the pinned control member.
/// Put the file tree there and placement decides nothing -- every object of
/// every pool would land on one member.
pub(crate) const POOL_SERVICE_PREFIX: &str = "s3drive";

/// The namespace a pool mount runs in: managed (the catalog addresses the
/// objects, not the path), under [`POOL_SERVICE_PREFIX`].
pub(crate) fn pool_namespace() -> Result<ManagedConfig, CliError> {
    ManagedConfig::new(POOL_SERVICE_PREFIX).map_err(|error| {
        CliError::PoolMount(format!(
            "the pool's namespace prefix {POOL_SERVICE_PREFIX:?} is not usable: {error}"
        ))
    })
}

/// One member of the pool with the adapter that serves it.
pub(crate) struct Member {
    /// The pool's own description of the member; the store validates it again.
    pub spec: MemberSpec,
    /// The bucket client, already signed with this member's keys.
    pub store: Arc<dyn ObjectStore>,
}

/// The pool catalog on disk: `pools/<name>/catalog.db`.
///
/// A catalog that will not open is a typed exit-4 failure and not something to
/// carry on without: every object of the pool is addressed through it, so a
/// mount without it would be a volume that can neither read nor list.
pub(crate) fn open_catalog(
    path: &Path,
    name: &str,
    now_ms: u64,
) -> Result<Arc<Mutex<PoolCatalog>>, CliError> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let meta = PoolMeta::new(name);
    let catalog = PoolCatalog::open(path, meta, now_ms).map_err(|error| {
        CliError::PoolMount(format!(
            "the pool catalog at {} could not be opened: {error}. `s3drive pool status` reads the \
             same file without a mount, and `s3drive pool catalog restore` is how a damaged one \
             comes back from a snapshot",
            path.display()
        ))
    })?;
    Ok(Arc::new(Mutex::new(catalog)))
}

/// How many journal rows an earlier mount left open.
///
/// Read before a `--readonly` mount: a read-only volume on top of a half-settled
/// journal shows sizes nobody can back up, and settling it is a write this mount
/// is not allowed to make.
///
/// It counts rows rather than reading them, so there is no row to map, and it
/// uses a plain read-only connection (the shape `pool status` uses) instead of
/// the catalog handle: nothing here may create, migrate or write.
pub(crate) fn open_intents(path: &Path) -> Result<usize, CliError> {
    let conn =
        rusqlite::Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(|error| {
                CliError::PoolMount(format!(
                    "the pool catalog at {} could not be read: {error}",
                    path.display()
                ))
            })?;
    conn.busy_timeout(std::time::Duration::from_secs(5))
        .map_err(|error| {
            CliError::PoolMount(format!(
                "the pool catalog at {} could not be read: {error}",
                path.display()
            ))
        })?;
    let open: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM journal WHERE state NOT IN ('committed', 'abandoned')",
            [],
            |row| row.get(0),
        )
        .map_err(|error| {
            CliError::PoolMount(format!(
                "the pool journal at {} could not be read: {error}; nothing was mounted",
                path.display()
            ))
        })?;
    usize::try_from(open).map_err(|error| {
        CliError::PoolMount(format!(
            "the pool journal at {} reports a row count this build cannot hold: {error}",
            path.display()
        ))
    })
}

/// The member's sealed key file: `credentials_file`, or the one the pool CLI
/// wrote under the data directory.
fn member_key_file(
    data_dir: &Path,
    id: &str,
    named: Option<&PathBuf>,
) -> Result<PathBuf, CliError> {
    if let Some(named) = named {
        return Ok(named.clone());
    }
    s3drive_credentials::member_file_path(data_dir, id).map_err(|error| {
        CliError::PoolMount(format!(
            "member {id:?} has no usable key file name: {error}"
        ))
    })
}

/// Where a caller gets its member adapters.
///
/// Production is [`Providers`]: one bucket client per member, signed with the
/// keys the installer sealed. A test hands in a fake fleet, because "this member
/// lost a copy" has to be exercisable without a network. Everything above this
/// trait -- the store, the capacity view, the verbs -- cannot tell which it got.
pub(crate) trait Adapters: Send + Sync {
    /// The store that talks to one member's bucket.
    ///
    /// # Errors
    ///
    /// whatever the adapter could not open: a key file that is missing or
    /// belongs to another member, an endpoint the client refuses.
    fn store(
        &self,
        entry: &MemberEntry,
        config: &Config,
        data_dir: &Path,
    ) -> Result<Arc<dyn ObjectStore>, CliError>;
}

/// The real adapters: one bucket client per member, configured exactly the way a
/// single mount configures its own (`super::bucket_client`).
pub(crate) struct Providers;

impl Adapters for Providers {
    fn store(
        &self,
        entry: &MemberEntry,
        config: &Config,
        data_dir: &Path,
    ) -> Result<Arc<dyn ObjectStore>, CliError> {
        let retry = RetryConfig::default().to_policy();
        // the same options a single mount gets, filled from the member's row
        let mut builder = super::bucket_client(
            config,
            &entry.bucket,
            &entry.region,
            &entry.endpoint,
            entry.addressing.is_path_style(),
            provider::capabilities(&entry.capabilities),
            retry,
        );
        if entry.use_installer_credentials {
            // the keys this member was set up with; a missing file is an error
            // and never a quiet fall back to whatever the SDK chain finds --
            // signing as somebody else is a data-loss bug, not a convenience
            let path = member_key_file(data_dir, &entry.id, entry.credentials_file.as_ref())?;
            let keys = s3drive_credentials::read_member_file(&path, &entry.id, &entry.endpoint)
                .map_err(|error| {
                    CliError::PoolMount(format!(
                        "pool member {:?} reads its keys from {}, and they could not be used: \
                         {error}. Seal them again with `s3drive pool member add --write-config`, \
                         or set `use_installer_credentials = false` to sign with the SDK's default \
                         chain",
                        entry.id,
                        path.display()
                    ))
                })?;
            builder = builder.with_static_credentials(keys.access_key(), keys.secret_key(), None);
        }
        let store = builder.build().map_err(|error| {
            CliError::PoolMount(format!(
                "pool member {:?} ({}) could not be configured: {error}",
                entry.id, entry.endpoint
            ))
        })?;
        Ok(Arc::new(store))
    }
}

/// One adapter per `[[pool.members]]` table, in the order the document writes
/// them.
///
/// # Errors
///
/// A member the pool crate would not have (it cannot happen for a document that
/// loaded, and is an error rather than a skip), and whatever the caller's
/// [`Adapters`] refuses.
pub(crate) fn members(
    document: &PoolConfig,
    pool: &Pool,
    config: &Config,
    data_dir: &Path,
    adapters: &dyn Adapters,
) -> Result<Vec<Member>, CliError> {
    let mut fleet = Vec::with_capacity(document.members.len());
    for entry in &document.members {
        let id = MemberId::new(&entry.id)
            .map_err(|error| CliError::PoolMount(format!("pool member {:?}: {error}", entry.id)))?;
        let spec = pool
            .member(&id)
            .ok_or_else(|| {
                CliError::PoolMount(format!(
                    "the pool document and the pool model disagree: member {id} is in one and \
                     not the other"
                ))
            })?
            .clone();
        fleet.push(Member {
            spec,
            store: adapters.store(entry, config, data_dir)?,
        });
    }
    Ok(fleet)
}

/// The pool's numbers, as Windows and the store both read them.
///
/// One read of the ledger feeds both: [`CapacitySource`] is what the store asks
/// before it admits a write, [`VolumeCapacity`] is what a `GetVolumeInfo` call
/// answers with, and `publish` keeps the two from drifting. The atomics are
/// refreshed by three things and no timer:
///
/// 1. every store call that asks for a view (each put, each part, each
///    admission) stores what it saw;
/// 2. a query that finds them older than [`REFRESH_MS`] reads the ledger once;
/// 3. the mount's own start-up, which reads the ledger for the warning it owes
///    the operator about a pool with no total.
pub(crate) struct Capacity {
    catalog: Arc<Mutex<PoolCatalog>>,
    /// The knobs the document states: pool-wide limits and each member's own
    /// ceiling. Behind a lock because a reload moves them without restarting
    /// anything, and the adapter holds this same object for the volume numbers.
    knobs: RwLock<CapacityKnobs>,
    total: AtomicU64,
    free: AtomicU64,
    stamped_ms: AtomicU64,
    /// One refresh at a time: a second `GetVolumeInfo` arriving while the ledger
    /// is being read serves the numbers already in hand instead of queueing.
    refreshing: AtomicBool,
    /// The last rows the ledger produced. Served when a read fails, because a
    /// stale ledger is still the truth about what this pool promised, and a
    /// failed read is not a licence to admit a write.
    last: Mutex<Vec<PoolMember>>,
}

struct CapacityKnobs {
    limits: PoolLimits,
    /// `capacity_limit` per member: the ledger knows what was used, only the
    /// document knows what was promised.
    limits_by_member: Vec<(MemberId, Option<u64>)>,
}

impl Capacity {
    /// The view for one pool, over an already-open catalog.
    ///
    /// `limits` comes from [`limits_of`] -- the one conversion of the document's
    /// `[pool.capacity]` keys into the arithmetic's shape -- so a report and the
    /// store's admission budget read the same numbers.
    pub fn new(catalog: Arc<Mutex<PoolCatalog>>, pool: &Pool, limits: PoolLimits) -> Self {
        let limits_by_member = pool
            .members
            .iter()
            .map(|spec| (spec.id.clone(), spec.capacity_limit))
            .collect();
        Self {
            catalog,
            knobs: RwLock::new(CapacityKnobs {
                limits,
                limits_by_member,
            }),
            total: AtomicU64::new(0),
            free: AtomicU64::new(0),
            stamped_ms: AtomicU64::new(0),
            refreshing: AtomicBool::new(false),
            last: Mutex::new(Vec::new()),
        }
    }

    /// The limit the document states for a member, if any.
    fn limit_of(&self, id: &MemberId) -> Option<u64> {
        let knobs = self
            .knobs
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        knobs
            .limits_by_member
            .iter()
            .find(|(member, _)| member == id)
            .and_then(|(_, limit)| *limit)
    }

    fn knobs(&self) -> CapacityKnobs {
        let knobs = self
            .knobs
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        CapacityKnobs {
            limits: knobs.limits.clone(),
            limits_by_member: knobs.limits_by_member.clone(),
        }
    }

    /// Take what a reloaded document says: the pool-wide knobs and each member's
    /// own ceiling. The cached numbers are stamped stale so the next volume query
    /// (and any view the store asks for) reads the ledger under the new limits.
    pub fn apply_limits(&self, pool: &Pool, limits: &PoolLimits) {
        let limits_by_member = pool
            .members
            .iter()
            .map(|spec| (spec.id.clone(), spec.capacity_limit))
            .collect();
        let mut knobs = self
            .knobs
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        knobs.limits = limits.clone();
        knobs.limits_by_member = limits_by_member;
        self.stamped_ms.store(0, Ordering::Relaxed);
    }

    /// One read of the ledger, or nothing when it refuses.
    ///
    /// The lock is *tried*, never waited on: `GetVolumeInfo` runs on a WinFsp
    /// dispatcher thread, and a thread parked behind somebody's write
    /// transaction is a thread Windows is waiting on. A busy catalog answers
    /// from the last view instead -- the ledger's numbers with an age, which is
    /// what they always are -- and admission is still decided inside the
    /// ledger's own reservation transaction, so a stale view cannot buy room the
    /// pool does not have.
    fn read(&self) -> Option<Vec<PoolMember>> {
        let Ok(catalog) = self.catalog.try_lock() else {
            tracing::debug!("the pool catalog is busy; capacity answers from the last view");
            return None;
        };
        let rows = match catalog.member_capacities() {
            Ok(rows) => rows,
            Err(error) => {
                tracing::warn!(%error, "the pool ledger could not be read; serving the last view");
                return None;
            }
        };
        let registry = match catalog.members() {
            Ok(rows) => rows,
            Err(error) => {
                tracing::warn!(%error, "the pool member registry could not be read; serving the last view");
                return None;
            }
        };
        let mut members = Vec::with_capacity(rows.len());
        for row in &rows {
            let Some(mut capacity) = row.as_capacity() else {
                tracing::warn!(
                    member = %row.member_id,
                    "the ledger holds a member id this build cannot spell; its bytes are left out \
                     of the capacity view"
                );
                continue;
            };
            capacity.limit = self.limit_of(&capacity.id);
            let registered = registry.iter().find(|member| member.id == row.member_id);
            let health = registered
                .map(|member| health_of(&member.health))
                .unwrap_or(MemberHealth::Offline);
            let lifecycle = registered
                .map(|member| lifecycle_of(&member.lifecycle))
                .unwrap_or(MemberLifecycle::Attached);
            members.push(PoolMember::new(capacity, health, lifecycle));
        }
        if let Ok(mut last) = self.last.lock() {
            *last = members.clone();
        }
        Some(members)
    }

    /// Remember what the ledger said, so a `GetVolumeInfo` inside the window
    /// answers from memory.
    fn publish(&self, totals: &PoolTotals, now_ms: u64) {
        // a pool that states no total shows 0 free rather than a guess: the
        // admission budget is the number, and it is 0 when nothing is promised
        self.total
            .store(totals.total.unwrap_or(0), Ordering::Relaxed);
        self.free.store(totals.free, Ordering::Relaxed);
        self.stamped_ms.store(now_ms, Ordering::Relaxed);
    }

    /// Read the ledger, but at most once at a time and only when the numbers in
    /// hand are old.
    fn refresh_if_stale(&self) {
        let now = crate::pool::now_ms();
        if now.saturating_sub(self.stamped_ms.load(Ordering::Relaxed)) < REFRESH_MS {
            return;
        }
        if self.refreshing.swap(true, Ordering::AcqRel) {
            // somebody else is already reading the ledger; serve what we have
            return;
        }
        let outcome = self.view(now);
        self.refreshing.store(false, Ordering::Release);
        if let Err(error) = outcome {
            tracing::warn!(%error, "the pool capacity view could not be refreshed");
        }
    }
}

impl CapacitySource for Capacity {
    fn limits(&self) -> PoolLimits {
        self.knobs().limits
    }

    fn reconfigure(&self, pool: &Pool, limits: &PoolLimits) {
        self.apply_limits(pool, limits);
    }

    fn members(&self, _now_ms: u64) -> Result<Vec<PoolMember>, CapacityError> {
        if let Some(members) = self.read() {
            return Ok(members);
        }
        // the last view, or none at all: an empty member set states no total, so
        // the pool admits nothing rather than something invented
        Ok(self
            .last
            .lock()
            .map(|last| last.clone())
            .unwrap_or_else(|_| Vec::new()))
    }

    /// The default view, plus the one thing the store's own arithmetic cannot do
    /// for the volume: keep the numbers Windows shows current.
    fn view(&self, now_ms: u64) -> Result<s3drive_federation::CapacityView, CapacityError> {
        let limits = self.limits();
        let members = self.members(now_ms)?;
        let totals = s3drive_capacity::pool_totals(&limits, &members, now_ms)?;
        self.publish(&totals, now_ms);
        Ok(s3drive_federation::CapacityView { totals, members })
    }
}

impl VolumeCapacity for Capacity {
    fn total(&self) -> u64 {
        self.refresh_if_stale();
        self.total.load(Ordering::Relaxed)
    }

    fn free(&self) -> u64 {
        self.refresh_if_stale();
        self.free.load(Ordering::Relaxed)
    }
}

/// The member's health as the catalog spells it.
///
/// The same two spellings `pool status` maps (`pool::catalog`): the catalog
/// stores plain words so a new state needs no schema migration, and a word this
/// build does not know is not a state to guess at -- a member nobody can place
/// is treated as offline, which refuses writes instead of inventing room.
fn health_of(raw: &str) -> MemberHealth {
    match raw {
        "degraded" => MemberHealth::Degraded,
        "read_only" | "readonly" => MemberHealth::ReadOnly,
        "full" => MemberHealth::Full,
        "healthy" => MemberHealth::Healthy,
        other => {
            tracing::warn!(
                health = other,
                "unknown member health; treating it as offline"
            );
            MemberHealth::Offline
        }
    }
}

fn lifecycle_of(raw: &str) -> MemberLifecycle {
    match raw {
        "draining" => MemberLifecycle::Draining,
        "migrating" => MemberLifecycle::Migrating,
        "verifying" => MemberLifecycle::Verifying,
        "detached" => MemberLifecycle::Detached,
        _ => MemberLifecycle::Attached,
    }
}

/// Where the pool learns an object's logical path: the mount's own index.
///
/// The store is built before the index is shared (the recovery pass owns the raw
/// handle until the journal is settled), so this carries a slot that is filled
/// once, right after `shared_index`. Before that the answer is `None` -- the
/// trait's own "no path known, so no rule matches" -- and no store call can
/// happen before the volume exists.
pub(crate) struct IndexPaths {
    data_prefix: String,
    index: OnceLock<SharedIndex>,
}

impl IndexPaths {
    /// The resolver for a managed namespace.
    pub fn new(managed: &ManagedConfig) -> Self {
        Self {
            data_prefix: managed.data_prefix(),
            index: OnceLock::new(),
        }
    }

    /// Give it the index. Called once, after the journal is settled.
    pub fn attach(&self, index: SharedIndex) {
        let _ = self.index.set(index);
    }
}

impl ObjectPathResolver for IndexPaths {
    fn path_of(&self, key: &ObjectKey) -> Option<String> {
        // only data objects have a path: a directory-index record or a control
        // key matches no directory rule, and pretending otherwise would put
        // policy decisions on keys that are not files
        let id = key.as_str().strip_prefix(self.data_prefix.as_str())?;
        let id: EntryId = id.parse().ok()?;
        let index = self.index.get()?;
        // `try_lock`, never `lock`: this runs on a store call, which on a live
        // mount is a dispatcher thread. A busy index answers "no path known" --
        // the one honest answer that does not park a thread that Windows is
        // waiting on.
        let guard = index.try_lock().ok()?;
        let path = guard.path_of(id).ok()?;
        let posix = path.to_posix();
        (!posix.is_empty()).then_some(posix)
    }
}

/// Everything one pool store is made of.
///
/// Built once by [`open`], for a mount and for a verb alike. The pieces a mount
/// puts a volume on ([`store`](Self::store), [`capacity`](Self::capacity),
/// [`paths`](Self::paths)) and the pieces a verb drives the members with
/// ([`catalog`](Self::catalog), [`members`](Self::members)) come out of the same
/// assembly, so a CLI that moves bytes and a volume Explorer writes to cannot
/// disagree about the catalog, the fleet or the numbers.
pub(crate) struct Assembly {
    catalog_path: PathBuf,
    catalog: Arc<Mutex<PoolCatalog>>,
    pool: Pool,
    members: Vec<Member>,
    capacity: Arc<Capacity>,
    paths: Arc<IndexPaths>,
    store: Arc<FederatedStore>,
    limits: PoolLimits,
}

impl Assembly {
    /// The pool's own model of the document.
    pub(crate) fn pool(&self) -> &Pool {
        &self.pool
    }

    /// The catalog file the store reads and writes.
    pub(crate) fn catalog_path(&self) -> &Path {
        &self.catalog_path
    }

    /// The one catalog connection this pool has while the caller is open.
    pub(crate) fn catalog(&self) -> &Arc<Mutex<PoolCatalog>> {
        &self.catalog
    }

    /// The adapters the store was built from, one per member.
    pub(crate) fn members(&self) -> &[Member] {
        &self.members
    }

    /// The live total/free view: the same numbers a mount shows Windows.
    pub(crate) fn capacity(&self) -> &Arc<Capacity> {
        &self.capacity
    }

    /// The capacity limits the document states, in the arithmetic's shape.
    pub(crate) fn limits(&self) -> &PoolLimits {
        &self.limits
    }

    /// The directory rules' source of truth: the mount's own index.
    pub(crate) fn paths(&self) -> &Arc<IndexPaths> {
        &self.paths
    }

    /// The federated store over the fleet.
    pub(crate) fn store(&self) -> &Arc<FederatedStore> {
        &self.store
    }
}

/// Why a pool store could not be assembled.
///
/// Two kinds, because the two callers answer them with different exit codes: the
/// document's fault is a `pool` verb's 20 and a mount's 4, while "it cannot be
/// built on this machine" is a verb's 3. Both carry the sentence the operator
/// reads, and neither invents one.
#[derive(Debug)]
pub(crate) enum AssemblyError {
    /// `[pool]` does not resolve into a pool model; the text names the key.
    Document(String),
    /// The store cannot be opened here: catalog, keys, placement or builder.
    Unavailable(String),
}

impl std::fmt::Display for AssemblyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Document(text) | Self::Unavailable(text) => f.write_str(text),
        }
    }
}

impl std::error::Error for AssemblyError {}

/// The pool model, one adapter per member, and the chain key the control area
/// needs — everything a pool is made of before its catalog file exists.
///
/// [`open`] builds it and then opens the catalog; a restore from the bucket builds
/// it first so the control member's adapter can read the snapshot and records
/// before the restored file exists, and hands the same fleet to [`assemble`]
/// afterwards. One construction, two callers: a second builder would be a second
/// way to read a member's keys.
pub(crate) struct Fleet {
    /// The pool's own model of the document.
    pub(crate) pool: Pool,
    /// One adapter per member, in document order.
    pub(crate) members: Vec<Member>,
    /// The chain key derived from the control member's sealed secret, when it has
    /// one. `None` is the SDK-chain case the writer also keeps no records for.
    pub(crate) chain_key: Option<MacKey>,
}

/// Build the fleet a pool's document describes: the pool model, one adapter per
/// member and the control chain key.
///
/// # Errors
///
/// [`AssemblyError::Document`] when the document does not resolve into a pool,
/// [`AssemblyError::Unavailable`] for a member adapter that will not configure or
/// a control key file that will not open.
pub(crate) fn fleet(
    document: &PoolConfig,
    config: &Config,
    layout: &crate::engine::Layout,
    adapters: &dyn Adapters,
) -> Result<Fleet, AssemblyError> {
    let pool = document
        .to_pool()
        .map_err(|error| AssemblyError::Document(error.to_string()))?;
    let members = members(document, &pool, config, layout.root(), adapters)
        .map_err(|error| AssemblyError::Unavailable(error.to_string()))?;
    let chain_key = control_chain_key(document, &pool, layout.root())
        .map_err(|error| AssemblyError::Unavailable(error.to_string()))?;
    Ok(Fleet {
        pool,
        members,
        chain_key,
    })
}

/// Assemble the store over the catalog at `catalog_path`, from a fleet the caller
/// already built.
///
/// # Errors
///
/// [`AssemblyError::Unavailable`] for a catalog that will not open, a placement
/// policy the engine will not take, a store the builder refuses, or a namespace
/// prefix this build refuses.
pub(crate) fn assemble(
    name: &str,
    document: &PoolConfig,
    catalog_path: PathBuf,
    fleet: Fleet,
    now_ms: u64,
) -> Result<Assembly, AssemblyError> {
    let managed =
        pool_namespace().map_err(|error| AssemblyError::Unavailable(error.to_string()))?;
    let catalog = open_catalog(&catalog_path, name, now_ms)
        .map_err(|error| AssemblyError::Unavailable(error.to_string()))?;
    let capacity = Arc::new(Capacity::new(
        Arc::clone(&catalog),
        &fleet.pool,
        limits_of(document),
    ));
    let paths = Arc::new(IndexPaths::new(&managed));
    let store = build(
        fleet.pool.clone(),
        Arc::clone(&catalog),
        Arc::clone(&capacity),
        &fleet.members,
        Arc::clone(&paths),
        fleet.chain_key,
        now_ms,
    )
    .map_err(|error| AssemblyError::Unavailable(error.to_string()))?;

    Ok(Assembly {
        catalog_path,
        catalog,
        limits: CapacitySource::limits(capacity.as_ref()),
        pool: fleet.pool,
        members: fleet.members,
        capacity,
        paths,
        store: Arc::new(store),
    })
}

/// Assemble a pool's store: the catalog, one adapter per member, the capacity
/// view, the index resolver and the federated store over them.
///
/// This is the only door. A mount calls it and puts a volume on the result; a
/// `pool` verb calls it and drives the members through the same store and the
/// same catalog. Anything the two need differently (a read-only mount's refusal
/// to settle, a verb's report connection) is decided by the caller, not by a
/// second assembly.
///
/// # Errors
///
/// [`AssemblyError::Document`] when the document does not resolve into a pool,
/// [`AssemblyError::Unavailable`] for everything the machine refuses: a catalog
/// that will not open, a member whose keys will not decrypt, a placement policy
/// the engine will not take, a store the builder refuses.
pub(crate) fn open(
    name: &str,
    document: &PoolConfig,
    config: &Config,
    layout: &crate::engine::Layout,
    now_ms: u64,
    adapters: &dyn Adapters,
) -> Result<Assembly, AssemblyError> {
    let fleet = fleet(document, config, layout, adapters)?;
    assemble(name, document, layout.pool_catalog(name), fleet, now_ms)
}

/// Build the store: one `ObjectStore` over the fleet, with the pool's own
/// capacity view and placement.
///
/// # Errors
///
/// A placement policy the engine refuses (a rule table that does not make
/// sense), and the builder's own refusals: a member with no adapter, an adapter
/// for a member the document dropped, or a catalog that will not take the member
/// set.
fn build(
    mut pool: Pool,
    catalog: Arc<Mutex<PoolCatalog>>,
    capacity: Arc<Capacity>,
    fleet: &[Member],
    paths: Arc<IndexPaths>,
    chain_key: Option<MacKey>,
    now_ms: u64,
) -> Result<FederatedStore, CliError> {
    // the placement epoch is the catalog's membership counter, not a number the
    // document carries: the document has none, the catalog has one that outlives
    // the mount. Every decision recorded under it can be checked against it.
    let epoch = {
        let guard = catalog
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .pool_state()
            .map(|state| state.membership_epoch)
            .unwrap_or(pool.epoch)
    };
    pool.epoch = epoch;
    let placement: Arc<dyn Placement> = Arc::new(placement_of(&pool).map_err(|error| {
        CliError::PoolMount(format!(
            "the pool's placement rules cannot be used: {error}"
        ))
    })?);

    let mut builder = FederatedStoreBuilder::new(
        pool.clone(),
        CatalogHandle::from_shared(catalog.clone()),
        capacity,
        placement,
    )
    .placement_factory(Arc::new(PoolPlacement))
    .paths(paths);
    if let Some(key) = chain_key {
        builder = builder.control(Arc::new(control_area(&pool, &catalog, fleet, key)?));
    }
    for member in fleet {
        builder = builder.member(member.spec.clone(), Arc::clone(&member.store));
    }
    builder
        .build(now_ms)
        .map_err(|error| CliError::PoolMount(format!("the pool store could not be built: {error}")))
}

/// The placement engine for one pool description: the policy, the reserved
/// prefix, the pinned control member and the epoch, in one place.
fn placement_of(pool: &Pool) -> Result<PlacementEngine, PlacementError> {
    Ok(PlacementEngine::new(pool.placement.clone())?
        .with_reserved_prefix(&pool.reserved_prefix)?
        .with_control_member(pool.metadata.control_member.clone())
        .with_epoch(pool.epoch))
}

/// The chooser a reload rebuilds for the new document: the same engine a fresh
/// store is built with.
struct PoolPlacement;

impl PlacementFactory for PoolPlacement {
    fn build(&self, pool: &Pool) -> Result<Arc<dyn Placement>, String> {
        placement_of(pool)
            .map(|engine| Arc::new(engine) as Arc<dyn Placement>)
            .map_err(|error| format!("the pool's placement rules cannot be used: {error}"))
    }
}

/// The reloader a running mount attaches to its store.
///
/// It reads the configuration document off disk when the store's window opens,
/// and only when the text differs from the last look: parsing and building a
/// fleet of clients costs, and a mount should pay that only when somebody edited
/// the file. The fleet comes through the same [`fleet`] a mount opens with — a
/// member whose keys are missing fails here, naming the member, and the store
/// keeps what it has.
pub(crate) struct DocumentReloader {
    config_path: PathBuf,
    pool_name: String,
    layout: crate::engine::Layout,
    adapters: Arc<dyn Adapters>,
    last_text: Mutex<Option<String>>,
}

impl DocumentReloader {
    /// A reloader for one pool in one document.
    pub(crate) fn new(
        config_path: PathBuf,
        pool_name: &str,
        layout: crate::engine::Layout,
        adapters: Arc<dyn Adapters>,
    ) -> Self {
        // the text the mount was opened from: the first window compares against it
        let last_text = std::fs::read_to_string(&config_path).ok();
        Self {
            config_path,
            pool_name: pool_name.to_owned(),
            layout,
            adapters,
            last_text: Mutex::new(last_text),
        }
    }
}

impl PoolReloader for DocumentReloader {
    fn reload(&self) -> Result<Option<PoolDocument>, String> {
        let raw = std::fs::read_to_string(&self.config_path).map_err(|error| {
            format!(
                "the configuration at {} could not be read: {error}",
                self.config_path.display()
            )
        })?;
        {
            let last = self
                .last_text
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if last.as_deref() == Some(raw.as_str()) {
                return Ok(None);
            }
        }
        let config = Config::from_toml_str(&raw).map_err(|error| {
            format!(
                "the document at {} is not a valid configuration: {error}",
                self.config_path.display()
            )
        })?;
        let Some(pool_document) = config.pool.as_ref() else {
            return Err(format!(
                "the document at {} no longer has a [pool] table; this mount serves pool {:?} \
                 and needs a remount",
                self.config_path.display(),
                self.pool_name
            ));
        };
        if pool_document.name != self.pool_name {
            return Err(format!(
                "the document now describes pool {:?}, and this mount serves {:?}; a rename \
                 needs a remount",
                pool_document.name, self.pool_name
            ));
        }
        let fleet = fleet(pool_document, &config, &self.layout, self.adapters.as_ref())
            .map_err(|error| error.to_string())?;
        let limits = limits_of(pool_document);
        let members = fleet
            .members
            .into_iter()
            .map(|member| (member.spec, member.store))
            .collect();
        // only a document that turned into a fleet counts as "seen": a broken one
        // is tried again on the next window (a missing key file may appear)
        *self
            .last_text
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(raw);
        Ok(Some(PoolDocument {
            pool: fleet.pool,
            members,
            limits,
        }))
    }

    fn announce(&self, note: &str) {
        use std::io::Write as _;
        print!("{note}");
        let _ = std::io::stdout().flush();
    }
}

/// The off-machine control area: one pinned member, the pool's reserved prefix and the
/// catalog's epoch.
///
/// The store behind it is the *member's own adapter*, not the federated store: the
/// federation's `list_page` answers from the catalog, and the control records are not
/// catalog objects, so listing them has to go straight to the one member that holds
/// them.
fn control_area(
    pool: &Pool,
    catalog: &Arc<Mutex<PoolCatalog>>,
    fleet: &[Member],
    key: MacKey,
) -> Result<ControlArea, CliError> {
    let control = fleet
        .iter()
        .find(|member| member.spec.id == pool.metadata.control_member)
        .ok_or_else(|| {
            CliError::PoolMount(format!(
                "the pool pins member {:?} as the control member and the fleet has no adapter for \
                 it",
                pool.metadata.control_member
            ))
        })?;
    let epoch = {
        let guard = catalog
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.epoch().to_owned()
    };
    ControlArea::new(
        Arc::clone(&control.store),
        // `ControlArea` writes `<prefix>/journal/<seq>.json`, so the prefix is the
        // reserved one without its trailing slash
        pool.reserved_prefix.trim_end_matches('/'),
        epoch,
        key,
    )
    .map_err(|error| {
        CliError::PoolMount(format!(
            "the pool's control area cannot be built from prefix {:?}: {error}",
            pool.reserved_prefix
        ))
    })
}

/// The chain key for the control records, derived from the control member's sealed
/// secret.
///
/// `None` is a real answer: a member that signs with the SDK's own chain has no key
/// file, so there is nothing only the operator holds to key the records with, and the
/// store then writes no control records (the mount says so). A key file that exists and
/// will not open is an error — the member's adapter would have failed on it already, and
/// carrying on unsigned would hide that.
fn control_chain_key(
    document: &PoolConfig,
    pool: &Pool,
    data_dir: &Path,
) -> Result<Option<MacKey>, CliError> {
    let id = pool.metadata.control_member.as_str();
    let Some(entry) = document.members.iter().find(|entry| entry.id == id) else {
        return Ok(None);
    };
    if !entry.use_installer_credentials {
        return Ok(None);
    }
    let path = member_key_file(data_dir, &entry.id, entry.credentials_file.as_ref())?;
    let keys = s3drive_credentials::read_member_file(&path, &entry.id, &entry.endpoint).map_err(
        |error| {
            CliError::PoolMount(format!(
                "the control member {id:?} reads its keys from {}, and the chain key for the \
                 off-machine records cannot be derived without them: {error}",
                path.display()
            ))
        },
    )?;
    Ok(Some(MacKey::derive(keys.secret_key().as_bytes())))
}

/// The limits a pool document states, in the shape the arithmetic takes.
///
/// One conversion for everybody who has the document in hand: the report verbs,
/// the mount's assembly and (through [`Capacity`]) the store's admission budget. The
/// pool-wide reserve is the document's `[pool.capacity] reserve`; a member's own
/// `reserve_floor` still applies on top through the catalog, and the arithmetic takes
/// the larger of the two.
pub(crate) fn limits_of(document: &PoolConfig) -> PoolLimits {
    PoolLimits::new(CapacityPolicy {
        mode: document.capacity.mode,
        limit: document
            .capacity
            .limit
            .map(s3drive_config::ByteSize::as_bytes),
        allow_overcommit: document.capacity.allow_overcommit,
    })
    .with_reserve(document.capacity.reserve_bytes())
}

#[cfg(test)]
mod tests;
