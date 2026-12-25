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

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use s3drive_capacity::{CapacityError, PoolLimits, PoolMember, PoolTotals};
use s3drive_catalog::federation::{PoolCatalog, PoolMeta};
use s3drive_config::{Config, PoolConfig, RetryConfig};
use s3drive_core::ObjectKey;
use s3drive_federation::{
    CapacitySource, CatalogHandle, FederatedStore, FederatedStoreBuilder, ObjectPathResolver,
};
use s3drive_fs::SharedIndex;
use s3drive_namespace::{EntryId, ManagedConfig};
use s3drive_placement::PlacementEngine;
use s3drive_pool::{MemberHealth, MemberId, MemberLifecycle, MemberSpec, PlacementError, Pool};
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
            "the pool catalog at {} could not be opened: {error}. Nothing was mounted; \
             `s3drive pool status` reads the same file without a mount, and `s3drive pool catalog \
             restore` is how a damaged one comes back from a snapshot",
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

/// One adapter per `[[pool.members]]` table, in the order the document writes
/// them.
///
/// # Errors
///
/// A member the pool crate would not have (it cannot happen for a document that
/// loaded, and is an error rather than a skip), a sealed file that is missing or
/// belongs to another member or endpoint, and a provider configuration the
/// bucket client refuses.
pub(crate) fn members(
    name: &str,
    document: &PoolConfig,
    pool: &Pool,
    config: &Config,
    data_dir: &Path,
) -> Result<Vec<Member>, CliError> {
    let retry = RetryConfig::default().to_policy();
    let mut fleet = Vec::with_capacity(document.members.len());
    for entry in &document.members {
        let id = MemberId::new(&entry.id)
            .map_err(|error| CliError::PoolMount(format!("pool member {:?}: {error}", entry.id)))?;
        let spec = pool
            .member(&id)
            .ok_or_else(|| {
                CliError::PoolMount(format!(
                    "the pool document and the pool model disagree: member {id} is in one and \
                     not the other. Nothing was mounted"
                ))
            })?
            .clone();

        // the same options a single mount gets, filled from the member's row
        let mut builder = super::bucket_client(
            config,
            &spec.bucket,
            &spec.region,
            spec.endpoint.as_str(),
            entry.addressing.is_path_style(),
            provider::capabilities(&entry.capabilities),
            retry.clone(),
        );
        if entry.use_installer_credentials {
            // the keys this member was set up with; a missing file is an error
            // and never a quiet fall back to whatever the SDK chain finds
            let path = member_key_file(data_dir, &entry.id, entry.credentials_file.as_ref())?;
            let keys = s3drive_credentials::read_member_file(&path, &entry.id, &entry.endpoint)
                .map_err(|error| {
                    CliError::PoolMount(format!(
                        "pool member {id} reads its keys from {}, and they could not be used: \
                         {error}. Seal them again with `s3drive pool member add {name} {} ...`, or \
                         set `use_installer_credentials = false` to sign with the SDK's default \
                         chain",
                        path.display(),
                        entry.id
                    ))
                })?;
            builder = builder.with_static_credentials(keys.access_key(), keys.secret_key(), None);
        }
        let store = builder.build().map_err(|error| {
            CliError::PoolMount(format!(
                "pool member {id} ({}) could not be configured: {error}",
                spec.endpoint.as_str()
            ))
        })?;
        fleet.push(Member {
            spec,
            store: Arc::new(store),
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
    limits: PoolLimits,
    /// `capacity_limit` per member: the ledger knows what was used, only the
    /// document knows what was promised.
    limits_by_member: Vec<(MemberId, Option<u64>)>,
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

impl Capacity {
    /// The view for one pool, over an already-open catalog.
    pub fn new(catalog: Arc<Mutex<PoolCatalog>>, pool: &Pool) -> Self {
        let limits_by_member = pool
            .members
            .iter()
            .map(|spec| (spec.id.clone(), spec.capacity_limit))
            .collect();
        Self {
            catalog,
            // `[pool.capacity] reserve` is refused by the document today, so
            // the floor stays 0 and only a member's own floor applies
            limits: PoolLimits::new(pool.capacity.clone()),
            limits_by_member,
            total: AtomicU64::new(0),
            free: AtomicU64::new(0),
            stamped_ms: AtomicU64::new(0),
            refreshing: AtomicBool::new(false),
            last: Mutex::new(Vec::new()),
        }
    }

    /// The limit the document states for a member, if any.
    fn limit_of(&self, id: &MemberId) -> Option<u64> {
        self.limits_by_member
            .iter()
            .find(|(member, _)| member == id)
            .and_then(|(_, limit)| *limit)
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
        self.limits.clone()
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

/// Build the store: one `ObjectStore` over the fleet, with the pool's own
/// capacity view and placement.
///
/// # Errors
///
/// A placement policy the engine refuses (a rule table that does not make
/// sense), and the builder's own refusals: a member with no adapter, an adapter
/// for a member the document dropped, or a catalog that will not take the member
/// set.
pub(crate) fn store(
    pool: Pool,
    catalog: Arc<Mutex<PoolCatalog>>,
    capacity: Arc<Capacity>,
    fleet: Vec<Member>,
    paths: Arc<IndexPaths>,
    now_ms: u64,
) -> Result<FederatedStore, CliError> {
    let placement = PlacementEngine::new(pool.placement.clone())
        .and_then(|engine| engine.with_reserved_prefix(&pool.reserved_prefix))
        .map_err(|error: PlacementError| {
            CliError::PoolMount(format!(
                "the pool's placement rules cannot be used: {error}. Nothing was mounted"
            ))
        })?
        .with_control_member(pool.metadata.control_member.clone())
        .with_epoch(pool.epoch);

    let mut builder = FederatedStoreBuilder::new(
        pool,
        CatalogHandle::from_shared(catalog),
        capacity,
        Arc::new(placement),
    )
    .paths(paths);
    for member in fleet {
        builder = builder.member(member.spec, member.store);
    }
    builder.build(now_ms).map_err(|error| {
        CliError::PoolMount(format!(
            "the pool store could not be built: {error}. Nothing was mounted"
        ))
    })
}

#[cfg(test)]
mod tests;
