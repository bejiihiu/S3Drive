//! One object store over a pool of S3 buckets.
//!
//! A pool is several independent buckets seen as one volume. Everything above the
//! storage seam — the filesystem engine, its staging area, its journal, the cache —
//! keeps working untouched: it hands a key to an `ObjectStore` and gets bytes,
//! metadata or a typed error back. This crate is that `ObjectStore`. It answers the
//! three questions the seam cannot:
//!
//! 1. **Where do the bytes of this key live?** The pool catalog is the router: a
//!    key resolves to one primary copy and any number of replicas, each with a
//!    physical key and the member's own etag. A key the catalog does not know is
//!    `NotFound` without a single member being asked ([`router`]).
//! 2. **What revision is this object at?** Not the provider's etag: that changes
//!    when a copy moves between members, and the layer above would read a rebalance
//!    as somebody else editing the file. The pool renders its own revision,
//!    `"p<version>"`, from `objects.version` and translates the conditions the
//!    layer above sends back into conditions a member can honour ([`revision`]).
//! 3. **What may this store promise?** `capabilities()` is one answer for the whole
//!    store, so it may only claim what the router guarantees: a conditional write
//!    is promised when placement will *route* it to a member that honours it, not
//!    when some member somewhere happens to ([`caps`]).
//!
//! Reads then walk the copies in the order [`s3drive_replication::read_order`]
//! gives ([`read`]), and a pooled volume is a *managed* volume whose store happens
//! to be federated: the local namespace index, the fs journal, staging, the
//! conflict area and the namespace mirror all keep their behaviour.
//!
//! ## The catalog is blocking, and the rule for that
//!
//! `PoolCatalog` wraps one `rusqlite::Connection`: every call blocks on a file, and
//! a `Connection` is `Send` but not `Sync`. So it lives behind an `Arc<Mutex<..>>`
//! in [`CatalogHandle`], and **no catalog call ever runs on a runtime worker
//! thread** — every read and every write goes through
//! `tokio::task::spawn_blocking`. The complementary half of the rule: the lock is
//! taken and released inside the blocking closure, so it is never held across an
//! `.await`. Rows are cloned out of it; nothing borrowed from the connection leaves
//! the closure.
//!
//! Why that is the right trade here and not a smell: the engine calls this store from
//! WinFsp dispatcher threads, and a dispatcher thread parks for the whole duration of
//! the call it is serving. A blocking read of one connection therefore costs that
//! thread's request and nothing else — while a lock held across an `.await` would
//! stall every other request on the same runtime worker, which is the failure this
//! rule exists to prevent. There are three ways in, and no fourth: [`CatalogHandle::read`]
//! (`&Connection`), [`CatalogHandle::write`] (one `&mut Transaction`, one commit), and
//! [`CatalogHandle::with_pool`] (`&mut PoolCatalog`, for the ledger's own `IMMEDIATE`
//! transaction).
//!
//! ## What is not here
//!
//! No placement decision, no rebalancing, no repair, no analytics: this crate
//! executes what the placement engine decides and records what the catalog holds. (The
//! engine arrives as an `Arc<dyn Placement>` so the store never depends on the crate
//! that implements it.) No clock either: the store takes `now_ms` where it needs one, so
//! a test can decide what time it is.

#![warn(missing_docs)]

mod candidates;
pub mod caps;
mod commit;
mod evidence;
mod health;
pub mod import;
pub mod listing;
pub mod multipart;
pub mod read;
pub mod recovery;
mod reload;
pub mod revision;
pub mod router;
pub mod write;

pub use reload::{
    PlacementFactory, PoolDocument, PoolReloader, RELOAD_EVERY_MS, ReloadError, ReloadReport,
};

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};
use std::time::Instant;

use rusqlite::Transaction;
use s3drive_capacity::{CapacityError, PoolLimits, PoolMember, PoolTotals, pool_totals};
use s3drive_catalog::federation::control::{ControlArea, ControlRecord};
use s3drive_catalog::federation::{
    FederationError, MemberRow, MemberWork, PoolCatalog, ReloadSync, Result as CatalogResult,
    SyncReport, counters, journal, objects::ObjectError, snapshot,
};
use s3drive_core::{ObjectKey, ObjectMetadata};
use s3drive_pool::{
    HealthOutcome, HealthTracker, LifecycleError, MemberHealth, MemberId, MemberLifecycle,
    MemberRuntime, MemberSet, MemberSpec, Placement, Pool,
};
use s3drive_replication::MemberHealthMap;
use s3drive_storage::{
    AbortMultipartRequest, BoxFuture, Capabilities, CompleteMultipartOutcome,
    CompleteMultipartRequest, CopyOutcome, CopyRequest, CreateMultipartOutcome,
    CreateMultipartRequest, DeleteRequest, GetRangeOutcome, GetRangeRequest, HeadRequest,
    ListPageOutcome, ListPartsOutcome, ListPartsRequest, ListRequest, ListUploadsOutcome,
    ListUploadsRequest, ObjectStore, PutOutcome, PutRequest, StorageError, UploadPartOutcome,
    UploadPartRequest, ensure_not_cancelled,
};
use thiserror::Error;
use tokio_util::sync::CancellationToken;

/// What the federation layer itself can fail with, as opposed to a member or the
/// caller.
///
/// A member's failures arrive as [`s3drive_storage::StorageError`] and stay there.
/// These are the troubles of the pool's own bookkeeping: the catalog refused a
/// change, its blocking task died, or the pool describes a member it has no store
/// for. None of them is the caller's fault and none is worth retrying in place.
#[derive(Debug, Error)]
pub enum StoreError {
    /// The catalog refused the question or the change.
    #[error("the pool catalog failed: {0}")]
    Catalog(#[from] FederationError),
    /// A commit was refused by the catalog's own conditions.
    #[error("the pool catalog refused the change: {0}")]
    Object(#[from] ObjectError),
    /// The blocking catalog task did not finish — a panic inside sqlite work.
    #[error("the pool catalog task failed: {0}")]
    CatalogTask(String),
    /// The pool describes a member this store was built without a store for.
    #[error("the pool has no store for member {member}")]
    MissingStore {
        /// The member the pool names.
        member: String,
    },
    /// A store was handed for a member the pool does not describe.
    #[error("member {member} is not part of this pool")]
    UnknownMember {
        /// The member the caller named.
        member: String,
    },
}

/// A sqlite failure is the catalog's failure, not a third kind: the door
/// [`PoolCatalog::write`] opens has to map its own commit errors the same way a
/// query does, or a lock timeout would have nowhere to land.
impl From<rusqlite::Error> for StoreError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Catalog(FederationError::from(error))
    }
}

/// Where the pool learns an object's logical path.
///
/// Directory rules (`[pool.placement.rules]`, replication rules) match on the
/// logical path, which is a fact about the mount's namespace and not about the
/// bytes. The store deliberately does not depend on the namespace crate, so the
/// composition root implements this over the mount's index and hands it in.
///
/// A `None` answer is honest and expected: a key with no path simply matches no
/// path rule, which is recorded in the placement decision rather than guessed at.
pub trait ObjectPathResolver: Send + Sync {
    /// The logical path `key` is mounted at, when the index knows one.
    fn path_of(&self, key: &ObjectKey) -> Option<String>;
}

/// The pool's numbers and the member rows that produced them.
///
/// One object because the two are only honest together: the totals without the
/// per-member rows cannot explain themselves, and the write path needs both (a
/// placement candidate carries one member's free bytes; the admission decision
/// carries the pool's).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapacityView {
    /// Total, used, reserved, free — the arithmetic of the whole pool.
    pub totals: PoolTotals,
    /// One row per member of the pool, with the health the caller observed.
    pub members: Vec<PoolMember>,
}

impl CapacityView {
    /// The row for one member, when the view holds it.
    #[must_use]
    pub fn member(&self, id: &MemberId) -> Option<&PoolMember> {
        self.members.iter().find(|member| &member.capacity.id == id)
    }

    /// The members a new object may land on, in the view's order.
    ///
    /// Both axes have to agree (health *and* lifecycle), which is what makes a
    /// draining member stop taking writes without disappearing from reads.
    pub fn write_eligible(&self) -> impl Iterator<Item = &MemberId> {
        self.members
            .iter()
            .filter(|member| member.write_eligible())
            .map(|member| &member.capacity.id)
    }
}

/// Where the store's capacity numbers come from.
///
/// A trait rather than a struct because the numbers live in the catalog's ledger
/// in production and in a test's own arithmetic in a test — and because computing
/// them needs `now_ms`, which this crate refuses to read from a clock.
pub trait CapacitySource: Send + Sync {
    /// The pool's mode and knobs.
    fn limits(&self) -> PoolLimits;

    /// Apply what a reloaded document now says about capacity: the pool-wide
    /// knobs (the reserve included) and each member's own ceiling, which is part
    /// of its spec in `pool`. Called once per applied reload, before the new
    /// state is published. The default does nothing: a source that computes its
    /// limits on its own has nothing to update.
    fn reconfigure(&self, _pool: &Pool, _limits: &PoolLimits) {}

    /// One row per member, with the health the caller observed.
    ///
    /// # Errors
    ///
    /// whatever the source's own ledger refuses with.
    fn members(&self, now_ms: u64) -> Result<Vec<PoolMember>, CapacityError>;

    /// The pool's numbers over those rows.
    ///
    /// The default is the arithmetic itself: a source that only holds rows gets the
    /// one implementation of the sum, not a second opinion.
    ///
    /// # Errors
    ///
    /// as [`CapacitySource::members`], plus the mode refusals
    /// [`s3drive_capacity::pool_totals`] makes (a provider-mode pool with a member
    /// that states no total, a virtual claim above what the members declare).
    fn view(&self, now_ms: u64) -> Result<CapacityView, CapacityError> {
        let limits = self.limits();
        let members = self.members(now_ms)?;
        let totals = pool_totals(&limits, &members, now_ms)?;
        Ok(CapacityView { totals, members })
    }
}

/// The pool catalog, kept off the async runtime.
///
/// See the crate docs for the threading rule. Cloning the handle is cheap and is
/// how a call site hands the catalog to a blocking task; the connection behind it
/// is still one, and still one lock.
pub struct CatalogHandle {
    inner: Arc<Mutex<PoolCatalog>>,
}

impl CatalogHandle {
    /// Own the catalog.
    #[must_use]
    pub fn new(catalog: PoolCatalog) -> Self {
        Self {
            inner: Arc::new(Mutex::new(catalog)),
        }
    }

    /// Share a catalog somebody else also holds (the recovery pass and the CLI open
    /// their own; a mount shares this one).
    #[must_use]
    pub fn from_shared(catalog: Arc<Mutex<PoolCatalog>>) -> Self {
        Self { inner: catalog }
    }

    /// Run one read against the catalog, on the blocking pool.
    ///
    /// # Errors
    ///
    /// [`StoreError::Catalog`] for the catalog's own refusal,
    /// [`StoreError::CatalogTask`] when the blocking task died.
    pub async fn read<T, F>(&self, f: F) -> Result<T, StoreError>
    where
        F: FnOnce(&PoolCatalog) -> CatalogResult<T> + Send + 'static,
        T: Send + 'static,
    {
        let inner = Arc::clone(&self.inner);
        let joined = tokio::task::spawn_blocking(move || {
            let catalog = lock(&inner);
            f(&catalog)
        })
        .await;
        match joined {
            Ok(answer) => answer.map_err(StoreError::Catalog),
            Err(error) => Err(StoreError::CatalogTask(error.to_string())),
        }
    }

    /// Run one write transaction, on the blocking pool, committed when `f` answers
    /// `Ok`.
    ///
    /// One call is one transaction — the catalog's whole write protocol — so a
    /// failure anywhere inside leaves the bookkeeping exactly as it was.
    ///
    /// This is the deferred door, and it is for bookkeeping that reads nothing it then
    /// checks: a row insert, a watermark, a state transition. A commit that validates a
    /// revision before it writes belongs on [`Self::write_immediate`]. The one exception is
    /// the recovery pass, which is single-writer by construction — see
    /// `crate::recovery::settle`.
    ///
    /// Handing out `rusqlite::Transaction` is deliberate, not a leak: the catalog and every
    /// writer of it are already on rusqlite, so a façade type here would cost a wrapper and
    /// buy no boundary.
    ///
    /// # Errors
    ///
    /// whatever `f` answers, or [`StoreError::CatalogTask`] when the blocking task
    /// died.
    pub async fn write<T, F>(&self, f: F) -> Result<T, StoreError>
    where
        F: FnOnce(&mut Transaction<'_>) -> Result<T, StoreError> + Send + 'static,
        T: Send + 'static,
    {
        let inner = Arc::clone(&self.inner);
        let joined = tokio::task::spawn_blocking(move || {
            let mut catalog = lock(&inner);
            catalog.write(f)
        })
        .await;
        match joined {
            Ok(answer) => answer,
            Err(error) => Err(StoreError::CatalogTask(error.to_string())),
        }
    }

    /// Run one write transaction under `BEGIN IMMEDIATE`, on the blocking pool.
    ///
    /// Same as [`Self::write`] with the lock taken when the transaction opens
    /// instead of at its first write. A commit that *validates a revision* and then
    /// writes needs this one: with a deferred transaction the version it read came
    /// from a snapshot another writer may already have moved past, so the write is
    /// refused by sqlite with a lock answer instead of by the condition with a
    /// `PreconditionFailed`. Read-only work stays on [`Self::write`].
    ///
    /// # Errors
    ///
    /// whatever `f` answers, or [`StoreError::CatalogTask`] when the blocking task
    /// died.
    pub async fn write_immediate<T, F>(&self, f: F) -> Result<T, StoreError>
    where
        F: FnOnce(&mut Transaction<'_>) -> Result<T, StoreError> + Send + 'static,
        T: Send + 'static,
    {
        let inner = Arc::clone(&self.inner);
        let joined = tokio::task::spawn_blocking(move || {
            let mut catalog = lock(&inner);
            catalog.write_immediate(f)
        })
        .await;
        match joined {
            Ok(answer) => answer,
            Err(error) => Err(StoreError::CatalogTask(error.to_string())),
        }
    }

    /// Run one call that needs the catalog *mutably*, on the blocking pool.    ///
    /// A `&Connection` (what [`Self::read`] hands out) is not enough for everything:
    /// the ledger's `reserve` and `release` open their own `IMMEDIATE` transaction
    /// and take `&mut PoolCatalog`, so a reservation cannot share a unit of work with
    /// a `&mut Transaction` door. This is that third door, and it is *one* method for
    /// the whole crate — a per-module answer to "we need the connection mutably" is
    /// how the same rule ends up written three times. The threading rule is the same
    /// one from the crate docs: the lock is taken and released inside the blocking
    /// closure, so it never travels across an `.await`.
    ///
    /// `f`'s own answer comes back unchanged, so a caller that has a ledger error
    /// type of its own maps it itself instead of funneling it through this crate's
    /// error vocabulary.
    ///
    /// # Errors
    ///
    /// [`StoreError::CatalogTask`] when the blocking task died — a panic inside
    /// sqlite work, which is not a refusal of the work but the loss of it.
    pub async fn with_pool<T, F>(&self, f: F) -> Result<T, StoreError>
    where
        F: FnOnce(&mut PoolCatalog) -> T + Send + 'static,
        T: Send + 'static,
    {
        let inner = Arc::clone(&self.inner);
        let joined = tokio::task::spawn_blocking(move || {
            let mut catalog = lock(&inner);
            f(&mut catalog)
        })
        .await;
        match joined {
            Ok(answer) => Ok(answer),
            Err(error) => Err(StoreError::CatalogTask(error.to_string())),
        }
    }

    /// Make the catalog's `members` rows agree with the pool document.
    ///
    /// Synchronous, and deliberately not a `spawn_blocking` hop: this runs while a
    /// store is being built, on the thread doing the building, so there is no runtime
    /// worker to keep off the file. Every later catalog call is a request and goes
    /// through [`Self::read`] / [`Self::write`].
    ///
    /// # Errors
    ///
    /// [`StoreError::Catalog`] when the catalog refuses the member set — a member the
    /// pool dropped still holds copies, or two members describe one place.
    pub fn sync_members(&self, members: &MemberSet, now_ms: u64) -> Result<SyncReport, StoreError> {
        let mut catalog = lock(&self.inner);
        catalog
            .sync_members(members, now_ms)
            .map_err(StoreError::Catalog)
    }

    /// The catalog's member rows, synchronously — what a store reads once while it is
    /// being built to seed the in-memory health mirror from the file.
    ///
    /// # Errors
    ///
    /// [`StoreError::Catalog`] when the catalog refuses the read.
    pub fn members(&self) -> Result<Vec<MemberRow>, StoreError> {
        let catalog = lock(&self.inner);
        catalog.members().map_err(StoreError::Catalog)
    }

    /// Sync the member rows and, when `bump` is true, the membership epoch, in one
    /// catalog transaction — the reload door.
    ///
    /// Synchronous for the same reason as [`Self::sync_members`]: a reload already
    /// runs on a blocking thread (the store never calls it from a runtime worker).
    ///
    /// # Errors
    ///
    /// [`StoreError::Catalog`] when the catalog refuses the set: a dropped member
    /// that still holds copies, an id in flight, or two members at one place.
    pub fn sync_reload(
        &self,
        members: &MemberSet,
        now_ms: u64,
        bump: bool,
    ) -> Result<ReloadSync, StoreError> {
        let mut catalog = lock(&self.inner);
        catalog
            .sync_members_bumping(members, now_ms, bump)
            .map_err(StoreError::Catalog)
    }

    /// What still depends on one member (copies, open intents, claims, uploads).
    ///
    /// # Errors
    ///
    /// [`StoreError::Catalog`] for an id the pool cannot spell, or sqlite failures.
    pub fn member_work(&self, member: &str) -> Result<MemberWork, StoreError> {
        let catalog = lock(&self.inner);
        catalog.member_work(member).map_err(StoreError::Catalog)
    }

    /// The catalog's durable membership epoch: the counter a placement decision
    /// records.
    ///
    /// # Errors
    ///
    /// [`StoreError::Catalog`] when the state row cannot be read.
    pub fn membership_epoch(&self) -> Result<u64, StoreError> {
        let catalog = lock(&self.inner);
        catalog
            .pool_state()
            .map(|state| state.membership_epoch)
            .map_err(StoreError::Catalog)
    }
}

/// A poisoned catalog lock is not a reason to refuse the next caller: the panic
/// happened in somebody else's transaction, and dropping the work of the whole
/// mount would be a worse answer than carrying on with what the file says.
fn lock(inner: &Arc<Mutex<PoolCatalog>>) -> MutexGuard<'_, PoolCatalog> {
    inner.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One member of the pool: its spec, its store, and what has been observed about it.
///
/// Health and lifecycle are the two axes [`s3drive_pool`] keeps apart on purpose, and
/// they are the two things a read path has to consult before believing a `404` — a
/// member that is not provably reachable answering "no such object" is an outage
/// wearing the costume of a deletion.
///
/// The observed state is behind a `Mutex` rather than an atomic because it is two
/// enums, and because the critical section is a copy: nothing is held across an
/// `.await`, and no member's state is ever read while another member is being
/// called.
pub struct MemberStore {
    spec: MemberSpec,
    store: Arc<dyn ObjectStore>,
    caps: Capabilities,
    runtime: Mutex<MemberRuntime>,
    /// The error-rate EWMA that turns a run of failed calls into `degraded`/`offline`.
    /// It never reads a clock and never decides `full` or `read_only`: those come from
    /// evidence this tracker cannot see.
    tracker: Mutex<HealthTracker>,
}

impl MemberStore {
    /// Pair a pool member with the store that talks to it.
    ///
    /// The capabilities are taken from the adapter here and kept, because the
    /// adapter is the thing that puts requests on the wire: what it says it can do
    /// is what this member can be asked for. The per-member facts a document states
    /// (`conditional_complete`, `checksums`, addressing) reach the store through the
    /// adapter's own configuration, not through a second copy that could contradict
    /// it.
    ///
    /// A new member starts at the pool's configured default: `healthy`/`attached`
    /// with `measured_at_ms == 0`, which is "nobody probed it yet", not "a probe
    /// said so".
    #[must_use]
    pub fn new(spec: MemberSpec, store: Arc<dyn ObjectStore>) -> Self {
        let caps = store.capabilities().clone();
        let runtime = Mutex::new(MemberRuntime::attached(spec.id.clone()));
        Self {
            spec,
            store,
            caps,
            runtime,
            tracker: Mutex::new(HealthTracker::new()),
        }
    }

    /// The member's name.
    #[must_use]
    pub fn id(&self) -> &MemberId {
        &self.spec.id
    }

    /// The member as the pool describes it.
    #[must_use]
    pub fn spec(&self) -> &MemberSpec {
        &self.spec
    }

    /// The store that answers for this member.
    #[must_use]
    pub fn object_store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    /// What this member's adapter says it can do.
    #[must_use]
    pub fn capabilities(&self) -> &Capabilities {
        &self.caps
    }

    /// The member as it was last observed.
    #[must_use]
    pub fn runtime(&self) -> MemberRuntime {
        lock_runtime(&self.runtime).clone()
    }

    /// Is the member answering, as far as anybody knows?
    #[must_use]
    pub fn health(&self) -> MemberHealth {
        lock_runtime(&self.runtime).health
    }

    /// Record what a probe or a call just found out.
    pub fn set_health(&self, health: MemberHealth) {
        lock_runtime(&self.runtime).health = health;
    }

    /// Feed one call's outcome into this member's health tracker and answer the state
    /// it now classifies as.
    ///
    /// The thresholds are [`s3drive_pool::HealthTracker`]'s, not a second rule invented
    /// here: a run of faults drifts to `degraded` and then `offline`, and a sustained run
    /// of successes pays for the recovery. `NotFound` is not a fault (the member
    /// answered), so it never moves the state.
    ///
    /// `full` and `read_only` are facts about what a member accepts, not an error trend:
    /// an answered call proves reachability, never room or a write guard. They are kept
    /// while the tracker has nothing worse to say, and only silence (`offline`) replaces
    /// them.
    ///
    /// A member whose state came from the catalog at open has no tracker history, so a
    /// single answer cannot be its recovery: leaving `degraded`/`offline` still takes
    /// [`s3drive_pool::HealthConfig::recovery_successes`] successes in a row, the same
    /// rule the tracker applies to a member it watched fail. A fault never improves a
    /// member's state.
    pub fn observe(&self, outcome: HealthOutcome) -> MemberHealth {
        let mut tracker = self.tracker.lock().unwrap_or_else(PoisonError::into_inner);
        tracker.record(outcome);
        let classified = tracker.state();
        let mut runtime = lock_runtime(&self.runtime);
        let previous = runtime.health;
        let recovered = tracker.consecutive_successes() >= tracker.config().recovery_successes;
        let answered = matches!(outcome, HealthOutcome::Ok { .. });
        let waiting_for_recovery = classified == MemberHealth::Healthy
            && matches!(previous, MemberHealth::Degraded | MemberHealth::Offline)
            && !recovered;
        runtime.health = match (previous, classified) {
            (MemberHealth::Full | MemberHealth::ReadOnly, MemberHealth::Offline) => {
                MemberHealth::Offline
            }
            (MemberHealth::Full | MemberHealth::ReadOnly, _) => previous,
            _ if waiting_for_recovery && answered => MemberHealth::Degraded,
            _ if waiting_for_recovery => previous,
            _ => classified,
        };
        runtime.health
    }

    /// Where the member sits in the detach story.
    #[must_use]
    pub fn lifecycle(&self) -> MemberLifecycle {
        lock_runtime(&self.runtime).lifecycle
    }

    /// Move the member along the lifecycle, or refuse the jump.
    ///
    /// The transition table lives in [`s3drive_pool`]: this is the one door to it,
    /// so a second writer cannot invent a shortcut.
    ///
    /// # Errors
    ///
    /// [`LifecycleError`] naming both ends when the jump is not allowed.
    pub fn advance_lifecycle(
        &self,
        next: MemberLifecycle,
    ) -> Result<MemberLifecycle, LifecycleError> {
        let mut runtime = lock_runtime(&self.runtime);
        runtime.lifecycle = runtime.lifecycle.advance(next)?;
        Ok(runtime.lifecycle)
    }

    /// May a read be served from here? A draining, read-only or full member still
    /// holds bytes.
    #[must_use]
    pub fn serves_reads(&self) -> bool {
        self.runtime().serves_reads()
    }

    /// May a new object land here?
    #[must_use]
    pub fn may_take_new_objects(&self) -> bool {
        self.runtime().may_take_new_objects()
    }

    /// May a conditional write land here?
    #[must_use]
    pub fn serves_conditional_writes(&self) -> bool {
        self.runtime().serves_conditional_writes()
    }

    /// Is this member a candidate for a *new* write of any kind: its spec accepts
    /// new objects (mode, declared limits) and its observed state does too.
    #[must_use]
    pub fn is_write_eligible(&self) -> bool {
        self.spec.is_write_capable() && self.may_take_new_objects()
    }
}

fn lock_runtime(runtime: &Mutex<MemberRuntime>) -> MutexGuard<'_, MemberRuntime> {
    runtime.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The `members.health` column as the pool crate spells it, for seeding the in-memory
/// mirror at open. A word this build does not know is left alone (`None`): the read path
/// then treats the member by its last observation instead of a guess.
pub(crate) fn health_from_row(raw: &str) -> Option<MemberHealth> {
    match raw {
        "healthy" => Some(MemberHealth::Healthy),
        "degraded" => Some(MemberHealth::Degraded),
        "offline" => Some(MemberHealth::Offline),
        "read_only" | "readonly" => Some(MemberHealth::ReadOnly),
        "full" => Some(MemberHealth::Full),
        _ => None,
    }
}

/// The swappable half of a running store: the pool description, one member store
/// per member and the placement chooser rebuilt from that description.
///
/// One `Arc` of this is what an operation reads. A reload builds a new one and
/// swaps the pointer; an operation that already cloned the old `Arc` finishes
/// against the member set it started with.
pub(crate) struct StoreState {
    pub(crate) pool: Arc<Pool>,
    pub(crate) members: BTreeMap<MemberId, Arc<MemberStore>>,
    pub(crate) placement: Arc<dyn Placement>,
}

impl StoreState {
    /// One member's store from this snapshot, when the pool has it.
    pub(crate) fn member(&self, id: &MemberId) -> Option<Arc<MemberStore>> {
        self.members.get(id).cloned()
    }
}

/// What outlives a reload: the pointer to the current [`StoreState`], the
/// catalog, the capacity source and the factory that builds a chooser for a new
/// description. Kept in one `Arc` so a blocking reload task can own it without
/// borrowing the store.
pub(crate) struct Shared {
    state: RwLock<Arc<StoreState>>,
    pub(crate) catalog: CatalogHandle,
    pub(crate) capacity: Arc<dyn CapacitySource>,
    pub(crate) placement_factory: Option<Arc<dyn PlacementFactory>>,
    pub(crate) apply_lock: Mutex<()>,
    pub(crate) last_reload: Mutex<Option<ReloadReport>>,
    pub(crate) last_note: Mutex<Option<String>>,
}

impl Shared {
    pub(crate) fn snapshot(&self) -> Arc<StoreState> {
        self.state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn swap(&self, state: StoreState) {
        *self.state.write().unwrap_or_else(PoisonError::into_inner) = Arc::new(state);
    }
}

/// The federated store: a pool of members behind the [`ObjectStore`] seam.
///
/// Built by the composition root (the CLI) from the pool document, the catalog and
/// the member adapters. Construction refuses a pool it cannot honour: a described
/// member with no store, a store for a member the pool does not describe, or a
/// control member nobody pinned a store to.
///
/// The member set, the pool description and the placement chooser live behind an
/// `RwLock<Arc<StoreState>>`; [`FederatedStore::apply_reload`] replaces them with
/// a new snapshot from an edited document while reads and writes run. The lock is
/// only taken for the pointer lookup and never held across an `.await`.
pub struct FederatedStore {
    shared: Arc<Shared>,
    paths: Option<Arc<dyn ObjectPathResolver>>,
    caps: Capabilities,
    /// The off-machine copy of the journal: records per commit and the snapshots
    /// between them. `None` when the caller could not hand over a chain key — the
    /// control area is then not written at all, rather than written unsigned.
    control: Option<Arc<ControlArea>>,
    /// Committed operations since the last snapshot the control area took.
    since_snapshot: AtomicU64,
    /// Reads served since the last flush, keyed by (UTC day, member). A read costs no
    /// transaction here: the next commit (or the clean close) adds the batch to
    /// `counters_daily` in a transaction that already exists.
    pending_traffic: Mutex<BTreeMap<(String, String), counters::Traffic>>,
    /// Health moves a reader or a move observed while the catalog would not take the
    /// row (a second process held the write lock past the busy timeout). Best effort:
    /// the observation stays in memory and the clean close tries the row once more.
    pending_health: Mutex<BTreeMap<MemberId, (MemberHealth, u64)>>,
    /// Where a reload comes from, when one was attached. The federation crate never
    /// reads a file: the composition root hands in this reader.
    reloader: RwLock<Option<Arc<dyn PoolReloader>>>,
    /// One reload at a time: an operation that finds a reload already running does
    /// not start a second one, it just carries on.
    reloading: AtomicBool,
    /// The last instant an operation looked at the document. No timer: the check
    /// rides the next store call.
    last_reload_check_ms: AtomicU64,
    /// How old that check may get before it is worth a look. The same window the
    /// capacity view is cached for.
    reload_every_ms: AtomicU64,
}

impl FederatedStore {
    /// One consistent read of the swappable state: the pool description, the
    /// member stores and the placement chooser used by this call.
    pub(crate) fn snapshot(&self) -> Arc<StoreState> {
        self.shared.snapshot()
    }

    /// The pool as it is now described, including the pinned control member and
    /// the reserved prefix. An `Arc` clone: a reload swaps the store's pointer,
    /// never what this clone holds.
    #[must_use]
    pub fn pool(&self) -> Arc<Pool> {
        Arc::clone(&self.shared.snapshot().pool)
    }

    /// One member, when the pool has it.
    #[must_use]
    pub fn member(&self, id: &MemberId) -> Option<Arc<MemberStore>> {
        self.shared.snapshot().members.get(id).cloned()
    }

    /// The member a key resolves to by name, or the typed refusal.
    ///
    /// # Errors
    ///
    /// [`StoreError::MissingStore`] when the pool names a member this store was not
    /// built with: the alternative is a stale catalog row quietly pointing at a
    /// bucket nobody can reach.
    pub fn member_or_err(&self, id: &MemberId) -> Result<Arc<MemberStore>, StoreError> {
        self.member(id).ok_or_else(|| StoreError::MissingStore {
            member: id.as_str().to_owned(),
        })
    }

    /// Every member, in id order.
    pub fn members(&self) -> impl Iterator<Item = Arc<MemberStore>> {
        self.shared
            .snapshot()
            .members
            .values()
            .cloned()
            .collect::<Vec<_>>()
            .into_iter()
    }

    /// The catalog, for a module that has to read or commit.
    #[must_use]
    pub fn catalog(&self) -> &CatalogHandle {
        &self.shared.catalog
    }

    /// Where the capacity numbers come from.
    #[must_use]
    pub fn capacity(&self) -> &Arc<dyn CapacitySource> {
        &self.shared.capacity
    }

    /// The placement engine, as the write path uses it. Rebuilt by a reload.
    #[must_use]
    pub fn placement(&self) -> Arc<dyn Placement> {
        Arc::clone(&self.shared.snapshot().placement)
    }

    /// The logical path of a key, when the composition root could resolve one.
    #[must_use]
    pub fn path_of(&self, key: &ObjectKey) -> Option<String> {
        self.paths.as_ref().and_then(|paths| paths.path_of(key))
    }

    /// The member every control object lives on.
    #[must_use]
    pub fn control_member(&self) -> MemberId {
        self.pool().metadata.control_member.clone()
    }

    /// Attach the document reader a running mount re-reads on the reload window.
    ///
    /// Without one the store never reloads: a pool verb has one document and no
    /// reason to look again.
    pub fn set_reloader(&self, reloader: Arc<dyn PoolReloader>) {
        *self
            .reloader
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(reloader);
    }

    /// How old a document check may get before an operation re-reads it.
    pub fn set_reload_every_ms(&self, every_ms: u64) {
        self.reload_every_ms.store(every_ms, Ordering::Relaxed);
    }

    /// The last reload that changed anything, or the last no-change answer.
    #[must_use]
    pub fn last_reload(&self) -> Option<ReloadReport> {
        self.shared
            .last_reload
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The observed health of every member, in the shape the replication crate
    /// ranks copies by.
    ///
    /// Every member is fed in, because silence is not health there: a member nobody
    /// mentions counts as unreachable.
    #[must_use]
    pub fn health_map(&self) -> MemberHealthMap {
        self.shared
            .snapshot()
            .members
            .values()
            .map(|member| (member.id().clone(), member.health()))
            .collect()
    }

    /// The off-machine control area, when this store was given a chain key.
    ///
    /// `None` is not an error: a member whose keys cannot be read leaves the store
    /// without a control area, and the mount says so instead of writing records no
    /// key could ever verify.
    #[must_use]
    pub fn control_area(&self) -> Option<&Arc<ControlArea>> {
        self.control.as_ref()
    }

    /// Copy the journal rows of one committed operation into the control area.
    ///
    /// One record per call, not per copy: a three-copy put appends three journal rows
    /// and pays one extra `PutObject`, which is the same price the managed namespace
    /// mirror already pays per change. Best effort by design: the bytes are committed
    /// and the caller must not see an error for a copy that did not land — a failure
    /// is a log line and the next snapshot re-bases the chain.
    ///
    /// A record carries rows the replay would accept; a row this build cannot replay
    /// (a `move` that claims `committed` without a digest) makes the record refused,
    /// which is also a log line.
    pub async fn record_control(&self, seqs: &[u64], _now_ms: u64) {
        let Some(area) = &self.control else {
            return;
        };
        if seqs.is_empty() {
            return;
        }
        let wanted = seqs.to_vec();
        let rows = match self
            .shared
            .catalog
            .read(move |catalog| {
                catalog.read(|conn| {
                    journal::rows_by_seq(conn, &wanted).map_err(|error| match error {
                        journal::JournalError::Catalog(error) => error,
                        other => FederationError::CorruptRow {
                            table: "journal",
                            id: "control record".to_owned(),
                            reason: other.to_string(),
                        },
                    })
                })
            })
            .await
        {
            Ok(rows) if !rows.is_empty() => rows,
            Ok(_) => return,
            Err(error) => {
                tracing::warn!(%error, "the control record's journal rows could not be read back");
                return;
            }
        };
        let seq = rows.iter().map(|row| row.seq).max().unwrap_or_default();
        let record = ControlRecord::new(seq, rows);
        if let Err(error) = area
            .write_record(seq, &record, CancellationToken::new())
            .await
        {
            tracing::warn!(
                seq,
                %error,
                "the control record did not land; the local journal is still the record of \
                 what committed"
            );
            return;
        }
        let done = self.since_snapshot.fetch_add(1, Ordering::Relaxed) + 1;
        if done >= u64::from(self.pool().metadata.snapshot_every_ops) {
            self.since_snapshot.store(0, Ordering::Relaxed);
            if let Err(note) = self.write_control_snapshot().await {
                tracing::warn!(%note, "the control snapshot did not land");
            }
        }
    }

    /// Put the whole catalog where a machine that lost this one can find it.
    ///
    /// One `PutObject`, last writer wins, chained to the records around it by its
    /// watermark: a restore reads this first and replays the records past `seq`. A
    /// store without a control area answers `Err` with the reason, so a close can say
    /// it instead of claiming a snapshot it never wrote.
    ///
    /// # Errors
    ///
    /// the sentence a caller can print: no control area, a catalog that will not
    /// produce a snapshot, or a member that refused the put.
    pub async fn write_control_snapshot(&self) -> Result<(), String> {
        let Some(area) = &self.control else {
            return Err("this store has no control area (no chain key was available)".to_owned());
        };
        let body = self
            .shared
            .catalog
            .read(|catalog| {
                catalog.read(|conn| {
                    snapshot::snapshot_bytes(conn).map_err(|error| FederationError::CorruptRow {
                        table: "pool_state",
                        id: "snapshot".to_owned(),
                        reason: error.to_string(),
                    })
                })
            })
            .await
            .map_err(|error| error.to_string())?;
        area.write_snapshot_body(body, CancellationToken::new())
            .await
            .map_err(|error| error.to_string())
    }

    /// The clean-close half: one snapshot of the catalog, once, when the mount goes
    /// down without a crash.
    ///
    /// The day's read counters go first: they live in memory (a read must not cost a
    /// transaction), and this is the last moment they can reach the catalog. A session
    /// that ends by a crash loses them, which is why the count is labelled as the
    /// store's own.
    ///
    /// `Ok(())` when there is no control area to write to (nothing owed), `Err` with
    /// the sentence to print when there was one and it refused.
    ///
    /// # Errors
    ///
    /// as [`Self::write_control_snapshot`].
    pub async fn close(&self) -> Result<(), String> {
        self.flush_health().await;
        self.flush_traffic().await;
        if self.control.is_none() {
            return Ok(());
        }
        self.write_control_snapshot().await
    }

    /// Count one served read against the member that answered it.
    ///
    /// In memory, never a transaction: a counter that cost a write per read would put a
    /// sqlite commit behind every `GetObject`. [`Self::flush_traffic`] adds the batch
    /// to `counters_daily` in the next commit's transaction or at the clean close.
    pub fn note_read(&self, member: &MemberId, bytes: u64, now_ms: u64) {
        let Some(day) = s3drive_utils::utc_day(now_ms) else {
            return;
        };
        let key = (day, member.as_str().to_owned());
        let mut pending = self
            .pending_traffic
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let entry = pending.entry(key).or_default();
        *entry = entry.plus(counters::Traffic::read(bytes));
    }

    /// Take what [`Self::note_read`] collected. Nothing is left behind: a failed flush
    /// loses at most the reads since the last successful one, and says so in the log.
    fn take_pending(&self) -> Vec<((String, String), counters::Traffic)> {
        let mut pending = self
            .pending_traffic
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        std::mem::take(&mut *pending).into_iter().collect()
    }

    /// Add the reads collected since the last flush to `counters_daily`, in one
    /// transaction.
    ///
    /// This is where the batch is paid for: once per commit (the write paths call it at
    /// the end of an operation) and once at the clean close, never per read.
    pub async fn flush_traffic(&self) {
        let pending = self.take_pending();
        if pending.is_empty() {
            return;
        }
        let answer = self
            .shared
            .catalog
            .write(move |tx| {
                for ((day, member), traffic) in &pending {
                    counters::add(tx, day, member, traffic)?;
                }
                Ok(())
            })
            .await;
        match answer {
            Ok(()) => {}
            Err(error) => tracing::warn!(
                %error,
                "the day's read counters could not be recorded; the next flush covers the reads \
                 after this one"
            ),
        }
    }

    /// Record what one call to a member observed, and write the catalogue row when the
    /// classification moved.
    ///
    /// The row is the fact placement and the volume both read; the in-memory runtime is
    /// the mirror a read or a recovery pass consults within one process. The tracker's
    /// classification is the gate, so a member that fails the same way a hundred times is
    /// one transition — [`PoolCatalog::set_health`] writes nothing when the row already
    /// says so.
    pub async fn note_call(&self, member: &MemberId, outcome: HealthOutcome, now_ms: u64) {
        let Some(store) = self.member(member) else {
            return;
        };
        let previous = store.health();
        let current = store.observe(outcome);
        if current != previous {
            self.publish_health(member, current, now_ms).await;
        }
    }

    /// Set a member's health from evidence the tracker cannot see — a provider that
    /// refused for space is `full`, not slow — and write the row.
    pub async fn mark_health(&self, member: &MemberId, health: MemberHealth, now_ms: u64) {
        let Some(store) = self.member(member) else {
            return;
        };
        if store.health() == health {
            return;
        }
        store.set_health(health);
        self.publish_health(member, health, now_ms).await;
    }

    /// Feed a failed member call through the store's own fault classifier.
    ///
    /// A member that could not be reached, timed out, throttled or answered 5xx moves the
    /// error-rate tracker (and therefore the row only when the classification moves). A
    /// refusal for space is `full`, the one state the tracker cannot infer. Everything
    /// else — `NotFound`, `412`, a bad request, a cancellation — is an answer from a
    /// member that is up, or the caller leaving, and moves nothing.
    pub async fn note_failure(&self, member: &MemberId, error: &StorageError, now_ms: u64) {
        if matches!(error, StorageError::InsufficientCapacity { .. }) {
            self.mark_health(member, MemberHealth::Full, now_ms).await;
            return;
        }
        if let Some(kind) = health::fault_of(error) {
            self.note_call(
                member,
                HealthOutcome::Err {
                    kind,
                    at: Instant::now(),
                },
                now_ms,
            )
            .await;
        }
    }

    /// Put one health value in the catalogue row. Best effort: the caller already holds
    /// the observation, and a refused write is a log line — not a reason to unwind a put
    /// whose bytes landed, or a read whose bytes arrived. A row write the catalog would
    /// not take is kept for the clean close ([`Self::close`]).
    async fn publish_health(&self, member: &MemberId, health: MemberHealth, now_ms: u64) {
        match self.write_health_row(member, health, now_ms).await {
            Ok(changed) => {
                self.pending_health
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(member);
                if changed {
                    tracing::info!(
                        member = %member,
                        to = %health,
                        "member health moved"
                    );
                }
            }
            Err(error) => {
                self.pending_health
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .insert(member.clone(), (health, now_ms));
                tracing::warn!(
                    member = %member,
                    %error,
                    "the catalog refused a health change; the observation stays in memory \
                     and the next flush retries the row"
                );
            }
        }
    }

    /// One row write, with the catalog's own idempotency answering whether it moved.
    async fn write_health_row(
        &self,
        member: &MemberId,
        health: MemberHealth,
        now_ms: u64,
    ) -> Result<bool, String> {
        let id = member.as_str().to_owned();
        let answer = self
            .shared
            .catalog
            .with_pool(move |catalog| catalog.set_health(&id, health, now_ms))
            .await;
        match answer {
            Ok(Ok(change)) => Ok(change.changed),
            Ok(Err(error)) => Err(error.to_string()),
            Err(error) => Err(error.to_string()),
        }
    }

    /// Retry the health rows a best-effort write could not land.
    async fn flush_health(&self) {
        let pending: Vec<(MemberId, MemberHealth, u64)> = {
            let mut pending = self
                .pending_health
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *pending)
                .into_iter()
                .map(|(member, (health, now_ms))| (member, health, now_ms))
                .collect()
        };
        for (member, health, now_ms) in pending {
            match self.write_health_row(&member, health, now_ms).await {
                Ok(changed) => {
                    if changed {
                        tracing::info!(member = %member, to = %health, "member health moved");
                    }
                }
                Err(error) => {
                    self.pending_health
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .insert(member.clone(), (health, now_ms));
                    tracing::warn!(
                        member = %member,
                        %error,
                        "the health row still will not take the change; the catalog keeps \
                         its previous answer"
                    );
                }
            }
        }
    }
}

/// The seam, complete: one method per `ObjectStore` call, each a route to the module that
/// owns the behaviour.
///
/// Two things live here and nowhere else, because they are the trait's demands rather than
/// one module's:
///
/// - **cancellation is answered before any work.** A token that fired while the call was
///   waiting costs neither a catalog row nor a member request, and the token then travels
///   down *unchanged* — the modules repeat the check at their own entry, and the seam
///   allows no second cancellation mechanism (no ad-hoc flag in a request struct);
/// - **one clock read per operation.** A module that needs `now_ms` reads it once and
///   passes the value down; no path asks the host twice for one call.
///
/// Nothing is added on top: no retry, no probe, no decision. A method that grew arithmetic
/// here would be a method that belongs in its module.
impl ObjectStore for FederatedStore {
    /// What the pool may claim, worked out once at construction.
    ///
    /// The engine trusts this answer and never probes, so it is a promise about routing
    /// rather than about the members' own matrices — [`caps::synthesise`] says which member
    /// fact each field is derived from and why a claim can be `confirmed` while the pool
    /// holds a member that ignores conditions.
    fn capabilities(&self) -> &Capabilities {
        &self.caps
    }

    fn get_range<'a>(
        &'a self,
        request: GetRangeRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<GetRangeOutcome, StorageError>> {
        Box::pin(async move {
            ensure_not_cancelled(&cancel)?;
            self.maintain().await;
            read::get_range(self, request, cancel).await
        })
    }

    fn put<'a>(
        &'a self,
        request: PutRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<PutOutcome, StorageError>> {
        Box::pin(async move {
            ensure_not_cancelled(&cancel)?;
            self.maintain().await;
            write::put(self, request, cancel).await
        })
    }

    fn head<'a>(
        &'a self,
        request: HeadRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ObjectMetadata, StorageError>> {
        Box::pin(async move {
            ensure_not_cancelled(&cancel)?;
            self.maintain().await;
            read::head(self, request, cancel).await
        })
    }

    fn list_page<'a>(
        &'a self,
        request: ListRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPageOutcome, StorageError>> {
        Box::pin(async move {
            ensure_not_cancelled(&cancel)?;
            self.maintain().await;
            listing::list_page(self, request, cancel).await
        })
    }

    fn delete<'a>(
        &'a self,
        request: DeleteRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            ensure_not_cancelled(&cancel)?;
            self.maintain().await;
            write::delete(self, request, cancel).await
        })
    }

    fn copy<'a>(
        &'a self,
        request: CopyRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CopyOutcome, StorageError>> {
        Box::pin(async move {
            ensure_not_cancelled(&cancel)?;
            self.maintain().await;
            listing::copy(self, request, cancel).await
        })
    }

    fn create_multipart<'a>(
        &'a self,
        request: CreateMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CreateMultipartOutcome, StorageError>> {
        Box::pin(async move {
            ensure_not_cancelled(&cancel)?;
            self.maintain().await;
            multipart::create_multipart(self, request, cancel).await
        })
    }

    fn upload_part<'a>(
        &'a self,
        request: UploadPartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<UploadPartOutcome, StorageError>> {
        Box::pin(async move {
            ensure_not_cancelled(&cancel)?;
            self.maintain().await;
            multipart::upload_part(self, request, cancel).await
        })
    }

    fn complete_multipart<'a>(
        &'a self,
        request: CompleteMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<CompleteMultipartOutcome, StorageError>> {
        Box::pin(async move {
            ensure_not_cancelled(&cancel)?;
            self.maintain().await;
            multipart::complete_multipart(self, request, cancel).await
        })
    }

    fn abort_multipart<'a>(
        &'a self,
        request: AbortMultipartRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<(), StorageError>> {
        Box::pin(async move {
            ensure_not_cancelled(&cancel)?;
            self.maintain().await;
            multipart::abort_multipart(self, request, cancel).await
        })
    }

    fn list_parts<'a>(
        &'a self,
        request: ListPartsRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListPartsOutcome, StorageError>> {
        Box::pin(async move {
            ensure_not_cancelled(&cancel)?;
            self.maintain().await;
            multipart::list_parts(self, request, cancel).await
        })
    }

    /// The trait's default refuses by name; this store can do better, because the pool
    /// knows its members and asks each of them.
    fn list_uploads<'a>(
        &'a self,
        request: ListUploadsRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, Result<ListUploadsOutcome, StorageError>> {
        Box::pin(async move {
            ensure_not_cancelled(&cancel)?;
            self.maintain().await;
            multipart::list_uploads(self, request, cancel).await
        })
    }
}

/// Builds a [`FederatedStore`], refusing a pool it cannot honour.
///
/// The refusals are the point: a pool document that names a member the composition
/// root could not build an adapter for, or an adapter for a member the document does
/// not describe, would produce a store that routes some keys nowhere or that holds a
/// bucket nobody meant to write to. Both are construction errors, not the first
/// request's problem.
pub struct FederatedStoreBuilder {
    pool: Pool,
    members: BTreeMap<MemberId, Arc<MemberStore>>,
    catalog: CatalogHandle,
    capacity: Arc<dyn CapacitySource>,
    placement: Arc<dyn Placement>,
    placement_factory: Option<Arc<dyn PlacementFactory>>,
    paths: Option<Arc<dyn ObjectPathResolver>>,
    control: Option<Arc<ControlArea>>,
}

impl FederatedStoreBuilder {
    /// Start building the store for `pool`.
    #[must_use]
    pub fn new(
        pool: Pool,
        catalog: CatalogHandle,
        capacity: Arc<dyn CapacitySource>,
        placement: Arc<dyn Placement>,
    ) -> Self {
        Self {
            pool,
            members: BTreeMap::new(),
            catalog,
            capacity,
            placement,
            placement_factory: None,
            paths: None,
            control: None,
        }
    }

    /// How a reload rebuilds the placement chooser for a new pool description.
    ///
    /// The store grew the chooser through this trait only once a document reload
    /// needs a new one; a store without a factory still runs, it just refuses to
    /// reload a changed document.
    #[must_use]
    pub fn placement_factory(mut self, factory: Arc<dyn PlacementFactory>) -> Self {
        self.placement_factory = Some(factory);
        self
    }

    /// Give the store the adapter for one member.
    ///
    /// The spec has to be the pool's own entry for that member; [`Self::build`]
    /// checks it, because a builder that silently took a second description of a
    /// member would be a second place where a bucket is decided.
    #[must_use]
    pub fn member(mut self, spec: MemberSpec, store: Arc<dyn ObjectStore>) -> Self {
        self.members
            .insert(spec.id.clone(), Arc::new(MemberStore::new(spec, store)));
        self
    }

    /// Let the store resolve logical paths, for the placement and replication rules.
    #[must_use]
    pub fn paths(mut self, resolver: Arc<dyn ObjectPathResolver>) -> Self {
        self.paths = Some(resolver);
        self
    }

    /// Give the store its off-machine control area: the journal records and the
    /// snapshots a machine that loses this one replays.
    ///
    /// Optional on purpose. The area needs a chain key, and a caller without one (a
    /// member signed by the SDK chain, a test that does not care about the bucket
    /// copy) builds a store that writes no control records rather than a store that
    /// writes records nothing can verify.
    #[must_use]
    pub fn control(mut self, area: Arc<ControlArea>) -> Self {
        self.control = Some(area);
        self
    }

    /// Finish the store, computing the capabilities once from the member facts.
    ///
    /// `now_ms` is the instant the store is opened, and it is not decoration: the
    /// catalog is told which members this pool declares before the store is handed
    /// back ([`CatalogHandle::sync_members`]), and that call stamps `added_at_ms` on a
    /// member the catalog sees for the first time. A store therefore never runs against
    /// a catalog that does not know its members — `locations.member_id` is a foreign key
    /// into `members`, so a pool that could not register itself would refuse its first
    /// copy instead of failing here.
    ///
    /// # Errors
    ///
    /// [`StoreError::MissingStore`] when the pool names a member with no adapter,
    /// [`StoreError::UnknownMember`] when an adapter was handed for a member the pool
    /// does not describe (both before anything is written), and [`StoreError::Catalog`]
    /// when the catalog refuses the member set — a dropped member that still holds
    /// copies, or two members describing one place.
    pub fn build(self, now_ms: u64) -> Result<FederatedStore, StoreError> {
        for spec in self.pool.members.iter() {
            if !self.members.contains_key(&spec.id) {
                return Err(StoreError::MissingStore {
                    member: spec.id.as_str().to_owned(),
                });
            }
        }
        for id in self.members.keys() {
            if self.pool.member(id).is_none() {
                return Err(StoreError::UnknownMember {
                    member: id.as_str().to_owned(),
                });
            }
        }

        // opening a store is the one place a pool document reaches the catalog
        self.catalog.sync_members(&self.pool.members, now_ms)?;

        // the transaction's `membership_epoch` is the counter every placement
        // decision records: the document does not carry one, the catalog does.
        let mut pool = self.pool;
        pool.epoch = self.catalog.membership_epoch().unwrap_or(pool.epoch);

        // the catalog's row is the fact: seed the in-memory mirror from it so a restart
        // does not forget a member that was offline (or full) when the pool last closed.
        // A fresh catalog registered every member `healthy` a line above, so this only
        // changes memory for a pool whose health somebody already wrote.
        for row in self.catalog.members()? {
            let Ok(id) = MemberId::new(row.id.clone()) else {
                continue;
            };
            if let Some(member) = self.members.get(&id)
                && let Some(health) = health_from_row(&row.health)
            {
                member.set_health(health);
            }
        }

        let facts: Vec<caps::MemberFacts<'_>> = self
            .members
            .values()
            .map(|member| caps::MemberFacts::of(member))
            .collect();
        let caps = caps::synthesise(&facts);

        let shared = Shared {
            state: RwLock::new(Arc::new(StoreState {
                pool: Arc::new(pool),
                members: self.members,
                placement: self.placement,
            })),
            catalog: self.catalog,
            capacity: self.capacity,
            placement_factory: self.placement_factory,
            apply_lock: Mutex::new(()),
            last_reload: Mutex::new(None),
            last_note: Mutex::new(None),
        };

        Ok(FederatedStore {
            shared: Arc::new(shared),
            paths: self.paths,
            caps,
            control: self.control,
            since_snapshot: AtomicU64::new(0),
            pending_traffic: Mutex::new(BTreeMap::new()),
            pending_health: Mutex::new(BTreeMap::new()),
            reloader: RwLock::new(None),
            reloading: AtomicBool::new(false),
            last_reload_check_ms: AtomicU64::new(0),
            reload_every_ms: AtomicU64::new(reload::RELOAD_EVERY_MS),
        })
    }
}
