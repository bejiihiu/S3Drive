//! The pool's numbers, as Windows and the mount both read them.
//!
//! One read of the chunk ledger feeds the same arithmetic the piece writer and
//! the reports use (`pool_totals`, `allocation_of_with_domains`). Windows asks
//! for *usable* bytes: a mirror-2 pool promises half of the raw free space, an
//! ec-4-2 pool four sixths, and a pool short of the declared domains it needs
//! promises nothing. Those allocation numbers are what the atomics hold.
//!
//! The atomics are refreshed by two things and no timer:
//!
//! 1. a query older than [`super::REFRESH_MS`] reads the ledger once;
//! 2. the mount's own start-up, which reads the ledger for the warning it owes
//!    the operator about a pool with no total.
//!
//! A refresh is a local sqlite read only: no bucket is called, so the number
//! Explorer shows never depends on a member answering.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use s3drive_capacity::{
    CapacityError, PoolLimits, PoolMember, PoolTotals, Protection, pool_totals,
};
use s3drive_catalog::federation::PoolCatalog;
use s3drive_pool::{MemberHealth, MemberId, MemberLifecycle, Pool};
use s3drive_winfsp::volume::VolumeCapacity;

/// One read of the pool's numbers, in the shapes callers need.
pub(crate) struct View {
    /// Raw total/used/reserved/free over the chunk ledger.
    pub(crate) totals: PoolTotals,
    /// Usable total: `allocation_of_with_domains(total, protection, domains)`.
    pub(crate) total_alloc: u64,
    /// Usable free: `allocation_of_with_domains(free, protection, domains)`.
    pub(crate) free_alloc: u64,
    /// The default protection the allocation was computed for.
    pub(crate) protection: Protection,
    /// Distinct declared failure domains among the pool's members.
    pub(crate) declared_domains: usize,
}

pub(crate) struct Capacity {
    catalog: Arc<Mutex<PoolCatalog>>,
    /// The knobs the document states: pool-wide limits, each member's ceiling,
    /// the default protection and the declared domain count. Behind a lock
    /// because a reload moves them without restarting anything.
    knobs: RwLock<CapacityKnobs>,
    total: AtomicU64,
    free: AtomicU64,
    stamped_ms: AtomicU64,
    /// One refresh at a time: a second `GetVolumeInfo` arriving while the
    /// ledger is being read serves the numbers already in hand instead of
    /// queueing.
    refreshing: AtomicBool,
    /// The last rows the ledger produced. Served when a read fails, because a
    /// stale ledger is still the truth about what this pool promised, and a
    /// failed read is not a licence to admit a write.
    last: Mutex<Vec<PoolMember>>,
}

#[derive(Clone)]
struct CapacityKnobs {
    limits: PoolLimits,
    /// `capacity_limit` per member: the ledger knows what was used, only the
    /// document knows what was promised.
    limits_by_member: Vec<(MemberId, Option<u64>)>,
    protection: Protection,
    declared_domains: usize,
}

impl Capacity {
    /// The view for one pool, over an already-open chunk catalog.
    pub(crate) fn new(
        catalog: Arc<Mutex<PoolCatalog>>,
        pool: &Pool,
        limits: PoolLimits,
        protection: Protection,
    ) -> Self {
        Self {
            catalog,
            knobs: RwLock::new(CapacityKnobs {
                limits,
                limits_by_member: limits_by_member(pool),
                protection,
                declared_domains: declared_domains(pool),
            }),
            total: AtomicU64::new(0),
            free: AtomicU64::new(0),
            stamped_ms: AtomicU64::new(0),
            refreshing: AtomicBool::new(false),
            last: Mutex::new(Vec::new()),
        }
    }

    /// The capacity limits the document states, in the arithmetic's shape.
    pub(crate) fn limits(&self) -> PoolLimits {
        self.knobs().map(|knobs| knobs.limits).unwrap_or_default()
    }

    /// The knobs the document states, as one snapshot.
    fn knobs(&self) -> Option<CapacityKnobs> {
        let knobs = self.knobs.read().ok()?;
        Some(knobs.clone())
    }

    /// The limit the document states for a member, if any.
    fn limit_of(&self, id: &MemberId) -> Option<u64> {
        self.knobs().and_then(|knobs| {
            knobs
                .limits_by_member
                .iter()
                .find(|(member, _)| member == id)
                .and_then(|(_, limit)| *limit)
        })
    }

    /// One read of the chunk ledger, or nothing when it refuses.
    ///
    /// The lock is *tried*, never waited on: `GetVolumeInfo` runs on a WinFsp
    /// dispatcher thread, and a thread parked behind somebody's write
    /// transaction is a thread Windows is waiting on. A busy catalog answers
    /// from the last view instead.
    fn read(&self) -> Option<Vec<PoolMember>> {
        let Ok(catalog) = self.catalog.try_lock() else {
            tracing::debug!("the pool catalog is busy; capacity answers from the last view");
            return None;
        };
        let rows = match catalog.read_with(s3drive_catalog::pool::ledger::member_capacities) {
            Ok(rows) => rows,
            Err(error) => {
                tracing::warn!(%error, "the chunk ledger could not be read; serving the last view");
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
    /// answers from memory. The atomics hold usable (allocated) bytes.
    fn publish(&self, totals: &PoolTotals, knobs: &CapacityKnobs, now_ms: u64) {
        let total = totals.total.map_or(0, |total| {
            s3drive_capacity::allocation_of_with_domains(
                total,
                knobs.protection,
                knobs.declared_domains,
            )
        });
        let free = s3drive_capacity::allocation_of_with_domains(
            totals.free,
            knobs.protection,
            knobs.declared_domains,
        );
        self.total.store(total, Ordering::Relaxed);
        self.free.store(free, Ordering::Relaxed);
        self.stamped_ms.store(now_ms, Ordering::Relaxed);
    }

    /// The current view at `now_ms`: read the ledger and compute both the raw
    /// totals and the allocation numbers Windows shows.
    ///
    /// # Errors
    ///
    /// [`CapacityError`] from the pool arithmetic (a provider pool with no
    /// member that states a total, a virtual claim above what the members
    /// declare).
    pub(crate) fn view(&self, now_ms: u64) -> Result<View, CapacityError> {
        let knobs = self.knobs().unwrap_or_default();
        let members = self.members(now_ms)?;
        let totals = pool_totals(&knobs.limits, &members, now_ms)?;
        self.publish(&totals, &knobs, now_ms);
        let total_alloc = totals.total.map_or(0, |total| {
            s3drive_capacity::allocation_of_with_domains(
                total,
                knobs.protection,
                knobs.declared_domains,
            )
        });
        let free_alloc = s3drive_capacity::allocation_of_with_domains(
            totals.free,
            knobs.protection,
            knobs.declared_domains,
        );
        Ok(View {
            totals,
            total_alloc,
            free_alloc,
            protection: knobs.protection,
            declared_domains: knobs.declared_domains,
        })
    }

    /// The member rows the ledger offers right now, or the last view when the
    /// catalog is busy.
    fn members(&self, now_ms: u64) -> Result<Vec<PoolMember>, CapacityError> {
        let _ = now_ms;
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

    /// Read the ledger, but at most once at a time and only when the numbers in
    /// hand are old.
    fn refresh_if_stale(&self) {
        let now = crate::pool::now_ms();
        if now.saturating_sub(self.stamped_ms.load(Ordering::Relaxed)) < super::REFRESH_MS {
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

impl Default for CapacityKnobs {
    fn default() -> Self {
        Self {
            limits: PoolLimits::default(),
            limits_by_member: Vec::new(),
            protection: Protection::Single,
            declared_domains: 0,
        }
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

/// Per-member `capacity_limit` from the document's members.
fn limits_by_member(pool: &Pool) -> Vec<(MemberId, Option<u64>)> {
    pool.members
        .iter()
        .map(|spec| (spec.id.clone(), spec.capacity_limit))
        .collect()
}

/// Distinct declared failure domains the pool's members claim.
pub(crate) fn declared_domains(pool: &Pool) -> usize {
    let mut domains = std::collections::BTreeSet::new();
    for spec in pool.members.iter() {
        domains.insert(spec.failure_domain().key());
    }
    domains.len()
}

/// The member's health as the catalog spells it.
///
/// The same two spellings the rest of the CLI maps: the catalog stores plain
/// words so a new state needs no schema migration, and a word this build does
/// not know is not a state to guess at -- a member nobody can place is treated
/// as offline, which refuses writes instead of inventing room.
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
