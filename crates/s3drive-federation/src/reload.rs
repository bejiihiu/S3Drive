//! Reloading a running pool from an edited document.
//!
//! The store holds one immutable snapshot of "what the pool is" behind an
//! `RwLock<Arc<..>>`. An operation reads the pointer once and keeps that snapshot
//! (and the member adapters in it) for its whole call; a reload builds a new
//! snapshot from the document the composition root read and swaps the pointer in.
//!
//! The federation crate never reads a file and never builds an adapter. The
//! composition root implements [`PoolReloader`] (document -> members) and
//! [`PlacementFactory`] (pool -> chooser); this module owns the diff, the catalog
//! sync with its epoch bump, the capacity hand-over and the swap.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};

use s3drive_capacity::PoolLimits;
use s3drive_pool::{MemberId, MemberSpec, Placement, Pool};
use s3drive_storage::ObjectStore;
use thiserror::Error;

use crate::{FederatedStore, MemberStore, Shared, StoreError, StoreState};

/// How often a store that has a reloader looks at the document, when nobody set
/// another window. There is no timer: the check rides the next store call.
pub const RELOAD_EVERY_MS: u64 = 2_000;

/// A pool document that was just read, with an adapter for every member it names
/// and the capacity limits the same document states.
pub struct PoolDocument {
    /// The validated pool description. Its `epoch` is ignored: the store owns the
    /// epoch and reads it from the catalog.
    pub pool: Pool,
    /// One adapter per member, the same set the pool describes.
    pub members: Vec<(MemberSpec, Arc<dyn ObjectStore>)>,
    /// The capacity knobs from the same document (the pool-wide reserve included).
    pub limits: PoolLimits,
}

/// Where a running store gets an edited document from.
///
/// The store calls this on the reload window (and only when an operation finds
/// the window elapsed). Whatever the implementation returns is what the reload
/// applies; an implementation that has to read a file, decrypt keys or build
/// clients owns all of that here, which is why the federation crate can stay
/// free of file I/O.
pub trait PoolReloader: Send + Sync {
    /// Read the document as it is now.
    ///
    /// `Ok(None)` is "nothing changed since last time" — the cheap no-op a mount
    /// hits on almost every window. `Ok(Some(document))` is a candidate the
    /// store validates, diffs and applies. `Err(text)` is a sentence for the
    /// operator: the store keeps the member set it has.
    ///
    /// # Errors
    ///
    /// whatever the reader could not parse, validate or build, in words the
    /// operator can act on.
    fn reload(&self) -> Result<Option<PoolDocument>, String>;

    /// Say a sentence to the operator about a reload: an applied change, or a
    /// refusal. The store calls it once per new sentence, never for a repeated
    /// no-change window.
    fn announce(&self, _note: &str) {}
}

/// Rebuilds the placement chooser for a new pool description.
///
/// The chooser is a pure function of the pool's placement policy, its reserved
/// prefix and the epoch — and the epoch moves on every effective reload, so the
/// store asks for a fresh one. A store built without a factory runs, it just
/// refuses to reload a changed document.
pub trait PlacementFactory: Send + Sync {
    /// Build the chooser for `pool`.
    ///
    /// # Errors
    ///
    /// a sentence when the policy cannot be used at all.
    fn build(&self, pool: &Pool) -> Result<Arc<dyn Placement>, String>;
}

/// Why a candidate document was refused. In every case the store keeps the
/// member set, the policy and the epoch it had: a reload is all-or-nothing.
#[derive(Debug, Error)]
pub enum ReloadError {
    /// The document cannot replace the one the store runs (renamed pool, moved
    /// control member or reserved prefix, a member set the adapters do not match,
    /// a policy the placement engine refuses).
    #[error("{0}")]
    Document(String),
    /// The pool refuses the change because the old set still depends on it.
    #[error("{0}")]
    Refused(String),
    /// The catalog refused the member sync: a dropped member still holds copies
    /// or has work in flight, or two members describe one place.
    #[error("{0}")]
    Catalog(#[from] StoreError),
}

/// What one reload attempt changed, in names an operator can read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReloadReport {
    /// Was anything swapped? `false` means the document matched the running pool
    /// and nothing was written or bumped.
    pub applied: bool,
    /// The pool's name.
    pub pool: String,
    /// Members the new document adds.
    pub added: Vec<MemberId>,
    /// Members the new document drops.
    pub removed: Vec<MemberId>,
    /// Members whose description changed (limits, weight, mode, place, ...).
    pub changed: Vec<MemberId>,
    /// Did the placement policy change (or its epoch move)?
    pub placement_changed: bool,
    /// Did the replication policy change?
    pub replication_changed: bool,
    /// Did the capacity policy or a limit change?
    pub capacity_changed: bool,
    /// Did the metadata policy change?
    pub metadata_changed: bool,
    /// The epoch before this reload.
    pub previous_epoch: u64,
    /// The epoch after it (equal to `previous_epoch` when nothing applied).
    pub epoch: u64,
}

impl ReloadReport {
    /// One line for the operator, or the empty string when nothing changed.
    #[must_use]
    pub fn describe(&self) -> String {
        if !self.applied {
            return String::new();
        }
        let names = |ids: &[MemberId]| {
            ids.iter()
                .map(|id| id.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        };
        let mut bits: Vec<String> = Vec::new();
        if !self.added.is_empty() {
            bits.push(format!("added {}", names(&self.added)));
        }
        if !self.removed.is_empty() {
            bits.push(format!("removed {}", names(&self.removed)));
        }
        if !self.changed.is_empty() {
            bits.push(format!("changed {}", names(&self.changed)));
        }
        if self.placement_changed {
            bits.push("placement policy changed".to_owned());
        }
        if self.replication_changed {
            bits.push("replication policy changed".to_owned());
        }
        if self.capacity_changed {
            bits.push("capacity changed".to_owned());
        }
        if self.metadata_changed {
            bits.push("metadata policy changed".to_owned());
        }
        format!(
            "pool {}: reloaded — {}; epoch {} -> {}\n",
            self.pool,
            bits.join("; "),
            self.previous_epoch,
            self.epoch
        )
    }
}

impl FederatedStore {
    /// Apply a document to this running store, right now.
    ///
    /// The diff, the catalog sync (with its one epoch bump on an effective
    /// change), the capacity hand-over and the swap are one call; a refusal at
    /// any step leaves the old snapshot, the old catalog member rows and the old
    /// epoch exactly as they were.
    ///
    /// # Errors
    ///
    /// [`ReloadError::Document`] for a document that cannot replace the running
    /// one, [`ReloadError::Refused`] when a member still holds copies or work in
    /// flight, [`ReloadError::Catalog`] when the catalog itself refuses the sync.
    pub fn apply_reload(
        &self,
        document: PoolDocument,
        now_ms: u64,
    ) -> Result<ReloadReport, ReloadError> {
        apply(&self.shared, document, now_ms)
    }

    /// The TTL check an `ObjectStore` call runs first: every [`RELOAD_EVERY_MS`]
    /// (or whatever window was set) one call looks at the document, off the
    /// runtime worker, and applies what it finds. Cheap when there is no
    /// reloader, and when the document did not change.
    pub(crate) async fn maintain(&self) {
        let reloader = self
            .reloader
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let Some(reloader) = reloader else {
            return;
        };
        let now = crate::write::now_ms();
        let last = self.last_reload_check_ms.load(Ordering::Relaxed);
        let every = self.reload_every_ms.load(Ordering::Relaxed);
        if now.saturating_sub(last) < every {
            return;
        }
        if self.reloading.swap(true, Ordering::AcqRel) {
            // somebody else is already looking; this call carries on with what it has
            return;
        }
        self.last_reload_check_ms.store(now, Ordering::Relaxed);
        let shared = Arc::clone(&self.shared);
        let checked = tokio::task::spawn_blocking(move || {
            shared.reload_from(&*reloader, now);
        })
        .await;
        self.reloading.store(false, Ordering::Release);
        if let Err(error) = checked {
            tracing::warn!(%error, "the pool reload task died");
        }
    }
}

impl Shared {
    /// One reload window: ask the reloader, apply what it answered, announce the
    /// new sentence (never the same one twice).
    pub(crate) fn reload_from(&self, reloader: &dyn crate::PoolReloader, now_ms: u64) {
        match reloader.reload() {
            Ok(None) => {
                *self
                    .last_note
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) = None;
            }
            Ok(Some(document)) => match apply(self, document, now_ms) {
                Ok(report) => {
                    let note = report.describe();
                    *self
                        .last_reload
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner) = Some(report);
                    if note.is_empty() {
                        *self
                            .last_note
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner) = None;
                    } else {
                        self.announce(reloader, note);
                    }
                }
                Err(error) => self.announce(
                    reloader,
                    format!("pool reload refused: {error}; the running member set is unchanged\n"),
                ),
            },
            Err(message) => self.announce(
                reloader,
                format!("pool reload refused: {message}; the running member set is unchanged\n"),
            ),
        }
    }

    /// Say a sentence once: the same refusal on every window is one line, not a
    /// stream. A window that answers "nothing changed" clears the memory.
    fn announce(&self, reloader: &dyn crate::PoolReloader, note: String) {
        let mut last = self
            .last_note
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if last.as_deref() == Some(note.as_str()) {
            return;
        }
        tracing::info!(%note, "pool reload");
        reloader.announce(&note);
        *last = Some(note);
    }
}

/// The whole reload, behind one mutex so two windows cannot both diff against
/// the same old snapshot and bump twice.
fn apply(
    shared: &crate::Shared,
    document: PoolDocument,
    now_ms: u64,
) -> Result<ReloadReport, ReloadError> {
    let _serial = shared
        .apply_lock
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    let current = shared.snapshot();
    let old_pool = current.pool.as_ref();

    if document.pool.id != old_pool.id {
        return Err(ReloadError::Document(format!(
            "the document now describes pool {:?}, and this store serves {:?}: a rename is a \
             different catalog and needs a remount",
            document.pool.id.as_str(),
            old_pool.id.as_str()
        )));
    }
    if document.pool.reserved_prefix != old_pool.reserved_prefix {
        return Err(ReloadError::Document(format!(
            "the pool's reserved prefix changes from {:?} to {:?}; keys already written under \
             it would stop being control keys, so this needs a remount",
            old_pool.reserved_prefix, document.pool.reserved_prefix
        )));
    }
    if document.pool.metadata.control_member != old_pool.metadata.control_member {
        return Err(ReloadError::Document(format!(
            "the control member changes from {} to {}; the pool lock and the off-machine \
             records live on the old one, so this needs a remount",
            old_pool.metadata.control_member.as_str(),
            document.pool.metadata.control_member.as_str()
        )));
    }

    // adapters: exactly one per member, and it describes the same member the pool does
    let mut adapters: BTreeMap<MemberId, Arc<dyn ObjectStore>> = BTreeMap::new();
    for (spec, adapter) in &document.members {
        if adapters
            .insert(spec.id.clone(), Arc::clone(adapter))
            .is_some()
        {
            return Err(ReloadError::Document(format!(
                "the new document carries two adapters for member {:?}",
                spec.id.as_str()
            )));
        }
    }
    for spec in document.pool.members.iter() {
        let Some((provided, _)) = document.members.iter().find(|(s, _)| s.id == spec.id) else {
            return Err(ReloadError::Document(format!(
                "the new document names member {:?} in the pool and has no adapter for it",
                spec.id.as_str()
            )));
        };
        if provided != spec {
            return Err(ReloadError::Document(format!(
                "the adapter handed for member {:?} describes a different member than the pool \
                 document does",
                spec.id.as_str()
            )));
        }
    }
    for id in adapters.keys() {
        if document.pool.member(id).is_none() {
            return Err(ReloadError::Document(format!(
                "the new document has an adapter for member {:?} the pool does not describe",
                id.as_str()
            )));
        }
    }

    let limits_now = shared.capacity.limits();
    let mut candidate_pool = document.pool.clone();
    // the document does not carry an epoch: the store's current one is its own
    candidate_pool.epoch = old_pool.epoch;
    let limits_changed = document.limits != limits_now;
    let effective = candidate_pool != *old_pool || limits_changed;

    // what changed, in names an operator can read
    let old_ids: BTreeSet<&MemberId> = old_pool.members.iter().map(|member| &member.id).collect();
    let new_ids: BTreeSet<&MemberId> = candidate_pool
        .members
        .iter()
        .map(|member| &member.id)
        .collect();
    let added: Vec<MemberId> = new_ids
        .difference(&old_ids)
        .map(|id| (*id).clone())
        .collect();
    let removed: Vec<MemberId> = old_ids
        .difference(&new_ids)
        .map(|id| (*id).clone())
        .collect();
    let mut changed: Vec<MemberId> = Vec::new();
    for spec in candidate_pool.members.iter() {
        if let Some(old) = old_pool.member(&spec.id)
            && old != spec
        {
            changed.push(spec.id.clone());
        }
    }
    let placement_changed = candidate_pool.placement != old_pool.placement;
    let replication_changed = candidate_pool.replication != old_pool.replication;
    let capacity_changed = candidate_pool.capacity != old_pool.capacity || limits_changed;
    let metadata_changed = candidate_pool.metadata != old_pool.metadata;

    let report = ReloadReport {
        applied: false,
        pool: candidate_pool.id.as_str().to_owned(),
        added,
        removed,
        changed,
        placement_changed,
        replication_changed,
        capacity_changed,
        metadata_changed,
        previous_epoch: old_pool.epoch,
        epoch: old_pool.epoch,
    };
    if !effective {
        return Ok(report);
    }

    // a member that moves its place (endpoint, bucket, prefix, provider, region)
    // cannot still hold copies: the rows would point at a bucket that is not the
    // one the new adapter talks to
    for id in &report.changed {
        let (Some(old), Some(new)) = (old_pool.member(id), candidate_pool.member(id)) else {
            continue;
        };
        let place_moved = old.provider != new.provider
            || old.endpoint != new.endpoint
            || old.region != new.region
            || old.bucket != new.bucket
            || old.prefix != new.prefix;
        if place_moved {
            let work = shared.catalog.member_work(id.as_str())?;
            if work.locations > 0 {
                return Err(ReloadError::Refused(format!(
                    "member {:?} changes its bucket/endpoint/prefix while it still holds {} \
                     copy(ies); moving its place would orphan them — move the copies off it \
                     first, or keep its place and remount later",
                    id.as_str(),
                    work.locations
                )));
            }
        }
    }

    // a store without a factory cannot rebuild the chooser, and refusing here
    // costs no catalog write
    let factory = shared.placement_factory.as_ref().ok_or_else(|| {
        ReloadError::Document(
            "this store was built without a placement factory, so a changed pool document \
             cannot be put to work without a remount"
                .to_owned(),
        )
    })?;
    // the epoch the document is applied under: the next number. Building the
    // chooser before the catalog transaction means a factory refusal leaves the
    // catalog untouched too.
    let next_epoch = old_pool.epoch.checked_add(1).ok_or_else(|| {
        ReloadError::Document(format!(
            "the pool epoch is at {}, its largest value; bumping it would wrap and a decision \
             taken under the old epoch would look current",
            old_pool.epoch
        ))
    })?;
    candidate_pool.epoch = next_epoch;
    let mut placement = factory
        .build(&candidate_pool)
        .map_err(ReloadError::Document)?;

    // the epoch is bumped here, in the same transaction as the member sync: a
    // dropped member that still holds copies or work in flight refuses the whole
    // transaction, and nothing is written or bumped
    let sync = shared
        .catalog
        .sync_reload(&candidate_pool.members, now_ms, true)?;
    if sync.epoch != next_epoch {
        // another connection moved the catalog's counter since this store opened;
        // the catalog's number wins, and the chooser is rebuilt on it
        candidate_pool.epoch = sync.epoch;
        placement = factory
            .build(&candidate_pool)
            .map_err(ReloadError::Document)?;
    }

    // the new member map: an unchanged spec keeps its MemberStore (adapter
    // identity, health tracker, what a probe saw); an added or changed member
    // gets a fresh one, with the health the old store or catalog knew
    let registry = shared.catalog.members()?;
    let mut members = BTreeMap::new();
    for spec in candidate_pool.members.iter() {
        let Some(adapter) = adapters.remove(&spec.id) else {
            return Err(ReloadError::Document(format!(
                "the new document names member {:?} in the pool and has no adapter for it",
                spec.id.as_str()
            )));
        };
        let member = match current.members.get(&spec.id) {
            Some(old) if old.spec() == spec => Arc::clone(old),
            Some(old) => {
                let fresh = MemberStore::new(spec.clone(), adapter);
                fresh.set_health(old.health());
                Arc::new(fresh)
            }
            None => {
                let fresh = MemberStore::new(spec.clone(), adapter);
                if let Some(row) = registry.iter().find(|row| row.id == spec.id.as_str())
                    && let Some(health) = crate::health_from_row(&row.health)
                {
                    fresh.set_health(health);
                }
                Arc::new(fresh)
            }
        };
        members.insert(spec.id.clone(), member);
    }

    // the capacity source reads the document's limits from now on; only after
    // every refusal is behind us, and right before the pointer moves, so nobody
    // can see new limits with the old member set
    shared
        .capacity
        .reconfigure(&candidate_pool, &document.limits);
    shared.swap(StoreState {
        pool: Arc::new(candidate_pool),
        members,
        placement,
    });

    Ok(ReloadReport {
        applied: true,
        epoch: sync.epoch,
        ..report
    })
}
