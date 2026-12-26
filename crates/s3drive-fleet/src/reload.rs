//! Reloading a running fleet from an edited document.
//!
//! The fleet holds one immutable snapshot of "what the pool is" behind an
//! `RwLock<Arc<FleetState>>`. An operation reads the pointer once and keeps that
//! snapshot for its whole call; a reload builds a new snapshot from the document the
//! composition root read and swaps the pointer in.
//!
//! The crate never reads a file and never builds an adapter. The composition root
//! implements [`PoolReloader`] (document -> pool + members); this module owns the
//! diff, the epoch bump and the swap. Nothing here talks to a bucket or a catalog: a
//! reload is a pure state transition, so it can be tested without either.
//!
//! ## The rules
//!
//! * Identity — pool id, reserved prefix and the pinned control member — cannot change
//!   without a remount: everything already written assumes them. A document that
//!   changes one is refused as [`ReloadError::Document`].
//! * Adapters must match the new pool exactly: one per member, the same description,
//!   nothing extra. The same [`crate::fleet::check_adapters`] as build runs here.
//! * A member that moves its place (provider, endpoint, region, bucket, prefix) while
//!   keeping its id is refused as [`ReloadError::Refused`]: without a catalog the
//!   fleet cannot prove the member holds no pieces or control keys, and moving its
//!   place could orphan them. Keep the place and remount, or take the id out and add
//!   a new member.
//! * An unchanged member keeps its [`crate::MemberStore`] — adapter pointer, health
//!   tracker and lifecycle included. A changed member gets a fresh store with its
//!   previous health seeded; an added member starts healthy and attached.
//! * The epoch bumps by exactly one per effective change. A document identical to the
//!   running pool (its own `epoch` field is ignored — the fleet owns the counter) is a
//!   no-op: no write, no bump, no swap.
//! * All-or-nothing: any refusal happens before the pointer moves, so the old member
//!   set, pool and epoch are still exactly what they were.
//!
//! ## No timer
//!
//! A caller that wants reload-on-edit sets a reloader and calls
//! [`Fleet::check_reload`] at the top of an operation. The call checks the TTL window
//! ([`RELOAD_EVERY_MS`], or whatever [`Fleet::set_reload_every_ms`] set), asks the
//! reloader and applies what it answers. There is no background task and no clock read
//! inside the fleet: `now_ms` comes from the caller.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};

use s3drive_pool::{MemberId, MemberSpec, Pool};
use s3drive_storage::{Capabilities, ObjectStore};
use thiserror::Error;

use crate::Fleet;
use crate::MemberStore;
use crate::caps::{MemberFacts, synthesise};
use crate::fleet::{FleetError, FleetState, check_adapters, check_control};

/// How often a fleet that has a reloader looks at the document, when nobody set
/// another window. There is no timer: the check rides the next caller-provided
/// `now_ms`.
pub const RELOAD_EVERY_MS: u64 = 2_000;

/// A pool document that was just read, with an adapter for every member it names.
///
/// The document's own `epoch` field is ignored: the fleet owns the membership counter
/// and reads it from the running snapshot, never from the document.
#[derive(Clone)]
pub struct FleetDocument {
    /// The validated pool description.
    pub pool: Pool,
    /// One adapter per member, the same set the pool describes.
    pub members: Vec<(MemberSpec, Arc<dyn ObjectStore>)>,
}

impl FleetDocument {
    /// Pair a pool description with the adapters for its members.
    #[must_use]
    pub fn new(pool: Pool, members: Vec<(MemberSpec, Arc<dyn ObjectStore>)>) -> Self {
        Self { pool, members }
    }
}

/// Where a running fleet gets an edited document from.
///
/// The fleet calls this on the reload window (and only when the caller's `now_ms` says
/// the window elapsed). Whatever the implementation returns is what the reload applies;
/// an implementation that has to read a file, decrypt keys or build clients owns all of
/// that here, which is why the fleet crate stays free of file I/O.
pub trait PoolReloader: Send + Sync {
    /// Read the document as it is now.
    ///
    /// `Ok(None)` is "nothing changed since last time" — the cheap no-op a mount hits on
    /// almost every window. `Ok(Some(document))` is a candidate the fleet validates,
    /// diffs and applies. `Err(text)` is a sentence for the operator: the fleet keeps the
    /// member set it has.
    ///
    /// # Errors
    ///
    /// whatever the reader could not parse, validate or build, in words the operator
    /// can act on.
    fn reload(&self) -> Result<Option<FleetDocument>, String>;

    /// Say a sentence to the operator about a reload: an applied change, or a refusal.
    /// The fleet calls it once per new sentence, never for a repeated no-change window
    /// or a repeated identical refusal.
    fn announce(&self, _note: &str) {}
}

/// Why a candidate document was refused. In every case the fleet keeps the member set,
/// the pool description and the epoch it had: a reload is all-or-nothing.
/// `#[error]` carries the message; the enum is exempt from per-variant docs.
#[allow(missing_docs)]
#[derive(Debug, Error)]
pub enum ReloadError {
    /// The document cannot replace the one the fleet runs: renamed pool, changed
    /// reserved prefix or control member, an adapter set that does not match the pool,
    /// a control member that is not usable, or an epoch that would wrap.
    #[error("{0}")]
    Document(String),
    /// The fleet refuses the change because the running set still depends on it: a
    /// member that keeps its id but moves its place.
    #[error("{0}")]
    Refused(String),
}

/// What one reload attempt changed, in names an operator can read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReloadReport {
    /// Was anything swapped? `false` means the document matched the running pool and
    /// nothing was written or bumped.
    pub applied: bool,
    /// The pool's name.
    pub pool: String,
    /// Members the new document adds.
    pub added: Vec<MemberId>,
    /// Members the new document drops.
    pub removed: Vec<MemberId>,
    /// Members whose description changed (limits, weight, mode, place, ...).
    pub changed: Vec<MemberId>,
    /// Did the synthesised capabilities change across the swap?
    pub capabilities_changed: bool,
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
        if self.capabilities_changed {
            bits.push("capabilities changed".to_owned());
        }
        if bits.is_empty() {
            bits.push("pool description changed".to_owned());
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

impl Fleet {
    /// Where a TTL-driven reload reads its document from.
    pub fn set_reloader(&self, reloader: Arc<dyn PoolReloader>) {
        *self
            .reloader
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(reloader);
    }

    /// Set the reload window in milliseconds. Zero means "every check looks".
    pub fn set_reload_every_ms(&self, every_ms: u64) {
        self.reload_every_ms.store(every_ms, Ordering::Relaxed);
    }

    /// The last applied reload report, if a reload applied anything yet.
    #[must_use]
    pub fn last_reload(&self) -> Option<ReloadReport> {
        self.last_reload
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Apply a document to this running fleet, right now.
    ///
    /// The diff, the epoch bump and the swap are one call; a refusal at any step leaves
    /// the old snapshot and the old epoch exactly as they were. `now_ms` is accepted so
    /// callers have one shape for direct and TTL reloads; the fleet writes no rows and
    /// does not read it.
    ///
    /// # Errors
    ///
    /// [`ReloadError::Document`] for a document that cannot replace the running one,
    /// [`ReloadError::Refused`] when a member keeps its id but moves its place.
    pub fn apply_reload(
        &self,
        document: &FleetDocument,
        now_ms: u64,
    ) -> Result<ReloadReport, ReloadError> {
        let _ = now_ms;
        let report = self.apply_reload_locked(document)?;
        if report.applied {
            *self
                .last_reload
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = Some(report.clone());
        }
        Ok(report)
    }

    /// The TTL check an operation runs at its top: every [`RELOAD_EVERY_MS`] (or
    /// whatever window was set) one caller asks the reloader and applies what it
    /// answers.
    ///
    /// Returns `None` when there is no reloader, the window has not elapsed, another
    /// check is already running, or the reloader said "nothing changed". Otherwise the
    /// reload outcome: `Some(Ok(report))` (a no-op document is still a report with
    /// `applied == false`), or `Some(Err(error))` when the document was refused. The
    /// same refusal sentence is announced once, not on every window.
    pub fn check_reload(&self, now_ms: u64) -> Option<Result<ReloadReport, ReloadError>> {
        let reloader = self
            .reloader
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()?;
        let last = self.last_check_ms.load(Ordering::Relaxed);
        let every = self.reload_every_ms.load(Ordering::Relaxed);
        if now_ms.saturating_sub(last) < every {
            return None;
        }
        if self.reloading.swap(true, Ordering::AcqRel) {
            return None;
        }
        self.last_check_ms.store(now_ms, Ordering::Relaxed);

        let outcome = match reloader.reload() {
            Ok(None) => {
                *self
                    .last_note
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) = None;
                None
            }
            Ok(Some(document)) => match self.apply_reload(&document, now_ms) {
                Ok(report) => {
                    let note = report.describe();
                    if note.is_empty() {
                        *self
                            .last_note
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner) = None;
                    } else {
                        self.announce(&reloader, note);
                    }
                    Some(Ok(report))
                }
                Err(error) => {
                    self.announce(
                        &reloader,
                        format!(
                            "pool reload refused: {error}; the running member set is unchanged\n"
                        ),
                    );
                    Some(Err(error))
                }
            },
            Err(message) => {
                let error = ReloadError::Document(message);
                self.announce(
                    &reloader,
                    format!("pool reload refused: {error}; the running member set is unchanged\n"),
                );
                Some(Err(error))
            }
        };
        self.reloading.store(false, Ordering::Release);
        outcome
    }

    /// Say a sentence once: the same refusal on every window is one line, not a stream.
    /// A window that answers "nothing changed" clears the memory.
    fn announce(&self, reloader: &Arc<dyn PoolReloader>, note: String) {
        let mut last = self
            .last_note
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if last.as_deref() == Some(note.as_str()) {
            return;
        }
        reloader.announce(&note);
        *last = Some(note);
    }

    fn apply_reload_locked(&self, document: &FleetDocument) -> Result<ReloadReport, ReloadError> {
        let _serial = self
            .apply_lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let current = self.snapshot();
        let old_pool = current.pool.as_ref();

        document.pool.validate().map_err(|error| {
            ReloadError::Document(format!("the new pool document is not valid: {error}"))
        })?;
        if document.pool.id != old_pool.id {
            return Err(ReloadError::Document(format!(
                "the document now describes pool {:?}, and this fleet serves {:?}: a rename is a \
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
                "the control member changes from {} to {}; the pool lock and the control keys \
                 live on the old one, so this needs a remount",
                old_pool.metadata.control_member.as_str(),
                document.pool.metadata.control_member.as_str()
            )));
        }

        // adapters: exactly one per member, each describing the same member the pool
        // does, and the control adapter still confirming conditions; the same checks
        // build runs, worded for an operator
        let mut adapters = check_adapters(&document.pool, &document.members).map_err(doc_error)?;
        check_control(&document.pool, &self.control, &adapters).map_err(doc_error)?;

        let mut candidate_pool = document.pool.clone();
        // the document does not carry an epoch: the fleet's current one is its own
        candidate_pool.epoch = old_pool.epoch;
        let effective = candidate_pool != *old_pool;

        let old_ids: BTreeSet<&MemberId> =
            old_pool.members.iter().map(|member| &member.id).collect();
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
        let report = ReloadReport {
            applied: false,
            pool: candidate_pool.id.as_str().to_owned(),
            added,
            removed,
            changed,
            capabilities_changed: false,
            previous_epoch: old_pool.epoch,
            epoch: old_pool.epoch,
        };
        if !effective {
            return Ok(report);
        }

        // a member that keeps its id but moves its place: pieces and control keys
        // recorded for it point at the old place, and the fleet has no catalog to
        // prove there are none. Refuse rather than orphan them silently.
        for id in &report.changed {
            let (Some(older), Some(newer)) = (old_pool.member(id), candidate_pool.member(id))
            else {
                continue;
            };
            let place_moved = older.provider != newer.provider
                || older.endpoint != newer.endpoint
                || older.region != newer.region
                || older.bucket != newer.bucket
                || older.prefix != newer.prefix;
            if place_moved {
                return Err(ReloadError::Refused(format!(
                    "member {id} changes its provider/endpoint/region/bucket/prefix while keeping \
                     its id; pieces or control keys recorded for it would point at the old place \
                     and the fleet cannot prove it holds none — keep its place and remount later, \
                     or remove the member and add a new one under another id"
                )));
            }
        }

        let next_epoch = old_pool.epoch.checked_add(1).ok_or_else(|| {
            ReloadError::Document(format!(
                "the membership epoch is at {}, its largest value; bumping it would wrap and a \
                 decision taken under the old epoch would look current",
                old_pool.epoch
            ))
        })?;
        candidate_pool.epoch = next_epoch;

        let old_caps = caps_of(&current.members);
        // the new member map: an unchanged spec keeps its MemberStore (adapter
        // identity, health tracker, lifecycle); a changed member gets a fresh one with
        // its previous health seeded; an added member starts healthy and attached
        let mut members: BTreeMap<MemberId, Arc<MemberStore>> = BTreeMap::new();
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
                None => Arc::new(MemberStore::new(spec.clone(), adapter)),
            };
            members.insert(spec.id.clone(), member);
        }
        let new_caps = caps_of(&members);
        let capabilities_changed = old_caps != new_caps;

        let state = FleetState {
            pool: Arc::new(candidate_pool),
            members,
        };
        *self.state.write().unwrap_or_else(PoisonError::into_inner) = Arc::new(state);

        Ok(ReloadReport {
            applied: true,
            capabilities_changed,
            epoch: next_epoch,
            ..report
        })
    }
}

fn doc_error(error: FleetError) -> ReloadError {
    ReloadError::Document(error.to_string())
}

fn caps_of(members: &BTreeMap<MemberId, Arc<MemberStore>>) -> Capabilities {
    let list: Vec<Arc<MemberStore>> = members.values().cloned().collect();
    let facts: Vec<MemberFacts<'_>> = list
        .iter()
        .map(|member| MemberFacts::of(member.as_ref()))
        .collect();
    synthesise(&facts)
}
