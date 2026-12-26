//! The fleet: one member store per configured member, built once and swapped whole.
//!
//! Construction is the point where a broken pool becomes a typed error instead of a
//! first-request surprise: every member the document names must have exactly one
//! adapter whose description matches, no adapter may name a member the document does
//! not have, and the pinned control member must be a real member whose adapter
//! confirms conditional writes. A fleet that exists therefore has every member, the
//! control adapter and a capability answer that is a promise.
//!
//! The current state — the pool description (epoch included) and the map of member
//! stores — sits behind one `RwLock<Arc<FleetState>>`. Readers clone the pointer under a
//! short lock and work against that snapshot; a reload builds a fresh state and swaps
//! the pointer, so nobody ever sees half of the old member set and half of the new one.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use s3drive_pool::{MemberId, MemberLifecycle, MemberSpec, Pool, PoolError};
use s3drive_storage::{Capabilities, ObjectStore};
use thiserror::Error;

use crate::MemberStore;
use crate::caps::{self, MemberFacts};
use crate::reload::{PoolReloader, RELOAD_EVERY_MS, ReloadError, ReloadReport};

/// Why a fleet could not be built or reloaded.
/// `#[error]` carries the message; the enum is exempt from per-variant docs.
#[allow(missing_docs)]
#[derive(Debug, Error)]
pub enum FleetError {
    #[error("the pool names member {0}, but no adapter was given for it")]
    MissingMember(MemberId),
    #[error("an adapter was given for member {0}, which the pool does not describe")]
    UnknownMember(MemberId),
    #[error("two adapters were given for member {0}")]
    DuplicateMember(MemberId),
    #[error("the adapter was given a different description for member {0} than the pool names")]
    SpecMismatch(MemberId),
    #[error("the control member is not usable: {0}")]
    ControlMemberNotUsable(String),
    #[error("the pool has no capability the operation needs: {0}")]
    CapabilityMissing(&'static str),
    #[error("the pool document is not valid: {0}")]
    Pool(#[from] PoolError),
    #[error(transparent)]
    Reload(#[from] ReloadError),
}

/// Builds a [`Fleet`], refusing a pool description it cannot honour.
pub struct FleetBuilder {
    pool: Pool,
    control: MemberId,
    members: Vec<(MemberSpec, Arc<dyn ObjectStore>)>,
}

impl FleetBuilder {
    /// Add the adapter for one member. The spec must be the pool's own entry for that
    /// id; [`Self::build`] checks it.
    #[must_use]
    pub fn member(mut self, spec: MemberSpec, store: Arc<dyn ObjectStore>) -> Self {
        self.members.push((spec, store));
        self
    }

    /// Add several adapters at once, in any order.
    #[must_use]
    pub fn members(
        mut self,
        members: impl IntoIterator<Item = (MemberSpec, Arc<dyn ObjectStore>)>,
    ) -> Self {
        self.members.extend(members);
        self
    }

    /// Finish the fleet.
    ///
    /// The checks run in this order, and none of them touches a bucket: the pool
    /// document validates, every member has exactly one matching adapter, no adapter is
    /// extra, and the pinned control member confirms conditional writes in both the
    /// document and its adapter.
    ///
    /// # Errors
    /// - [`FleetError::MissingMember`] when a member the pool names has no adapter.
    /// - [`FleetError::UnknownMember`] when an adapter names a member the pool lacks.
    /// - [`FleetError::DuplicateMember`] when one member has two adapters.
    /// - [`FleetError::SpecMismatch`] when an adapter's spec differs from the pool's.
    /// - [`FleetError::ControlMemberNotUsable`] when the pinned control member is not
    ///   a member, disagrees with the pool's metadata pin, or its spec or adapter does
    ///   not confirm conditional writes.
    /// - [`FleetError::Pool`] when the pool description itself does not validate.
    pub fn build(self) -> Result<Fleet, FleetError> {
        self.pool.validate()?;
        let mut adapters = check_adapters(&self.pool, &self.members)?;
        check_control(&self.pool, &self.control, &adapters)?;

        let mut members = BTreeMap::new();
        for spec in self.pool.members.iter() {
            let Some(store) = adapters.remove(&spec.id) else {
                return Err(FleetError::MissingMember(spec.id.clone()));
            };
            let member = Arc::new(MemberStore::new(spec.clone(), store));
            members.insert(spec.id.clone(), member);
        }
        let state = FleetState {
            pool: Arc::new(self.pool),
            members,
        };
        Ok(Fleet {
            state: RwLock::new(Arc::new(state)),
            control: self.control,
            apply_lock: Mutex::new(()),
            reloader: RwLock::new(None),
            last_check_ms: AtomicU64::new(0),
            reload_every_ms: AtomicU64::new(RELOAD_EVERY_MS),
            reloading: AtomicBool::new(false),
            last_reload: Mutex::new(None),
            last_note: Mutex::new(None),
        })
    }
}

/// One immutable snapshot of what the fleet is: the pool description and its members.
///
/// A reload builds a new one and swaps the pointer. An operation that already cloned
/// the old `Arc` finishes against the member set it started with.
pub(crate) struct FleetState {
    pub(crate) pool: Arc<Pool>,
    pub(crate) members: BTreeMap<MemberId, Arc<MemberStore>>,
}

/// One pool's member transports, their observed state and the pinned control member.
///
/// Cheap to share behind an `Arc`; every accessor clones an `Arc<MemberStore>` or the
/// state pointer under a short lock and never holds it across I/O.
pub struct Fleet {
    pub(crate) state: RwLock<Arc<FleetState>>,
    pub(crate) control: MemberId,
    /// Serializes reloads so two windows cannot both diff against the same old state
    /// and bump the epoch twice.
    pub(crate) apply_lock: Mutex<()>,
    pub(crate) reloader: RwLock<Option<Arc<dyn PoolReloader>>>,
    pub(crate) last_check_ms: AtomicU64,
    pub(crate) reload_every_ms: AtomicU64,
    pub(crate) reloading: AtomicBool,
    pub(crate) last_reload: Mutex<Option<ReloadReport>>,
    pub(crate) last_note: Mutex<Option<String>>,
}

impl Fleet {
    /// Start building the fleet for `pool`, pinning `control` as the control member.
    ///
    /// `control` must be the member the pool's metadata pins as well as a real member
    /// that confirms conditional writes; [`FleetBuilder::build`] refuses otherwise.
    #[must_use]
    pub fn builder(pool: Pool, control: MemberId) -> FleetBuilder {
        FleetBuilder {
            pool,
            control,
            members: Vec::new(),
        }
    }

    /// The current immutable snapshot.
    pub(crate) fn snapshot(&self) -> Arc<FleetState> {
        self.state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The member with this id, as the current snapshot holds it.
    #[must_use]
    pub fn member(&self, id: &MemberId) -> Option<Arc<MemberStore>> {
        self.snapshot().members.get(id).cloned()
    }

    /// Every member of the current snapshot, in id order.
    #[must_use]
    pub fn members(&self) -> Vec<Arc<MemberStore>> {
        self.snapshot().members.values().cloned().collect()
    }

    /// The member the pool pinned for control objects.
    #[must_use]
    pub fn control_member(&self) -> &MemberId {
        &self.control
    }

    /// The pinned control member's adapter, while that member can still serve it.
    ///
    /// The pointer is the one given to the builder: a reload that keeps the control
    /// member's description keeps the very same [`MemberStore`], adapter and health
    /// tracker included. `None` only when the control member reached `detached` and
    /// therefore serves nothing.
    #[must_use]
    pub fn control_store(&self) -> Option<Arc<dyn ObjectStore>> {
        let state = self.snapshot();
        let member = state.members.get(&self.control)?;
        if member.lifecycle() == MemberLifecycle::Detached {
            return None;
        }
        Some(Arc::clone(member.store()))
    }

    /// What the fleet may honestly claim, synthesised over the members of the current
    /// snapshot. See [`crate::synthesise`] for the per-field rule.
    #[must_use]
    pub fn capabilities(&self) -> Capabilities {
        let state = self.snapshot();
        let members: Vec<Arc<MemberStore>> = state.members.values().cloned().collect();
        let facts: Vec<MemberFacts<'_>> = members
            .iter()
            .map(|member| MemberFacts::of(member.as_ref()))
            .collect();
        caps::synthesise(&facts)
    }

    /// The pool description the fleet currently runs under, epoch included.
    #[must_use]
    pub fn pool(&self) -> Arc<Pool> {
        Arc::clone(&self.snapshot().pool)
    }

    /// The membership epoch, bumped by one on every effective reload.
    #[must_use]
    pub fn membership_epoch(&self) -> u64 {
        self.snapshot().pool.epoch
    }
}

/// Check that `provided` matches `pool` member for member, returning the adapters by
/// member id. Used by build and by reload; the error is worded for an operator.
pub(crate) fn check_adapters(
    pool: &Pool,
    provided: &[(MemberSpec, Arc<dyn ObjectStore>)],
) -> Result<BTreeMap<MemberId, Arc<dyn ObjectStore>>, FleetError> {
    let mut adapters: BTreeMap<MemberId, Arc<dyn ObjectStore>> = BTreeMap::new();
    for (spec, store) in provided {
        let Some(named) = pool.member(&spec.id) else {
            return Err(FleetError::UnknownMember(spec.id.clone()));
        };
        if *named != *spec {
            return Err(FleetError::SpecMismatch(spec.id.clone()));
        }
        if adapters
            .insert(spec.id.clone(), Arc::clone(store))
            .is_some()
        {
            return Err(FleetError::DuplicateMember(spec.id.clone()));
        }
    }
    for spec in pool.members.iter() {
        if !adapters.contains_key(&spec.id) {
            return Err(FleetError::MissingMember(spec.id.clone()));
        }
    }
    Ok(adapters)
}

/// Check that `control` is the pool's pinned member and can do the control plane's job:
/// confirmed conditional writes in the document and in its adapter.
pub(crate) fn check_control(
    pool: &Pool,
    control: &MemberId,
    adapters: &BTreeMap<MemberId, Arc<dyn ObjectStore>>,
) -> Result<(), FleetError> {
    if pool.metadata.control_member != *control {
        return Err(FleetError::ControlMemberNotUsable(format!(
            "the fleet is asked to pin {control}, but the pool document pins {} as its control \
             member",
            pool.metadata.control_member
        )));
    }
    let Some(spec) = pool.member(control) else {
        return Err(FleetError::ControlMemberNotUsable(format!(
            "control member {control} is not a member of this pool"
        )));
    };
    if !spec.conditional_writes.is_confirmed() {
        return Err(FleetError::ControlMemberNotUsable(format!(
            "control member {control} has conditional_writes = {} in the pool document; the \
             control plane needs a member that confirms If-Match/If-None-Match",
            spec.conditional_writes
        )));
    }
    let Some(store) = adapters.get(control) else {
        return Err(FleetError::MissingMember(control.clone()));
    };
    let writes = store.capabilities().conditional_writes;
    if !writes.is_confirmed() {
        return Err(FleetError::ControlMemberNotUsable(format!(
            "control member {control}'s adapter reports conditional_writes = {writes:?}; the \
             control plane needs a confirmed adapter, not a hoped-for one"
        )));
    }
    Ok(())
}
