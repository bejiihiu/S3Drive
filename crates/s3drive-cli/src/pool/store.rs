//! The pool store these verbs run over: the member adapters, the catalog and the
//! federated view, assembled the way a mount assembles them.
//!
//! Four verbs (`rebalance`, `repair`, `verify`, `import`) and the member
//! lifecycle (`drain`, `detach`) need to *talk to the members*, not just read the
//! ledger. That means the real thing: one `ObjectStore` per member, one catalog
//! connection, the federated store over both, and a mover context that shares the
//! same connection, so a move and a metadata write cannot disagree about what the
//! pool holds.
//!
//! ## One assembly
//!
//! The assembly itself is `crate::engine::pool::open` -- the function a mount
//! calls. This module only adds what the verbs need on top of it: a `MoveCtx` over
//! the same catalog and the same member adapters, and the report reads. There is
//! no store builder here, and no capacity source of its own: the federated store
//! admits writes against the *live* ledger view a mount enforces, so a CLI that
//! says "there is room" and a volume that refuses the write cannot disagree.
//!
//! ## The seam for tests
//!
//! A pool verb is handed its member adapters through
//! [`crate::engine::pool::Adapters`], the same trait the mount's fleet is built
//! through. Production passes [`crate::engine::pool::Providers`], which builds a
//! `provider-s3` client from the member's document entry and its sealed keys. A
//! test passes a fake fleet, which is the only way to exercise "this member lost a
//! copy" or "that one refuses the third part" without a network.
//!
//! ## What is read from where
//!
//! Reports read the catalog through [`super::catalog::Catalog`] -- a plain sqlite
//! connection, no file creation -- exactly like `pool status` does. Writes and
//! member calls go through the federated store and the mover, which share the
//! pool's one `PoolCatalog`. Two connections on one WAL file is the arrangement
//! the rest of this module tree already uses.
//!
//! ## Exit 3
//!
//! A store that cannot be opened here (no catalog directory, a schema from a newer
//! build, a member whose keys will not open) leaves with **3**: the code this
//! binary already uses for "the machinery this command needs is not available on
//! this machine". It is not one of the five pool codes (20-24), and none of them
//! means "the store would not open".

mod adapters;

pub(crate) use crate::engine::pool::{Adapters, Providers};
pub(crate) use adapters::Unavailable;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use s3drive_capacity::{MemberCapacity, PoolLimits, free_of};
use s3drive_catalog::federation::model::MemberRow;
use s3drive_config::{Config, PoolConfig};
use s3drive_core::ChecksumAlgorithm;
use s3drive_federation::{CatalogHandle, FederatedStore};
use s3drive_pool::{
    HealthOutcome, MemberHealth, MemberId, MemberLifecycle, MemberSpec, PlacementCandidate, Pool,
};
use s3drive_rebalancer::{CallObserver, CallOutcome};
use s3drive_storage::BoxFuture;

use super::catalog::{self, Facts};
use super::error::PoolError;
use super::{Context, Report, capacity, shown};
use crate::engine::{Layout, pool as assembly};
use crate::error::CliError;

/// One member as the catalog records it right now, not as the document wishes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MemberState {
    /// the member.
    pub id: MemberId,
    /// what the last probe or caller observed.
    pub health: MemberHealth,
    /// where it sits in the remove-it-safely story.
    pub lifecycle: MemberLifecycle,
}

/// The assembled pool, plus what a verb drives it with.
///
/// Everything the store *is* lives in [`assembly::Assembly`] -- the same value a
/// mount puts a volume on. This type adds the two things only a `pool` command
/// needs: the document table it reads weights and modes from, and the mover
/// context that executes a move over the assembly's own catalog and adapters.
pub(crate) struct Store {
    /// the document's table, for weights, modes and the member prefixes.
    config: PoolConfig,
    /// the store itself: catalog, fleet, capacity view, federated store.
    assembly: assembly::Assembly,
    /// the shared connection, for the lifecycle write.
    handle: CatalogHandle,
    /// one move's context: the members and the catalog the mover writes.
    ctx: s3drive_rebalancer::MoveCtx,
}

impl Store {
    /// Open the pool store for one document.
    ///
    /// The order is what makes it safe: the catalog is opened (and migrated)
    /// first, the members are registered through the federated store's own
    /// `sync_members`, and only then does anything route a key. All of that is
    /// [`crate::engine::pool::open`] -- the door a mount goes through -- and this
    /// function adds only the mover context the verbs execute through.
    ///
    /// # Errors
    ///
    /// [`OpenError::Unavailable`] when the store cannot be opened on this machine,
    /// [`OpenError::Document`] (exit 20) when the document does not resolve into a
    /// pool.
    pub(crate) fn open(
        context: &Context,
        config: &Config,
        adapters: &dyn Adapters,
    ) -> Result<Self, OpenError> {
        let Some(pool_config) = config.pool.clone() else {
            return Err(OpenError::Document(PoolError::Document(format!(
                "{} has no [pool] table; `s3drive pool create <name> ...` writes one",
                context.config_path.display()
            ))));
        };
        let layout = Layout::under(context.data_dir.clone());
        let assembly = assembly::open(
            &pool_config.name,
            &pool_config,
            config,
            &layout,
            context.now_ms,
            adapters,
        )
        .map_err(|error| match error {
            assembly::AssemblyError::Document(text) => {
                OpenError::Document(PoolError::Document(text))
            }
            assembly::AssemblyError::Unavailable(text) => {
                OpenError::Unavailable(Unavailable::new(text))
            }
        })?;

        let handle = CatalogHandle::from_shared(Arc::clone(assembly.catalog()));
        // the same member adapters the store routes through: a move and a write
        // cannot disagree about which member a key lives on, nor about its health
        let mut ctx = s3drive_rebalancer::MoveCtx::new(
            Arc::clone(assembly.catalog()),
            move_options(&pool_config),
        )
        .with_observer(Arc::new(StoreCalls {
            store: Arc::clone(assembly.store()),
        }));
        for member in assembly.members() {
            ctx = ctx.with_member(
                member.spec.id.as_str().to_owned(),
                Arc::clone(&member.store),
            );
        }
        // a drop reads the copy count and failure-domain promise from the pool
        let ctx = ctx.with_pool(assembly.pool().clone());

        Ok(Self {
            config: pool_config,
            assembly,
            handle,
            ctx,
        })
    }

    /// The pool as the document describes it.
    pub(crate) fn pool(&self) -> &Pool {
        self.assembly.pool()
    }

    /// The document table behind it (weights, limits, mode).
    pub(crate) fn config(&self) -> &PoolConfig {
        &self.config
    }

    /// The capacity limits the document states, in the arithmetic's shape.
    pub(crate) fn limits(&self) -> &PoolLimits {
        self.assembly.limits()
    }

    /// The federated store `import` and `verify` run over.
    pub(crate) fn federation(&self) -> &FederatedStore {
        self.assembly.store().as_ref()
    }

    /// The mover context a rebalance, a repair or a drain executes through.
    pub(crate) fn mover(&self) -> &s3drive_rebalancer::MoveCtx {
        &self.ctx
    }

    /// Where the catalog file is.
    pub(crate) fn path(&self) -> &Path {
        self.assembly.catalog_path()
    }

    /// The catalog as a report needs it, read without creating anything.
    ///
    /// # Errors
    ///
    /// a catalog that exists and will not be read.
    pub(crate) fn facts(&self) -> Result<Facts, CliError> {
        match catalog::Catalog::open(self.path())? {
            Some(catalog) => catalog.facts(),
            None => Ok(Facts::default()),
        }
    }

    /// Every member's health and lifecycle, from the catalog rows.
    ///
    /// The document is not the source: a member a probe measured as `degraded`
    /// stays degraded for planning, and a member a drain moved to `draining` is not
    /// a destination any more.
    ///
    /// # Errors
    ///
    /// a row this build cannot read.
    pub(crate) fn states(&self, facts: &Facts) -> Result<BTreeMap<String, MemberState>, CliError> {
        let mut states = BTreeMap::new();
        for row in &facts.members {
            states.insert(row.id.clone(), state_of(row)?);
        }
        Ok(states)
    }

    /// One member's state, or a refusal naming it.
    ///
    /// # Errors
    ///
    /// the member is not in the catalog (never registered), or its row is
    /// unreadable.
    pub(crate) fn state(&self, facts: &Facts, id: &str) -> Result<MemberState, CliError> {
        match facts.member(id) {
            Some(row) => state_of(row),
            None => Err(CliError::message(format!(
                "the pool catalog at {} does not know a member {id:?}; the document names it, so \
                 open the store once (`s3drive pool status`) to register it",
                shown(self.path())
            ))),
        }
    }

    /// Move one member along its lifecycle, refusing a jump the pool crate does not
    /// allow.
    ///
    /// The transition table is the pool crate's (`MemberLifecycle::advance`); this
    /// is only where it lands in the catalog. A member reaching `detached` gets its
    /// `detached_at_ms` stamped in the same statement.
    ///
    /// # Errors
    ///
    /// the jump is not legal, the member is not in the catalog, or the catalog
    /// refused the write.
    pub(crate) async fn set_lifecycle(
        &self,
        facts: &Facts,
        id: &str,
        next: MemberLifecycle,
        now_ms: u64,
    ) -> Result<MemberLifecycle, CliError> {
        let current = self.state(facts, id)?.lifecycle;
        let advanced = current.advance(next).map_err(|error| {
            CliError::message(format!(
                "member {id:?} cannot move from {current} to {next}: {error}"
            ))
        })?;
        let member = id.to_owned();
        let lifecycle = next.as_str().to_owned();
        let in_tx = lifecycle.clone();
        let stamp = i64::try_from(now_ms).unwrap_or(i64::MAX);
        let named = member.clone();
        self.handle
            .write(move |tx| {
                if next == MemberLifecycle::Detached {
                    tx.execute(
                        "UPDATE members SET lifecycle = ?2, detached_at_ms = ?3 WHERE id = ?1",
                        rusqlite::params![member, in_tx, stamp],
                    )?;
                } else {
                    tx.execute(
                        "UPDATE members SET lifecycle = ?2 WHERE id = ?1",
                        rusqlite::params![member, in_tx],
                    )?;
                }
                Ok(())
            })
            .await
            .map_err(|error| {
                CliError::message(format!(
                    "the catalog could not record {named} as {lifecycle}: {error}"
                ))
            })?;
        Ok(advanced)
    }

    /// How many unfinished journal rows name this member, as source or destination.
    ///
    /// # Errors
    ///
    /// a catalog that will not answer.
    pub(crate) fn open_intents(&self, member: &str) -> Result<u64, CliError> {
        let Some(catalog) = catalog::Catalog::open(self.path())? else {
            return Ok(0);
        };
        catalog.open_intents_for(member)
    }

    /// The plan's view of the members: weights, domains, health and the ledger's
    /// numbers.
    ///
    /// # Errors
    ///
    /// a member id or a ledger figure this build cannot read.
    pub(crate) fn capacity_view(
        &self,
        facts: &Facts,
        states: &BTreeMap<String, MemberState>,
    ) -> Result<s3drive_rebalancer::CapacityView, CliError> {
        let limits = self.limits().clone();
        let mut members = Vec::new();
        for spec in self.pool().members.iter() {
            let id = spec.id.as_str();
            let capacity = self.member_capacity(facts, spec)?;
            let state = states.get(id).cloned().unwrap_or(MemberState {
                id: spec.id.clone(),
                health: MemberHealth::Healthy,
                lifecycle: MemberLifecycle::Attached,
            });
            members.push(
                s3drive_rebalancer::MemberView::tracked(
                    spec.id.clone(),
                    spec.weight,
                    state.health,
                    state.lifecycle,
                    &capacity,
                    &limits,
                )
                .with_domain(spec.failure_domain())
                .with_max_object_bytes(spec.max_object_bytes.unwrap_or(u64::MAX)),
            );
        }
        Ok(s3drive_rebalancer::CapacityView::new(members))
    }

    /// One member's capacity numbers, in the shape the arithmetic takes.
    ///
    /// # Errors
    ///
    /// a member id the pool crate refuses.
    pub(crate) fn member_capacity(
        &self,
        facts: &Facts,
        spec: &MemberSpec,
    ) -> Result<MemberCapacity, CliError> {
        let row = facts.capacities.get(spec.id.as_str());
        Ok(MemberCapacity {
            id: spec.id.clone(),
            limit: spec.capacity_limit,
            // a provider total is a runtime fact the mount measures; a report that
            // cannot ask the provider leaves it out
            provider_total: None,
            indexed_used: row.map_or(0, |row| row.indexed_used),
            reported_usage: row.and_then(capacity::reported_of),
            reserved: facts.reserved.get(spec.id.as_str()).copied().unwrap_or(0),
            pending_uploads: facts.uploads.get(spec.id.as_str()).copied().unwrap_or(0),
            reserve_floor: row.map_or(0, |row| row.reserve_floor),
        })
    }

    /// Where every live object's copies are, and whether an intent already names
    /// it: the plan's other input.
    ///
    /// # Errors
    ///
    /// a location row naming a member this build cannot address (a hand-edited
    /// catalog; the crate's own doors validate the id).
    pub(crate) fn scan(facts: &Facts) -> Result<s3drive_rebalancer::LocationScan, CliError> {
        let mut objects = Vec::with_capacity(facts.objects.len());
        for (object, locations) in &facts.objects {
            let mut copies = Vec::with_capacity(locations.len());
            for location in locations {
                let member = MemberId::new(location.member_id.clone()).map_err(|error| {
                    CliError::message(format!(
                        "the catalog holds a copy of {:?} on member id {:?}, which this build \
                         cannot use: {error}",
                        object.key, location.member_id
                    ))
                })?;
                copies.push(
                    s3drive_rebalancer::ScannedLocation::new(
                        member,
                        location.physical_key.clone(),
                        location.state,
                    )
                    .with_etag(location.member_etag.clone())
                    .with_verified(location.verified_at_ms),
                );
            }
            objects.push(s3drive_rebalancer::ScannedObject {
                key: object.key.clone(),
                size: object.size,
                version: object.version,
                checksum: object.checksum.clone(),
                copies_expected: object.copies_expected,
                intent_open: facts.open_keys.contains(&object.key),
                locations: copies,
            });
        }
        Ok(s3drive_rebalancer::LocationScan { objects })
    }

    /// The health map the replication crate ranks copies by.
    ///
    /// Every member is fed in, because silence is not health there.
    pub(crate) fn health_map(
        states: &BTreeMap<String, MemberState>,
    ) -> s3drive_replication::MemberHealthMap {
        states
            .values()
            .map(|state| (state.id.clone(), state.health))
            .collect()
    }

    /// The placement candidates a repair chooses a target among.
    ///
    /// # Errors
    ///
    /// a member's capacity numbers the arithmetic refuses.
    pub(crate) fn candidates(
        &self,
        facts: &Facts,
        states: &BTreeMap<String, MemberState>,
    ) -> Result<Vec<PlacementCandidate>, CliError> {
        let limits = self.limits().clone();
        let mut candidates = Vec::new();
        for spec in self.pool().members.iter() {
            let capacity = self.member_capacity(facts, spec)?;
            let state = states.get(spec.id.as_str());
            candidates.push(PlacementCandidate {
                id: spec.id.clone(),
                health: state.map_or(MemberHealth::Healthy, |state| state.health),
                lifecycle: state.map_or(MemberLifecycle::Attached, |state| state.lifecycle),
                free: free_of(&capacity, &limits),
                total: spec.capacity_limit,
                weight: spec.weight,
                latency_ema_micros: None,
                // an unpriced member is not "free of charge": None is what the
                // strategy reads as "cannot be scored", the same rule the write path
                // applies through its own builder
                cost_micros_per_gib_month: spec
                    .cost
                    .has_figures()
                    .then_some(spec.cost.storage_per_gib_month_micros),
                max_object_bytes: spec.max_object_bytes.unwrap_or(u64::MAX),
                multipart: spec.supports_multipart,
                conditional_writes: spec.conditional_writes,
                current_copies: 0,
            });
        }
        Ok(candidates)
    }

    /// The member's spec, or a refusal naming it.
    ///
    /// # Errors
    ///
    /// the document does not describe this member.
    pub(crate) fn spec(&self, id: &str) -> Result<&MemberSpec, CliError> {
        self.pool()
            .members
            .iter()
            .find(|spec| spec.id.as_str() == id)
            .ok_or_else(|| {
                CliError::message(format!(
                    "the pool {:?} names no member {id:?}; `pool members {}` lists them",
                    self.config.name, self.config.name
                ))
            })
    }

    /// Whether a move between two members crosses a failure domain.
    pub(crate) fn crosses_domain(&self, from: &str, to: &str) -> bool {
        match (self.spec(from), self.spec(to)) {
            (Ok(a), Ok(b)) => a.failure_domain() != b.failure_domain(),
            _ => false,
        }
    }
}

/// The bridge from the mover's call observer to the store's own health mechanism.
///
/// Every member call a move makes goes through the same `note_call` / `note_failure`
/// the write path uses, so the tracker in memory and the catalog row the volume reads
/// are one answer, whichever command made the call.
struct StoreCalls {
    store: Arc<FederatedStore>,
}

impl CallObserver for StoreCalls {
    fn observe<'a>(&'a self, member: &'a MemberId, outcome: CallOutcome<'a>) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let now = crate::pool::now_ms();
            match outcome {
                CallOutcome::Answered { latency } => {
                    self.store
                        .note_call(member, HealthOutcome::Ok { latency }, now)
                        .await;
                }
                CallOutcome::Failed(error) => {
                    self.store.note_failure(member, error, now).await;
                }
            }
        })
    }
}

/// A refused open: either the document (20) or the machine (3).
#[derive(Debug)]
pub(crate) enum OpenError {
    /// the document does not resolve into a pool, and the message names the key.
    Document(PoolError),
    /// the store cannot be opened here.
    Unavailable(Unavailable),
}

impl OpenError {
    /// The report a verb prints instead of working, or the typed document error.
    ///
    /// # Errors
    ///
    /// [`CliError::Pool`] with exit 20 for the document case.
    pub(crate) fn into_report(self) -> Result<Report, CliError> {
        match self {
            Self::Document(error) => Err(CliError::Pool(error)),
            Self::Unavailable(unavailable) => Ok(unavailable.report()),
        }
    }
}

impl From<Unavailable> for OpenError {
    fn from(unavailable: Unavailable) -> Self {
        Self::Unavailable(unavailable)
    }
}

/// How a move proves the destination holds the right bytes.
///
/// The default is `checksum`, and the document key that would change it
/// (`[pool.rebalancer] verify`) is refused by the config layer until something
/// reads it. So the mode is derived from the one fact that decides whether
/// `checksum` can be honest: whether *every* member confirmed SHA-256. When one has
/// not, the move verifies by reading the copy back, which always works -- the
/// alternative is a verb that refuses every drain on a provider that never confirms
/// checksums.
fn move_options(config: &PoolConfig) -> s3drive_rebalancer::MoveOptions {
    let checksums = config.members.iter().all(|member| {
        member
            .capabilities
            .checksums
            .contains(&ChecksumAlgorithm::Sha256)
    });
    s3drive_rebalancer::MoveOptions {
        verify: if checksums {
            s3drive_rebalancer::VerifyMode::ProviderChecksum
        } else {
            s3drive_rebalancer::VerifyMode::Reread
        },
        ..s3drive_rebalancer::MoveOptions::default()
    }
}

fn state_of(row: &MemberRow) -> Result<MemberState, CliError> {
    Ok(MemberState {
        id: MemberId::new(row.id.clone())
            .map_err(|error| CliError::message(format!("member id {:?}: {error}", row.id)))?,
        health: catalog::health_of(row)?,
        lifecycle: catalog::lifecycle_of(row)?,
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn document(checksums: bool) -> PoolConfig {
        let extra = if checksums {
            "checksums = [\"sha256\"]\n"
        } else {
            ""
        };
        let text = super::super::fixtures::pool_document().replace(
            "conditional_writes = \"confirmed\"",
            &format!("conditional_writes = \"confirmed\"\n{extra}"),
        );
        let config: Config = toml::from_str(&text).unwrap();
        config.pool.unwrap()
    }

    /// A move proves its copy by the member's own checksum only when every member
    /// confirmed one; otherwise it reads the copy back, which always works.
    #[test]
    fn the_verify_mode_follows_what_every_member_confirmed() {
        assert_eq!(
            move_options(&document(false)).verify,
            s3drive_rebalancer::VerifyMode::Reread,
            "one member stated no sha256, so a checksum check could not be honest"
        );
        // only `aws` states checksums in the fixture document, so adding the
        // attribute to one member is still not enough
        assert_eq!(
            move_options(&document(true)).verify,
            s3drive_rebalancer::VerifyMode::Reread,
            "the second member states none"
        );
    }

    /// The two spellings the document uses for a capability are the two the
    /// catalog stores; a state neither knows is not guessed at. (Parsing lives in
    /// `super::catalog`; this pins that a store's state comes from there and not
    /// from a second table.)
    #[test]
    fn a_member_state_is_read_from_the_catalogs_own_vocabulary() {
        let row = super::super::fixtures::member_row("aws", "healthy", "attached", None);
        let state = state_of(&row).unwrap();
        assert_eq!(state.health, MemberHealth::Healthy);
        assert_eq!(state.lifecycle, MemberLifecycle::Attached);

        let mut odd = super::super::fixtures::member_row("aws", "hibernating", "attached", None);
        odd.lifecycle = "gone".to_owned();
        assert!(state_of(&odd).is_err(), "an unknown state is refused");
    }
}
