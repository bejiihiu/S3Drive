//! Offline v2 -> v3 pool migration (design §4.7).
//!
//! One call converts a whole-object pool catalog into the chunk model:
//!
//! 0. **Preconditions**, checked before anything is written: the policy
//!    validates, the control member has an adapter, `catalog.db` is a v2
//!    catalog of this pool, no member uses `mode = "attach"`, every member the
//!    pool document names exists in the old catalog, and the pool lock on the
//!    control member is free (or can be taken over from a dead migration of
//!    this host).
//! 1. **Read-only snapshot** of the old catalog through
//!    [`s3drive_catalog::legacy_v2::LegacyCatalog`]: `pool_state`, `members`,
//!    `capacity`, `counters_daily`, `placement_counters`, the live objects and
//!    their locations.
//! 2. **`--dry-run`** stops here with estimates only: objects, bytes to read
//!    and to write, chunks and pieces per protection. No file is created, no
//!    object is written or deleted, no row is touched.
//! 3. **`catalog.v3.db`** is created next to `catalog.db` (fresh schema v3, a
//!    new epoch uuid, format version 3) and seeded with the members, the
//!    provider-reported capacity numbers plus reserve floor, the traffic
//!    counters (with `files = 0`) and zero placement counters. Nothing is
//!    ever written to `catalog.db`; it is only read.
//! 4. **Recovery** settles anything a crashed earlier attempt left open in
//!    the v3 catalog and the control plane.
//! 5. **Per live object, in key order**: unless `chunk_files` already holds
//!    the key, read the whole object from the best reachable v2 copy (verify
//!    the old checksum when the row carried one), write every chunk through
//!    the piece protocol ([`crate::piece_write`]), publish generation 1
//!    through the control plane (`file_key` = the old key, `file_ref` =
//!    blake3(key), head manifest) and commit it in the v3 catalog. Then delete
//!    every old copy under the v2 recorded etag (HEAD first: absent = done;
//!    never unconditional; unreachable/changed = left for the next run).
//! 6. **Budget**: `max_bytes` stops between files once the bytes read reach
//!    the budget; progress lives in `catalog.v3.db`, a rerun with `resume`
//!    continues. An existing `catalog.v3.db` without `resume` is refused.
//! 7. **Rename** happens only when every live v2 object is migrated and its
//!    old copies are gone: `catalog.db` -> `catalog.v2.bak`,
//!    `catalog.v3.db` -> `catalog.db`. Failures are listed per key and leave
//!    both catalogs in place for a resumed run.
//!
//! Rollback: stop, put `catalog.v2.bak` back over `catalog.db` (its `-wal`/
//! `-shm` sidecars, if any, were moved to `catalog.v2.bak-wal`/`-shm` with
//! it) and run the previous build; chunk pieces and manifests written under
//! the new epoch prefix are ignored by it and can be deleted by hand.

mod cleanup;
mod init;
mod lock;
mod one;
mod plan;
mod read;
mod types;

use std::path::PathBuf;
use std::sync::Arc;

use s3drive_catalog::legacy_v2::{
    LegacyCapacity, LegacyCatalog, LegacyDailyCounter, LegacyLocation, LegacyMember,
    LegacyMemberMode, LegacyObject, LegacyState,
};
use s3drive_catalog::pool::file_get;
use s3drive_transaction::{ChunkControlPlane, RecoveryOptions, recover};
use tokio_util::sync::CancellationToken;

use crate::piece_write::member_endpoint_fingerprint;

use cleanup::cleanup_old_copies;
use one::{FileContext, migrate_one};

pub use types::{
    MigrateError, MigrateEstimate, MigrateFailure, MigrateIncomplete, MigrateOptions, MigratePaths,
    MigrateReport, MigrateRequest,
};

/// Local paths one run works with.
struct Paths {
    catalog: PathBuf,
    v3: PathBuf,
    bak: PathBuf,
}

/// The read-only v2 snapshot taken before any write.
struct LegacySnapshot {
    state: LegacyState,
    members: Vec<LegacyMember>,
    capacity: Vec<LegacyCapacity>,
    counters: Vec<LegacyDailyCounter>,
    objects: Vec<(LegacyObject, Vec<LegacyLocation>)>,
    skipped_no_copies: u64,
}

/// Run the v2 -> v3 migration for one pool.
///
/// # Errors
///
/// [`MigrateError::Precondition`] before any work, [`MigrateError::Locked`]
/// when a mount holds the pool lock, [`MigrateError::Legacy`] for a v1 or
/// non-v2 catalog, [`MigrateError::Cancelled`] on cancellation, and the
/// catalog/transaction/control/storage refusals of the steps. Per-file
/// failures are not an `Err`: they land in
/// [`MigrateReport::failures`]/[`MigrateReport::incomplete`].
pub async fn migrate_v2(
    request: MigrateRequest<'_>,
    opts: &MigrateOptions,
    now_ms: u64,
    cancel: CancellationToken,
) -> Result<MigrateReport, MigrateError> {
    if cancel.is_cancelled() {
        return Err(MigrateError::Cancelled);
    }
    if i64::try_from(now_ms).is_err() {
        return Err(MigrateError::Precondition(
            "now_ms is outside the catalog's timestamp range".to_owned(),
        ));
    }
    request
        .policy
        .validate()
        .map_err(|error| MigrateError::Precondition(format!("invalid chunk policy: {error}")))?;
    if request.policy.dedup && request.dedup_key.is_none() {
        return Err(MigrateError::Precondition(
            "dedup is enabled but no dedup key was supplied".to_owned(),
        ));
    }
    let pool_name = request.pool_name;
    let control = request.fleet.control_store().ok_or_else(|| {
        MigrateError::Precondition(
            "the control member is detached or has no adapter; migration needs the control plane"
                .to_owned(),
        )
    })?;
    let paths = Paths {
        catalog: request.pool_dir.join("catalog.db"),
        v3: request.pool_dir.join("catalog.v3.db"),
        bak: request.pool_dir.join("catalog.v2.bak"),
    };

    if !paths.catalog.exists() {
        // crash between the two renames of a finished migration: catalog.db is
        // already retired, catalog.v3.db still waits next to catalog.v2.bak
        if paths.v3.exists() && paths.bak.exists() {
            if opts.dry_run {
                lock::check(&control, now_ms, &cancel).await?;
                let mut report = MigrateReport::new(true, pool_name, String::new());
                report.lock_released = true;
                return Ok(report);
            }
            let held = lock::acquire(&control, pool_name, now_ms, &cancel).await?;
            let promoted = init::finish_interrupted(&paths.catalog, &paths.v3, pool_name, now_ms);
            let lock_released = held.release(&CancellationToken::new()).await;
            let (epoch, renamed) = promoted?;
            let mut report = MigrateReport::new(false, pool_name, epoch);
            report.renamed = renamed;
            report.lock_released = lock_released;
            return Ok(report);
        }
        return Err(MigrateError::Precondition(format!(
            "no pool catalog at {}",
            paths.catalog.display()
        )));
    }

    // read-only legacy snapshot: every precondition that can be checked
    // locally is checked before the lock PUT goes to the bucket
    let legacy = LegacyCatalog::open(&paths.catalog)?;
    let legacy_state = legacy.state()?;
    if legacy_state.name != pool_name {
        return Err(MigrateError::Precondition(format!(
            "the v2 catalog belongs to pool {:?}, not {pool_name:?}",
            legacy_state.name
        )));
    }
    let members = legacy.members()?;
    for member in &members {
        if member.mode == LegacyMemberMode::Attach {
            return Err(MigrateError::Precondition(format!(
                "member {} uses mode = \"attach\", which v3 does not support; remove it from \
                 the pool document first",
                member.id
            )));
        }
    }
    let pool = request.fleet.pool();
    for spec in pool.members.iter() {
        if !members.iter().any(|member| member.id == spec.id.as_str()) {
            return Err(MigrateError::Precondition(format!(
                "the pool document names member {}, which the v2 catalog does not hold",
                spec.id
            )));
        }
    }
    let capacity = legacy.capacity()?;
    let counters = legacy.counters_daily()?;
    legacy.placement_counters()?; // validated; v3 starts its piece counters at zero
    let live_objects = legacy.live_objects()?;
    let mut objects = Vec::with_capacity(live_objects.len());
    let mut skipped_no_copies = 0_u64;
    for object in live_objects {
        let locations = legacy.locations_of(&object.key)?;
        if locations.is_empty() {
            skipped_no_copies += 1;
        } else {
            objects.push((object, locations));
        }
    }
    let snapshot = LegacySnapshot {
        state: legacy_state,
        members,
        capacity,
        counters,
        objects,
        skipped_no_copies,
    };

    if opts.dry_run {
        lock::check(&control, now_ms, &cancel).await?;
        let (estimates, totals) =
            plan::dry_run_estimates(&snapshot.objects, &request.policy, request.paths);
        let mut report = MigrateReport::new(true, pool_name, String::new());
        report.objects_total = snapshot.objects.len() as u64;
        report.skipped_no_copies = snapshot.skipped_no_copies;
        report.bytes_read = totals.bytes_read;
        report.bytes_written = totals.bytes_written;
        report.chunks = totals.chunks;
        report.pieces = totals.pieces;
        report.remaining = report.objects_total;
        report.estimates = estimates;
        report.lock_released = true;
        return Ok(report);
    }

    if paths.v3.exists() && !opts.resume {
        return Err(MigrateError::Precondition(format!(
            "{} exists from a previous migration; pass --resume to continue it or remove the \
             file",
            paths.v3.display()
        )));
    }
    if paths.bak.exists() {
        return Err(MigrateError::Precondition(format!(
            "{} already exists; move it away before migrating",
            paths.bak.display()
        )));
    }

    let held = lock::acquire(&control, pool_name, now_ms, &cancel).await?;
    let outcome = migrate_locked(request, opts, now_ms, &cancel, &paths, legacy, snapshot).await;
    // always give the lock back with a live token: a cancelled run must not
    // leave the pool locked for the next resume
    let lock_released = held.release(&CancellationToken::new()).await;
    match outcome {
        Ok(mut report) => {
            report.lock_released = lock_released;
            Ok(report)
        }
        Err(error) => Err(error),
    }
}

async fn migrate_locked(
    request: MigrateRequest<'_>,
    opts: &MigrateOptions,
    now_ms: u64,
    cancel: &CancellationToken,
    paths: &Paths,
    legacy: LegacyCatalog,
    snapshot: LegacySnapshot,
) -> Result<MigrateReport, MigrateError> {
    let fleet = request.fleet;
    let control = fleet.control_store().ok_or_else(|| {
        MigrateError::Precondition(
            "the control member is detached or has no adapter; migration needs the control plane"
                .to_owned(),
        )
    })?;
    let (mut catalog, needs_init) = init::open_or_create(&paths.v3, request.pool_name, now_ms)?;
    if needs_init {
        init::populate(
            &mut catalog,
            &snapshot.state,
            &snapshot.members,
            &snapshot.capacity,
            &snapshot.counters,
            now_ms,
        )?;
    }
    let epoch = catalog.epoch().to_owned();
    let plane = ChunkControlPlane::new(
        control,
        &fleet.pool().reserved_prefix,
        epoch.clone(),
        request.chain_key,
    )?;

    // settle what a crashed earlier attempt left: every open intent/txn is
    // stale for an offline run (nothing else holds the pool lock)
    let mut recovery = RecoveryOptions::new(now_ms).with_stale_before(now_ms.saturating_add(1));
    for member in fleet.members() {
        let id = member.id().as_str().to_owned();
        recovery = recovery.with_member(id.clone(), Arc::clone(member.store()));
        recovery = recovery.with_fingerprint(id, member_endpoint_fingerprint(member.spec()));
    }
    let _recovery = recover(&mut catalog, &plane, &recovery, cancel.clone()).await?;

    let mut report = MigrateReport::new(false, request.pool_name, epoch);
    report.objects_total = snapshot.objects.len() as u64;
    report.skipped_no_copies = snapshot.skipped_no_copies;
    let mut skipped_budget = 0_u64;
    let mut spent_bytes = 0_u64;
    let mut slot = Some(catalog);
    let ctx = FileContext {
        fleet: &fleet,
        placement: &request.placement,
        policy: &request.policy,
        limits: &request.limits,
        plane: &plane,
        dedup_key: request.dedup_key.as_ref(),
        paths: request.paths,
        now_ms,
        cancel,
    };
    let pool = fleet.pool();
    for (object, locations) in &snapshot.objects {
        if cancel.is_cancelled() {
            return Err(MigrateError::Cancelled);
        }
        // a hostile key under the control/chunk prefix is a per-file failure,
        // never a file row: do not even look it up in `chunk_files`
        let key_ok = s3drive_catalog::pool::validate_file_key(&object.key).is_ok()
            && !read::reserved_key(&pool, &object.key);
        let existing = match slot.as_ref() {
            Some(catalog) if key_ok => catalog.read_with(|conn| -> Result<_, MigrateError> {
                Ok(file_get(conn, &object.key)?)
            })?,
            Some(_) => None,
            None => {
                return Err(MigrateError::Precondition(
                    "internal: the migration catalog handle was missing".to_owned(),
                ));
            }
        };
        let already = existing.is_some_and(|row| row.generation >= 1);
        if already {
            report.objects_already += 1;
        } else {
            if let Some(max) = opts.max_bytes
                && spent_bytes >= max
            {
                skipped_budget += 1;
                report.budget_stopped = true;
                continue;
            }
            match migrate_one(&mut slot, &ctx, object, locations).await? {
                Ok(file) => {
                    report.objects_migrated += 1;
                    report.bytes_read = report.bytes_read.saturating_add(file.bytes_read);
                    report.bytes_written = report.bytes_written.saturating_add(file.bytes_written);
                    report.chunks = report.chunks.saturating_add(file.chunks);
                    report.pieces = report.pieces.saturating_add(file.pieces);
                    spent_bytes = spent_bytes.saturating_add(file.bytes_read);
                }
                Err(reason) => {
                    if cancel.is_cancelled() {
                        return Err(MigrateError::Cancelled);
                    }
                    report.failures.push(MigrateFailure {
                        file_key: object.key.clone(),
                        reason,
                    });
                    continue;
                }
            }
        }
        let cleanup = cleanup_old_copies(&fleet, &pool, locations, cancel).await;
        if cancel.is_cancelled() {
            return Err(MigrateError::Cancelled);
        }
        report.old_copies_deleted = report.old_copies_deleted.saturating_add(cleanup.deleted);
        report.old_copies_left = report.old_copies_left.saturating_add(cleanup.left);
        if cleanup.left > 0 {
            let mut reason = format!("{} old copy(ies) left", cleanup.left);
            if !cleanup.reasons.is_empty() {
                reason.push_str(": ");
                reason.push_str(&cleanup.reasons.join("; "));
            }
            report.incomplete.push(MigrateIncomplete {
                file_key: object.key.clone(),
                reason,
            });
        }
    }
    report.remaining =
        skipped_budget + report.failures.len() as u64 + report.incomplete.len() as u64;

    if report.is_complete() {
        let catalog = slot.take().ok_or_else(|| {
            MigrateError::Precondition("internal: the migration catalog handle was missing".into())
        })?;
        init::checkpoint(&catalog)?;
        drop(catalog);
        drop(legacy);
        init::finalize(&paths.catalog, &paths.v3, &paths.bak)?;
        report.renamed = true;
    }
    Ok(report)
}
