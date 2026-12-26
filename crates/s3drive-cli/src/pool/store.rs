//! Shared plumbing for the chunk-model store verbs: one open door, one capacity
//! view, one piece scan, one mover context, one throttle.
//!
//! Every verb (`migrate`, `rebalance`, `repair`, `verify`, `gc`, `snapshot`,
//! `import`, `rebuild-index`, `analytics`, `member drain|detach`) needs the same
//! pieces: the document's pool, the assembly a mount opens, the ledger as a
//! `CapacityView` and `PieceCandidate` list, the observed member health map, the
//! mover context with its required member facts, and a throttle built from
//! `--max-bandwidth`/`--max-concurrency`. They live here once so no verb invents
//! its own arithmetic or forgets a fact the mover refuses without.

use std::collections::BTreeMap;
use std::sync::{Arc, PoisonError};

use s3drive_chunk::member_endpoint_fingerprint;
use s3drive_pool::{FailureDomain, MemberId, PieceCandidate};
use s3drive_rebalancer::piece::{BalancePolicy, PieceMemberFacts, PieceScan};
use s3drive_rebalancer::{
    DEFAULT_BYTES_PER_SECOND, DEFAULT_MAX_BYTES, DEFAULT_MAX_CONCURRENT, DEFAULT_MAX_MOVES,
    MoveCtx, MoveOptions, Throttle, ThrottleConfig,
};
use s3drive_replication::MemberHealthMap;

use super::catalog::{health_of, lifecycle_of};
use crate::engine::pool::Assembly;
use crate::error::CliError;

/// A catalog transaction closure's own error: sqlite failures convert in, so
/// the `PoolCatalog::write_immediate` bound holds, and a verb's own refusal is
/// a sentence that becomes an integrity finding.
#[derive(Debug, thiserror::Error)]
pub(crate) enum TxError {
    /// The verb refused inside the transaction.
    #[error("{0}")]
    Detail(String),
    /// sqlite refused the statement.
    #[error(transparent)]
    Db(#[from] rusqlite::Error),
}

/// The member health map the replication functions read, from the catalog's
/// own member rows.
///
/// # Errors
///
/// A catalog read failure or a health spelling this build does not know.
pub(crate) fn health_map(assembly: &Assembly) -> Result<MemberHealthMap, CliError> {
    let rows = {
        let guard = assembly
            .catalog()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard
            .members()
            .map_err(|error| CliError::message(format!("the pool catalog: {error}")))?
    };
    let mut map = MemberHealthMap::new();
    for row in &rows {
        let health = health_of(row)?;
        if let Ok(id) = MemberId::new(row.id.clone()) {
            map.set(&id, health);
        }
    }
    Ok(map)
}

/// The ledger as the mover's planner sees it: one `MemberView` per member with
/// its weight, health, lifecycle, failure domain, ceiling and free bytes.
///
/// # Errors
///
/// A catalog read failure or an unknown health/lifecycle spelling.
pub(crate) fn capacity_view(
    assembly: &Assembly,
) -> Result<s3drive_rebalancer::CapacityView, CliError> {
    let (capacities, rows) = {
        let guard = assembly
            .catalog()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let capacities = guard
            .read_with(s3drive_catalog::pool::ledger::member_capacities)
            .map_err(|error| CliError::message(format!("the pool ledger: {error}")))?;
        let rows = guard
            .members()
            .map_err(|error| CliError::message(format!("the pool catalog: {error}")))?;
        (capacities, rows)
    };
    let pool = assembly.pool();
    let limits = assembly.limits();
    let mut members = Vec::with_capacity(rows.len());
    for row in &rows {
        let Some(spec) = pool
            .members
            .iter()
            .find(|spec| spec.id.as_str() == row.id)
            .cloned()
        else {
            continue;
        };
        let mut capacity = capacities
            .iter()
            .find(|capacity| capacity.member_id == row.id)
            .and_then(|capacity| capacity.as_capacity())
            .unwrap_or_else(|| s3drive_capacity::MemberCapacity::new(spec.id.clone()));
        capacity.limit = spec.capacity_limit;
        let health = health_of(row)?;
        let lifecycle = lifecycle_of(row)?;
        let mut view = s3drive_rebalancer::MemberView::tracked(
            spec.id.clone(),
            spec.weight,
            health,
            lifecycle,
            &capacity,
            limits,
        )
        .with_domain(spec.failure_domain());
        if let Some(ceiling) = spec.max_object_bytes {
            view = view.with_max_object_bytes(ceiling);
        }
        members.push(view);
    }
    Ok(s3drive_rebalancer::CapacityView::new(members))
}

/// Every member as a piece-placement candidate: the repair planner reads these
/// to pick targets outside surviving failure domains.
///
/// # Errors
///
/// A catalog read failure or an unknown state spelling.
pub(crate) fn piece_candidates(assembly: &Assembly) -> Result<Vec<PieceCandidate>, CliError> {
    let view = capacity_view(assembly)?;
    let pool = assembly.pool();
    let fleet = assembly.fleet();
    let mut out = Vec::with_capacity(view.members.len());
    for member in &view.members {
        let Some(spec) = pool
            .members
            .iter()
            .find(|spec| spec.id == member.id)
            .cloned()
        else {
            continue;
        };
        let multipart = fleet
            .member(&member.id)
            .map_or(spec.supports_multipart, |store| {
                store.capabilities().multipart
            });
        let cost_micros_per_gib_month = spec
            .cost
            .has_figures()
            .then_some(spec.cost.storage_per_gib_month_micros);
        out.push(PieceCandidate {
            id: spec.id.clone(),
            health: member.health,
            lifecycle: member.lifecycle,
            failure_domain: member
                .failure_domain
                .clone()
                .unwrap_or_else(|| FailureDomain::derive(&spec)),
            free: member.free,
            total: spec.capacity_limit,
            weight: spec.weight,
            latency_ema_micros: None,
            cost_micros_per_gib_month,
            max_object_bytes: spec.max_object_bytes.unwrap_or(member.max_object_bytes),
            multipart,
            conditional_writes: spec.conditional_writes,
        });
    }
    Ok(out)
}

/// The facts the piece mover refuses to work without: per member its declared
/// failure domain, observed health and endpoint fingerprint.
///
/// # Errors
///
/// A catalog read failure or an unknown state spelling.
pub(crate) fn member_facts(
    assembly: &Assembly,
) -> Result<BTreeMap<String, PieceMemberFacts>, CliError> {
    let rows = {
        let guard = assembly
            .catalog()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard
            .members()
            .map_err(|error| CliError::message(format!("the pool catalog: {error}")))?
    };
    let pool = assembly.pool();
    let mut facts = BTreeMap::new();
    for row in &rows {
        let Some(spec) = pool.members.iter().find(|spec| spec.id.as_str() == row.id) else {
            continue;
        };
        let piece_facts = PieceMemberFacts::new()
            .with_domain(spec.failure_domain())
            .with_health(health_of(row)?)
            .with_fingerprint(member_endpoint_fingerprint(spec));
        facts.insert(row.id.clone(), piece_facts);
    }
    Ok(facts)
}

/// The mover context over the pool's catalog and member adapters, with every
/// member's store and its required facts attached.
///
/// # Errors
///
/// A catalog read failure or an unknown state spelling.
pub(crate) fn move_ctx(assembly: &Assembly) -> Result<MoveCtx, CliError> {
    let mut ctx = MoveCtx::new(Arc::clone(assembly.catalog()), MoveOptions::default())
        .with_pool(assembly.pool().clone());
    for member in assembly.members() {
        ctx = ctx.with_member(
            member.spec.id.as_str().to_owned(),
            Arc::clone(&member.store),
        );
    }
    for (id, facts) in member_facts(assembly)? {
        ctx = ctx.with_member_facts(id, facts);
    }
    Ok(ctx)
}

/// A throttle from the two flags every mover verb shares, plus an optional
/// operation budget.
///
/// # Errors
///
/// A zero concurrency or a rate the bucket cannot hold: a usage error, not a
/// silent fallback to defaults.
pub(crate) fn throttle(
    max_bandwidth: Option<u64>,
    max_concurrency: Option<usize>,
    max_ops: Option<u64>,
) -> Result<Throttle, CliError> {
    let concurrency = max_concurrency.unwrap_or(DEFAULT_MAX_CONCURRENT as usize);
    if concurrency == 0 {
        return Err(CliError::message("--max-concurrency must be at least 1"));
    }
    let concurrency = u32::try_from(concurrency).map_err(|error| {
        CliError::message(format!("--max-concurrency is out of range: {error}"))
    })?;
    let rate = max_bandwidth.unwrap_or(DEFAULT_BYTES_PER_SECOND);
    let mut config = ThrottleConfig::new(concurrency, rate);
    if let Some(ops) = max_ops {
        config = config.with_max_ops(ops);
    }
    Throttle::new(config)
        .map_err(|error| CliError::message(format!("the throttle cannot be built: {error}")))
}

/// The plan knobs for one balance or drain run.
pub(crate) fn balance_policy(
    max_moves: Option<usize>,
    max_bytes: Option<u64>,
    max_concurrency: Option<usize>,
    dry_run: bool,
) -> BalancePolicy {
    BalancePolicy {
        max_moves: max_moves.unwrap_or(DEFAULT_MAX_MOVES),
        max_bytes: max_bytes.unwrap_or(DEFAULT_MAX_BYTES),
        max_concurrent: u32::try_from(max_concurrency.unwrap_or(DEFAULT_MAX_CONCURRENT as usize))
            .unwrap_or(DEFAULT_MAX_CONCURRENT),
        dry_run,
        ..BalancePolicy::default()
    }
}

/// One chunk and where its pieces live, read with the catalog's strict doors.
pub(crate) struct ChunkWithPieces {
    pub(crate) chunk: s3drive_catalog::pool::ChunkRow,
    pub(crate) pieces: Vec<s3drive_catalog::pool::PieceRow>,
}

/// Every chunk in the catalog with its validated piece rows, ordered by id.
///
/// # Errors
///
/// A catalog read failure, or a row this build refuses (provenance, corrupt
/// row): the verb stops rather than planning over a row nobody can trust.
pub(crate) fn all_chunks(assembly: &Assembly) -> Result<Vec<ChunkWithPieces>, CliError> {
    let guard = assembly
        .catalog()
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    guard.read_with(|conn| -> Result<Vec<ChunkWithPieces>, CliError> {
        let sizes = s3drive_catalog::pool::gc::chunk_sizes(conn)
            .map_err(|error| CliError::message(format!("the pool catalog: {error}")))?;
        let mut out = Vec::with_capacity(sizes.len());
        for (id, _) in sizes {
            let Some(chunk) = s3drive_catalog::pool::chunk_get(conn, &id)
                .map_err(|error| CliError::integrity(format!("the pool catalog: {error}")))?
            else {
                continue;
            };
            let pieces = s3drive_catalog::pool::pieces_of_chunk(conn, &id)
                .map_err(|error| CliError::integrity(format!("the pool catalog: {error}")))?;
            out.push(ChunkWithPieces { chunk, pieces });
        }
        Ok(out)
    })
}

/// The full piece scan a balance plan is built from: every chunk row, every
/// piece row, and the chunks with an open piece intent.
///
/// # Errors
///
/// A catalog read failure or a row the strict piece door refuses.
pub(crate) fn piece_scan(assembly: &Assembly) -> Result<PieceScan, CliError> {
    let chunks = all_chunks(assembly)?;
    let open_chunks = {
        let guard = assembly
            .catalog()
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard
            .read_with(|conn| {
                s3drive_catalog::pool::journal::open_piece_intents(conn, i64::MAX as u64, 0)
            })
            .map_err(|error| CliError::message(format!("the piece journal: {error}")))?
    };
    let mut scan = PieceScan::default();
    for entry in chunks {
        scan.pieces.extend(entry.pieces);
        scan.chunks.push(entry.chunk);
    }
    for row in open_chunks {
        scan.open_chunks.insert(row.chunk_id);
    }
    Ok(scan)
}

/// Sum of piece bytes per member, used by verify and the ledger check.
pub(crate) fn member_piece_bytes(assembly: &Assembly) -> Result<BTreeMap<String, u64>, CliError> {
    let guard = assembly
        .catalog()
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    guard.read_with(|conn| -> Result<BTreeMap<String, u64>, CliError> {
        let mut statement = conn
            .prepare("SELECT id FROM members ORDER BY id")
            .map_err(|error| CliError::message(format!("the pool catalog: {error}")))?;
        let mut rows = statement
            .query([])
            .map_err(|error| CliError::message(format!("the pool catalog: {error}")))?;
        let mut ids = Vec::new();
        while let Some(row) = rows
            .next()
            .map_err(|error| CliError::message(format!("the pool catalog: {error}")))?
        {
            ids.push(
                row.get::<_, String>(0)
                    .map_err(|error| CliError::message(format!("the pool catalog: {error}")))?,
            );
        }
        drop(rows);
        drop(statement);
        let mut out = BTreeMap::new();
        for id in ids {
            let bytes = s3drive_catalog::pool::member_piece_bytes(conn, id.as_str())
                .map_err(|error| CliError::integrity(format!("the piece ledger: {error}")))?;
            out.insert(id, bytes);
        }
        Ok(out)
    })
}
