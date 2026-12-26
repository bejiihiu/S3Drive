//! Creating the v3 catalog next to the v2 one, seeding it from the old rows,
//! and the final rename (`catalog.db` -> `catalog.v2.bak`, `catalog.v3.db` ->
//! `catalog.db`).
//!
//! Nothing here writes to `catalog.db`; it is only ever opened read-only by
//! the legacy reader, and the first and only thing that happens to it is the
//! rename that retires it. `catalog.v3.db` is a fresh schema v3 database:
//! - `format_version` is already 3 from `PoolCatalog::open`; the same
//!   transaction that copies the members also stamps `membership_epoch` and
//!   `updated_at_ms`, and the member rows themselves are the "seeded" marker, so
//!   a crash before the commit leaves an empty v3 file that reseeds cleanly;
//! - members are copied verbatim (mode managed/import only);
//! - `capacity` keeps the provider's `reported_*` numbers and `reserve_floor`,
//!   while `indexed_used` starts at 0 (v3 counts piece rows);
//! - `counters_daily` keeps its traffic and rollup samples with `files = 0`
//!   (the v2 `objects` column has no v3 home);
//! - `placement_counters` starts at zero rows per member (`pieces = 0`);
//! - the new epoch uuid and empty chunk tables come from `PoolCatalog::open`.

use std::collections::HashSet;
use std::path::Path;

use rusqlite::params;

use s3drive_catalog::legacy_v2::{
    LegacyCapacity, LegacyDailyCounter, LegacyMember, LegacyMemberMode, LegacyState,
};
use s3drive_catalog::pool::{PoolCatalog, PoolMeta};

use super::MigrateError;

/// The `pool_state.format_version` a migrated catalog carries (design §4.2,
/// §4.7 step 2).
pub(super) const MIGRATE_FORMAT_VERSION: u32 = 3;

/// Open the v3 catalog, creating it when it is not there. Answers whether the
/// seeded rows still have to be written (an existing catalog with no member
/// rows was opened but never populated).
pub(super) fn open_or_create(
    v3_path: &Path,
    pool_name: &str,
    now_ms: u64,
) -> Result<(PoolCatalog, bool), MigrateError> {
    let meta = PoolMeta {
        name: pool_name.to_owned(),
        format_version: MIGRATE_FORMAT_VERSION,
    };
    let catalog = PoolCatalog::open(v3_path, meta, now_ms)?;
    // a fresh (or crashed-before-populate) v3 file has no member rows yet;
    // populate inserts them together with the pool_state stamp
    let needs_init = catalog.read_with(|conn| -> Result<bool, MigrateError> {
        let count: i64 = conn.query_row("SELECT COUNT(*) FROM members", [], |row| row.get(0))?;
        Ok(count == 0)
    })?;
    Ok((catalog, needs_init))
}

fn to_i64(value: u64, field: &str) -> Result<i64, MigrateError> {
    i64::try_from(value).map_err(|_| {
        MigrateError::Precondition(format!(
            "{field} {value} does not fit the catalog's integer"
        ))
    })
}

fn opt_i64(value: Option<u64>, field: &str) -> Result<Option<i64>, MigrateError> {
    value.map(|value| to_i64(value, field)).transpose()
}

/// Copy the old rows into a freshly created v3 catalog, in one `IMMEDIATE`
/// transaction together with the `format_version = 3` stamp.
///
/// Refuses `mode = "attach"` members (v3 has no passthrough) and capacity rows
/// naming a member the catalog does not hold.
pub(super) fn populate(
    catalog: &mut PoolCatalog,
    legacy_state: &LegacyState,
    members: &[LegacyMember],
    capacity: &[LegacyCapacity],
    counters: &[LegacyDailyCounter],
    now_ms: u64,
) -> Result<(), MigrateError> {
    let now = to_i64(now_ms, "now_ms")?;
    let membership_epoch = to_i64(legacy_state.membership_epoch, "membership_epoch")?;
    let member_ids: HashSet<&str> = members.iter().map(|member| member.id.as_str()).collect();
    catalog.write_immediate(|tx| -> Result<(), MigrateError> {
        for member in members {
            let mode = match member.mode {
                LegacyMemberMode::Managed => "managed",
                LegacyMemberMode::Import => "import",
                LegacyMemberMode::Attach => {
                    return Err(MigrateError::Precondition(format!(
                        "member {} uses mode = \"attach\", which v3 does not support; remove it \
                         from the pool document before migrating",
                        member.id
                    )));
                }
            };
            tx.execute(
                "INSERT INTO members(id, provider, endpoint, region, bucket, prefix, mode, \
                        weight, capacity_limit, failure_domain, health, lifecycle, \
                        health_at_ms, added_at_ms, detached_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
                params![
                    member.id,
                    member.provider,
                    member.endpoint,
                    member.region,
                    member.bucket,
                    member.prefix,
                    mode,
                    i64::from(member.weight),
                    opt_i64(member.capacity_limit, "capacity_limit")?,
                    member.failure_domain,
                    member.health,
                    member.lifecycle,
                    opt_i64(member.health_at_ms, "health_at_ms")?,
                    to_i64(member.added_at_ms, "added_at_ms")?,
                    opt_i64(member.detached_at_ms, "detached_at_ms")?,
                ],
            )?;
        }
        for row in capacity {
            if !member_ids.contains(row.member_id.as_str()) {
                return Err(MigrateError::Precondition(format!(
                    "the v2 capacity rows name member {}, which is not in members",
                    row.member_id
                )));
            }
            tx.execute(
                "INSERT INTO capacity(member_id, reported_used, reported_at_ms, \
                        reported_source, indexed_used, reserve_floor)
                 VALUES (?1, ?2, ?3, ?4, 0, ?5)",
                params![
                    row.member_id,
                    opt_i64(row.reported_used, "reported_used")?,
                    opt_i64(row.reported_at_ms, "reported_at_ms")?,
                    row.reported_source,
                    to_i64(row.reserve_floor, "reserve_floor")?,
                ],
            )?;
        }
        for member in members {
            tx.execute(
                "INSERT INTO placement_counters(member_id, pieces, last_placed_ms) \
                 VALUES (?1, 0, NULL)",
                params![member.id],
            )?;
        }
        for row in counters {
            tx.execute(
                "INSERT INTO counters_daily(day, member_id, puts, gets, deletes, \
                        bytes_written, bytes_read, physical_sampled, logical_bytes, files) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 0)",
                params![
                    row.day,
                    row.member_id,
                    to_i64(row.puts, "puts")?,
                    to_i64(row.gets, "gets")?,
                    to_i64(row.deletes, "deletes")?,
                    to_i64(row.bytes_written, "bytes_written")?,
                    to_i64(row.bytes_read, "bytes_read")?,
                    to_i64(row.physical_sampled, "physical_sampled")?,
                    to_i64(row.logical_bytes, "logical_bytes")?,
                ],
            )?;
        }
        tx.execute(
            "UPDATE pool_state SET format_version = ?1, membership_epoch = ?2, updated_at_ms = ?3 \
              WHERE id = 1",
            params![i64::from(MIGRATE_FORMAT_VERSION), membership_epoch, now],
        )?;
        Ok(())
    })
}

/// `catalog.db` + `-wal` / `-shm` next to it.
fn sidecar(path: &Path, suffix: &str) -> std::path::PathBuf {
    let mut raw = path.as_os_str().to_os_string();
    raw.push(suffix);
    std::path::PathBuf::from(raw)
}

/// Flush the v3 WAL into the main file before the connection goes away.
pub(super) fn checkpoint(catalog: &PoolCatalog) -> Result<(), MigrateError> {
    catalog.read_with(|conn| -> Result<(), s3drive_catalog::pool::CatalogError> {
        conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")?;
        Ok(())
    })?;
    Ok(())
}

/// A closed v3 file must have no non-empty WAL/shm next to it before a rename;
/// zero-length leftovers are removed, anything else is a refusal.
fn ensure_v3_clean(v3_path: &Path) -> Result<(), MigrateError> {
    for suffix in ["-wal", "-shm"] {
        let path = sidecar(v3_path, suffix);
        match std::fs::metadata(&path) {
            Ok(meta) if meta.len() == 0 => {
                let _ = std::fs::remove_file(&path);
            }
            Ok(meta) => {
                return Err(MigrateError::Precondition(format!(
                    "{} is still {} bytes; refusing to rename a catalog with an uncheckpointed WAL",
                    path.display(),
                    meta.len()
                )));
            }
            Err(_) => {}
        }
    }
    Ok(())
}

fn sync_file(path: &Path) -> Result<(), MigrateError> {
    // FlushFileBuffers needs a write handle on Windows; File::open is read-only
    // and sync_all() on it fails with access denied
    std::fs::OpenOptions::new()
        .write(true)
        .open(path)?
        .sync_all()?;
    Ok(())
}

fn rename(from: &Path, to: &Path) -> Result<(), MigrateError> {
    std::fs::rename(from, to).map_err(|error| {
        MigrateError::Io(std::io::Error::new(
            error.kind(),
            format!("rename {} to {}: {error}", from.display(), to.display()),
        ))
    })
}

/// Best-effort directory fsync; Windows cannot open a directory as a plain
/// file, and the rename is durable enough without it.
fn sync_dir(path: &Path) {
    if let Some(parent) = path.parent()
        && let Ok(dir) = std::fs::File::open(parent)
    {
        let _ = dir.sync_all();
    }
}

/// Retire the v2 catalog and promote the v3 one:
/// `catalog.db` -> `catalog.v2.bak`, `catalog.v3.db` -> `catalog.db`.
///
/// Refuses to overwrite an existing backup. The old catalog's own `-wal`/`-shm`
/// sidecars, when a crashed mount left any, travel with the backup under the
/// same suffixes (`catalog.v2.bak-wal`, `catalog.v2.bak-shm`) so a rollback can
/// put the pair back. Any failure after the first rename tries to put the v2
/// catalog back.
pub(super) fn finalize(
    catalog_path: &Path,
    v3_path: &Path,
    bak_path: &Path,
) -> Result<(), MigrateError> {
    if bak_path.exists() {
        return Err(MigrateError::Precondition(format!(
            "refusing to overwrite the existing backup {}; move it away first",
            bak_path.display()
        )));
    }
    ensure_v3_clean(v3_path)?;
    sync_file(v3_path)?;
    rename(catalog_path, bak_path)?;
    let sidecars = ["-wal", "-shm"];
    for suffix in sidecars {
        let source = sidecar(catalog_path, suffix);
        if source.exists()
            && let Err(error) = rename(&source, &sidecar(bak_path, suffix))
        {
            let _ = std::fs::rename(bak_path, catalog_path);
            return Err(error);
        }
    }
    if let Err(error) = rename(v3_path, catalog_path) {
        for suffix in sidecars {
            let moved = sidecar(bak_path, suffix);
            if moved.exists() {
                let _ = std::fs::rename(&moved, sidecar(catalog_path, suffix));
            }
        }
        let _ = std::fs::rename(bak_path, catalog_path);
        return Err(error);
    }
    sync_dir(catalog_path);
    Ok(())
}

/// Finish a migration that crashed between the two renames. The v3 file is
/// validated (pool name, format 3) before it is promoted.
pub(super) fn finish_interrupted(
    catalog_path: &Path,
    v3_path: &Path,
    pool_name: &str,
    now_ms: u64,
) -> Result<(String, bool), MigrateError> {
    let meta = PoolMeta {
        name: pool_name.to_owned(),
        format_version: MIGRATE_FORMAT_VERSION,
    };
    let catalog = PoolCatalog::open(v3_path, meta, now_ms)?;
    let state = catalog.pool_state()?;
    if state.format_version != MIGRATE_FORMAT_VERSION {
        return Err(MigrateError::Precondition(format!(
            "{} is next to catalog.v2.bak but is not a finished v3 catalog \
             (format_version {})",
            v3_path.display(),
            state.format_version
        )));
    }
    let epoch = state.epoch;
    drop(catalog);
    ensure_v3_clean(v3_path)?;
    sync_file(v3_path)?;
    rename(v3_path, catalog_path)?;
    sync_dir(catalog_path);
    Ok((epoch, true))
}
