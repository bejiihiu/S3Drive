//! Reading the pool catalog with no mount behind it.
//!
//! `pool status`, `members`, `capacity` and `member remove` all answer "what
//! does the pool hold right now", and a mount does not have to be running to
//! ask: the catalog is a SQLite file under the data directory, and WAL is what
//! lets a short-lived CLI read it while the writer works.
//!
//! This module opens it with a plain connection on purpose. The crate's
//! `PoolCatalog` handle creates and migrates a file, which a report must never
//! do -- a `pool status` on a machine that has never mounted the pool prints what
//! the document says and "no catalog yet", and leaves the disk alone. Everything
//! read here goes through the catalog's own row mappers and the analytics
//! crate's chunk queries, so a schema change breaks this file's compile instead
//! of silently shifting a column.
//!
//! Only the chunk model is read: `chunk_files`/`chunk_refs`/`chunks`/
//! `chunk_pieces`/`chunk_gc_candidates`. The old whole-object tables are
//! ignored; a v2 catalog is refused with the `pool migrate` hint.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::Connection;
use s3drive_analytics::{
    ChunkAnalytics, chunk_gc_candidates, chunk_generations, chunk_open_transactions, chunk_view,
};
use s3drive_catalog::pool::ledger::MemberCapacityRow;
use s3drive_catalog::pool::model::MemberRow;
use s3drive_pool::{MemberHealth, MemberLifecycle};

use crate::error::CliError;

/// How long a locked database is waited for. The same grace the catalog's own
/// handle uses: a report that fails because a write was in flight would be a
/// report nobody can run on a working pool.
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// An open chunk transaction or piece intent nobody has touched for longer
/// than this is a leftover, not work in flight. The same window the mount's
/// recovery pass assumes (`now - 60_000`).
pub(crate) const INTENT_GRACE_MS: u64 = 60_000;

/// The schema version a chunk catalog has.
const CHUNK_SCHEMA: u32 = s3drive_catalog::pool::SCHEMA_VERSION;

/// The chunk catalog as one report needs it.
#[derive(Debug)]
pub struct Facts {
    /// `PRAGMA user_version` the file carries (3 for a chunk catalog).
    pub schema_version: u32,
    /// The catalog identity (`pool_state.epoch`).
    pub epoch: String,
    /// The chunk format stamp (`pool_state.format_version`).
    pub format_version: u32,
    /// The highest committed control-journal seq (the snapshot watermark).
    pub seq: u64,
    /// The member rows, in id order.
    pub members: Vec<MemberRow>,
    /// Per member, the chunk ledger's own numbers, keyed by member id.
    pub capacities: BTreeMap<String, MemberCapacityRow>,
    /// Per member, how many pieces it holds and their accounted bytes.
    pub held: BTreeMap<String, (u64, u64)>,
    /// Logical / unique / physical / files / chunks / pieces and pending work.
    pub analytics: ChunkAnalytics,
    /// Committed generations in the catalog.
    pub generations: u64,
    /// Non-terminal chunk transactions.
    pub open_transactions: u64,
    /// Non-terminal piece journal intents (all four ops).
    pub open_piece_intents: u64,
    /// Open piece intents untouched for longer than [`INTENT_GRACE_MS`].
    pub stale_intents: u64,
    /// Open chunk transactions untouched for longer than [`INTENT_GRACE_MS`].
    pub stale_transactions: u64,
    /// Age of the oldest open piece intent or chunk transaction, ms.
    pub oldest_open_age_ms: Option<u64>,
    /// Marked GC candidates.
    pub gc_candidates: u64,
    /// Their summed logical-byte estimate.
    pub gc_candidate_bytes: u64,
    /// Age of the oldest marked GC candidate, ms.
    pub gc_oldest_marked_age_ms: Option<u64>,
    /// Local reference-chain disagreements (`chunk_refs` vs `chunks` and
    /// `chunk_generations`), one sentence each; empty when clean.
    pub ref_problems: Vec<String>,
}

impl Default for Facts {
    fn default() -> Self {
        Self {
            schema_version: 0,
            epoch: String::new(),
            format_version: 0,
            seq: 0,
            members: Vec::new(),
            capacities: BTreeMap::new(),
            held: BTreeMap::new(),
            analytics: ChunkAnalytics {
                logical: 0,
                unique: 0,
                physical: 0,
                data_stored: 0,
                parity_stored: 0,
                files: 0,
                chunks: 0,
                pieces: 0,
                pending_uploads: 0,
                pending_migrations: 0,
                degraded_members: 0,
                cached_locally: None,
            },
            generations: 0,
            open_transactions: 0,
            open_piece_intents: 0,
            stale_intents: 0,
            stale_transactions: 0,
            oldest_open_age_ms: None,
            gc_candidates: 0,
            gc_candidate_bytes: 0,
            gc_oldest_marked_age_ms: None,
            ref_problems: Vec::new(),
        }
    }
}

impl Facts {
    /// How many pieces a member holds, and how many bytes they account for.
    ///
    /// This is the number `pool member remove` refuses on: a member that still
    /// holds pieces cannot leave, whatever its health says.
    pub fn held_by(&self, member: &str) -> (u64, u64) {
        self.held.get(member).copied().unwrap_or((0, 0))
    }

    /// The member row for this id, when the catalog has one.
    pub fn member(&self, id: &str) -> Option<&MemberRow> {
        self.members.iter().find(|row| row.id == id)
    }
}

/// An open, read-only-in-practice connection to one pool's catalog.
pub struct Catalog {
    conn: Connection,
    path: PathBuf,
}

impl Catalog {
    /// Open the catalog, or answer `None` when this machine has none yet.
    ///
    /// # Errors
    ///
    /// A database that exists and will not open (a truncated file, a locked one,
    /// another program's sqlite file at our path).
    pub fn open(path: &Path) -> Result<Option<Self>, CliError> {
        if !path.is_file() {
            return Ok(None);
        }
        let conn = Connection::open(path).map_err(|error| unreadable(path, &error))?;
        conn.busy_timeout(BUSY_TIMEOUT)
            .map_err(|error| unreadable(path, &error))?;
        Ok(Some(Self {
            conn,
            path: path.to_path_buf(),
        }))
    }

    /// The read-write connection the report holds. Analytics' rollup writes its
    /// per-day sample through it; everything else only reads.
    pub(crate) fn connection(&self) -> &Connection {
        &self.conn
    }

    /// `PRAGMA user_version` as the file carries it.
    pub fn schema_version(&self) -> Result<u32, CliError> {
        let raw: i64 = self
            .conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .map_err(|error| unreadable(&self.path, &error))?;
        u32::try_from(raw).map_err(|error| unreadable(&self.path, &error))
    }

    /// Refuse any schema that is not the chunk catalog, naming the migration.
    pub fn require_chunk_schema(&self) -> Result<(), CliError> {
        let version = self.schema_version()?;
        if version == CHUNK_SCHEMA {
            return Ok(());
        }
        let message = match version {
            1 => format!(
                "the pool catalog at {} is schema v1. First create a v2 backup with the 0.1.0 \
                 build, then run `s3drive pool migrate` to convert it to the chunk catalog (v3)",
                self.path.display()
            ),
            2 => format!(
                "the pool catalog at {} is schema v2 (whole-object); chunk storage needs schema \
                 v3. Run `s3drive pool migrate` once, offline and with no mount running, to \
                 convert it; then run this command again",
                self.path.display()
            ),
            other => format!(
                "the pool catalog at {} is schema v{other}; this build reads schema v{CHUNK_SCHEMA}",
                self.path.display()
            ),
        };
        Err(CliError::Pool(super::PoolError::ChunkRefusal(message)))
    }

    /// Everything a report needs, in one pass per table.
    ///
    /// `now_ms` is only used to judge which open rows are older than
    /// [`INTENT_GRACE_MS`]; the row numbers themselves do not depend on it.
    ///
    /// # Errors
    ///
    /// A v1/v2 catalog (with the `pool migrate` hint), sqlite failures, and a
    /// row this build cannot read (the catalog's own refusal, with the table and
    /// the id it was about).
    pub fn facts(&self, now_ms: u64) -> Result<Facts, CliError> {
        let schema_version = self.schema_version()?;
        if schema_version != CHUNK_SCHEMA {
            self.require_chunk_schema()?;
        }
        let (_name, epoch, seq, format_version) = self.pool_state()?;
        let members = self.members()?;
        let capacities = s3drive_catalog::pool::ledger::member_capacities(&self.conn)
            .map_err(|error| CliError::message(format!("pool catalog: {error}")))?
            .into_iter()
            .map(|row| (row.member_id.clone(), row))
            .collect();
        let held = self.held_by_member()?;
        let analytics = chunk_view(&self.conn, None)
            .map_err(|error| CliError::message(format!("pool catalog: {error}")))?;
        let generations = chunk_generations(&self.conn)
            .map_err(|error| CliError::message(format!("pool catalog: {error}")))?;
        let open_transactions = chunk_open_transactions(&self.conn)
            .map_err(|error| CliError::message(format!("pool catalog: {error}")))?;
        let gc = chunk_gc_candidates(&self.conn)
            .map_err(|error| CliError::message(format!("pool catalog: {error}")))?;
        let open_piece_intents = count(
            &self.conn,
            "SELECT COUNT(*) FROM piece_journal WHERE state NOT IN ('committed', 'abandoned')",
            &self.path,
        )?;
        let cutoff = now_ms.saturating_sub(INTENT_GRACE_MS);
        let stale_intents = count_params(
            &self.conn,
            "SELECT COUNT(*) FROM piece_journal \
              WHERE state NOT IN ('committed', 'abandoned') AND touched_at_ms <= ?1",
            cutoff,
            &self.path,
        )?;
        let stale_transactions = count_params(
            &self.conn,
            "SELECT COUNT(*) FROM chunk_transactions \
              WHERE state NOT IN ('complete', 'aborted') AND touched_at_ms <= ?1",
            cutoff,
            &self.path,
        )?;
        let oldest_open_ms = optional_ms(
            &self.conn,
            "SELECT MIN(touched_at_ms) FROM (
                 SELECT touched_at_ms FROM piece_journal
                  WHERE state NOT IN ('committed', 'abandoned')
                 UNION ALL
                 SELECT touched_at_ms FROM chunk_transactions
                  WHERE state NOT IN ('complete', 'aborted')
             )",
            &self.path,
        )?;
        let gc_oldest_marked_ms = optional_ms(
            &self.conn,
            "SELECT MIN(marked_at_ms) FROM chunk_gc_candidates",
            &self.path,
        )?;
        Ok(Facts {
            schema_version,
            epoch,
            format_version,
            seq,
            members,
            capacities,
            held,
            analytics,
            generations,
            open_transactions,
            open_piece_intents,
            stale_intents,
            stale_transactions,
            oldest_open_age_ms: oldest_open_ms.map(|at| now_ms.saturating_sub(at)),
            gc_candidates: gc.candidates,
            gc_candidate_bytes: gc.bytes_estimate,
            gc_oldest_marked_age_ms: gc_oldest_marked_ms.map(|at| now_ms.saturating_sub(at)),
            ref_problems: self.ref_problems()?,
        })
    }

    fn pool_state(&self) -> Result<(String, String, u64, u32), CliError> {
        self.conn
            .query_row(
                "SELECT name, epoch, seq, format_version FROM pool_state WHERE id = 1",
                [],
                |row| {
                    let seq: i64 = row.get(2)?;
                    let format_version: i64 = row.get(3)?;
                    Ok((row.get(0)?, row.get(1)?, seq, format_version))
                },
            )
            .map_err(|error| unreadable(&self.path, &error))
            .and_then(|(name, epoch, seq, format_version)| {
                let seq = u64::try_from(seq).map_err(|error| unreadable(&self.path, &error))?;
                let format_version = u32::try_from(format_version)
                    .map_err(|error| unreadable(&self.path, &error))?;
                Ok((name, epoch, seq, format_version))
            })
    }

    fn members(&self) -> Result<Vec<MemberRow>, CliError> {
        let mut statement = self
            .conn
            .prepare("SELECT * FROM members ORDER BY id")
            .map_err(|error| unreadable(&self.path, &error))?;
        let mut cursor = statement
            .query([])
            .map_err(|error| unreadable(&self.path, &error))?;
        let mut out = Vec::new();
        while let Some(row) = cursor
            .next()
            .map_err(|error| unreadable(&self.path, &error))?
        {
            out.push(
                MemberRow::from_row(row)
                    .map_err(|error| CliError::message(format!("pool catalog: {error}")))?,
            );
        }
        Ok(out)
    }

    /// Local reference-chain checks: every live file's current generation has
    /// a generation row whose counts and sizes match its refs, every ref names
    /// a chunk row of the same size and encoding. No manifest or piece is read
    /// here (`pool verify` is the deep pass).
    fn ref_problems(&self) -> Result<Vec<String>, CliError> {
        let checks = [
            (
                "chunk ref(s) naming a chunk row that is gone",
                "SELECT COUNT(*) FROM chunk_refs r \
                   LEFT JOIN chunks c ON c.id = r.chunk_id WHERE c.id IS NULL",
            ),
            (
                "live file(s) whose current generation row is missing",
                "SELECT COUNT(*) FROM chunk_files f \
                   LEFT JOIN chunk_generations g \
                     ON g.file_key = f.file_key AND g.generation = f.generation \
                  WHERE f.state = 'live' AND f.generation > 0 AND g.file_key IS NULL",
            ),
            (
                "live file(s) whose generation disagrees with its refs",
                "SELECT COUNT(*) FROM chunk_files f \
                   JOIN chunk_generations g \
                     ON g.file_key = f.file_key AND g.generation = f.generation \
                  WHERE f.state = 'live' AND ( \
                     g.chunk_count <> (SELECT COUNT(*) FROM chunk_refs r \
                                        WHERE r.file_key = g.file_key \
                                          AND r.generation = g.generation) \
                     OR g.size <> (SELECT COALESCE(SUM(r.size), 0) FROM chunk_refs r \
                                    WHERE r.file_key = g.file_key \
                                      AND r.generation = g.generation))",
            ),
            (
                "chunk ref(s) whose size or encoding disagrees with the chunk row",
                "SELECT COUNT(*) FROM chunk_refs r \
                   JOIN chunks c ON c.id = r.chunk_id \
                  WHERE r.size <> c.size OR r.encoding <> c.encoding",
            ),
        ];
        let mut problems = Vec::new();
        for (what, sql) in checks {
            let count = count(&self.conn, sql, &self.path)?;
            if count > 0 {
                problems.push(format!("{count} {what}"));
            }
        }
        Ok(problems)
    }

    /// Pieces and their accounted bytes per member, from the chunk tables.
    fn held_by_member(&self) -> Result<BTreeMap<String, (u64, u64)>, CliError> {
        // raw piece = whole chunk; EC shard = ceil(size/4) rounded up to even,
        // the same formula the ledger uses for indexed_used
        let sql = "SELECT p.member_id, COUNT(*),
                          COALESCE(SUM(CASE WHEN c.encoding = 'ec-4-2'
                              THEN ((c.size + 3) / 4 + 1) / 2 * 2
                              ELSE c.size END), 0)
                     FROM chunk_pieces p
                     JOIN chunks c ON c.id = p.chunk_id
                    GROUP BY p.member_id";
        let mut statement = self
            .conn
            .prepare(sql)
            .map_err(|error| unreadable(&self.path, &error))?;
        let mut cursor = statement
            .query([])
            .map_err(|error| unreadable(&self.path, &error))?;
        let mut out = BTreeMap::new();
        while let Some(row) = cursor
            .next()
            .map_err(|error| unreadable(&self.path, &error))?
        {
            let member: String = row.get(0).map_err(|error| unreadable(&self.path, &error))?;
            let pieces: i64 = row.get(1).map_err(|error| unreadable(&self.path, &error))?;
            let bytes: i64 = row.get(2).map_err(|error| unreadable(&self.path, &error))?;
            let pieces = u64::try_from(pieces).map_err(|error| unreadable(&self.path, &error))?;
            let bytes = u64::try_from(bytes).map_err(|error| unreadable(&self.path, &error))?;
            out.insert(member, (pieces, bytes));
        }
        Ok(out)
    }
}

/// The member's health as the pool crate spells it.
///
/// # Errors
///
/// A spelling this build does not know: a row written by a newer build than this
/// is not something to guess at, because every decision above it reads health.
pub fn health_of(row: &MemberRow) -> Result<MemberHealth, CliError> {
    match row.health.as_str() {
        "healthy" => Ok(MemberHealth::Healthy),
        "degraded" => Ok(MemberHealth::Degraded),
        "offline" => Ok(MemberHealth::Offline),
        "read_only" | "readonly" => Ok(MemberHealth::ReadOnly),
        "full" => Ok(MemberHealth::Full),
        other => Err(unknown(row, "health", other)),
    }
}

/// The member's lifecycle as the pool crate spells it.
///
/// # Errors
///
/// as [`health_of`].
pub fn lifecycle_of(row: &MemberRow) -> Result<MemberLifecycle, CliError> {
    match row.lifecycle.as_str() {
        "attached" => Ok(MemberLifecycle::Attached),
        "draining" => Ok(MemberLifecycle::Draining),
        "migrating" => Ok(MemberLifecycle::Migrating),
        "verifying" => Ok(MemberLifecycle::Verifying),
        "detached" => Ok(MemberLifecycle::Detached),
        other => Err(unknown(row, "lifecycle", other)),
    }
}

fn unknown(row: &MemberRow, field: &str, value: &str) -> CliError {
    CliError::message(format!(
        "the pool catalog records {field} {value:?} for member {:?}, and this build does not know \
         that state; nothing was guessed, and `s3drive pool status` has no number to print for it",
        row.id
    ))
}

fn count(conn: &Connection, sql: &str, path: &Path) -> Result<u64, CliError> {
    let raw: i64 = conn
        .query_row(sql, [], |row| row.get(0))
        .map_err(|error| unreadable(path, &error))?;
    u64::try_from(raw).map_err(|error| unreadable(path, &error))
}

fn count_params(
    conn: &Connection,
    sql: &str,
    cutoff_ms: u64,
    path: &Path,
) -> Result<u64, CliError> {
    let cutoff = i64::try_from(cutoff_ms).map_err(|error| unreadable(path, &error))?;
    let raw: i64 = conn
        .query_row(sql, [cutoff], |row| row.get(0))
        .map_err(|error| unreadable(path, &error))?;
    u64::try_from(raw).map_err(|error| unreadable(path, &error))
}

/// One `MIN(...)` over a timestamp column: `None` when the table is empty.
fn optional_ms(conn: &Connection, sql: &str, path: &Path) -> Result<Option<u64>, CliError> {
    let raw: Option<i64> = conn
        .query_row(sql, [], |row| row.get(0))
        .map_err(|error| unreadable(path, &error))?;
    raw.map(|value| u64::try_from(value).map_err(|error| unreadable(path, &error)))
        .transpose()
}

fn unreadable(path: &Path, error: &dyn std::fmt::Display) -> CliError {
    CliError::message(format!(
        "the pool catalog at {} could not be read: {error}",
        path.display()
    ))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[test]
    fn a_missing_catalog_is_not_an_error() {
        let dir = s3drive_testkit::TestDir::new("cli-pool-catalog-absent");
        assert!(
            Catalog::open(&dir.join("pools/prod/catalog.db"))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn an_unknown_state_is_refused_by_name() {
        let row = MemberRow {
            id: "r2".to_owned(),
            provider: "r2".to_owned(),
            endpoint: "https://r2.example.com".to_owned(),
            region: "auto".to_owned(),
            bucket: "cold".to_owned(),
            prefix: String::new(),
            mode: "managed".to_owned(),
            weight: 1,
            capacity_limit: None,
            failure_domain: "provider:r2".to_owned(),
            health: "hibernating".to_owned(),
            lifecycle: "attached".to_owned(),
            health_at_ms: None,
            added_at_ms: 1,
            detached_at_ms: None,
        };
        let error = health_of(&row).unwrap_err();
        assert!(error.to_string().contains("hibernating"), "{error}");
        assert!(error.to_string().contains("r2"), "{error}");
        assert!(lifecycle_of(&row).is_ok());
    }

    #[test]
    fn a_v1_or_v2_catalog_is_refused_with_the_migrate_hint() {
        for version in [1i64, 2] {
            let dir = s3drive_testkit::TestDir::new("cli-pool-catalog-old");
            let path = dir.join("pools/prod/catalog.db");
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            let conn = Connection::open(&path).unwrap();
            conn.pragma_update(None, "user_version", version).unwrap();
            drop(conn);
            let catalog = Catalog::open(&path).unwrap().unwrap();
            let error = catalog.facts(1_700_000_000_000).unwrap_err();
            assert_eq!(error.exit_code(), 26, "{error}");
            assert!(error.to_string().contains("pool migrate"), "{error}");
        }
    }
}
