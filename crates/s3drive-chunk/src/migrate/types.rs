//! Public vocabulary of the migration: options, request, report and errors.

use std::path::Path;
use std::sync::Arc;

use s3drive_capacity::PoolLimits;
use s3drive_catalog::federation::control::MacKey;
use s3drive_catalog::legacy_v2::LegacyError;
use s3drive_catalog::pool::{FederationError, FilesError};
use s3drive_fleet::Fleet;
use s3drive_pool::PiecePlacement;
use s3drive_storage::StorageError;
use s3drive_transaction::{ControlError, TxnError};

use crate::errors::ChunkError;
use crate::piece_write::PieceWriteError;
use crate::policy::ChunkPolicy;

/// Options of one migration run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MigrateOptions {
    /// Estimate only: write nothing anywhere (no v3 file, no PUT, no delete).
    pub dry_run: bool,
    /// Stop between files once this many bytes were read from old copies
    /// (`None` = no budget). A file is only started while the spent read bytes
    /// are below the budget, so a run with `max_bytes > 0` always makes
    /// progress on at least one file.
    pub max_bytes: Option<u64>,
    /// Continue an earlier run that left `catalog.v3.db` next to the v2
    /// catalog. Without it an existing `catalog.v3.db` is refused.
    pub resume: bool,
}

/// Optional lookup of the pool-relative mount path for a v2 logical key, so
/// `[pool.chunks].rules` pick the protection. The mount index is the only
/// source; when it is unreadable or the key is not mapped, answer `None` and
/// the policy default applies.
pub trait MigratePaths: Send + Sync {
    /// Logical path of `file_key` (`None` when unknown).
    fn logical_path(&self, file_key: &str) -> Option<String>;
}

/// Everything one migration run needs.
///
/// The caller (CLI) has already validated the pool document, opened the sealed
/// credentials and derived `chain_key`; the control plane itself is built
/// inside because its epoch is the *new* epoch of the v3 catalog, which is
/// generated on the first run and reused on resume.
pub struct MigrateRequest<'a> {
    /// Pool name; must match the v2 catalog's `pool_state.name`.
    pub pool_name: &'a str,
    /// Directory holding `catalog.db` (and the new `catalog.v3.db` /
    /// `catalog.v2.bak`).
    pub pool_dir: &'a Path,
    /// The fleet (member adapters + the pinned control member).
    pub fleet: Arc<Fleet>,
    /// Piece placement chooser the writer places pieces with.
    pub placement: Arc<dyn PiecePlacement>,
    /// `[pool.chunks]` policy: chunk size, protection rules, dedup switch.
    pub policy: ChunkPolicy,
    /// Capacity limits the piece writer admits against.
    pub limits: PoolLimits,
    /// Control-plane chain key (from the control member's sealed credentials).
    pub chain_key: MacKey,
    /// Dedup key (`blake3::derive_key("s3drive chunk dedup v1", chain_key)`
    /// bytes); required when `policy.dedup` is on.
    pub dedup_key: Option<[u8; 32]>,
    /// Optional logical-path lookup for protection rules.
    pub paths: Option<&'a dyn MigratePaths>,
}

/// One file the migration failed to convert in this run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrateFailure {
    /// The v2 logical key.
    pub file_key: String,
    /// Why it failed (readable, no secrets).
    pub reason: String,
}

/// One file whose chunked generation is committed but whose old copies could
/// not all be removed in this run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrateIncomplete {
    /// The v2 logical key.
    pub file_key: String,
    /// Why copies were left behind (and where).
    pub reason: String,
}

/// Dry-run estimate for one protection (`single`, `mirror-2`, `ec-4-2`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MigrateEstimate {
    /// Protection spelling.
    pub protection: String,
    /// Live objects that would use it.
    pub objects: u64,
    /// Bytes that would be read from the old copies.
    pub bytes_read: u64,
    /// Piece bytes that would be written (with redundancy/padding).
    pub bytes_written: u64,
    /// Estimated chunks.
    pub chunks: u64,
    /// Estimated pieces.
    pub pieces: u64,
}

/// What one migration run did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrateReport {
    /// Was this a dry run (every counter is an estimate, nothing written)?
    pub dry_run: bool,
    /// Pool name.
    pub pool_name: String,
    /// Epoch of the v3 catalog/control plane (empty on a dry run with no v3
    /// catalog yet).
    pub epoch: String,
    /// Live v2 objects that had at least one location.
    pub objects_total: u64,
    /// Objects newly migrated in this run.
    pub objects_migrated: u64,
    /// Objects whose `chunk_files` row already existed (resume).
    pub objects_already: u64,
    /// Live objects with no locations at all (nothing could be migrated).
    pub skipped_no_copies: u64,
    /// Bytes read from old copies this run (estimated on a dry run).
    pub bytes_read: u64,
    /// Piece bytes written this run (estimated on a dry run).
    pub bytes_written: u64,
    /// Chunks written this run (estimated on a dry run).
    pub chunks: u64,
    /// Pieces written this run (estimated on a dry run).
    pub pieces: u64,
    /// Old copies deleted this run.
    pub old_copies_deleted: u64,
    /// Old copies still in place after this run.
    pub old_copies_left: u64,
    /// Files that failed to migrate, per key.
    pub failures: Vec<MigrateFailure>,
    /// Files migrated but with old copies left, per key.
    pub incomplete: Vec<MigrateIncomplete>,
    /// Live objects not finished after this run (failed + incomplete + skipped
    /// by the budget; on a dry run, all of them).
    pub remaining: u64,
    /// True when `max_bytes` stopped the run with work left.
    pub budget_stopped: bool,
    /// True when `catalog.db` was retired and `catalog.v3.db` promoted.
    pub renamed: bool,
    /// Per-protection estimates (filled on a dry run only).
    pub estimates: Vec<MigrateEstimate>,
    /// Was the pool lock released at the end?
    pub lock_released: bool,
}

impl MigrateReport {
    pub(super) fn new(dry_run: bool, pool_name: &str, epoch: String) -> Self {
        Self {
            dry_run,
            pool_name: pool_name.to_owned(),
            epoch,
            objects_total: 0,
            objects_migrated: 0,
            objects_already: 0,
            skipped_no_copies: 0,
            bytes_read: 0,
            bytes_written: 0,
            chunks: 0,
            pieces: 0,
            old_copies_deleted: 0,
            old_copies_left: 0,
            failures: Vec::new(),
            incomplete: Vec::new(),
            remaining: 0,
            budget_stopped: false,
            renamed: false,
            estimates: Vec::new(),
            lock_released: false,
        }
    }

    /// Every live object finished and nothing failed?
    #[must_use]
    pub fn is_complete(&self) -> bool {
        self.remaining == 0 && self.failures.is_empty() && self.incomplete.is_empty()
    }
}

/// Everything a migration can refuse with.
#[derive(Debug, thiserror::Error)]
pub enum MigrateError {
    /// A precondition of design §4.7 does not hold (no v2 catalog, wrong pool,
    /// attach member, existing backup, invalid policy, ...).
    #[error("migration precondition failed: {0}")]
    Precondition(String),
    /// A live mount (or another process) holds the pool lock.
    #[error("the pool is locked: {0}")]
    Locked(String),
    /// The caller cancelled; what was committed stands, a resume continues.
    #[error("operation cancelled")]
    Cancelled,
    /// The v2 catalog reader refused the file or a row.
    #[error(transparent)]
    Legacy(#[from] LegacyError),
    /// The catalog itself refused a statement.
    #[error(transparent)]
    Catalog(#[from] FederationError),
    /// A file statement of the catalog refused.
    #[error(transparent)]
    Files(#[from] FilesError),
    /// A transaction/publish/recovery refusal.
    #[error(transparent)]
    Txn(#[from] Box<TxnError>),
    /// A control-plane refusal.
    #[error(transparent)]
    Control(#[from] ControlError),
    /// The chunk core refused (policy, chunking, digests).
    #[error(transparent)]
    Chunk(#[from] Box<ChunkError>),
    /// The piece writer refused at the file boundary.
    #[error(transparent)]
    Piece(#[from] PieceWriteError),
    /// Sqlite failed while seeding the v3 catalog.
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    /// A local file operation failed (sync/rename).
    #[error("local i/o: {0}")]
    Io(#[from] std::io::Error),
    /// A member adapter refused a lock call.
    #[error(transparent)]
    Storage(#[from] StorageError),
}

impl From<TxnError> for MigrateError {
    fn from(error: TxnError) -> Self {
        Self::Txn(Box::new(error))
    }
}

impl From<ChunkError> for MigrateError {
    fn from(error: ChunkError) -> Self {
        Self::Chunk(Box::new(error))
    }
}
