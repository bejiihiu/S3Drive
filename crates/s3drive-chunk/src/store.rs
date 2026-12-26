//! The chunk store: the pool's only `ObjectStore` (design §3.1, §5.2-5.4).
//!
//! A file is an immutable manifest generation over chunk ids; bytes live in
//! pieces on the fleet's members; the pool catalog (schema v3) is the local
//! authority and the control plane on the pinned control member is the
//! off-machine one. `ChunkStore` wires the bricks together:
//!
//! - reads walk `chunk_refs` of the current generation and serve verified
//!   1 MiB blocks through the piece reader and its block cache (`read`);
//! - writes plan a new generation against the base manifest (CoW, dedup),
//!   upload chunks through the piece writer, then publish the manifest, head
//!   and local commit through the T20 transaction protocol (`put`);
//! - delete tombstones the file locally and publishes the deleted head under
//!   `If-Match`, then appends the `file-delete` journal record;
//! - copy clones the source generation's manifest refs into the destination
//!   without moving bytes;
//! - listing pages over `chunk_files` (`state = 'live'`) by keyset;
//! - recovery delegates to the T21 crash-recovery matrix; close writes the
//!   signed catalog snapshot.
//!
//! The local catalog is a single SQLite connection behind a `Mutex`. Every
//! synchronous statement locks it for one short closure and releases it before
//! any member or control call. The two places that hand `&mut PoolCatalog`
//! across awaits (`publish` and T21 `recover`) run on a blocking worker with
//! its own current-thread runtime so the returned futures stay `Send`
//! (`offload`).
//!
//! Two deliberate deviations from the design signature, recorded because the
//! design predates the real types:
//!
//! - the design's `Arc<dyn CapacitySource>` lived in the federation crate the
//!   cutover deletes; the piece writer only needs the pool's limits, so the
//!   builder takes `PoolLimits` (from `[pool.capacity]` and its reserve);
//! - the design's `CatalogHandle` was the federation wrapper around
//!   `Arc<Mutex<PoolCatalog>>`; the store takes the shared catalog directly and
//!   [`ChunkStore::chunk_catalog`] returns that `Arc`.
//!
//! `capabilities()` speaks for the chunk store itself, not for the members:
//! every piece write is a `CreateNew` and every head a conditional PUT on the
//! control member, so `conditional_writes` and `conditional_complete` are
//! `Confirmed`, `multipart` is promised by the multipart module (spool, out-of-
//! order parts, finalize, complete under the write condition, abort, listings
//! and stale sweep), checksums are SHA-256, range reads are supported, and
//! copy/versioning/path-style are `false`.

pub(crate) mod conditions;
pub(crate) mod convert;
mod copy;
mod delete;
mod listing;
mod offload;
mod piece_deleter;
mod put;
mod read;
mod recover;
pub(crate) mod txns;

pub use piece_deleter::{DeferReason, DeletePieceOutcome, PieceDeleter, StorePieceDeleter};

use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use s3drive_capacity::PoolLimits;
use s3drive_catalog::pool::{
    FileRow, PieceRow, PieceState, PieceStateMark, PoolCatalog, file_get, piece_mark_state,
};
use s3drive_core::{ChecksumAlgorithm, ObjectKey};
use s3drive_fleet::Fleet;
use s3drive_pool::PiecePlacement;
use s3drive_storage::{Capabilities, ConditionalWriteSupport, ObjectStore};
use s3drive_transaction::ChunkControlPlane;

use crate::cache::{BlockCache, CacheStats};
use crate::errors::ChunkError;
use crate::piece_read::PieceReader;
use crate::piece_write::PieceWriter;
use crate::policy::ChunkPolicy;

/// Resolves the logical pool path of a file key so protection rules
/// (`policy.protection_for`) and placement rules see the same path the mount
/// index knows (design §5.11).
///
/// The pool crate itself keeps no path index; the mount's namespace index is
/// the only place a `s3drive/data/<entry id>` key maps back to a path. T33
/// wires its `IndexPaths` through [`ChunkStoreBuilder::with_paths`]. Without a
/// resolver every write gets the default protection and no path-based
/// placement rule.
pub trait LogicalPathResolver: Send + Sync {
    /// The pool-relative logical path of `key`, when known.
    fn path_of(&self, key: &ObjectKey) -> Option<String>;
}

/// Catalog-backed health sink of the piece reader: a copy the reader proves
/// corrupt is marked `stale` in one short catalog transaction. Best effort: a
/// failed mark never breaks the read that already fell back to a good copy.
struct CatalogPieceHealth {
    catalog: Arc<Mutex<PoolCatalog>>,
}

impl crate::piece_read::PieceHealth for CatalogPieceHealth {
    fn mark_stale(&self, row: &PieceRow) {
        let mark = PieceStateMark {
            chunk_id: row.chunk_id.clone(),
            piece_index: row.piece_index,
            member_id: row.member_id.clone(),
            state: PieceState::Stale,
            member_etag: None,
            member_size: None,
            now_ms: convert::now_ms(),
        };
        let mut guard = self.catalog.lock().unwrap_or_else(PoisonError::into_inner);
        let _ = guard.write_immediate(|tx| -> Result<(), ChunkError> {
            piece_mark_state(tx, mark)?;
            Ok(())
        });
    }
}

/// Derive the pool-scoped dedup key from the control chain key (design §5.7):
/// `blake3::derive_key("s3drive chunk dedup v1", chain_key)`.
#[must_use]
pub fn dedup_key_from_chain_key(chain_key: &[u8; 32]) -> [u8; 32] {
    blake3::derive_key("s3drive chunk dedup v1", chain_key)
}

/// Builds a [`ChunkStore`] and refuses what it cannot honour.
///
/// The design's builder fields map onto the real types as documented on the
/// module: `fleet` is the real [`Fleet`] over member adapters, `catalog` the
/// shared `Arc<Mutex<PoolCatalog>>`, `plane` the T18 [`ChunkControlPlane`],
/// `placement` the piece chooser and `limits` the pool's capacity limits.
/// The chain key is supplied with [`Self::with_chain_key`] (the design kept it
/// as a struct field): the control plane embeds its own copy for signing, and
/// the store needs the raw bytes to derive the dedup key. Manifests, heads and
/// dedup all require it.
pub struct ChunkStoreBuilder {
    fleet: Arc<Fleet>,
    catalog: Arc<Mutex<PoolCatalog>>,
    plane: Arc<ChunkControlPlane>,
    placement: Arc<dyn PiecePlacement>,
    limits: PoolLimits,
    policy: ChunkPolicy,
    spool_dir: PathBuf,
    now_ms: u64,
    chain_key: Option<[u8; 32]>,
    paths: Option<Arc<dyn LogicalPathResolver>>,
}

impl ChunkStoreBuilder {
    /// Start building the store over the fleet, catalog, control plane,
    /// placement chooser and capacity limits.
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        fleet: Arc<Fleet>,
        catalog: Arc<Mutex<PoolCatalog>>,
        plane: Arc<ChunkControlPlane>,
        placement: Arc<dyn PiecePlacement>,
        limits: PoolLimits,
        policy: ChunkPolicy,
        spool_dir: PathBuf,
        now_ms: u64,
    ) -> Self {
        Self {
            fleet,
            catalog,
            plane,
            placement,
            limits,
            policy,
            spool_dir,
            now_ms,
            chain_key: None,
            paths: None,
        }
    }

    /// Supply the control chain key (raw 32 bytes, the same bytes
    /// `MacKey::derive` was called with). Required: the build refuses without
    /// it.
    #[must_use]
    pub fn with_chain_key(mut self, key: [u8; 32]) -> Self {
        self.chain_key = Some(key);
        self
    }

    /// Supply the logical-path resolver for protection and placement rules.
    #[must_use]
    pub fn with_paths(mut self, paths: Arc<dyn LogicalPathResolver>) -> Self {
        self.paths = Some(paths);
        self
    }

    /// Finish the store, refusing every missing precondition:
    ///
    /// - an invalid policy or capacity limit set;
    /// - no chain key;
    /// - no usable control member adapter or one that does not confirm
    ///   conditional writes;
    /// - a fleet with no write-eligible member confirming conditional writes;
    /// - a catalog that is not schema v3, belongs to another pool, or runs
    ///   under another epoch than the control plane.
    ///
    /// # Errors
    ///
    /// [`ChunkError::InvalidPolicy`], [`ChunkError::Config`],
    /// [`ChunkError::Catalog`], [`ChunkError::Capacity`] or whatever the piece
    /// writer's own validation refuses.
    pub fn build(self) -> Result<Arc<ChunkStore>, ChunkError> {
        self.policy.validate()?;
        self.limits
            .validate()
            .map_err(|error| ChunkError::Config(format!("capacity limits: {error}")))?;
        let chain_key = self.chain_key.ok_or_else(|| {
            ChunkError::Config(
                "the pool has no control chain key; manifests, heads and dedup need it".to_owned(),
            )
        })?;
        let control = self.fleet.control_store().ok_or_else(|| {
            ChunkError::Config("the fleet has no usable control member adapter".to_owned())
        })?;
        if !control.capabilities().conditional_writes.is_confirmed() {
            return Err(ChunkError::Config(
                "the control member adapter does not confirm conditional writes".to_owned(),
            ));
        }
        if !self.fleet.capabilities().conditional_writes.is_confirmed() {
            return Err(ChunkError::Config(
                "no write-eligible member confirms conditional writes; piece writes need CreateNew"
                    .to_owned(),
            ));
        }
        let (schema_version, catalog_epoch, pool_name) = {
            let guard = self.catalog.lock().unwrap_or_else(PoisonError::into_inner);
            let state = guard.pool_state().map_err(ChunkError::Catalog)?;
            (guard.schema_version(), guard.epoch().to_owned(), state.name)
        };
        if schema_version != 3 {
            return Err(ChunkError::Config(format!(
                "the pool catalog is schema v{schema_version}, not v3; run `s3drive pool migrate` first"
            )));
        }
        if self.plane.epoch() != catalog_epoch {
            return Err(ChunkError::Config(format!(
                "the control plane epoch {:?} does not match the catalog epoch {catalog_epoch:?}",
                self.plane.epoch()
            )));
        }
        let pool = self.fleet.pool();
        if pool_name != pool.id.as_str() {
            return Err(ChunkError::Config(format!(
                "the catalog belongs to pool {pool_name:?}, not {:?}",
                pool.id.as_str()
            )));
        }

        let writer = PieceWriter::new(
            Arc::clone(&self.fleet),
            Arc::clone(&self.catalog),
            Arc::clone(&self.placement),
            self.policy.clone(),
            self.limits.clone(),
        )?;
        let fleet_for_reader: Arc<Fleet> = Arc::clone(&self.fleet);
        let members: Arc<dyn crate::piece_read::ReadMembers> = fleet_for_reader;
        let reader = PieceReader::new(
            members,
            Arc::new(BlockCache::new(self.policy.block_cache_bytes)),
            self.policy.read_concurrency,
        )
        .with_health(Arc::new(CatalogPieceHealth {
            catalog: Arc::clone(&self.catalog),
        }));
        let capabilities = Capabilities {
            conditional_writes: ConditionalWriteSupport::Confirmed,
            conditional_complete: ConditionalWriteSupport::Confirmed,
            multipart: true,
            checksums: vec![ChecksumAlgorithm::Sha256],
            path_style: false,
            versioning: false,
            copy: false,
            range_reads: true,
        };
        let snapshot_every = pool.metadata.snapshot_every_ops;
        let dedup_key = dedup_key_from_chain_key(&chain_key);
        Ok(Arc::new(ChunkStore {
            fleet: self.fleet,
            catalog: self.catalog,
            plane: self.plane,
            writer,
            reader,
            policy: self.policy,
            dedup_key,
            spool: crate::spool::Spool::new(self.spool_dir.clone()),
            spool_dir: self.spool_dir,
            multipart_lock: tokio::sync::Mutex::new(()),
            paths: self.paths,
            capabilities,
            journal_behind: AtomicU32::new(0),
            mutations: AtomicU64::new(0),
            snapshot_every,
            opened_at_ms: self.now_ms,
        }))
    }
}

/// The chunk store: one `ObjectStore` over the fleet, catalog and control
/// plane.
pub struct ChunkStore {
    pub(super) fleet: Arc<Fleet>,
    pub(super) catalog: Arc<Mutex<PoolCatalog>>,
    pub(super) plane: Arc<ChunkControlPlane>,
    pub(super) writer: PieceWriter,
    pub(super) reader: PieceReader,
    pub(super) policy: ChunkPolicy,
    pub(super) dedup_key: [u8; 32],
    /// Kept for the multipart module (T27); the store itself writes nothing
    /// local for a whole-object put.
    pub(super) spool_dir: PathBuf,
    /// The multipart spool over `spool_dir` (paths derived from the upload id).
    pub(super) spool: crate::spool::Spool,
    /// Serializes the multipart finalize/complete/abort critical sections;
    /// multipart uploads rarely overlap and one async mutex is enough.
    pub(super) multipart_lock: tokio::sync::Mutex<()>,
    pub(super) paths: Option<Arc<dyn LogicalPathResolver>>,
    pub(super) capabilities: Capabilities,
    pub(super) journal_behind: AtomicU32,
    pub(super) mutations: AtomicU64,
    pub(super) snapshot_every: u32,
    pub(super) opened_at_ms: u64,
}

impl ChunkStore {
    /// The shared pool catalog (schema v3) the store commits to.
    #[must_use]
    pub fn chunk_catalog(&self) -> &Arc<Mutex<PoolCatalog>> {
        &self.catalog
    }

    /// The control plane the store publishes manifests, heads, records and the
    /// journal through.
    #[must_use]
    pub fn plane(&self) -> &Arc<ChunkControlPlane> {
        &self.plane
    }

    /// The member fleet the store places pieces on and reads them from.
    #[must_use]
    pub fn fleet(&self) -> &Arc<Fleet> {
        &self.fleet
    }

    /// The chunk policy in force.
    #[must_use]
    pub fn policy(&self) -> &ChunkPolicy {
        &self.policy
    }

    /// Snapshot of the in-process block cache counters.
    #[must_use]
    pub fn cache_stats(&self) -> CacheStats {
        self.reader.cache_stats()
    }

    /// The millisecond stamp the store was built at (the caller's clock).
    #[must_use]
    pub fn opened_at_ms(&self) -> u64 {
        self.opened_at_ms
    }

    /// How many commits or journal appends could not reach the control chain
    /// (counted as "behind" and left for recovery / the next snapshot).
    #[must_use]
    pub fn journal_behind(&self) -> u32 {
        self.journal_behind.load(Ordering::SeqCst)
    }

    /// The local spool directory reserved for multipart uploads (T27).
    #[must_use]
    pub fn spool_dir(&self) -> &std::path::Path {
        &self.spool_dir
    }

    /// The store's own piece delete half (design §3.1): conditionally delete
    /// pieces of one chunk by chunk id and piece index.
    #[must_use]
    pub fn piece_deleter(&self) -> Arc<dyn PieceDeleter> {
        Arc::new(StorePieceDeleter::new(
            Arc::clone(&self.fleet),
            Arc::clone(&self.catalog),
        ))
    }

    /// The same delete half shaped for `s3drive-gc::GcCtx` (its `PieceDeleter`
    /// takes the concrete piece row the sweep already checked).
    #[must_use]
    pub fn gc_piece_deleter(&self) -> Arc<dyn s3drive_gc::PieceDeleter> {
        Arc::new(StorePieceDeleter::new(
            Arc::clone(&self.fleet),
            Arc::clone(&self.catalog),
        ))
    }

    // -----------------------------------------------------------------------
    // short catalog doors: lock for one synchronous closure, never across await
    // -----------------------------------------------------------------------

    pub(super) fn read_file(&self, file_key: &str) -> Result<Option<FileRow>, ChunkError> {
        let guard = self.catalog.lock().unwrap_or_else(PoisonError::into_inner);
        guard
            .read_with(|conn| file_get(conn, file_key))
            .map_err(ChunkError::Catalog)
    }

    pub(super) fn catalog_read<T, E>(
        &self,
        f: impl FnOnce(&rusqlite::Connection) -> Result<T, E>,
    ) -> Result<T, E> {
        let guard = self.catalog.lock().unwrap_or_else(PoisonError::into_inner);
        guard.read_with(f)
    }

    pub(super) fn catalog_write<T, E>(
        &self,
        f: impl FnOnce(&mut rusqlite::Transaction<'_>) -> Result<T, E>,
    ) -> Result<T, E>
    where
        E: From<rusqlite::Error>,
    {
        let mut guard = self.catalog.lock().unwrap_or_else(PoisonError::into_inner);
        guard.write_immediate(f)
    }

    pub(super) fn note_behind(&self) {
        self.journal_behind.fetch_add(1, Ordering::SeqCst);
    }
}

impl ObjectStore for ChunkStore {
    fn capabilities(&self) -> &Capabilities {
        &self.capabilities
    }

    fn get_range<'a>(
        &'a self,
        request: s3drive_storage::GetRangeRequest,
        cancel: tokio_util::sync::CancellationToken,
    ) -> s3drive_storage::BoxFuture<
        'a,
        Result<s3drive_storage::GetRangeOutcome, s3drive_storage::StorageError>,
    > {
        Box::pin(async move {
            let result = read::get_range(self, request, cancel).await;
            if let Ok(outcome) = &result {
                crate::observe::read(outcome.data.len() as u64);
            }
            result
        })
    }

    fn put<'a>(
        &'a self,
        request: s3drive_storage::PutRequest,
        cancel: tokio_util::sync::CancellationToken,
    ) -> s3drive_storage::BoxFuture<
        'a,
        Result<s3drive_storage::PutOutcome, s3drive_storage::StorageError>,
    > {
        Box::pin(async move {
            let result = put::put(self, request, cancel).await;
            if let Ok(outcome) = &result {
                crate::observe::write(outcome.size);
            }
            result
        })
    }

    fn head<'a>(
        &'a self,
        request: s3drive_storage::HeadRequest,
        cancel: tokio_util::sync::CancellationToken,
    ) -> s3drive_storage::BoxFuture<
        'a,
        Result<s3drive_core::ObjectMetadata, s3drive_storage::StorageError>,
    > {
        Box::pin(read::head(self, request, cancel))
    }

    fn list_page<'a>(
        &'a self,
        request: s3drive_storage::ListRequest,
        cancel: tokio_util::sync::CancellationToken,
    ) -> s3drive_storage::BoxFuture<
        'a,
        Result<s3drive_storage::ListPageOutcome, s3drive_storage::StorageError>,
    > {
        Box::pin(listing::list_page(self, request, cancel))
    }

    fn delete<'a>(
        &'a self,
        request: s3drive_storage::DeleteRequest,
        cancel: tokio_util::sync::CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<(), s3drive_storage::StorageError>> {
        Box::pin(delete::delete(self, request, cancel))
    }

    fn copy<'a>(
        &'a self,
        request: s3drive_storage::CopyRequest,
        cancel: tokio_util::sync::CancellationToken,
    ) -> s3drive_storage::BoxFuture<
        'a,
        Result<s3drive_storage::CopyOutcome, s3drive_storage::StorageError>,
    > {
        Box::pin(copy::copy(self, request, cancel))
    }

    fn create_multipart<'a>(
        &'a self,
        request: s3drive_storage::CreateMultipartRequest,
        cancel: tokio_util::sync::CancellationToken,
    ) -> s3drive_storage::BoxFuture<
        'a,
        Result<s3drive_storage::CreateMultipartOutcome, s3drive_storage::StorageError>,
    > {
        Box::pin(crate::multipart::create_multipart(self, request, cancel))
    }

    fn upload_part<'a>(
        &'a self,
        request: s3drive_storage::UploadPartRequest,
        cancel: tokio_util::sync::CancellationToken,
    ) -> s3drive_storage::BoxFuture<
        'a,
        Result<s3drive_storage::UploadPartOutcome, s3drive_storage::StorageError>,
    > {
        Box::pin(crate::multipart::upload_part(self, request, cancel))
    }

    fn complete_multipart<'a>(
        &'a self,
        request: s3drive_storage::CompleteMultipartRequest,
        cancel: tokio_util::sync::CancellationToken,
    ) -> s3drive_storage::BoxFuture<
        'a,
        Result<s3drive_storage::CompleteMultipartOutcome, s3drive_storage::StorageError>,
    > {
        Box::pin(crate::multipart::complete_multipart(self, request, cancel))
    }

    fn abort_multipart<'a>(
        &'a self,
        request: s3drive_storage::AbortMultipartRequest,
        cancel: tokio_util::sync::CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<(), s3drive_storage::StorageError>> {
        Box::pin(crate::multipart::abort_multipart(self, request, cancel))
    }

    fn list_parts<'a>(
        &'a self,
        request: s3drive_storage::ListPartsRequest,
        cancel: tokio_util::sync::CancellationToken,
    ) -> s3drive_storage::BoxFuture<
        'a,
        Result<s3drive_storage::ListPartsOutcome, s3drive_storage::StorageError>,
    > {
        Box::pin(crate::multipart::list_parts(self, request, cancel))
    }

    fn list_uploads<'a>(
        &'a self,
        request: s3drive_storage::ListUploadsRequest,
        cancel: tokio_util::sync::CancellationToken,
    ) -> s3drive_storage::BoxFuture<
        'a,
        Result<s3drive_storage::ListUploadsOutcome, s3drive_storage::StorageError>,
    > {
        Box::pin(crate::multipart::list_uploads(self, request, cancel))
    }
}
