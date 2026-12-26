//! The piece writer: turn one chunk into placed, reserved, uploaded, verified
//! and committed pieces (design §5.3.1).
//!
//! ## What one call does
//!
//! 1. **Look the chunk id up.** A ready chunk with the same content is returned
//!    as [`ChunkWriteState::Reused`] and nothing is uploaded; a row with the same
//!    id and different content is [`crate::ChunkError::DedupCollision`]; a row that is
//!    not ready yet is [`PieceWriteError::ChunkPending`] (an unready chunk is
//!    never reused, and two writers of one id never both win).
//! 2. **Build candidates.** Every pool member as placement sees it: the
//!    fleet's observed health/lifecycle, capacity from the catalog ledger, the
//!    declared failure domain and the confirmed conditional-write flag.
//! 3. **Place, admit, encode.** Raw single: one primary. Mirror-2: primary then
//!    a replica excluding the primary's domain. EC 4+2: six shards, each
//!    excluding every domain already taken, and the six domains are checked to
//!    be distinct. Each chosen piece is admitted by `admit_piece` before
//!    anything is written down.
//! 4. **One short catalog transaction** inserts the chunk row (`ready = 0`),
//!    reserves the piece bytes on each member and writes one `write_piece`
//!    intent per piece, linked to its reservation. No lock is held across a
//!    member call.
//! 5. **Member writes** run under a bounded concurrency
//!    (`policy.write_concurrency`): `PutObject` with `CreateNew` and the piece
//!    checksum. `PreconditionFailed`/`ConditionalConflict` HEADs the key: our
//!    own bytes (same size and checksum) are adopted, a foreign object is
//!    [`crate::ChunkError::PieceCollision`] and is never overwritten. Any failure
//!    cancels the siblings and rolls the chunk back: reservations released,
//!    landed objects deleted conditionally under our etag (never
//!    unconditionally), intents abandoned when the attempt definitely stored
//!    nothing or left `failed` for recovery when it might have.
//! 6. **One catalog transaction** upserts every piece as `unverified` with the
//!    landed etag/size, releases the reservation, and settles the intent
//!    `pending -> applied -> committed`. The ledger delta is the piece rows'
//!    reconcile inside the same transaction; `pool_state.seq` is not bumped.
//! 7. **Verify** each piece: HEAD the key, compare size, the recorded etag and
//!    the SHA-256 checksum (GET and hash when the member states no SHA-256
//!    header). A match marks the piece `present`; a mismatch marks it `stale`
//!    and returns [`crate::ChunkError::Integrity`] without marking the chunk ready.
//! 8. Once every piece is present, `chunk_mark_ready` flips the chunk row and
//!    the [`WrittenChunk`] is returned.
//!
//! ## Dedup
//!
//! The id itself is the planner's decision ([`crate::plan_generation`]): random
//! when dedup is off, keyed by the pool chain key when `dedup = "pool"`.
//! [`CatalogDedupProbe`] is the catalog lookahead the planner asks (`ready` ->
//! reuse, other content -> collision, not ready -> dedup miss). The writer
//! repeats the same classification for the final id, so a dedup hit that
//! appeared between planning and writing is reused without an upload and a
//! concurrent writer of one id ends with exactly one winner.
//!
//! ## Provenance
//!
//! Every piece row carries [`piece_key_digest`] (member prefix, pool, chunk id,
//! shard) and [`member_endpoint_fingerprint`] (member id, endpoint, bucket,
//! prefix); the `derive` module documents the frozen formulas.
//!
//! By role the implementation lives in: `plan` (candidates, placement,
//! admission, encoding), `catalog` (short transactions), `transfer` (member put,
//! verify, conditional delete), `write` (the orchestration above), `derive`
//! (provenance) and `error`/`types` (the public vocabulary).

mod catalog;
mod derive;
mod error;
mod plan;
mod transfer;
mod types;
mod write;

pub use derive::{
    PIECE_ENDPOINT_DOMAIN, PIECE_KEY_DIGEST_DOMAIN, member_endpoint_fingerprint, piece_key_digest,
};
pub use error::PieceWriteError;
pub use types::{ChunkWrite, ChunkWriteState, WrittenChunk, WrittenPiece};

use std::sync::{Arc, Mutex};

use s3drive_capacity::PoolLimits;
use s3drive_catalog::pool::PoolCatalog;
use s3drive_fleet::Fleet;
use s3drive_manifest::ChunkId;
use s3drive_pool::PiecePlacement;

use crate::plan::{DedupProbe, ExistingChunk};
use crate::policy::ChunkPolicy;

/// Catalog lookahead for the dedup planner: maps `chunk_get` to
/// [`ExistingChunk`].
///
/// A ready chunk with the same id answers `Ready { size, checksum }` (the
/// planner compares and then reuses or refuses); a row with `ready = 0`
/// answers `Pending` (dedup miss, random id, no waiting); a missing row is
/// `Absent`. A catalog read failure is treated as `Pending` so a broken lookup
/// becomes a dedup miss rather than a wrong collision.
#[derive(Clone)]
pub struct CatalogDedupProbe {
    catalog: Arc<Mutex<PoolCatalog>>,
}

impl CatalogDedupProbe {
    /// A probe over the pool catalog the writer shares.
    #[must_use]
    pub fn new(catalog: Arc<Mutex<PoolCatalog>>) -> Self {
        Self { catalog }
    }
}

impl DedupProbe for CatalogDedupProbe {
    fn lookup(&self, id: &ChunkId) -> ExistingChunk {
        catalog::dedup_lookup(&self.catalog, id)
    }
}

/// Writes chunks as pieces: placement, admission, reserve, intent, `CreateNew`
/// upload, catalog commit, verification and ready gate.
///
/// Cheap to share behind an `Arc`; every catalog transaction is short and
/// synchronous under the shared catalog lock, and no lock is held across a
/// member call.
pub struct PieceWriter {
    fleet: Arc<Fleet>,
    catalog: Arc<Mutex<PoolCatalog>>,
    placement: Arc<dyn PiecePlacement>,
    policy: ChunkPolicy,
    limits: PoolLimits,
}

impl PieceWriter {
    /// Build a writer over the fleet, catalog, placement chooser, chunk policy
    /// and capacity limits.
    ///
    /// The policy is validated here (chunk size profile, concurrency bounds,
    /// limits) so a bad configuration is a refusal at construction, not a
    /// surprise on the first chunk.
    ///
    /// # Errors
    ///
    /// [`crate::ChunkError::InvalidPolicy`] wrapped in [`PieceWriteError::Chunk`] when
    /// the policy does not validate.
    pub fn new(
        fleet: Arc<Fleet>,
        catalog: Arc<Mutex<PoolCatalog>>,
        placement: Arc<dyn PiecePlacement>,
        policy: ChunkPolicy,
        limits: PoolLimits,
    ) -> Result<Self, PieceWriteError> {
        policy.validate()?;
        Ok(Self {
            fleet,
            catalog,
            placement,
            policy,
            limits,
        })
    }

    /// The chunk policy in force (chunk size, concurrency, dedup switch).
    #[must_use]
    pub fn policy(&self) -> &ChunkPolicy {
        &self.policy
    }

    /// The fleet the writer places on.
    #[must_use]
    pub fn fleet(&self) -> &Arc<Fleet> {
        &self.fleet
    }

    /// The catalog the writer commits to.
    #[must_use]
    pub fn catalog(&self) -> &Arc<Mutex<PoolCatalog>> {
        &self.catalog
    }

    /// The dedup probe the planner asks about keyed candidate ids.
    #[must_use]
    pub fn dedup_probe(&self) -> CatalogDedupProbe {
        CatalogDedupProbe::new(Arc::clone(&self.catalog))
    }
}
