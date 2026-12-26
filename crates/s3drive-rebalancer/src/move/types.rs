//! The boundary types of one move: the context it runs in, the knobs, the outcome
//! and every refusal.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use s3drive_catalog::federation::journal::JournalError;
use s3drive_catalog::federation::{FederationError, PoolCatalog};
use s3drive_pool::{MemberId, Pool};
use s3drive_storage::{ObjectStore, StorageError};

use super::super::throttle::ThrottleError;
use super::super::{CallObserver, CallOutcome};
use crate::piece::PieceMemberFacts;

/// The default read window, which is also the largest object this build moves
/// through one put.
pub const DEFAULT_READ_BUFFER: u64 = 8 * 1024 * 1024;

/// Bytes per part of a streamed move, and the window the source is read in when
/// the object is too big for one put.
///
/// 8 MiB is the smallest part size S3 accepts for every part but the last, so a cut
/// with this default is accepted everywhere the pool can write. A smaller cut is
/// allowed here and refused by a real member, which is honest; the tests cut at
/// 4 MiB so a 20 MiB object forces five parts.
pub const DEFAULT_PART_SIZE: u64 = 8 * 1024 * 1024;

/// How a move proves the destination holds the right bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum VerifyMode {
    /// Trust the member's own checksum for the stored object, and refuse to start
    /// when either end has not confirmed the algorithm. This is the default.
    #[default]
    ProviderChecksum,
    /// Read the destination back and hash it. Always possible, and it costs the
    /// egress of a second read.
    Reread,
}

impl std::fmt::Display for VerifyMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::ProviderChecksum => "verify = checksum",
            Self::Reread => "verify = reread",
        })
    }
}

/// The knobs one executor run reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MoveOptions {
    /// How the destination is proven to hold the bytes.
    pub verify: VerifyMode,
    /// Bytes per ranged read inside a move, and per read-back window when
    /// verifying by re-read.
    pub read_buffer: u64,
    /// The largest object this build moves through a single put. Above it the
    /// object goes through the destination's multipart lifecycle, cut into parts
    /// of [`Self::part_size`].
    pub single_put_max: u64,
    /// Bytes per part of a streamed move, and the window its source is read in.
    pub part_size: u64,
}

impl Default for MoveOptions {
    fn default() -> Self {
        Self {
            verify: VerifyMode::default(),
            read_buffer: DEFAULT_READ_BUFFER,
            single_put_max: DEFAULT_READ_BUFFER,
            part_size: DEFAULT_PART_SIZE,
        }
    }
}

/// Whether the executed request was a move or a replica write.
///
/// The two share this whole code path on purpose: a repair that adds a copy has the
/// same crash windows as a rebalance that moves one, so they must not be two
/// implementations that can drift.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MoveKind {
    /// Copy to the destination and delete the source: the catalog keeps one copy.
    Move,
    /// Copy to the destination and keep the source: the catalog keeps both.
    Replicate,
}

impl MoveKind {
    /// The journal op this kind records.
    #[must_use]
    pub(super) fn journal_op(self) -> s3drive_catalog::federation::JournalOp {
        use s3drive_catalog::federation::JournalOp;
        match self {
            Self::Move => JournalOp::Move,
            Self::Replicate => JournalOp::Replicate,
        }
    }
}

impl std::fmt::Display for MoveKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Move => "move",
            Self::Replicate => "replicate",
        })
    }
}

/// How a landed copy was confirmed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verification {
    /// The destination member reported our checksum for the object it stored.
    ProviderChecksum,
    /// The destination was read back in windows and hashed here.
    Reread {
        /// bytes read back for the check.
        bytes: u64,
    },
    /// The catalog already recorded this copy as verified and this run copied
    /// nothing (a repeated request for a move that is already done).
    Recorded,
}

/// Where the bytes ended up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LandedCopy {
    /// the member holding the new copy.
    pub member: String,
    /// the key that member stores, which is the pool key.
    pub physical_key: String,
    /// the member's own etag for the copy, when it answered one.
    pub etag: Option<String>,
    /// the size the copy holds.
    pub size: u64,
}

/// What one executed request cost and left behind.
///
/// The three counters are what a CLI needs to report egress honestly: the pool pays
/// for every byte it pulls off a member, and the source delete is a request even
/// though it moves none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MoveOutcome {
    /// the object.
    pub key: String,
    /// move or replica write.
    pub kind: MoveKind,
    /// the journal row this run used; `0` when it inherited none (nothing to do).
    pub seq: u64,
    /// the object's size, which is what the copy is checked against.
    pub bytes: u64,
    /// bytes this run pulled off a member: the source reads plus any read-back.
    pub bytes_read: u64,
    /// bytes this run handed to the destination member (`0` when it adopted a copy
    /// an earlier attempt had already written).
    pub bytes_written: u64,
    /// member calls this run made, the source delete included.
    pub requests: u64,
    /// how the destination was confirmed.
    pub verified: Verification,
    /// the new copy.
    pub destination: LandedCopy,
    /// is the source copy gone? Always `true` for a replica write, which never
    /// deletes one.
    pub source_removed: bool,
    /// why the source copy is still there, when it is.
    pub leftover: Option<String>,
    /// did this run finish a move an earlier run (or a crash) had started?
    pub resumed: bool,
}

/// Everything a move can refuse, and why.
#[derive(Debug, thiserror::Error)]
pub enum MoveError {
    /// The request names a member this context has no store for.
    #[error("the pool has no store for member {member}")]
    UnknownMember {
        /// the member id the request named.
        member: String,
    },
    /// A move from a member to itself is not a move.
    #[error("a move from {member} to itself is not a move")]
    DestinationIsSource {
        /// the member both ends name.
        member: String,
    },
    /// The destination would take a write it cannot guard, which the pool never
    /// does.
    #[error(
        "{member} has not confirmed conditional writes, so a copy onto it cannot be \
         created-new and a move there would not be safe"
    )]
    DestinationNotGuarded {
        /// the destination member.
        member: String,
    },
    /// The destination takes the parts but would not guard the complete, so a
    /// multipart copy cannot be created-new there either.
    #[error(
        "{member} accepts the parts of a multipart upload but does not honour a \
         condition on complete, so the copy could not be created-new"
    )]
    CompleteNotGuarded {
        /// the destination member.
        member: String,
    },
    /// The object needs a multipart upload and the destination has none.
    #[error(
        "{member} cannot take a {bytes}-byte object: it has not confirmed multipart \
         uploads, and one put carries at most {ceiling} bytes"
    )]
    DestinationLacksMultipart {
        /// the destination member.
        member: String,
        /// the object's size.
        bytes: u64,
        /// the single-put ceiling the destination is stuck with.
        ceiling: u64,
    },
    /// A cut of the object would need more parts than a provider accepts.
    #[error(
        "the object is {bytes} bytes, which at {part_size} bytes per part needs {needed} \
         parts; a provider accepts at most {max}"
    )]
    TooManyParts {
        /// the object's size.
        bytes: u64,
        /// the part size it would be cut at.
        part_size: u64,
        /// the last part number a provider takes.
        max: u32,
        /// the smallest part size that would fit.
        needed: u64,
    },
    /// Verification is not possible the way this run was configured, so the move
    /// does not start.
    #[error("cannot verify with {mode}: {reason}")]
    VerifyUnavailable {
        /// the mode that could not be honoured.
        mode: VerifyMode,
        /// what is missing, in one sentence a caller can print.
        reason: String,
    },
    /// The object does not fit the buffer this build holds it in.
    #[error(
        "the object is {bytes} bytes, more than this build can address in one buffer \
         on this target ({ceiling})"
    )]
    TooLarge {
        /// the object's size.
        bytes: u64,
        /// the largest size one buffer can carry here.
        ceiling: u64,
    },
    /// A configured window is not something the throttle can admit.
    #[error(
        "a {knob} of {bytes} bytes is not admissible: it must be between 1 and the \
         throttle's burst of {burst} bytes"
    )]
    WindowNotAdmissible {
        /// which knob it was, spelled as the caller sets it.
        knob: &'static str,
        /// the configured value.
        bytes: u64,
        /// the throttle's burst.
        burst: u64,
    },
    /// The object the plan named is not in the catalog any more.
    #[error("the object {key:?} is not live in the pool: {reason}")]
    SourceMissing {
        /// the object.
        key: String,
        /// why the catalog answered "no", in one sentence.
        reason: String,
    },
    /// The copy the plan saw on the source member is no longer recorded.
    #[error("the source member {member} no longer holds a copy the catalog names")]
    SourceCopyMissing {
        /// the member the plan read the copy from.
        member: String,
    },
    /// The bytes are not what the catalog, or the source member, said they were.
    #[error("the source of {key:?} changed under the move: {reason}")]
    SourceChanged {
        /// the object.
        key: String,
        /// what changed.
        reason: String,
    },
    /// The catalog's digest for this object is spelled in a shape this build does not
    /// read as its algorithm's wire form, so it cannot be compared with the bytes.
    ///
    /// Refused rather than re-encoded: a move that quietly reconciled two spellings of
    /// one digest could pass the check on a foreign value and then delete the source of
    /// an object nobody verified.
    #[error("{key:?}: the catalog's digest cannot be compared with the bytes: {reason}")]
    ChecksumNotWire {
        /// the object.
        key: String,
        /// what is stored and what a value has to look like, in one sentence.
        reason: String,
    },
    /// The destination already holds an object this move did not put there.
    #[error("{member} already holds an object at {key:?}; the move is refused, not rebased")]
    DestinationExists {
        /// the object.
        key: String,
        /// the destination member.
        member: String,
    },
    /// The destination holds something other than the bytes the move wrote.
    #[error("the destination of {key:?} holds {found} bytes where the move wrote {expected}")]
    DestinationDiffers {
        /// the object.
        key: String,
        /// what the move wrote.
        expected: u64,
        /// what the destination answered.
        found: u64,
    },
    /// The object's revision moved between planning and committing.
    #[error("the pool moved {key:?} to revision {found} since the plan saw {expected}")]
    VersionMoved {
        /// the object.
        key: String,
        /// the revision the plan expected.
        expected: u64,
        /// the revision the catalog holds.
        found: u64,
    },
    /// The journal and the catalog disagree about how far this move got.
    #[error(
        "journal row {seq} is {state} and the catalog does not match it; a recovery pass \
         settles this"
    )]
    IntentOutOfStep {
        /// the row.
        seq: u64,
        /// what the row says.
        state: &'static str,
    },
    /// A key this build cannot address: a pool key or a member's physical key.
    #[error("a key this build cannot use: {reason}")]
    InvalidKey {
        /// what was wrong with it.
        reason: String,
    },
    /// The caller cancelled.
    #[error("the move was cancelled")]
    Cancelled,
    /// The throttle refused: a spent op budget, an unfillable window, or a
    /// cancellation that raced the permit.
    #[error(transparent)]
    Throttle(#[from] ThrottleError),
    /// The catalog refused.
    #[error(transparent)]
    Catalog(#[from] FederationError),
    /// The journal refused a write.
    #[error(transparent)]
    Journal(#[from] JournalError),
    /// The catalog's object and location rows refused.
    #[error(transparent)]
    Objects(#[from] s3drive_catalog::federation::objects::ObjectError),
    /// A member refused or did not answer.
    #[error(transparent)]
    Storage(#[from] s3drive_storage::StorageError),
    /// sqlite refused a statement the commit ran directly.
    #[error(transparent)]
    Sqlite(#[from] rusqlite::Error),
    /// The catalog's blocking task did not finish.
    #[error("the catalog task did not finish: {0}")]
    Task(String),
    /// The chunk catalog's piece journal refused a row write.
    #[error(transparent)]
    PieceJournal(#[from] s3drive_catalog::pool::journal::JournalError),
    /// The chunk catalog refused a piece statement.
    #[error(transparent)]
    Chunks(#[from] s3drive_catalog::pool::ChunksError),
    /// The source piece row records no etag, so the source delete could not be
    /// guarded with `If-Match`; an unconditional delete is never done.
    #[error(
        "the source piece of chunk {chunk} (index {piece_index}) on member {member} has no \
         recorded etag, so its delete cannot be guarded"
    )]
    SourceEtagMissing {
        /// the chunk.
        chunk: String,
        /// the piece index.
        piece_index: u8,
        /// the member holding the piece.
        member: String,
    },
    /// The destination member is in a failure domain another live piece of the
    /// same chunk already occupies (mirror-2 / ec-4-2 guard).
    #[error(
        "chunk {chunk} cannot put a piece on member {member}: its failure domain {domain} \
         already holds another live piece of the chunk"
    )]
    ChunkDomainConflict {
        /// the chunk.
        chunk: String,
        /// the destination member.
        member: String,
        /// the domain that collided.
        domain: String,
    },
    /// The domain guard could not be proven because a member's failure domain is
    /// unknown to the context.
    #[error(
        "chunk {chunk} needs a failure-domain check, but the domain of member {member} is \
         not known to the move context"
    )]
    DomainUnverified {
        /// the chunk.
        chunk: String,
        /// the member whose domain is missing.
        member: String,
    },
    /// Moving this EC shard would leave fewer than four other readable shards.
    #[error(
        "chunk {chunk} shard {piece_index} cannot move: only {available} other shards stay \
         readable, and the EC read quorum needs {needed}"
    )]
    ChunkUnavailableInFlight {
        /// the chunk.
        chunk: String,
        /// the shard index being moved.
        piece_index: u8,
        /// other readable shards.
        available: u8,
        /// shards needed for the read quorum.
        needed: u8,
    },
    /// A piece move needs a fact about the destination member (its endpoint
    /// fingerprint) that the context was not given.
    #[error("the move context has no {fact} for member {member}")]
    MemberFactsMissing {
        /// the member the fact is about.
        member: String,
        /// which fact is absent, in prose.
        fact: &'static str,
    },
    /// The piece planner refused its inputs.
    #[error(transparent)]
    Plan(#[from] crate::RebalanceError),
}

impl MoveError {
    /// Did the caller ask to stop, rather than the world saying no?
    ///
    /// A cancelled run is the one outcome that leaves work worth resuming: a streamed
    /// move keeps its upload and the parts the member holds for the next run, where a
    /// refusal throws them away.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        match self {
            Self::Cancelled => true,
            Self::Throttle(error) => {
                matches!(error, super::super::throttle::ThrottleError::Cancelled)
            }
            _ => false,
        }
    }
}

/// What `execute_move` works against: the pool's catalog, the members' stores, and
/// the knobs one run reads.
///
/// The catalog is shared with whoever else has the pool open (a mount, the CLI),
/// exactly like `CatalogHandle` does in the federation crate — one connection, one
/// transaction at a time, no second view of the pool that can disagree with this
/// one.
#[derive(Clone)]
pub struct MoveCtx {
    pub(crate) catalog: Arc<Mutex<PoolCatalog>>,
    pub(crate) members: BTreeMap<String, Arc<dyn ObjectStore>>,
    pub(crate) options: MoveOptions,
    /// The pool as the document describes it, when the caller has it. A drop
    /// reads the replication promise from here; a move does not need it.
    pub(crate) pool: Option<Pool>,
    /// Where each member call is reported; `None` when nobody asked for health feedback.
    pub(crate) observer: Option<Arc<dyn CallObserver>>,
    /// Piece-mover facts per member: failure domain, health, fingerprint.
    pub(crate) member_facts: BTreeMap<String, PieceMemberFacts>,
}

impl std::fmt::Debug for MoveCtx {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MoveCtx")
            .field("members", &self.members.keys().collect::<Vec<_>>())
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

impl MoveCtx {
    /// A context over one pool catalog, with no members yet.
    pub fn new(catalog: Arc<Mutex<PoolCatalog>>, options: MoveOptions) -> Self {
        Self {
            catalog,
            members: BTreeMap::new(),
            options,
            pool: None,
            observer: None,
            member_facts: BTreeMap::new(),
        }
    }

    /// Record what the piece mover needs to know about one member besides its
    /// store: failure domain, health and endpoint fingerprint.
    #[must_use]
    pub fn with_member_facts(mut self, id: impl Into<String>, facts: PieceMemberFacts) -> Self {
        self.member_facts.insert(id.into(), facts);
        self
    }

    /// The facts recorded for one member, if any.
    #[must_use]
    pub(crate) fn member_facts(&self, id: &str) -> Option<&PieceMemberFacts> {
        self.member_facts.get(id)
    }

    /// Tell the move where to report every member call it makes.
    ///
    /// The composition root hands the federated store's own health mechanism in
    /// (`note_call` / `note_failure`), so a member that fails a move step moves the same
    /// tracker and catalog row a failed put or read would.
    #[must_use]
    pub fn with_observer(mut self, observer: Arc<dyn CallObserver>) -> Self {
        self.observer = Some(observer);
        self
    }

    /// Add one member's store. A later call with the same id replaces it.
    #[must_use]
    pub fn with_member(mut self, id: impl Into<String>, store: Arc<dyn ObjectStore>) -> Self {
        self.members.insert(id.into(), store);
        self
    }

    /// Attach the pool description, so a drop can check the replication promise
    /// (the copy count and the failure domains the policy keeps) before it deletes.
    #[must_use]
    pub fn with_pool(mut self, pool: Pool) -> Self {
        self.pool = Some(pool);
        self
    }

    /// The pool description, when the caller supplied one.
    #[must_use]
    pub fn pool(&self) -> Option<&Pool> {
        self.pool.as_ref()
    }

    /// The knobs this context was built with.
    #[must_use]
    pub fn options(&self) -> MoveOptions {
        self.options
    }

    /// One member's store, if the context has it.
    #[must_use]
    pub fn member(&self, id: &str) -> Option<&Arc<dyn ObjectStore>> {
        self.members.get(id)
    }

    pub(crate) fn member_or_err(&self, id: &str) -> Result<Arc<dyn ObjectStore>, MoveError> {
        self.members
            .get(id)
            .cloned()
            .ok_or_else(|| MoveError::UnknownMember {
                member: id.to_owned(),
            })
    }

    /// Run one closure against the catalog on a blocking thread.
    ///
    /// The catalog is sqlite: every call is blocking, so it never runs on the
    /// reactor. The closure opens the transaction itself — [`PoolCatalog::write`]
    /// for a bookkeeping row, [`PoolCatalog::write_immediate`] for the one commit
    /// that validates a revision — and a refusal rolls it back.
    pub(crate) async fn catalog_call<T, E, F>(&self, f: F) -> Result<T, MoveError>
    where
        T: Send + 'static,
        E: Into<MoveError> + From<rusqlite::Error> + Send + 'static,
        F: FnOnce(&mut PoolCatalog) -> Result<T, E> + Send + 'static,
    {
        let catalog = Arc::clone(&self.catalog);
        tokio::task::spawn_blocking(move || f(&mut lock(&catalog)))
            .await
            .map_err(|error| MoveError::Task(error.to_string()))?
            .map_err(Into::into)
    }

    /// The size of one read window: never more than what is left.
    pub(crate) fn window(&self, remaining: u64) -> u64 {
        remaining.min(self.options.read_buffer)
    }

    /// Report one member call's result to the observer, when there is one.
    ///
    /// A success is an answer; a failure is passed on whole and classified there, so
    /// this crate does not keep a second table of which errors are a member's fault.
    pub(crate) async fn observe<T>(
        &self,
        member: &MemberId,
        started: Instant,
        result: &Result<T, StorageError>,
    ) {
        let Some(observer) = &self.observer else {
            return;
        };
        let outcome = match result {
            Ok(_) => CallOutcome::Answered {
                latency: started.elapsed(),
            },
            Err(error) => CallOutcome::Failed(error),
        };
        observer.observe(member, outcome).await;
    }
}

/// The catalog's own connection behind its mutex, with a poisoned lock treated as
/// usable: a panic elsewhere must not make the pool unreadable.
fn lock(catalog: &Arc<Mutex<PoolCatalog>>) -> MutexGuard<'_, PoolCatalog> {
    catalog.lock().unwrap_or_else(PoisonError::into_inner)
}
