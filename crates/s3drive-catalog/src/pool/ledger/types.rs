//! The ledger's types: the errors, the reservation id, the limit handed in and
//! the per-member rows the arithmetic reads.

use std::fmt;

use s3drive_capacity::{MemberCapacity, MemberId, ReportedUsage, UsageSource};
use uuid::Uuid;

use super::super::model::ChunkId;
use crate::federation::FederationError;
use crate::federation::model::shown;

/// How long a reservation may sit untouched before the sweep takes it back.
///
/// A day, the same grace the whole-object ledger uses: long enough that no
/// honest piece write loses its claim, short enough that a dead writer's leak
/// does not shrink `Free` forever. A claim with a future `touched_at_ms` is
/// never swept.
pub const RESERVATION_TTL_MS: u64 = 24 * 60 * 60 * 1_000;

/// Convenience alias for the fallible chunk-ledger operations.
pub type LedgerResult<T> = std::result::Result<T, LedgerError>;

/// The catalog's own error alias, for the statements that only fail on sqlite
/// or a corrupt row.
pub type CatalogResult<T> = std::result::Result<T, FederationError>;

/// Everything the chunk ledger refuses on its own, on top of the catalog's
/// refusals.
#[derive(Debug, thiserror::Error)]
pub enum LedgerError {
    /// The request does not fit in the member's room.
    #[error("member {member} has no room for {need} bytes ({free} free)")]
    NoRoom {
        /// The member that was asked for room.
        member: String,
        /// Bytes the caller asked to reserve.
        need: u64,
        /// Room the member had at that moment.
        free: u64,
    },
    /// A reservation named a member this catalog does not hold.
    #[error("member {member} is not in this catalog")]
    UnknownMember {
        /// The id that was asked for.
        member: String,
    },
    /// A piece index past six shards.
    #[error("piece index {piece_index} is above {max}")]
    InvalidPieceIndex {
        /// The offending index.
        piece_index: u8,
        /// Highest index a chunk piece can have.
        max: u8,
    },
    /// A claim for zero bytes: the schema's `bytes > 0` forbids it.
    #[error("a reservation claims zero bytes")]
    ZeroBytes,
    /// A quantity does not fit sqlite's signed 64-bit integer.
    #[error("{field} {value} does not fit sqlite's integer")]
    OutOfRange {
        /// Which quantity it was (`bytes`, `reservation owner`).
        field: &'static str,
        /// The value that did not fit.
        value: u64,
    },
    /// The catalog itself refused: sqlite, a corrupt row, a key the pool cannot
    /// hold.
    #[error(transparent)]
    Catalog(#[from] FederationError),
}

impl From<rusqlite::Error> for LedgerError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Catalog(FederationError::from(error))
    }
}

impl LedgerError {
    /// Does this failure mean "come back later" (a lock, not a verdict)?
    ///
    /// [`LedgerError::NoRoom`] is a verdict: retrying it without a release in
    /// between only wastes a transaction. A busy or locked database is not, which
    /// is what `busy_timeout` absorbs and what a caller's bounded retry keys off.
    #[must_use]
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Catalog(error) => error.is_transient(),
            _ => false,
        }
    }
}

/// The id of one reservation: the only handle that gives the bytes back.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ReservationId(String);

impl ReservationId {
    /// Take an id from outside — a CLI argument, a log line. It has to be a
    /// uuid4, which is the only shape this catalog writes.
    ///
    /// # Errors
    ///
    /// [`LedgerError::Catalog`] carrying [`FederationError::InvalidKey`] for
    /// anything that is not a uuid4.
    pub fn parse(raw: impl Into<String>) -> LedgerResult<Self> {
        let raw = raw.into();
        match Uuid::parse_str(&raw) {
            Ok(uuid) if uuid.get_version_num() == 4 => Ok(Self(uuid.to_string())),
            _ => Err(FederationError::InvalidKey {
                field: "reservation id",
                value: shown(&raw),
                reason: "it is not a uuid4",
            }
            .into()),
        }
    }

    /// The id as stored: lowercase uuid4.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub(super) fn generate() -> Self {
        Self(Uuid::new_v4().to_string())
    }
}

impl fmt::Display for ReservationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// The ceiling the caller knows about for one member, and the pool-wide floor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemberLimit {
    /// Total bytes the member may hold; `None` means "nothing states a total in
    /// this mode", which the arithmetic answers as zero free.
    pub total: Option<u64>,
    /// The pool-wide reserve (`[pool.capacity] reserve`); the larger of it and
    /// the member's own floor wins.
    pub reserve: u64,
}

impl MemberLimit {
    /// A member nothing states a total for in this mode.
    #[must_use]
    pub const fn undeclared() -> Self {
        Self {
            total: None,
            reserve: 0,
        }
    }

    /// A member that may hold at most `total` bytes.
    #[must_use]
    pub const fn of(total: u64) -> Self {
        Self {
            total: Some(total),
            reserve: 0,
        }
    }

    /// The same limit with the pool's reserve floor attached.
    #[must_use]
    pub const fn with_reserve(self, reserve: u64) -> Self {
        Self {
            total: self.total,
            reserve,
        }
    }
}

/// A claim about to be taken on one member for one chunk piece.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NewReservation<'a> {
    /// Member the bytes are promised to.
    pub member_id: &'a str,
    /// The chunk the piece belongs to.
    pub chunk_id: &'a ChunkId,
    /// Which piece of the chunk (0 for raw, 0..=5 for EC).
    pub piece_index: u8,
    /// Bytes to promise.
    pub bytes: u64,
    /// Owning `piece_journal` row, when the intent already exists; `None` means
    /// the claim was taken before anybody wrote the intent.
    pub owner: Option<u64>,
}

/// The ledger's numbers for one member, as one row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberCapacityRow {
    /// The member these numbers belong to.
    pub member_id: String,
    /// Σ bytes of the `chunk_pieces` rows here — derived, maintained by the
    /// piece statements through [`adjust_indexed`].
    pub indexed_used: u64,
    /// Everything already promised on this member: Σ live `reservations.bytes`
    /// (v2 rows included).
    pub reserved_bytes: u64,
    /// The per-upload pending part of [`Self::reserved_bytes`]. Always zero for
    /// the chunk ledger: chunk uploads already hold their room as piece
    /// reservations (see the module docs), so there is no second claim to add.
    pub pending_uploads: u64,
    /// What the provider said it stores, when it says anything at all.
    pub reported_used: Option<u64>,
    /// When that figure was measured, ms since the epoch.
    pub reported_at_ms: Option<u64>,
    /// Where that figure came from, in the schema's own spelling.
    pub reported_source: String,
    /// Bytes kept free on purpose before the member is called full.
    pub reserve_floor: u64,
}

impl MemberCapacityRow {
    /// The same facts in the shape the capacity arithmetic takes.
    ///
    /// `None` when the stored id is not one `s3drive-pool` would accept. `limit`
    /// is left empty on purpose: the total is the caller's number.
    #[must_use]
    pub fn as_capacity(&self) -> Option<MemberCapacity> {
        let id = MemberId::new(self.member_id.clone()).ok()?;
        Some(MemberCapacity {
            id,
            limit: None,
            provider_total: None,
            indexed_used: self.indexed_used,
            reported_usage: self.reported_used.map(|value| ReportedUsage {
                value,
                source: usage_source_of(&self.reported_source),
                at_ms: self.reported_at_ms.unwrap_or(0),
            }),
            reserved: self.reserved_bytes.saturating_sub(self.pending_uploads),
            pending_uploads: self.pending_uploads,
            reserve_floor: self.reserve_floor,
        })
    }
}

/// Map a stored usage provenance to the arithmetic crate's vocabulary.
///
/// The catalog keeps the provider's own names (see the schema's comment on
/// `capacity.reported_source`), and the arithmetic reads only the value — the
/// source decides nothing about room. So an unfamiliar name is read as the
/// provider's own figure, which is what a future physical source would be.
fn usage_source_of(stored: &str) -> UsageSource {
    match stored {
        "minio-admin" => UsageSource::ProviderQuota,
        "listing" => UsageSource::Listing,
        "operator" => UsageSource::Operator,
        _ => UsageSource::ProviderMetrics,
    }
}

/// One member's stored number against the number its chunk-piece rows add up to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberReconciliation {
    /// The member that was checked.
    pub member_id: String,
    /// `capacity.indexed_used` as stored.
    pub stored: u64,
    /// Σ piece bytes derived from `chunk_pieces` + `chunks` on that member.
    pub derived: u64,
    /// `derived - stored`: zero means the bookkeeping kept up.
    pub drift: i64,
}

impl MemberReconciliation {
    /// Did this member's bookkeeping keep up?
    #[must_use]
    pub fn is_clean(&self) -> bool {
        self.drift == 0
    }
}

/// What [`reconcile`] found: one entry per member, clean or not.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconcileReport {
    /// Every member with a capacity row or a live piece, in member-id order.
    pub members: Vec<MemberReconciliation>,
}

impl ReconcileReport {
    /// Is every member's stored number the derived one?
    #[must_use]
    pub fn is_clean(&self) -> bool {
        self.members.iter().all(MemberReconciliation::is_clean)
    }

    /// The members whose number is wrong, in member-id order.
    pub fn drifted(&self) -> impl Iterator<Item = &MemberReconciliation> + '_ {
        self.members.iter().filter(|row| !row.is_clean())
    }
}
