//! The capacity ledger: what each member holds, and the bytes promised to writes
//! that have not landed yet.
//!
//! A reservation is the pool's own promise, never a provider's: no S3 endpoint
//! reserves anything for us, so a write that reaches a full bucket is rejected
//! after the bytes were sent. That is why the claim is taken here, in sqlite,
//! before a byte leaves the machine — and why `capacity.reported_used` (the
//! provider's own figure, daily, physically inclusive of versions and unfinished
//! uploads) never replaces the admission budget.
//!
//! ## The arithmetic of [`PoolCatalog::reserve`]
//!
//! Read and write inside one `IMMEDIATE` transaction, so two writers in two
//! processes cannot both see the last free block:
//!
//! ```text
//! used = max(capacity.indexed_used, capacity.reported_used)  -- the larger, never the sum
//! held = Σ reservations.bytes + Σ multipart.bytes_reserved    -- a row present is a live claim
//! free = total - used - reserve_floor - held                  -- saturating, never below zero
//! refused when bytes > free, and the refusal carries { member, need, free }
//! ```
//!
//! `total` is the caller's number: the catalog does not know the configured
//! limit (`[pool.capacity]`, a member's `capacity_limit`, a virtual pool total),
//! so [`MemberLimit`] carries it in. [`MemberLimit::unlimited`] is a member with
//! no ceiling at all: every request fits and nothing is ever refused on room.
//!
//! Taking the larger of the two used numbers only ever shrinks admission: a
//! stale reported figure can make the pool more careful, never less, and a figure
//! that grows has to be refreshed by whoever measures it. With no reported figure
//! the expression collapses to the indexed number alone.
//!
//! ## The order the store calls this in
//!
//! ```text
//! 1. reserve            -- short transaction; the claim is durable when it returns
//! 2. member.put         -- the only place a network call happens; never inside a transaction
//! 3. reserve + release, adjust_indexed, locations upsert
//!    -- one transaction for the settle: the claim goes away and the bytes land
//! 4. on failure: release (or release_for_key from a recovery sweep), nothing else
//! ```
//!
//! Nothing here holds a transaction across a provider call, and nothing here
//! starts a thread or a timer: `now_ms` is always the caller's.
//!
//! ## Why a reservation expires
//!
//! A claim is a promise with no other trace. A writer killed between `reserve`
//! and the put leaves a row and nothing else — no open handle, no journal owner
//! to ask, no process to blame. So every claim carries a lease
//! (`reservations.touched_at_ms`) and [`PoolCatalog::expire`] takes back the ones
//! nobody touched for [`RESERVATION_TTL_MS`]. A long upload keeps its claim by
//! calling [`PoolCatalog::touch`]; nothing else does. A stamp in the future is
//! never swept — clock skew must not free somebody's room.
//!
//! ## `indexed_used` is derived, never authored
//!
//! `capacity.indexed_used` answers one question: what did *we* put on this
//! member. The `locations` table is owned by the objects side, so this file
//! cannot hook its inserts and deletes — instead every write path that adds or
//! removes a location row must call [`PoolCatalog::adjust_indexed`] in the *same*
//! transaction, with the row's accounted size (`member_size` when the member
//! reported one, the object's logical size otherwise; see
//! [`super::model::LocationRow::accounted_size`]). A path that forgets shows up
//! as drift in [`PoolCatalog::reconcile`], which recomputes the number from the
//! location rows and compares — that is the safety net for the invariant, not a
//! substitute for calling the hook.

use std::collections::BTreeMap;
use std::fmt;

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use uuid::Uuid;

use super::db::PoolCatalog;
use super::error::FederationError;
use super::model::{shown, validate_key, validate_member_id};

/// How long a reservation may sit untouched before the sweep takes it back.
///
/// A day, the same grace the exclusive-writer lock uses: long enough that no
/// honest upload loses its claim, short enough that a dead writer's leak does not
/// shrink `Free` forever. A claim with a future `touched_at_ms` is never swept, so
/// a clock that jumps forward does not cost anybody their room either.
pub const RESERVATION_TTL_MS: u64 = 24 * 60 * 60 * 1_000;

/// Convenience alias for the fallible ledger operations.
pub type LedgerResult<T> = std::result::Result<T, LedgerError>;

/// Everything the ledger refuses on its own, on top of the catalog's refusals.
///
/// "No room" and "the number would go negative" are answers, not faults: they
/// name the member and the numbers the decision was made on, because a caller
/// that has to tell a user why the write did not fit needs those three values.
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
    /// A reservation named a member this catalog does not hold. An id that is
    /// well-formed but unknown is a wiring bug, so it is named rather than left
    /// to a foreign-key message.
    #[error("member {member} is not in this catalog")]
    UnknownMember {
        /// The id that was asked for.
        member: String,
    },
    /// `indexed_used` would have gone below zero, which only a double release or a
    /// decrement for a row that was never added can do. Refused instead of
    /// clamped: clamping would hide exactly the drift `reconcile` exists to find.
    #[error("indexed_used for member {member} would go negative: {current} {delta:+}")]
    IndexedBelowZero {
        /// The member whose number refused to move.
        member: String,
        /// The number as stored.
        current: u64,
        /// The delta that was refused.
        delta: i64,
    },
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

/// The id of one reservation: what a caller keeps between the decision and the
/// put, and the only handle that gives the bytes back.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ReservationId(String);

impl ReservationId {
    /// Take an id from outside — a CLI argument, a log line. It has to be a uuid4,
    /// which is the only shape this catalog writes.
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

    fn generate() -> Self {
        Self(Uuid::new_v4().to_string())
    }
}

impl fmt::Display for ReservationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// The ceiling the caller knows about for one member.
///
/// The catalog stores a `capacity_limit` but is not the thing that decides the
/// number: quota mode sums configured limits, a virtual pool has its own total,
/// and an attach-mode bucket has none. So the decision-maker passes it in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MemberLimit {
    /// Total bytes the member may hold; `None` for "no ceiling was configured".
    pub total: Option<u64>,
}

impl MemberLimit {
    /// A member with no ceiling at all: every request fits.
    #[must_use]
    pub const fn unlimited() -> Self {
        Self { total: None }
    }

    /// A member that may hold at most `total` bytes.
    #[must_use]
    pub const fn of(total: u64) -> Self {
        Self { total: Some(total) }
    }

    /// Room left after everything held, kept free and already promised.
    ///
    /// Saturating everywhere: a member that is already over its ceiling has zero
    /// room, not a negative number that a later subtraction could turn positive.
    #[must_use]
    pub fn room(self, used: u64, reserve_floor: u64, held: u64) -> u64 {
        match self.total {
            Some(total) => total
                .saturating_sub(used)
                .saturating_sub(reserve_floor)
                .saturating_sub(held),
            None => u64::MAX,
        }
    }
}

/// A claim about to be taken on one member.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NewReservation<'a> {
    /// Member the bytes are promised to.
    pub member_id: &'a str,
    /// Object the write is for. A crashed writer's sweep releases by this key,
    /// because that is all recovery still knows.
    pub object_key: &'a str,
    /// Bytes to promise.
    pub bytes: u64,
    /// Owning journal row, when the intent already exists (`reservations.seq`).
    /// `None` means the claim was taken before anybody wrote the intent.
    pub owner: Option<u64>,
}

/// The ledger's numbers for one member, as one row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberCapacityRow {
    /// The member these numbers belong to.
    pub member_id: String,
    /// Σ size of the live locations here — derived, maintained by the objects
    /// side through [`PoolCatalog::adjust_indexed`].
    pub indexed_used: u64,
    /// Σ live reservations plus Σ `multipart.bytes_reserved` for this member: the
    /// bytes already promised to writes that have not landed.
    pub reserved_bytes: u64,
    /// What the provider said it stores, when it says anything at all.
    pub reported_used: Option<u64>,
    /// When that figure was measured, ms since the epoch.
    pub reported_at_ms: Option<u64>,
    /// Bytes kept free on purpose before the member is called full.
    pub reserve_floor: u64,
}

/// One member's stored number against the number its location rows add up to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberReconciliation {
    /// The member that was checked.
    pub member_id: String,
    /// `capacity.indexed_used` as stored.
    pub stored: u64,
    /// Σ accounted size of the live locations on that member.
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

/// What [`PoolCatalog::reconcile`] found: one entry per member, clean or not.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconcileReport {
    /// Every member with a capacity row or a live location, in member-id order.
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

impl PoolCatalog {
    /// Check the member's room and, if the bytes fit, take the claim — one
    /// `IMMEDIATE` transaction, so the number that was checked cannot move
    /// underneath the insert.
    ///
    /// The claim is durable when this returns and the caller owns it: settle it
    /// with [`PoolCatalog::release`] (or [`PoolCatalog::release_for_key`] from a
    /// recovery sweep) together with the locations write, in that write's
    /// transaction. A claim nobody settles is swept after
    /// [`RESERVATION_TTL_MS`].
    ///
    /// # Errors
    ///
    /// [`LedgerError::NoRoom`] carrying `member`, `need` and `free`;
    /// [`LedgerError::UnknownMember`] for an id this catalog does not hold;
    /// [`FederationError::InvalidKey`]/[`FederationError::InvalidMemberId`] for a
    /// key or id the pool cannot spell; sqlite failures
    /// ([`LedgerError::is_transient`] says which of them are worth retrying).
    pub fn reserve(
        &mut self,
        new: NewReservation<'_>,
        limit: MemberLimit,
        now_ms: u64,
    ) -> LedgerResult<ReservationId> {
        // IMMEDIATE, not DEFERRED: the read of the numbers and the insert are one
        // write unit, or the room we just checked is somebody else's
        let tx = self
            .conn_mut()
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let id = reserve_in(&tx, new, limit, now_ms)?;
        tx.commit()?;
        Ok(id)
    }

    /// Give the bytes back. Idempotent — `false` when the id was already gone, so
    /// a failed write and a recovery sweep can both release the same claim
    /// without stepping on each other.
    ///
    /// # Errors
    ///
    /// sqlite failures.
    pub fn release(&self, id: &ReservationId) -> LedgerResult<bool> {
        release_in(self.conn(), id)
    }

    /// Release every claim on one object key, and say how many went.
    ///
    /// This is what a crashed writer's recovery sweep uses: it knows the key from
    /// the journal and nothing else, so the key is the handle.
    ///
    /// # Errors
    ///
    /// sqlite failures.
    pub fn release_for_key(&self, object_key: &str) -> LedgerResult<u32> {
        release_for_key_in(self.conn(), object_key)
    }

    /// Keep a claim alive, so an upload longer than [`RESERVATION_TTL_MS`] does
    /// not lose its room mid-flight.
    ///
    /// Never moves the stamp backwards: a clock that jumps back would otherwise
    /// shorten a lease and expire a claim whose writer is very much alive. Returns
    /// `false` when the claim is already gone (swept, or released by somebody
    /// else) — the caller should stop the upload rather than finish into a member
    /// it may no longer have room on.
    ///
    /// # Errors
    ///
    /// sqlite failures.
    pub fn touch(&self, id: &ReservationId, now_ms: u64) -> LedgerResult<bool> {
        touch_in(self.conn(), id, now_ms)
    }

    /// Sweep the claims nobody has touched for [`RESERVATION_TTL_MS`], returning
    /// how many were released so the caller can log them.
    ///
    /// A stamp at exactly `now - ttl` survives; only strictly older ones go. A
    /// stamp in the future always survives.
    ///
    /// # Errors
    ///
    /// sqlite failures, or [`FederationError::TimestampOutOfRange`] for a `now_ms`
    /// that does not fit sqlite's integer.
    pub fn expire(&self, now_ms: u64) -> LedgerResult<u32> {
        let cutoff = i128::from(ms_of(now_ms)?) - i128::from(RESERVATION_TTL_MS);
        match u64::try_from(cutoff) {
            Ok(cutoff) => self.expire_older_than(cutoff),
            // a cutoff below zero is older than every stamp that can be stored,
            // so there is nothing to release (and an early-epoch clock in a test
            // must not wipe the table)
            Err(_) => Ok(0),
        }
    }

    /// Sweep the claims whose `touched_at_ms` is strictly before `cutoff_ms`.
    ///
    /// The primitive [`PoolCatalog::expire`] is written on, exposed for a caller
    /// with its own grace: `pool rebalance` should not steal a mount's claim after
    /// a day if the mount is still writing through it.
    ///
    /// # Errors
    ///
    /// sqlite failures, or [`FederationError::TimestampOutOfRange`].
    pub fn expire_older_than(&self, cutoff_ms: u64) -> LedgerResult<u32> {
        expire_in(self.conn(), ms_of(cutoff_ms)?)
    }

    /// Move `capacity.indexed_used` for one member by `delta`, and return what it
    /// became.
    ///
    /// Call this from every transaction that inserts or deletes a `locations` row,
    /// with the row's accounted size as the delta — invariant 3, and the only
    /// bookkeeping this file asks of the objects side. A negative result is
    /// refused with [`LedgerError::IndexedBelowZero`] instead of clamped, because a
    /// clamp turns a double release into a number nobody can explain.
    ///
    /// # Errors
    ///
    /// [`LedgerError::IndexedBelowZero`], [`LedgerError::UnknownMember`],
    /// [`FederationError::InvalidMemberId`], sqlite failures.
    pub fn adjust_indexed(&self, member_id: &str, delta: i64) -> LedgerResult<u64> {
        adjust_indexed_in(self.conn(), member_id, delta)
    }

    /// The ledger as it stands: one row per member in the catalog, in member-id
    /// order. A member with no `capacity` row yet answers zeros, not a missing
    /// row — a fresh member must look empty, not absent.
    ///
    /// # Errors
    ///
    /// sqlite failures, or [`FederationError::CorruptRow`] for a negative number
    /// in a column that cannot be one.
    pub fn member_capacities(&self) -> LedgerResult<Vec<MemberCapacityRow>> {
        member_capacities_in(self.conn())
    }

    /// Recompute `indexed_used` from the location rows and report the drift per
    /// member.
    ///
    /// The number stored is what the write paths claimed; the number derived is
    /// what the rows actually add up to. A member with locations but no capacity
    /// row drifts by the whole amount, and so does a capacity row that lost its
    /// locations. Nothing is repaired here: the report is for `doctor`, and a
    /// silent repair would hide the path that forgot the hook.
    ///
    /// # Errors
    ///
    /// sqlite failures, or [`FederationError::CorruptRow`] for a negative number.
    pub fn reconcile(&self) -> LedgerResult<ReconcileReport> {
        let stored = stored_indexed(self.conn())?;
        let derived = derived_indexed(self.conn())?;
        let mut member_ids: Vec<&String> = stored.keys().collect();
        for id in derived.keys() {
            if !stored.contains_key(id) {
                member_ids.push(id);
            }
        }
        member_ids.sort();
        let members = member_ids
            .into_iter()
            .map(|member_id| {
                let stored = stored.get(member_id).copied().unwrap_or(0);
                let derived = derived.get(member_id).copied().unwrap_or(0);
                MemberReconciliation {
                    member_id: member_id.clone(),
                    stored,
                    derived,
                    drift: drift_of(derived, stored),
                }
            })
            .collect();
        Ok(ReconcileReport { members })
    }
}

// the same operations, composable inside a caller's transaction. The objects and
// journal sides settle a claim in the transaction that writes the location row, and
// the store may want the intent and the claim in one unit, so these take the
// connection (a `&Transaction` derefs to it) instead of the catalog handle. They are
// the implementation the public methods above call.

/// [`PoolCatalog::reserve`] inside a transaction the caller already holds.
pub(crate) fn reserve_in(
    tx: &Transaction<'_>,
    new: NewReservation<'_>,
    limit: MemberLimit,
    now_ms: u64,
) -> LedgerResult<ReservationId> {
    validate_member_id(new.member_id)?;
    validate_key("object key", new.object_key)?;
    let now_ms = ms_of(now_ms)?;
    let room = room_of(tx, new.member_id)?.ok_or_else(|| LedgerError::UnknownMember {
        member: new.member_id.to_owned(),
    })?;
    let free = limit.room(room.used(), room.reserve_floor, room.held);
    if new.bytes > free {
        return Err(LedgerError::NoRoom {
            member: new.member_id.to_owned(),
            need: new.bytes,
            free,
        });
    }
    let owner = match new.owner {
        Some(seq) => Some(quantity_of(seq, "reservation owner")?),
        None => None,
    };
    let id = ReservationId::generate();
    tx.execute(
        "INSERT INTO reservations(id, member_id, object_key, seq, bytes, created_at_ms,
             touched_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6)",
        params![
            id.as_str(),
            new.member_id,
            new.object_key,
            owner,
            quantity_of(new.bytes, "bytes")?,
            now_ms
        ],
    )?;
    Ok(id)
}

/// [`PoolCatalog::release`] inside a connection or transaction.
pub(crate) fn release_in(conn: &Connection, id: &ReservationId) -> LedgerResult<bool> {
    let released = conn.execute("DELETE FROM reservations WHERE id = ?1", [id.as_str()])?;
    Ok(released > 0)
}

/// [`PoolCatalog::release_for_key`] inside a connection or transaction.
pub(crate) fn release_for_key_in(conn: &Connection, object_key: &str) -> LedgerResult<u32> {
    let released = conn.execute(
        "DELETE FROM reservations WHERE object_key = ?1",
        [object_key],
    )?;
    Ok(u32::try_from(released).unwrap_or(u32::MAX))
}

/// [`PoolCatalog::touch`] inside a connection or transaction.
pub(crate) fn touch_in(conn: &Connection, id: &ReservationId, now_ms: u64) -> LedgerResult<bool> {
    let now_ms = ms_of(now_ms)?;
    let touched = conn.execute(
        "UPDATE reservations SET touched_at_ms = MAX(touched_at_ms, ?1) WHERE id = ?2",
        params![now_ms, id.as_str()],
    )?;
    Ok(touched > 0)
}

/// The sweep itself: one statement, atomic on its own.
pub(crate) fn expire_in(conn: &Connection, cutoff_ms: i64) -> LedgerResult<u32> {
    let released = conn.execute(
        "DELETE FROM reservations WHERE touched_at_ms < ?1",
        [cutoff_ms],
    )?;
    Ok(u32::try_from(released).unwrap_or(u32::MAX))
}

/// [`PoolCatalog::adjust_indexed`] inside a connection or transaction.
pub(crate) fn adjust_indexed_in(
    conn: &Connection,
    member_id: &str,
    delta: i64,
) -> LedgerResult<u64> {
    validate_member_id(member_id)?;
    require_member(conn, member_id)?;
    let current: Option<i64> = conn
        .query_row(
            "SELECT indexed_used FROM capacity WHERE member_id = ?1",
            [member_id],
            |row| row.get(0),
        )
        .optional()?;
    let current = current.unwrap_or(0);
    let next = i128::from(current) + i128::from(delta);
    if next < 0 {
        return Err(LedgerError::IndexedBelowZero {
            member: member_id.to_owned(),
            current: u64::try_from(current).unwrap_or(0),
            delta,
        });
    }
    // sqlite's INTEGER is signed; a number above i64::MAX cannot be stored, and
    // saturating there is the only honest thing left (it takes exabytes to get to)
    let next = i64::try_from(next).unwrap_or(i64::MAX);
    conn.execute(
        "INSERT INTO capacity(member_id, indexed_used) VALUES (?1, ?2)
         ON CONFLICT(member_id) DO UPDATE SET indexed_used = excluded.indexed_used",
        params![member_id, next],
    )?;
    Ok(u64::try_from(next).unwrap_or(u64::MAX))
}

/// [`PoolCatalog::member_capacities`] on a plain connection.
pub(crate) fn member_capacities_in(conn: &Connection) -> LedgerResult<Vec<MemberCapacityRow>> {
    let mut statement = conn.prepare(
        "SELECT m.id AS member_id,
                COALESCE(c.indexed_used, 0) AS indexed_used,
                c.reported_used AS reported_used,
                c.reported_at_ms AS reported_at_ms,
                COALESCE(c.reserve_floor, 0) AS reserve_floor,
                COALESCE(r.bytes, 0) + COALESCE(u.bytes, 0) AS reserved_bytes
         FROM members m
         LEFT JOIN capacity c ON c.member_id = m.id
         LEFT JOIN (SELECT member_id, SUM(bytes) AS bytes FROM reservations
                    GROUP BY member_id) r ON r.member_id = m.id
         LEFT JOIN (SELECT member_id, SUM(bytes_reserved) AS bytes FROM multipart
                    GROUP BY member_id) u ON u.member_id = m.id
         ORDER BY m.id",
    )?;
    let mut rows = statement.query([])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        let member_id: String = row.get("member_id")?;
        out.push(MemberCapacityRow {
            indexed_used: non_negative(row.get("indexed_used")?, &member_id, "indexed_used")?,
            reserved_bytes: non_negative(row.get("reserved_bytes")?, &member_id, "reserved bytes")?,
            reported_used: match row.get::<_, Option<i64>>("reported_used")? {
                Some(value) => Some(non_negative(value, &member_id, "reported_used")?),
                None => None,
            },
            reported_at_ms: match row.get::<_, Option<i64>>("reported_at_ms")? {
                Some(value) => Some(non_negative(value, &member_id, "reported_at_ms")?),
                None => None,
            },
            reserve_floor: non_negative(row.get("reserve_floor")?, &member_id, "reserve_floor")?,
            member_id,
        });
    }
    Ok(out)
}

// the numbers, read

/// The four figures a `reserve` decision is made on, read in one query.
struct Room {
    indexed_used: u64,
    reported_used: Option<u64>,
    reserve_floor: u64,
    held: u64,
}

impl Room {
    /// What is already on the member: the larger of the two used numbers, never
    /// their sum (they answer different questions, and one of them may include
    /// versions and other clients' objects).
    fn used(&self) -> u64 {
        self.indexed_used.max(self.reported_used.unwrap_or(0))
    }
}

/// One member's numbers, `None` when the catalog does not hold that member.
fn room_of(conn: &Connection, member_id: &str) -> LedgerResult<Option<Room>> {
    let row: Option<(i64, Option<i64>, i64, i64)> = conn
        .query_row(
            "SELECT COALESCE(c.indexed_used, 0),
                    c.reported_used,
                    COALESCE(c.reserve_floor, 0),
                    COALESCE(r.bytes, 0) + COALESCE(u.bytes, 0)
             FROM members m
             LEFT JOIN capacity c ON c.member_id = m.id
             LEFT JOIN (SELECT member_id, SUM(bytes) AS bytes FROM reservations
                        GROUP BY member_id) r ON r.member_id = m.id
             LEFT JOIN (SELECT member_id, SUM(bytes_reserved) AS bytes FROM multipart
                        GROUP BY member_id) u ON u.member_id = m.id
             WHERE m.id = ?1",
            [member_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()?;
    row.map(|(indexed, reported, floor, held)| {
        Ok(Room {
            indexed_used: non_negative(indexed, member_id, "indexed_used")?,
            reported_used: match reported {
                Some(value) => Some(non_negative(value, member_id, "reported_used")?),
                None => None,
            },
            reserve_floor: non_negative(floor, member_id, "reserve_floor")?,
            held: non_negative(held, member_id, "reserved bytes")?,
        })
    })
    .transpose()
}

/// Does this catalog hold that member? A clear refusal beats a foreign-key text.
fn require_member(conn: &Connection, member_id: &str) -> LedgerResult<()> {
    let known: Option<i64> = conn
        .query_row("SELECT 1 FROM members WHERE id = ?1", [member_id], |row| {
            row.get(0)
        })
        .optional()?;
    match known {
        Some(_) => Ok(()),
        None => Err(LedgerError::UnknownMember {
            member: member_id.to_owned(),
        }),
    }
}

/// `capacity.indexed_used` as stored, per member.
fn stored_indexed(conn: &Connection) -> LedgerResult<BTreeMap<String, u64>> {
    let mut statement = conn.prepare("SELECT member_id, indexed_used FROM capacity")?;
    let rows = statement.query_map([], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
    })?;
    let mut out = BTreeMap::new();
    for row in rows {
        let (member_id, value) = row?;
        out.insert(
            member_id.clone(),
            non_negative(value, &member_id, "indexed_used")?,
        );
    }
    Ok(out)
}

/// What the live location rows add up to, per member.
///
/// Every location of a live object counts, at the size the member reported or the
/// object's logical size when it did not — the same rule
/// [`super::model::LocationRow::accounted_size`] states in Rust. A tombstone's
/// locations do not count: a delete that left them behind but moved the number
/// back is correct, and one that left them behind *and* kept the bytes shows up
/// as drift instead of hiding behind a filter.
fn derived_indexed(conn: &Connection) -> LedgerResult<BTreeMap<String, u64>> {
    let mut statement = conn.prepare(
        "SELECT l.member_id, SUM(COALESCE(l.member_size, o.size)) AS derived
         FROM locations l
         JOIN objects o ON o.key = l.object_key
         WHERE o.state = 'live'
         GROUP BY l.member_id",
    )?;
    let rows = statement.query_map([], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
    })?;
    let mut out = BTreeMap::new();
    for row in rows {
        let (member_id, value) = row?;
        out.insert(
            member_id.clone(),
            non_negative(value, &member_id, "derived bytes")?,
        );
    }
    Ok(out)
}

// small conversions: sqlite speaks i64, the ledger speaks u64

fn non_negative(value: i64, member_id: &str, column: &'static str) -> LedgerResult<u64> {
    u64::try_from(value).map_err(|_| {
        FederationError::CorruptRow {
            table: "capacity",
            id: member_id.to_owned(),
            reason: format!("negative {column}: {value}"),
        }
        .into()
    })
}

fn ms_of(now_ms: u64) -> LedgerResult<i64> {
    i64::try_from(now_ms).map_err(|_| FederationError::TimestampOutOfRange { value: now_ms }.into())
}

fn quantity_of(value: u64, field: &'static str) -> LedgerResult<i64> {
    i64::try_from(value).map_err(|_| LedgerError::OutOfRange { field, value })
}

fn drift_of(derived: u64, stored: u64) -> i64 {
    let drift = i128::from(derived) - i128::from(stored);
    i64::try_from(drift).unwrap_or(if drift.is_negative() {
        i64::MIN
    } else {
        i64::MAX
    })
}
