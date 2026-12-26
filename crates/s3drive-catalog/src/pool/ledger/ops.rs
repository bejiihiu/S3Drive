//! The ledger's statements: reserve, release, sweep, adjust and read the rows.

use std::collections::BTreeMap;

use rusqlite::{Connection, OptionalExtension, Transaction, params};
use s3drive_capacity::{CapacityPolicy, MemberCapacity, PoolLimits, free_of};

use super::super::model::{
    ChunkEncoding, ChunkId, MAX_PIECE_INDEX, ReservationRow, validate_member_id,
};
use super::types::{
    CatalogResult, LedgerError, LedgerResult, MemberCapacityRow, MemberLimit, MemberReconciliation,
    NewReservation, RESERVATION_TTL_MS, ReconcileReport, ReservationId,
};
use crate::federation::FederationError;
use crate::federation::model::shown;

// ---------------------------------------------------------------------------
// the operations
// ---------------------------------------------------------------------------

/// Check the member's room and, if the bytes fit, take the claim.
///
/// The caller opens the transaction (an `IMMEDIATE` one, or the read and the
/// insert could interleave with another writer). The room is
/// [`s3drive_capacity::free_of`]'s answer over the rows this transaction just
/// read; the refusal carries `{ member, need, free }`.
///
/// # Errors
///
/// [`LedgerError::NoRoom`], [`LedgerError::UnknownMember`],
/// [`LedgerError::ZeroBytes`], [`LedgerError::InvalidPieceIndex`],
/// [`FederationError::InvalidMemberId`], [`LedgerError::OutOfRange`], sqlite
/// failures ([`LedgerError::is_transient`] says which are worth retrying).
pub fn reserve(
    tx: &Transaction<'_>,
    new: NewReservation<'_>,
    limit: MemberLimit,
    now_ms: u64,
) -> LedgerResult<ReservationId> {
    validate_member_id(new.member_id)?;
    if new.piece_index > MAX_PIECE_INDEX {
        return Err(LedgerError::InvalidPieceIndex {
            piece_index: new.piece_index,
            max: MAX_PIECE_INDEX,
        });
    }
    if new.bytes == 0 {
        return Err(LedgerError::ZeroBytes);
    }
    let now_ms = ms_of(now_ms)?;
    let mut facts = facts_of(tx, new.member_id)?.ok_or_else(|| LedgerError::UnknownMember {
        member: new.member_id.to_owned(),
    })?;
    facts.limit = limit.total;
    let free = free_of(&facts, &limits_of(limit.reserve));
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
        "INSERT INTO reservations(id, member_id, object_key, chunk_id, piece_index, seq, bytes,
             created_at_ms, touched_at_ms)
         VALUES (?1, ?2, '', ?3, ?4, ?5, ?6, ?7, ?7)",
        params![
            id.as_str(),
            new.member_id,
            new.chunk_id.as_str(),
            i64::from(new.piece_index),
            owner,
            quantity_of(new.bytes, "bytes")?,
            now_ms
        ],
    )?;
    Ok(id)
}

/// Give the bytes back. Idempotent — `false` when the id was already gone.
///
/// # Errors
///
/// sqlite failures.
pub fn release(conn: &Connection, id: &ReservationId) -> CatalogResult<bool> {
    let released = conn.execute("DELETE FROM reservations WHERE id = ?1", [id.as_str()])?;
    Ok(released > 0)
}

/// Release every claim on one chunk, and say how many went.
///
/// # Errors
///
/// sqlite failures.
pub fn release_for_chunk(conn: &Connection, chunk_id: &ChunkId) -> CatalogResult<u32> {
    let released = conn.execute(
        "DELETE FROM reservations WHERE chunk_id = ?1",
        [chunk_id.as_str()],
    )?;
    Ok(u32::try_from(released).unwrap_or(u32::MAX))
}

/// Release every claim on one piece of one chunk on one member, and say how many
/// went.
///
/// A recovery rollback that only knows the failed piece (not the reservation id
/// — the crash happened before the link was written) releases by shape.
///
/// # Errors
///
/// sqlite failures.
pub fn release_for_piece(
    conn: &Connection,
    chunk_id: &ChunkId,
    piece_index: u8,
    member_id: &str,
) -> CatalogResult<u32> {
    let released = conn.execute(
        "DELETE FROM reservations WHERE chunk_id = ?1 AND piece_index = ?2 AND member_id = ?3",
        params![chunk_id.as_str(), i64::from(piece_index), member_id],
    )?;
    Ok(u32::try_from(released).unwrap_or(u32::MAX))
}

/// Link a reservation to the `piece_journal` row that owns it.
///
/// The store reserves first and writes the intent next (see design §5.3.1), so
/// the reservation id starts with `seq = NULL`; this fills it in inside the same
/// transaction that wrote the intent.
///
/// # Errors
///
/// sqlite failures, or [`FederationError::CounterOutOfRange`] for a seq past the
/// storable range.
pub fn link_reservation(conn: &Connection, id: &ReservationId, seq: u64) -> CatalogResult<bool> {
    let owner = i64::try_from(seq).map_err(|_| FederationError::CounterOutOfRange {
        column: "reservation owner",
        value: seq,
    })?;
    let updated = conn.execute(
        "UPDATE reservations SET seq = ?2 WHERE id = ?1",
        params![id.as_str(), owner],
    )?;
    Ok(updated > 0)
}

/// One reservation row, when the catalog holds it.
///
/// # Errors
///
/// sqlite failures, or [`FederationError::CorruptRow`] for a row this build
/// cannot interpret.
pub fn reservation_get(
    conn: &Connection,
    id: &ReservationId,
) -> CatalogResult<Option<ReservationRow>> {
    let mut statement = conn.prepare("SELECT * FROM reservations WHERE id = ?1")?;
    let mut rows = statement.query(params![id.as_str()])?;
    match rows.next()? {
        Some(row) => Ok(Some(ReservationRow::from_row(row)?)),
        None => Ok(None),
    }
}

/// Keep a claim alive, so a piece write longer than [`RESERVATION_TTL_MS`] does
/// not lose its room mid-flight.
///
/// Never moves the stamp backwards. Returns `false` when the claim is already
/// gone.
///
/// # Errors
///
/// sqlite failures, or [`FederationError::TimestampOutOfRange`].
pub fn touch(conn: &Connection, id: &ReservationId, now_ms: u64) -> CatalogResult<bool> {
    let now_ms = ms_of(now_ms)?;
    let touched = conn.execute(
        "UPDATE reservations SET touched_at_ms = MAX(touched_at_ms, ?1) WHERE id = ?2",
        params![now_ms, id.as_str()],
    )?;
    Ok(touched > 0)
}

/// Sweep the claims nobody has touched for [`RESERVATION_TTL_MS`].
///
/// A stamp at exactly `now - ttl` survives; only strictly older ones go. A stamp
/// in the future always survives.
///
/// # Errors
///
/// sqlite failures, or [`FederationError::TimestampOutOfRange`].
pub fn expire(conn: &Connection, now_ms: u64) -> CatalogResult<u32> {
    let cutoff = i128::from(ms_of(now_ms)?) - i128::from(RESERVATION_TTL_MS);
    match u64::try_from(cutoff) {
        Ok(cutoff) => expire_older_than(conn, cutoff),
        Err(_) => Ok(0),
    }
}

/// Sweep the claims whose `touched_at_ms` is strictly before `cutoff_ms`.
///
/// # Errors
///
/// sqlite failures, or [`FederationError::TimestampOutOfRange`].
pub fn expire_older_than(conn: &Connection, cutoff_ms: u64) -> CatalogResult<u32> {
    let released = conn.execute(
        "DELETE FROM reservations WHERE touched_at_ms < ?1",
        [ms_of(cutoff_ms)?],
    )?;
    Ok(u32::try_from(released).unwrap_or(u32::MAX))
}

/// Move `capacity.indexed_used` for one member by `delta`, and return what it
/// became.
///
/// Call this in the same transaction that inserts or deletes a `chunk_pieces`
/// row, with the piece bytes as the delta. A negative result is refused as
/// [`FederationError::CorruptRow`] (table `capacity`) instead of clamped: a clamp
/// turns a double release into a number nobody can explain, and [`reconcile`]
/// exists to find that drift.
///
/// # Errors
///
/// [`FederationError::CorruptRow`] when the number would go negative,
/// [`FederationError::UnknownMember`], [`FederationError::InvalidMemberId`],
/// sqlite failures.
pub fn adjust_indexed(conn: &Connection, member_id: &str, delta: i64) -> CatalogResult<u64> {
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
        return Err(FederationError::CorruptRow {
            table: "capacity",
            id: member_id.to_owned(),
            reason: format!("indexed_used would go negative: {current} {delta:+}"),
        });
    }
    let next = i64::try_from(next).unwrap_or(i64::MAX);
    conn.execute(
        "INSERT INTO capacity(member_id, indexed_used) VALUES (?1, ?2)
         ON CONFLICT(member_id) DO UPDATE SET indexed_used = excluded.indexed_used",
        params![member_id, next],
    )?;
    Ok(u64::try_from(next).unwrap_or(u64::MAX))
}

/// The ledger as it stands: one row per member in the catalog, in member-id
/// order. A member with no `capacity` row yet answers zeros, not a missing row.
///
/// # Errors
///
/// sqlite failures, or [`FederationError::CorruptRow`] for a negative number in
/// a column that cannot be one.
pub fn member_capacities(conn: &Connection) -> CatalogResult<Vec<MemberCapacityRow>> {
    let mut statement = conn.prepare(&format!("SELECT {ROW_COLUMNS} {ROW_FROM} ORDER BY m.id"))?;
    let mut rows = statement.query([])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        out.push(capacity_row_from(row)?);
    }
    Ok(out)
}

/// Recompute `indexed_used` from the `chunk_pieces` rows and report the drift per
/// member.
///
/// A piece's accounted size is the stored piece size: `chunks.size` for a raw
/// piece, `shard_size(size)` (the chunk's `size` split in four, rounded up to an
/// even byte count) for an EC shard. Nothing is repaired here: a silent repair
/// would hide the path that forgot the hook.
///
/// # Errors
///
/// sqlite failures, or [`FederationError::CorruptRow`] for a negative number.
pub fn reconcile(conn: &Connection) -> CatalogResult<ReconcileReport> {
    let stored = stored_indexed(conn)?;
    let derived = derived_indexed(conn)?;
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

/// The piece bytes the schema counts for one stored piece: raw is the whole
/// chunk, an EC shard is one quarter rounded up to even.
///
/// The same formula as `s3drive_erasure::shard_size_for` / the SQL in
/// [`derived_indexed`], kept here as one checked helper for callers that have a
/// row in hand.
///
/// # Errors
///
/// [`LedgerError::OutOfRange`] when `size` cannot be divided into a storable
/// piece size.
pub fn piece_bytes_for(size: u64, encoding: ChunkEncoding) -> LedgerResult<u64> {
    match encoding {
        ChunkEncoding::Raw => Ok(size),
        ChunkEncoding::Ec42 => {
            let quarter = size.checked_add(3).ok_or(LedgerError::OutOfRange {
                field: "chunk size",
                value: size,
            })? / 4;
            let even = quarter.checked_add(1).ok_or(LedgerError::OutOfRange {
                field: "chunk size",
                value: size,
            })? / 2
                * 2;
            Ok(even)
        }
    }
}

// ---------------------------------------------------------------------------
// the numbers, read
// ---------------------------------------------------------------------------

const ROW_COLUMNS: &str = "m.id AS member_id,
        COALESCE(c.indexed_used, 0) AS indexed_used,
        c.reported_used AS reported_used,
        c.reported_at_ms AS reported_at_ms,
        COALESCE(c.reported_source, 'none') AS reported_source,
        COALESCE(c.reserve_floor, 0) AS reserve_floor,
        COALESCE(r.bytes, 0) AS reserved";

const ROW_FROM: &str = "FROM members m
         LEFT JOIN capacity c ON c.member_id = m.id
         LEFT JOIN (SELECT member_id, SUM(bytes) AS bytes FROM reservations
                    GROUP BY member_id) r ON r.member_id = m.id";

fn capacity_row_of(conn: &Connection, member_id: &str) -> CatalogResult<Option<MemberCapacityRow>> {
    let mut statement =
        conn.prepare(&format!("SELECT {ROW_COLUMNS} {ROW_FROM} WHERE m.id = ?1"))?;
    let mut rows = statement.query([member_id])?;
    match rows.next()? {
        Some(row) => capacity_row_from(row).map(Some),
        None => Ok(None),
    }
}

fn facts_of(conn: &Connection, member_id: &str) -> CatalogResult<Option<MemberCapacity>> {
    let Some(row) = capacity_row_of(conn, member_id)? else {
        return Ok(None);
    };
    let facts = row
        .as_capacity()
        .ok_or_else(|| FederationError::InvalidMemberId {
            value: shown(member_id),
            reason: "the stored member id is not one the pool crate accepts",
        })?;
    Ok(Some(facts))
}

fn limits_of(reserve: u64) -> PoolLimits {
    PoolLimits::new(CapacityPolicy::quota()).with_reserve(reserve)
}

fn capacity_row_from(row: &rusqlite::Row<'_>) -> CatalogResult<MemberCapacityRow> {
    let member_id: String = row.get("member_id")?;
    let reserved = non_negative(row.get("reserved")?, &member_id, "reserved bytes")?;
    // chunk uploads hold their room per piece in `reservations`; there is no
    // separate per-upload pending term in this ledger
    let pending = 0;
    Ok(MemberCapacityRow {
        indexed_used: non_negative(row.get("indexed_used")?, &member_id, "indexed_used")?,
        reserved_bytes: reserved.saturating_add(pending),
        pending_uploads: pending,
        reported_used: match row.get::<_, Option<i64>>("reported_used")? {
            Some(value) => Some(non_negative(value, &member_id, "reported_used")?),
            None => None,
        },
        reported_at_ms: match row.get::<_, Option<i64>>("reported_at_ms")? {
            Some(value) => Some(non_negative(value, &member_id, "reported_at_ms")?),
            None => None,
        },
        reported_source: row.get("reported_source")?,
        reserve_floor: non_negative(row.get("reserve_floor")?, &member_id, "reserve_floor")?,
        member_id,
    })
}

fn require_member(conn: &Connection, member_id: &str) -> CatalogResult<()> {
    let known: Option<i64> = conn
        .query_row("SELECT 1 FROM members WHERE id = ?1", [member_id], |row| {
            row.get(0)
        })
        .optional()?;
    match known {
        Some(_) => Ok(()),
        None => Err(FederationError::UnknownMember {
            member: member_id.to_owned(),
        }),
    }
}

fn stored_indexed(conn: &Connection) -> CatalogResult<BTreeMap<String, u64>> {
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

/// What the `chunk_pieces` rows add up to, per member. Raw pieces count the
/// chunk's logical size, EC shards one even-rounded quarter of it.
fn derived_indexed(conn: &Connection) -> CatalogResult<BTreeMap<String, u64>> {
    let mut statement = conn.prepare(
        "SELECT p.member_id,
                SUM(CASE WHEN c.encoding = 'raw' THEN c.size
                         ELSE (((c.size + 3) / 4) + 1) / 2 * 2 END) AS derived
         FROM chunk_pieces p
         JOIN chunks c ON c.id = p.chunk_id
         GROUP BY p.member_id",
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

fn non_negative(value: i64, member_id: &str, column: &'static str) -> CatalogResult<u64> {
    u64::try_from(value).map_err(|_| FederationError::CorruptRow {
        table: "capacity",
        id: member_id.to_owned(),
        reason: format!("negative {column}: {value}"),
    })
}

fn ms_of(now_ms: u64) -> CatalogResult<i64> {
    i64::try_from(now_ms).map_err(|_| FederationError::TimestampOutOfRange { value: now_ms })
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
