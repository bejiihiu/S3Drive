//! Rows for the v2 tables the chunk catalog reuses: the chunk ledger's claims
//! (`reservations`), the placement counters (`placement_counters`) and the daily
//! traffic/rollup rows (`counters_daily`).
//!
//! During the build waves these tables still carry their whole-object columns
//! next to the chunk ones (`reservations.object_key`,
//! `placement_counters.objects`, `counters_daily.objects`); the mappers below
//! read both halves and T38 drops the v2 columns. A reservation written by the
//! old federation code has an empty `chunk_id`, which this mapper refuses: it is
//! the chunk half's row, not a mix of two worlds.

use rusqlite::Row;

use super::super::vocabulary::{ChunkId, MAX_PIECE_INDEX, validate_key, validate_member_id};
use super::common::{corrupt, opt_u64_of, u8_of, u64_of};
use crate::federation::Result;

/// One row of `reservations`: bytes promised to a chunk piece that has not landed
/// yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReservationRow {
    /// Reservation id (uuid4).
    pub id: String,
    /// The member the bytes are promised to.
    pub member_id: String,
    /// The v2 whole-object column. Kept for the additive build; chunk
    /// reservations store the empty string here.
    pub object_key: String,
    /// The chunk the claim is for.
    pub chunk_id: ChunkId,
    /// Which piece of the chunk (0 for raw, 0..=5 for EC shards).
    pub piece_index: u8,
    /// Owning `piece_journal` row, once the intent exists.
    pub seq: Option<u64>,
    /// Bytes reserved.
    pub bytes: u64,
    /// When the claim was taken, ms since the epoch.
    pub created_at_ms: u64,
    /// When the claim last moved, ms since the epoch — the expiry sweep reads this.
    pub touched_at_ms: u64,
}

impl ReservationRow {
    /// Read one row of `reservations`.
    ///
    /// # Errors
    ///
    /// [`FederationError::CorruptRow`] for an unusable id/member id/chunk id, a
    /// piece index outside 0..=5, zero bytes, or a sign error.
    ///
    /// [`FederationError::CorruptRow`]: crate::federation::FederationError::CorruptRow
    pub fn from_row(row: &Row<'_>) -> Result<Self> {
        let id: String = row.get("id")?;
        let bad = |reason: String| corrupt("reservations", &id, reason);
        validate_key("reservation id", &id).map_err(|error| bad(error.to_string()))?;
        let member_id: String = row.get("member_id")?;
        validate_member_id(&member_id).map_err(|error| bad(error.to_string()))?;
        let raw_chunk: String = row.get("chunk_id")?;
        let chunk_id = ChunkId::parse(&raw_chunk).map_err(|error| bad(error.to_string()))?;
        let piece_index = u8_of(row.get("piece_index")?, "reservations", &id, "piece_index")?;
        if piece_index > MAX_PIECE_INDEX {
            return Err(bad(format!(
                "piece_index {piece_index} is above {MAX_PIECE_INDEX}"
            )));
        }
        let bytes = u64_of(row.get("bytes")?, "reservations", &id, "bytes")?;
        if bytes == 0 {
            return Err(bad("reserved bytes is zero".to_owned()));
        }
        Ok(Self {
            object_key: row.get("object_key")?,
            member_id,
            chunk_id,
            piece_index,
            seq: opt_u64_of(row.get("seq")?, "reservations", &id, "seq")?,
            bytes,
            created_at_ms: u64_of(
                row.get("created_at_ms")?,
                "reservations",
                &id,
                "created_at_ms",
            )?,
            touched_at_ms: u64_of(
                row.get("touched_at_ms")?,
                "reservations",
                &id,
                "touched_at_ms",
            )?,
            id,
        })
    }
}

/// One row of `placement_counters`: how many pieces a strategy has already sent
/// to a member, so a placement decision survives a restart.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlacementCounterRow {
    /// The member the counters belong to.
    pub member_id: String,
    /// The v2 whole-object counter, kept during the additive build; chunk
    /// placement bumps `pieces` instead.
    pub objects: u64,
    /// Pieces placed onto this member since the counter was created.
    pub pieces: u64,
    /// When the last placement happened, ms since the epoch.
    pub last_placed_ms: Option<u64>,
}

impl PlacementCounterRow {
    /// Read one row of `placement_counters`.
    ///
    /// # Errors
    ///
    /// [`FederationError::CorruptRow`] for an unusable member id or a sign error.
    ///
    /// [`FederationError::CorruptRow`]: crate::federation::FederationError::CorruptRow
    pub fn from_row(row: &Row<'_>) -> Result<Self> {
        let member_id: String = row.get("member_id")?;
        let bad = |reason: String| corrupt("placement_counters", &member_id, reason);
        validate_member_id(&member_id).map_err(|error| bad(error.to_string()))?;
        Ok(Self {
            objects: u64_of(
                row.get("objects")?,
                "placement_counters",
                &member_id,
                "objects",
            )?,
            pieces: u64_of(
                row.get("pieces")?,
                "placement_counters",
                &member_id,
                "pieces",
            )?,
            last_placed_ms: opt_u64_of(
                row.get("last_placed_ms")?,
                "placement_counters",
                &member_id,
                "last_placed_ms",
            )?,
            member_id,
        })
    }
}

/// One row of `counters_daily`: a day of piece traffic and the rollup sample.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DailyCounterRow {
    /// UTC day, `YYYY-MM-DD`.
    pub day: String,
    /// The member the counters belong to.
    pub member_id: String,
    /// Piece puts that day.
    pub puts: u64,
    /// Piece gets that day.
    pub gets: u64,
    /// Piece deletes that day.
    pub deletes: u64,
    /// Piece bytes written that day.
    pub bytes_written: u64,
    /// Piece bytes read that day.
    pub bytes_read: u64,
    /// Rollup sample of live logical bytes on the member.
    pub logical_bytes: u64,
    /// The v2 whole-object rollup count, kept during the additive build.
    pub objects: u64,
    /// Rollup sample of live files on the member (the chunk-side counter).
    pub files: u64,
    /// Rollup sample of stored piece bytes on the member.
    pub physical_sampled: u64,
}

impl DailyCounterRow {
    /// Read one row of `counters_daily`.
    ///
    /// # Errors
    ///
    /// [`FederationError::CorruptRow`] for a day that is not `YYYY-MM-DD`, an
    /// unusable member id, or a sign error.
    ///
    /// [`FederationError::CorruptRow`]: crate::federation::FederationError::CorruptRow
    pub fn from_row(row: &Row<'_>) -> Result<Self> {
        let day: String = row.get("day")?;
        let member_id: String = row.get("member_id")?;
        let id = format!("{day}@{member_id}");
        let bad = |reason: String| corrupt("counters_daily", &id, reason);
        validate_member_id(&member_id).map_err(|error| bad(error.to_string()))?;
        validate_day(&day).map_err(bad)?;
        Ok(Self {
            puts: u64_of(row.get("puts")?, "counters_daily", &id, "puts")?,
            gets: u64_of(row.get("gets")?, "counters_daily", &id, "gets")?,
            deletes: u64_of(row.get("deletes")?, "counters_daily", &id, "deletes")?,
            bytes_written: u64_of(
                row.get("bytes_written")?,
                "counters_daily",
                &id,
                "bytes_written",
            )?,
            bytes_read: u64_of(row.get("bytes_read")?, "counters_daily", &id, "bytes_read")?,
            logical_bytes: u64_of(
                row.get("logical_bytes")?,
                "counters_daily",
                &id,
                "logical_bytes",
            )?,
            objects: u64_of(row.get("objects")?, "counters_daily", &id, "objects")?,
            files: u64_of(row.get("files")?, "counters_daily", &id, "files")?,
            physical_sampled: u64_of(
                row.get("physical_sampled")?,
                "counters_daily",
                &id,
                "physical_sampled",
            )?,
            day,
            member_id,
        })
    }
}

/// Refuse a day that is not the `YYYY-MM-DD` spelling the rollup writes.
fn validate_day(day: &str) -> std::result::Result<(), String> {
    let bytes = day.as_bytes();
    let shaped = bytes.len() == 10
        && bytes[4] == b'-'
        && bytes[7] == b'-'
        && bytes
            .iter()
            .enumerate()
            .all(|(index, byte)| index == 4 || index == 7 || byte.is_ascii_digit());
    if shaped {
        Ok(())
    } else {
        Err(format!("day {day:?} is not YYYY-MM-DD"))
    }
}
