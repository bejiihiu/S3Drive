//! Rows of the shared pool tables: the catalog identity (`pool_state`), the
//! member registry (`members`), the capacity ledger (`capacity`), the chunk
//! ledger's claims (`reservations`), the placement counters
//! (`placement_counters`) and the daily traffic/rollup rows (`counters_daily`).

use rusqlite::Row;

use super::super::vocabulary::{
    ChunkId, MAX_PIECE_INDEX, shown, validate_member_id, validate_text_key,
};
use super::common::{corrupt, opt_u64_of, u8_of, u32_of, u64_of};
use crate::pool::{CatalogError, Result};

/// The single row of `pool_state`: who this catalog is and how far it got.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolStateRow {
    /// Always `1`; the schema pins `id = 1` so there can only be one row.
    pub id: i64,
    /// Pool name, as written when the catalog was created.
    pub name: String,
    /// Catalog identity (uuid4). A snapshot carrying another epoch is refused.
    pub epoch: String,
    /// Highest committed control journal seq — the snapshot watermark.
    pub seq: u64,
    /// Format stamp, see [`crate::pool::schema::FORMAT_VERSION`].
    pub format_version: u32,
    /// Monotone membership epoch: bumped whenever the member set or the placement
    /// policy changes. Not the uuid `epoch` above — that names the catalog, this
    /// one orders decisions, so a member detached after a placement decision
    /// cannot receive the piece.
    pub membership_epoch: u64,
    /// Creation time, ms since the epoch.
    pub created_at_ms: u64,
    /// Last time anything in `pool_state` moved, ms since the epoch.
    pub updated_at_ms: u64,
}

impl PoolStateRow {
    /// Read one row of `pool_state`.
    ///
    /// # Errors
    ///
    /// [`CatalogError::CorruptRow`] for a sign error or a value sqlite hands
    /// back in the wrong type; sqlite failures otherwise.
    pub fn from_row(row: &Row<'_>) -> Result<Self> {
        let id: i64 = row.get("id")?;
        let id_text = id.to_string();
        Ok(Self {
            id,
            name: row.get("name")?,
            epoch: row.get("epoch")?,
            seq: u64_of(row.get("seq")?, "pool_state", &id_text, "seq")?,
            format_version: u32_of(
                row.get("format_version")?,
                "pool_state",
                &id_text,
                "format_version",
            )?,
            membership_epoch: u64_of(
                row.get("membership_epoch")?,
                "pool_state",
                &id_text,
                "membership_epoch",
            )?,
            created_at_ms: u64_of(
                row.get("created_at_ms")?,
                "pool_state",
                &id_text,
                "created_at_ms",
            )?,
            updated_at_ms: u64_of(
                row.get("updated_at_ms")?,
                "pool_state",
                &id_text,
                "updated_at_ms",
            )?,
        })
    }
}

/// One row of `members`: a bucket that holds part of the pool.
///
/// `provider`, `mode`, `failure_domain`, `health` and `lifecycle` are plain strings
/// on purpose — their vocabularies belong to `s3drive-pool`, and this catalog only
/// stores what it is told.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemberRow {
    /// Member id, `[a-z0-9._-]{1,32}`.
    pub id: String,
    /// Provider kind (`s3`, `r2`, `b2`, `minio`, `custom`).
    pub provider: String,
    /// Endpoint the member is reached at.
    pub endpoint: String,
    /// Region (or `auto`).
    pub region: String,
    /// Bucket name.
    pub bucket: String,
    /// Key prefix inside the bucket; empty allowed, never starts with `/`.
    pub prefix: String,
    /// Member mode (`managed` or `import`).
    pub mode: String,
    /// Placement weight.
    pub weight: u32,
    /// Configured capacity ceiling, `None` when unlimited.
    pub capacity_limit: Option<u64>,
    /// Failure domain this member counts against (`provider:aws`, ...).
    pub failure_domain: String,
    /// Health (`healthy`, `degraded`, `offline`, `readonly`, `full`).
    pub health: String,
    /// Lifecycle (`attached`, `draining`, `migrating`, `verifying`, `detached`).
    pub lifecycle: String,
    /// When health was last measured, ms since the epoch.
    pub health_at_ms: Option<u64>,
    /// When the member joined the pool, ms since the epoch.
    pub added_at_ms: u64,
    /// When the member was detached, ms since the epoch.
    pub detached_at_ms: Option<u64>,
}

impl MemberRow {
    /// Check the parts of a member that have a shape the pool insists on: the id,
    /// and a prefix that cannot be an absolute path.
    ///
    /// # Errors
    ///
    /// [`CatalogError::InvalidMemberId`] or [`CatalogError::InvalidKey`].
    pub fn validate(&self) -> Result<()> {
        validate_member_id(&self.id)?;
        if self.prefix.starts_with('/') {
            return Err(CatalogError::InvalidKey {
                field: "member prefix",
                value: shown(&self.prefix),
                reason: "it must not start with '/'",
            });
        }
        // an empty prefix is the documented spelling of "the whole bucket"
        if !self.prefix.is_empty() {
            validate_text_key("member prefix", &self.prefix)?;
        }
        Ok(())
    }

    /// Read one row of `members`.
    ///
    /// # Errors
    ///
    /// [`CatalogError::CorruptRow`] for a sign error or an unusable value.
    pub fn from_row(row: &Row<'_>) -> Result<Self> {
        let id: String = row.get("id")?;
        let mode: String = row.get("mode")?;
        if mode != "managed" && mode != "import" {
            return Err(corrupt(
                "members",
                &id,
                format!("unknown member mode {mode:?}"),
            ));
        }
        Ok(Self {
            provider: row.get("provider")?,
            endpoint: row.get("endpoint")?,
            region: row.get("region")?,
            bucket: row.get("bucket")?,
            prefix: row.get("prefix")?,
            mode,
            weight: u32_of(row.get("weight")?, "members", &id, "weight")?,
            capacity_limit: opt_u64_of(
                row.get("capacity_limit")?,
                "members",
                &id,
                "capacity_limit",
            )?,
            failure_domain: row.get("failure_domain")?,
            health: row.get("health")?,
            lifecycle: row.get("lifecycle")?,
            health_at_ms: opt_u64_of(row.get("health_at_ms")?, "members", &id, "health_at_ms")?,
            added_at_ms: u64_of(row.get("added_at_ms")?, "members", &id, "added_at_ms")?,
            detached_at_ms: opt_u64_of(
                row.get("detached_at_ms")?,
                "members",
                &id,
                "detached_at_ms",
            )?,
            id,
        })
    }
}

/// One row of `capacity`: the numbers a member contributes to the ledger.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapacityRow {
    /// The member these numbers belong to.
    pub member_id: String,
    /// What the provider said it stores, when it says anything at all.
    pub reported_used: Option<u64>,
    /// When that figure was measured, ms since the epoch.
    pub reported_at_ms: Option<u64>,
    /// Where the figure came from (`none`, `cloudwatch`, `r2-graphql`, ...).
    pub reported_source: String,
    /// Σ bytes of the `chunk_pieces` rows on this member — derived, never authored.
    pub indexed_used: u64,
    /// Bytes kept free on purpose (headroom before the member is called full).
    pub reserve_floor: u64,
}

impl CapacityRow {
    /// Read one row of `capacity`.
    ///
    /// # Errors
    ///
    /// [`CatalogError::CorruptRow`] for a sign error.
    pub fn from_row(row: &Row<'_>) -> Result<Self> {
        let member_id: String = row.get("member_id")?;
        Ok(Self {
            reported_used: opt_u64_of(
                row.get("reported_used")?,
                "capacity",
                &member_id,
                "reported_used",
            )?,
            reported_at_ms: opt_u64_of(
                row.get("reported_at_ms")?,
                "capacity",
                &member_id,
                "reported_at_ms",
            )?,
            reported_source: row.get("reported_source")?,
            indexed_used: u64_of(
                row.get("indexed_used")?,
                "capacity",
                &member_id,
                "indexed_used",
            )?,
            reserve_floor: u64_of(
                row.get("reserve_floor")?,
                "capacity",
                &member_id,
                "reserve_floor",
            )?,
            member_id,
        })
    }
}

/// One row of `reservations`: bytes promised to a chunk piece that has not landed
/// yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReservationRow {
    /// Reservation id (uuid4).
    pub id: String,
    /// The member the bytes are promised to.
    pub member_id: String,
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
    /// [`CatalogError::CorruptRow`] for an unusable id/member id/chunk id, a
    /// piece index outside 0..=5, zero bytes, or a sign error.
    pub fn from_row(row: &Row<'_>) -> Result<Self> {
        let id: String = row.get("id")?;
        let bad = |reason: String| corrupt("reservations", &id, reason);
        crate::pool::model::validate_text_key("reservation id", &id)
            .map_err(|error| bad(error.to_string()))?;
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
    /// [`CatalogError::CorruptRow`] for an unusable member id or a sign error.
    pub fn from_row(row: &Row<'_>) -> Result<Self> {
        let member_id: String = row.get("member_id")?;
        let bad = |reason: String| corrupt("placement_counters", &member_id, reason);
        validate_member_id(&member_id).map_err(|error| bad(error.to_string()))?;
        Ok(Self {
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
    /// Rollup sample of live files on the member.
    pub files: u64,
    /// Rollup sample of stored piece bytes on the member.
    pub physical_sampled: u64,
}

impl DailyCounterRow {
    /// Read one row of `counters_daily`.
    ///
    /// # Errors
    ///
    /// [`CatalogError::CorruptRow`] for a day that is not `YYYY-MM-DD`, an
    /// unusable member id, or a sign error.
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
