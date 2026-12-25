//! One struct per table, each with a `from_row` beside the fields it must not
//! drift from.
//!
//! `from_row` returns this crate's error rather than `rusqlite::Error`: a row
//! holding a value this build cannot interpret is a [`FederationError::CorruptRow`]
//! naming the table and the id, which is what a `doctor` pass needs to print
//! instead of "sqlite error: invalid column value".
//!
//! Timestamps are `u64` milliseconds since the unix epoch, always supplied by the
//! caller (`now_ms`). Nothing here reads a clock: a catalog that reads the wall
//! clock is a catalog whose tests are not deterministic.

use super::super::error::{FederationError, Result};
use super::vocabulary::{
    Checksum, JournalOp, JournalState, LocationRole, LocationState, ObjectOrigin, ObjectState,
    invalid_key, validate_key, validate_member_id,
};

/// The single row of `pool_state`: who this catalog is and how far it got.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolStateRow {
    /// Always `1`; the schema pins `id = 1` so there can only be one row.
    pub id: i64,
    /// Pool name, as written when the catalog was created.
    pub name: String,
    /// Catalog identity (uuid4). A snapshot carrying another epoch is refused.
    pub epoch: String,
    /// Highest committed journal seq — the snapshot watermark.
    pub seq: u64,
    /// Format stamp, see [`super::super::schema::FORMAT_VERSION`].
    pub format_version: u32,
    /// Monotone membership epoch: bumped whenever the member set or the placement
    /// policy changes. Not the uuid `epoch` above — that names the catalog, this
    /// one orders decisions, so a member detached after a placement decision
    /// cannot receive the object.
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
    /// [`FederationError::CorruptRow`] for a sign error or a value sqlite hands
    /// back in the wrong type; sqlite failures otherwise.
    pub fn from_row(row: &rusqlite::Row<'_>) -> Result<Self> {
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
    /// Attach mode (`managed`, `attach`, `import`).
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
    /// [`FederationError::InvalidMemberId`] or [`FederationError::InvalidKey`].
    pub fn validate(&self) -> Result<()> {
        validate_member_id(&self.id)?;
        if self.prefix.starts_with('/') {
            return Err(invalid_key(
                "member prefix",
                &self.prefix,
                "it must not start with '/'",
            ));
        }
        // an empty prefix is the documented spelling of "the whole bucket"
        if !self.prefix.is_empty() {
            validate_key("member prefix", &self.prefix)?;
        }
        Ok(())
    }

    /// Read one row of `members`.
    ///
    /// # Errors
    ///
    /// [`FederationError::CorruptRow`] for a sign error or an unusable value.
    pub fn from_row(row: &rusqlite::Row<'_>) -> Result<Self> {
        let id: String = row.get("id")?;
        Ok(Self {
            provider: row.get("provider")?,
            endpoint: row.get("endpoint")?,
            region: row.get("region")?,
            bucket: row.get("bucket")?,
            prefix: row.get("prefix")?,
            mode: row.get("mode")?,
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

/// One row of `objects`: what the fs layer calls a file, and the pool's own
/// revision of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectRow {
    /// The federation key the fs layer uses.
    pub key: String,
    /// Logical size in bytes.
    pub size: u64,
    /// Pool revision, bumped on every successful put. `"p<version>"` is the etag
    /// the layer above sees; a member's own etag never leaves the catalog.
    pub version: u64,
    /// Content checksum when known, in its algorithm's wire form (`sha256:<base64>`),
    /// used to verify a read.
    pub checksum: Option<Checksum>,
    /// Content type as recorded on the write, when the caller had one.
    pub content_type: Option<String>,
    /// Creation time, ms since the epoch.
    pub created_at_ms: u64,
    /// Last write time as the volume reported it, ms since the epoch.
    pub modified_at_ms: u64,
    /// Live or tombstone.
    pub state: ObjectState,
    /// When the tombstone was written, ms since the epoch.
    pub deleted_at_ms: Option<u64>,
    /// How many copies the policy asked for at the last write.
    pub copies_expected: u8,
    /// Where the object row came from.
    pub origin: ObjectOrigin,
}

impl ObjectRow {
    /// Is this row a tombstone?
    #[must_use]
    pub const fn is_deleted(&self) -> bool {
        matches!(self.state, ObjectState::Deleted)
    }

    /// Read one row of `objects`.
    ///
    /// # Errors
    ///
    /// [`FederationError::CorruptRow`] for an unknown state/origin, a sign error or
    /// an unparseable checksum.
    pub fn from_row(row: &rusqlite::Row<'_>) -> Result<Self> {
        let key: String = row.get("key")?;
        let corrupt = |reason: String| FederationError::CorruptRow {
            table: "objects",
            id: key.clone(),
            reason,
        };
        let state: String = row.get("state")?;
        let origin: String = row.get("origin")?;
        Ok(Self {
            size: u64_of(row.get("size")?, "objects", &key, "size")?,
            version: u64_of(row.get("version")?, "objects", &key, "version")?,
            checksum: Checksum::parse_optional(
                row.get::<_, Option<String>>("checksum")?.as_deref(),
            )
            .map_err(|error| corrupt(error.to_string()))?,
            content_type: row.get("content_type")?,
            created_at_ms: u64_of(row.get("created_at_ms")?, "objects", &key, "created_at_ms")?,
            modified_at_ms: u64_of(
                row.get("modified_at_ms")?,
                "objects",
                &key,
                "modified_at_ms",
            )?,
            state: ObjectState::from_db(&state)
                .ok_or_else(|| corrupt(format!("unknown state {state:?}")))?,
            deleted_at_ms: opt_u64_of(row.get("deleted_at_ms")?, "objects", &key, "deleted_at_ms")?,
            copies_expected: u8_of(
                row.get("copies_expected")?,
                "objects",
                &key,
                "copies_expected",
            )?,
            origin: ObjectOrigin::from_db(&origin)
                .ok_or_else(|| corrupt(format!("unknown origin {origin:?}")))?,
            key,
        })
    }
}

/// One row of `locations`: a copy of an object at one member.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocationRow {
    /// The object this copy belongs to.
    pub object_key: String,
    /// The member holding the bytes.
    pub member_id: String,
    /// The key the member really stores — never derived again after this row
    /// exists, because a derived key may point at an overwritten object.
    pub physical_key: String,
    /// Digest of the derivation that produced [`LocationRow::physical_key`]:
    /// `(member prefix, pool namespace, entry id)` hashed. A read or a write
    /// re-derives the key from those parts and compares; a mismatch is a typed
    /// refusal and never a redirect to another bucket. `None` for a key imported
    /// from a member, which predates the derivation.
    pub key_digest: Option<String>,
    /// Fingerprint of the member endpoint as it was when this copy was written.
    /// A member whose endpoint changed identity cannot serve this row.
    pub endpoint_fingerprint: Option<String>,
    /// The member's own etag at last verification. The only place a provider etag
    /// lives.
    pub member_etag: Option<String>,
    /// Size the member reported, when it did.
    pub member_size: Option<u64>,
    /// Primary copy or an extra one.
    pub role: LocationRole,
    /// What the catalog believes about this copy right now.
    pub state: LocationState,
    /// When the copy was last verified against the member.
    pub verified_at_ms: Option<u64>,
    /// When the copy was written, ms since the epoch.
    pub written_at_ms: u64,
}

impl LocationRow {
    /// The size this copy contributes to `capacity.indexed_used`: the member's own
    /// number when known, the object's logical size otherwise.
    #[must_use]
    pub fn accounted_size(&self, object_size: u64) -> u64 {
        self.member_size.unwrap_or(object_size)
    }

    /// Read one row of `locations`.
    ///
    /// # Errors
    ///
    /// [`FederationError::CorruptRow`] for an unknown role/state or a sign error.
    pub fn from_row(row: &rusqlite::Row<'_>) -> Result<Self> {
        let object_key: String = row.get("object_key")?;
        let member_id: String = row.get("member_id")?;
        let id = format!("{object_key}@{member_id}");
        let corrupt = |reason: String| FederationError::CorruptRow {
            table: "locations",
            id: id.clone(),
            reason,
        };
        let role: String = row.get("role")?;
        let state: String = row.get("state")?;
        Ok(Self {
            physical_key: row.get("physical_key")?,
            key_digest: row.get("key_digest")?,
            endpoint_fingerprint: row.get("endpoint_fingerprint")?,
            member_etag: row.get("member_etag")?,
            member_size: opt_u64_of(row.get("member_size")?, "locations", &id, "member_size")?,
            role: LocationRole::from_db(&role)
                .ok_or_else(|| corrupt(format!("unknown role {role:?}")))?,
            state: LocationState::from_db(&state)
                .ok_or_else(|| corrupt(format!("unknown state {state:?}")))?,
            verified_at_ms: opt_u64_of(
                row.get("verified_at_ms")?,
                "locations",
                &id,
                "verified_at_ms",
            )?,
            written_at_ms: u64_of(row.get("written_at_ms")?, "locations", &id, "written_at_ms")?,
            object_key,
            member_id,
        })
    }
}

/// One row of `journal`: an intent, written before bytes move, and what became of
/// it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalRow {
    /// Row id, also the snapshot watermark once committed.
    pub seq: u64,
    /// What kind of work this is.
    pub op: JournalOp,
    /// The object the work is about.
    pub object_key: String,
    /// Source member (move, delete, replicate), when there is one.
    pub src_member: Option<String>,
    /// Destination member (place, move, replicate), when there is one.
    pub dst_member: Option<String>,
    /// Physical key on the source member.
    pub src_physical: Option<String>,
    /// Physical key on the destination member, written before the bytes go out.
    pub dst_physical: Option<String>,
    /// Object version the operation expected to find.
    pub expected_version: Option<u64>,
    /// Size the operation moves, when known up front.
    pub bytes: Option<u64>,
    /// Checksum of the bytes, when known up front.
    pub checksum: Option<Checksum>,
    /// Where the operation stands.
    pub state: JournalState,
    /// How many recovery passes have looked at it.
    pub attempts: u32,
    /// When the intent was written, ms since the epoch.
    pub created_at_ms: u64,
    /// When the row last changed, ms since the epoch.
    pub touched_at_ms: u64,
    /// JSON the writer may attach: rule, strategy, candidates, error text.
    pub detail: Option<String>,
}

impl JournalRow {
    /// Read one row of `journal`.
    ///
    /// # Errors
    ///
    /// [`FederationError::CorruptRow`] for an unknown op/state or a sign error.
    pub fn from_row(row: &rusqlite::Row<'_>) -> Result<Self> {
        let seq = u64_of(row.get("seq")?, "journal", "row", "seq")?;
        let id = seq.to_string();
        let corrupt = |reason: String| FederationError::CorruptRow {
            table: "journal",
            id: id.clone(),
            reason,
        };
        let op: String = row.get("op")?;
        let state: String = row.get("state")?;
        Ok(Self {
            seq,
            op: JournalOp::from_db(&op).ok_or_else(|| corrupt(format!("unknown op {op:?}")))?,
            object_key: row.get("object_key")?,
            src_member: row.get("src_member")?,
            dst_member: row.get("dst_member")?,
            src_physical: row.get("src_physical")?,
            dst_physical: row.get("dst_physical")?,
            expected_version: opt_u64_of(
                row.get("expected_version")?,
                "journal",
                &id,
                "expected_version",
            )?,
            bytes: opt_u64_of(row.get("bytes")?, "journal", &id, "bytes")?,
            checksum: Checksum::parse_optional(
                row.get::<_, Option<String>>("checksum")?.as_deref(),
            )
            .map_err(|error| corrupt(error.to_string()))?,
            state: JournalState::from_db(&state)
                .ok_or_else(|| corrupt(format!("unknown state {state:?}")))?,
            attempts: u32_of(row.get("attempts")?, "journal", &id, "attempts")?,
            created_at_ms: u64_of(row.get("created_at_ms")?, "journal", &id, "created_at_ms")?,
            touched_at_ms: u64_of(row.get("touched_at_ms")?, "journal", &id, "touched_at_ms")?,
            detail: row.get("detail")?,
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
    /// Σ size of live locations on this member — derived, never authored.
    pub indexed_used: u64,
    /// Bytes kept free on purpose (headroom before the member is called full).
    pub reserve_floor: u64,
}

impl CapacityRow {
    /// Read one row of `capacity`.
    ///
    /// # Errors
    ///
    /// [`FederationError::CorruptRow`] for a sign error.
    pub fn from_row(row: &rusqlite::Row<'_>) -> Result<Self> {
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

/// One row of `reservations`: bytes promised to a write that has not landed yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReservationRow {
    /// Reservation id (uuid4).
    pub id: String,
    /// The member the bytes are promised to.
    pub member_id: String,
    /// The object the reservation is for.
    pub object_key: String,
    /// Owning journal row, when it exists yet.
    pub seq: Option<u64>,
    /// Bytes reserved.
    pub bytes: u64,
    /// When it was taken, ms since the epoch.
    pub created_at_ms: u64,
    /// When it last moved, ms since the epoch — the expiry sweep reads this.
    pub touched_at_ms: u64,
}

impl ReservationRow {
    /// Read one row of `reservations`.
    ///
    /// # Errors
    ///
    /// [`FederationError::CorruptRow`] for a sign error.
    pub fn from_row(row: &rusqlite::Row<'_>) -> Result<Self> {
        let id: String = row.get("id")?;
        Ok(Self {
            member_id: row.get("member_id")?,
            object_key: row.get("object_key")?,
            seq: opt_u64_of(row.get("seq")?, "reservations", &id, "seq")?,
            bytes: u64_of(row.get("bytes")?, "reservations", &id, "bytes")?,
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

/// One row of `multipart`: an upload in flight at one member.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MultipartRow {
    /// Upload id as the `ObjectStore` seam sees it (`fed1:<member>:<raw>`).
    pub upload_key: String,
    /// The object being uploaded.
    pub object_key: String,
    /// The member that owns the upload; it never moves mid-upload.
    pub member_id: String,
    /// Physical key the completed object will land at.
    pub physical_key: String,
    /// Part size the object was cut at, when known.
    pub layout_part_size: Option<u64>,
    /// Total object size the layout assumed, when known.
    pub layout_object_size: Option<u64>,
    /// Bytes reserved for the parts that have not landed yet.
    pub bytes_reserved: u64,
    /// Object version the upload expects to produce over.
    pub expected_version: Option<u64>,
    /// When the upload started, ms since the epoch.
    pub started_at_ms: u64,
    /// When the upload last made progress, ms since the epoch.
    pub touched_at_ms: u64,
}

impl MultipartRow {
    /// Read one row of `multipart`.
    ///
    /// # Errors
    ///
    /// [`FederationError::CorruptRow`] for a sign error.
    pub fn from_row(row: &rusqlite::Row<'_>) -> Result<Self> {
        let upload_key: String = row.get("upload_key")?;
        Ok(Self {
            object_key: row.get("object_key")?,
            member_id: row.get("member_id")?,
            physical_key: row.get("physical_key")?,
            layout_part_size: opt_u64_of(
                row.get("layout_part_size")?,
                "multipart",
                &upload_key,
                "layout_part_size",
            )?,
            layout_object_size: opt_u64_of(
                row.get("layout_object_size")?,
                "multipart",
                &upload_key,
                "layout_object_size",
            )?,
            bytes_reserved: u64_of(
                row.get("bytes_reserved")?,
                "multipart",
                &upload_key,
                "bytes_reserved",
            )?,
            expected_version: opt_u64_of(
                row.get("expected_version")?,
                "multipart",
                &upload_key,
                "expected_version",
            )?,
            started_at_ms: u64_of(
                row.get("started_at_ms")?,
                "multipart",
                &upload_key,
                "started_at_ms",
            )?,
            touched_at_ms: u64_of(
                row.get("touched_at_ms")?,
                "multipart",
                &upload_key,
                "touched_at_ms",
            )?,
            upload_key,
        })
    }
}

/// One row of `placement_counters`: how much a strategy has already sent to a
/// member, so a placement decision survives a restart.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlacementCounterRow {
    /// The member the counters belong to.
    pub member_id: String,
    /// Objects placed onto this member since the counter was created.
    pub objects: u64,
    /// When the last placement happened, ms since the epoch.
    pub last_placed_ms: Option<u64>,
}

impl PlacementCounterRow {
    /// Read one row of `placement_counters`.
    ///
    /// # Errors
    ///
    /// [`FederationError::CorruptRow`] for a sign error.
    pub fn from_row(row: &rusqlite::Row<'_>) -> Result<Self> {
        let member_id: String = row.get("member_id")?;
        Ok(Self {
            objects: u64_of(
                row.get("objects")?,
                "placement_counters",
                &member_id,
                "objects",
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

/// One row of `counters_daily`: a day of traffic per member, written by the store
/// and read by analytics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DailyCounterRow {
    /// UTC day, `YYYY-MM-DD`.
    pub day: String,
    /// The member the counters belong to.
    pub member_id: String,
    /// Puts that day.
    pub puts: u64,
    /// Gets that day.
    pub gets: u64,
    /// Deletes that day.
    pub deletes: u64,
    /// Bytes written that day.
    pub bytes_written: u64,
    /// Bytes read that day.
    pub bytes_read: u64,
    /// Σ `locations.member_size` sampled at rollup time.
    pub physical_sampled: u64,
    /// Σ `objects.size` over the live objects with a copy here, sampled at rollup
    /// time. Counted per member on purpose: this is what one member's day said, and
    /// adding it up across members counts a replicated object more than once.
    pub logical_bytes: u64,
    /// Live objects with a copy here, sampled at rollup time. The same per-member
    /// reading as [`DailyCounterRow::logical_bytes`].
    pub objects: u64,
}

impl DailyCounterRow {
    /// Read one row of `counters_daily`.
    ///
    /// # Errors
    ///
    /// [`FederationError::CorruptRow`] for a sign error.
    pub fn from_row(row: &rusqlite::Row<'_>) -> Result<Self> {
        let day: String = row.get("day")?;
        let member_id: String = row.get("member_id")?;
        let id = format!("{day}@{member_id}");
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
            physical_sampled: u64_of(
                row.get("physical_sampled")?,
                "counters_daily",
                &id,
                "physical_sampled",
            )?,
            logical_bytes: u64_of(
                row.get("logical_bytes")?,
                "counters_daily",
                &id,
                "logical_bytes",
            )?,
            objects: u64_of(row.get("objects")?, "counters_daily", &id, "objects")?,
            day,
            member_id,
        })
    }
}

// ---------------------------------------------------------------------------
// integer columns: sqlite hands back i64, the rows speak u64
// ---------------------------------------------------------------------------

fn u64_of(value: i64, table: &'static str, id: &str, column: &str) -> Result<u64> {
    u64::try_from(value).map_err(|_| FederationError::CorruptRow {
        table,
        id: id.to_owned(),
        reason: format!("negative {column}: {value}"),
    })
}

fn opt_u64_of(
    value: Option<i64>,
    table: &'static str,
    id: &str,
    column: &str,
) -> Result<Option<u64>> {
    value
        .map(|inner| u64_of(inner, table, id, column))
        .transpose()
}

fn u32_of(value: i64, table: &'static str, id: &str, column: &str) -> Result<u32> {
    u32::try_from(value).map_err(|_| FederationError::CorruptRow {
        table,
        id: id.to_owned(),
        reason: format!("{column} does not fit u32: {value}"),
    })
}

fn u8_of(value: i64, table: &'static str, id: &str, column: &str) -> Result<u8> {
    u8::try_from(value).map_err(|_| FederationError::CorruptRow {
        table,
        id: id.to_owned(),
        reason: format!("{column} does not fit u8: {value}"),
    })
}
