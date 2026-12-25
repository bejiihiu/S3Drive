//! The upload map: which multipart upload belongs to which member, and the
//! `fed1:<member>:<raw>` codec the `ObjectStore` seam sees.
//!
//! The seam carries `(key, upload_id, part_number)` and nothing that names a
//! *where* (`crates/s3drive-storage/src/multipart.rs`), so the member has to ride
//! inside the upload id: an upload id is a provider's string, it means nothing on
//! another member, and the pool cannot ask a member it has not chosen yet. The
//! codec is therefore the pool's only memory of where an upload lives between two
//! calls, and it must be decidable from the string alone — a lookup would race
//! with the very commit it is meant to route.
//!
//! ## The grammar
//!
//! ```text
//! upload-key := "fed1" ":" member ":" raw
//! member     := [a-z0-9][a-z0-9._-]{0,31}     -- the pool's own spelling, no ':'
//! raw        := 1..=n bytes, no control char   -- the provider's id, verbatim
//! ```
//!
//! Splitting happens on the **first two** separators only, so a raw id holding
//! colons round-trips: `fed1:aws:a:b:c` is member `aws` and raw `a:b:c`. A member
//! id holding a colon cannot be encoded — `aws:r2` + `u` would produce a key that
//! decodes to member `aws` with raw `r2:u`, which is the one way this codec could
//! silently lie about where the bytes are. Everything outside the grammar is
//! refused by name ([`UploadKeyError`]): an empty member, an empty raw id, the
//! wrong version prefix (`fed0:`, `fed2:`, `fed:` — a key written by another build
//! is not guessed at), a missing separator, a member the pool cannot spell, a
//! control character smuggled into either half, and a key past the catalog's key
//! ceiling.
//!
//! ## The map
//!
//! One row of `multipart` per upload in flight: the encoded key, the object, the
//! member, the physical key the object will land at, the layout the parts were cut
//! with, the version the upload expects to produce over, and the claim its bytes
//! have on the member. The row is written at `create_multipart` and deleted at
//! complete or abort, and it is the only thing that survives a writer that died
//! mid-upload — this is what lets the next mount ask "which uploads did we leave
//! on member X for key Y" without walking a bucket.
//!
//! ## Why `bytes_reserved` is the reservation
//!
//! The ledger's held sum is `Σ reservations.bytes + Σ multipart.bytes_reserved`
//! (`super::ledger`: a row present is a live claim), so an upload's claim belongs
//! *in this row* — a second `reservations` row for the same bytes would count one
//! promise twice and shrink the member's free number by double. [`multipart_begin`]
//! takes the first claim by writing the row, [`multipart_touch`] grows it by what
//! each accepted part weighs, and [`multipart_end`] deletes the row — the claim
//! leaves with it, nothing to release by hand and nothing to leak.
//!
//! The seam that leaves open, plainly: [`multipart_begin`] takes a `&Transaction`,
//! so it cannot call [`super::db::PoolCatalog::reserve`] (that one needs
//! `&mut PoolCatalog` and opens its own `IMMEDIATE` transaction). Admission — does
//! the member have room for these bytes — is the caller's, decided immediately
//! before against the same ledger. What this file guarantees is the other half:
//! once the row exists the number is truthful, and a finished or failed upload
//! gives every byte back.
//!
//! ## The rules the store may rely on
//!
//! - **One open upload per object key**, unless the caller passes
//!   [`MultipartBegin::replacing_open_upload`] — and then the old row comes back so
//!   the caller can abort that upload at its member. Two uploads on one key are two
//!   ways to commit the same file; the pool will not hold both silently.
//! - **An upload never changes member.** The key carries the member, and
//!   [`multipart_begin`] refuses a key naming a different one. A member that lost
//!   the upload answers `NoSuchUpload`: a resume decision, never a migration.
//! - **A part number is bounded by the recorded layout.** [`part_ceiling`] refuses
//!   a part past the last one with no round trip to the member; an upload begun
//!   without a layout is bounded by [`MAX_PART_NUMBER`] alone — all the map was told.
//!
//! The member's own `max_parts` (a `s3drive-pool` spec field) is *not* stored here:
//! the schema has no column for it and this file does not own the schema. Refusing
//! an object a member's lower ceiling could not take is placement's job
//! (`max_object_bytes`), taken before anything is created.

use rusqlite::{Connection, OptionalExtension, Transaction, params};
use s3drive_core::{MAX_PART_NUMBER, PartNumber};

use super::error::{FederationError, Result as CatalogResult};
use super::model::{MAX_KEY_BYTES, MultipartRow, shown, validate_key, validate_member_id};

/// The one upload-key version this build writes and reads.
pub const UPLOAD_KEY_VERSION: &str = "fed1";

const VERSION_PREFIX: &str = "fed1:";

// ---------------------------------------------------------------------------
// the codec
// ---------------------------------------------------------------------------

/// Everything [`decode_upload_id`] and [`encode_upload_id`] refuse, by name.
///
/// One variant per way a string can fail to be an upload key of *this* build. A
/// caller that has to say "that upload id is not from this pool" needs to tell
/// "another build wrote it" from "somebody handed us a hash" from "the member is
/// missing", so the refusals are not folded into one.
///
/// A `value` field is the *escaped, shortened* form (`model::shown`): print it,
/// do not compare against it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum UploadKeyError {
    /// No separator at all: the string never claimed to be an upload key.
    #[error("an upload key looks like \"fed1:<member>:<raw>\"; {value} has no separator")]
    NotAnUploadKey {
        /// The offending string, escaped and shortened for a log line.
        value: String,
    },
    /// A version prefix this build does not write.
    #[error(
        "upload key version {version:?} is not {UPLOAD_KEY_VERSION:?}: a key written by \
         another build is refused rather than misread"
    )]
    UnknownVersion {
        /// The version prefix found.
        version: String,
    },
    /// The version was ours but the member is not followed by a separator, so
    /// there is no raw id.
    #[error("an upload key needs a separator between the member and the raw upload id: {value}")]
    MissingSeparator {
        /// The offending string, escaped and shortened for a log line.
        value: String,
    },
    /// `fed1::raw` — no member at all.
    #[error("the member part of an upload key is empty")]
    EmptyMember,
    /// A member id the pool cannot spell (`[a-z0-9._-]{1,32}`).
    #[error("member id {value} is not usable in an upload key: {reason}")]
    InvalidMember {
        /// The offending value, escaped and shortened for a log line.
        value: String,
        /// What was wrong with it.
        reason: &'static str,
    },
    /// A member id holding the separator. Encoding it would produce a key that
    /// decodes to a different member, so it is refused at the door.
    #[error(
        "member id {value} holds ':': it is the upload key's separator, so the key would \
         decode to another member"
    )]
    MemberHoldsSeparator {
        /// The offending value, escaped and shortened for a log line.
        value: String,
    },
    /// `fed1:aws:` — the provider's id is missing.
    #[error("the raw upload id in an upload key is empty")]
    EmptyRawId,
    /// A control character in the raw id: providers do not send one, and it would
    /// forge a log line or a listing on the way back out.
    #[error("the raw upload id in an upload key carries a control character")]
    RawIdHoldsControl,
    /// Longer than [`MAX_KEY_BYTES`]: the upload key is stored as a key, so it
    /// obeys the same ceiling.
    #[error("upload key is {len} bytes, over the {MAX_KEY_BYTES}-byte key ceiling")]
    TooLong {
        /// Length of the offending string.
        len: usize,
    },
}

/// Build the upload key the seam sees from the member and the provider's own id.
///
/// # Errors
///
/// [`UploadKeyError`] for a member this catalog cannot hold (empty, a separator,
/// not `[a-z0-9._-]{1,32}`), an empty or control-carrying raw id, or a result past
/// [`MAX_KEY_BYTES`].
pub fn encode_upload_id(member: &str, raw: &str) -> Result<String, UploadKeyError> {
    if member.is_empty() {
        return Err(UploadKeyError::EmptyMember);
    }
    check_member(member)?;
    check_raw(raw)?;
    let key = format!("{VERSION_PREFIX}{member}:{raw}");
    if key.len() > MAX_KEY_BYTES {
        return Err(UploadKeyError::TooLong { len: key.len() });
    }
    Ok(key)
}

/// Split an upload key back into `(member, raw)`.
///
/// Total over the grammar in the module doc: every string either comes back as
/// the pair it was built from, or is refused by name. The raw id is everything
/// after the second separator, verbatim — colons included.
///
/// # Errors
///
/// [`UploadKeyError`], one variant per refusal.
pub fn decode_upload_id(text: &str) -> Result<(String, String), UploadKeyError> {
    if text.len() > MAX_KEY_BYTES {
        return Err(UploadKeyError::TooLong { len: text.len() });
    }
    let Some((version, rest)) = text.split_once(':') else {
        return Err(UploadKeyError::NotAnUploadKey { value: shown(text) });
    };
    // the version first: a `fed0:` key is another build's, and parsing it as if it
    // were ours would route an upload to a member by a rule we do not hold
    if version != UPLOAD_KEY_VERSION {
        return Err(UploadKeyError::UnknownVersion {
            version: version.to_owned(),
        });
    }
    let Some((member, raw)) = rest.split_once(':') else {
        return Err(UploadKeyError::MissingSeparator { value: shown(text) });
    };
    if member.is_empty() {
        return Err(UploadKeyError::EmptyMember);
    }
    check_member(member)?;
    check_raw(raw)?;
    Ok((member.to_owned(), raw.to_owned()))
}

/// Refuse a member half the pool cannot spell, the separator above all.
fn check_member(member: &str) -> Result<(), UploadKeyError> {
    if member.contains(':') {
        return Err(UploadKeyError::MemberHoldsSeparator {
            value: shown(member),
        });
    }
    match validate_member_id(member) {
        Ok(()) => Ok(()),
        Err(FederationError::InvalidMemberId { value, reason }) => {
            Err(UploadKeyError::InvalidMember { value, reason })
        }
        // `validate_member_id` has exactly one refusal; the arm keeps this total
        // instead of unwrapping a shape the catalog controls
        Err(_) => Err(UploadKeyError::InvalidMember {
            value: shown(member),
            reason: "the catalog refused it",
        }),
    }
}

/// Refuse a raw id a provider could not have sent, or one that would break a key.
fn check_raw(raw: &str) -> Result<(), UploadKeyError> {
    if raw.is_empty() {
        return Err(UploadKeyError::EmptyRawId);
    }
    if raw.chars().any(char::is_control) {
        return Err(UploadKeyError::RawIdHoldsControl);
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// the map: types
// ---------------------------------------------------------------------------

/// Everything the upload map refuses on its own, on top of the catalog's and the
/// codec's refusals.
///
/// Key and member fields are the escaped, shortened form (`model::shown`), like
/// the catalog's own refusals: print them, do not compare against them.
#[derive(Debug, thiserror::Error)]
pub enum MultipartError {
    /// The catalog itself refused: sqlite, a bad key, a broken row.
    #[error(transparent)]
    Catalog(#[from] FederationError),
    /// The upload key is not one this build can route.
    #[error(transparent)]
    UploadKey(#[from] UploadKeyError),
    /// The object already has an upload in flight.
    #[error("object {key} already has an open upload ({upload_key}); abort it or replace it")]
    UploadAlreadyOpen {
        /// The federation key, escaped for a log line.
        key: String,
        /// The upload key that is already in the map.
        upload_key: String,
    },
    /// The same upload key twice: the member handed out an id it already used, or
    /// the caller reused one. Not a second upload.
    #[error("upload {upload_key} is already in the map")]
    DuplicateUploadKey {
        /// The upload key that was asked for, escaped for a log line.
        upload_key: String,
    },
    /// A member this catalog does not hold.
    #[error("member {member} is not in this catalog")]
    UnknownMember {
        /// The id that was asked for.
        member: String,
    },
    /// The upload key names one member and the begin named another.
    #[error(
        "upload key names member {from_key} but the begin is for {asked}: an upload never \
         changes member"
    )]
    MemberMismatch {
        /// The member the key carries.
        from_key: String,
        /// The member the caller asked for, escaped for a log line.
        asked: String,
    },
    /// An upload begun without a claim: how a pool overfills a member with
    /// half-written files.
    #[error("upload {upload_key} claims no bytes; a started upload reserves what it will write")]
    NothingReserved {
        /// The upload key, escaped for a log line.
        upload_key: String,
    },
    /// Half a layout is not a layout: the part ceiling needs both numbers.
    #[error(
        "a layout needs a part size and an object size (got part size {part_size:?}, \
         object size {object_size:?})"
    )]
    IncompleteLayout {
        /// Part size as given.
        part_size: Option<u64>,
        /// Object size as given.
        object_size: Option<u64>,
    },
    /// A part size of zero: the cut says nothing about the parts.
    #[error("layout part size is 0")]
    ZeroPartSize,
    /// An object size of zero: an empty object never takes the multipart path.
    #[error("layout object size is 0")]
    ZeroObjectSize,
    /// A part or an end for an upload this map does not hold. The *member* may
    /// still know it (a sweep, another mount); the map does not.
    #[error("upload {upload_key} is not in the map")]
    UploadNotMapped {
        /// The upload key, escaped for a log line.
        upload_key: String,
    },
    /// A part past the last one the recorded layout allows.
    #[error("part {part_number} is past this upload's last part ({ceiling})")]
    PartOutOfRange {
        /// The number asked for.
        part_number: u32,
        /// The last part this upload can have.
        ceiling: u32,
    },
    /// The claim counter would not fit the column.
    #[error("claiming {added} more bytes for {upload_key} on top of {current} does not fit")]
    BytesOverflow {
        /// The upload key, escaped for a log line.
        upload_key: String,
        /// What the row claims now.
        current: u64,
        /// What the caller tried to add.
        added: u64,
    },
}

// sqlite answers many of these statements directly
impl From<rusqlite::Error> for MultipartError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Catalog(FederationError::Sqlite(error))
    }
}

impl MultipartError {
    /// Does this failure mean "come back later" (a lock, not a verdict)?
    #[must_use]
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Catalog(error) => error.is_transient(),
            _ => false,
        }
    }
}

/// One upload about to be recorded.
///
/// [`MultipartBegin::new`] takes what the caller always knows; the layout, the
/// expected version and the replace flag are setters because an upload begun from
/// a journal resume knows more than one begun from a fresh write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MultipartBegin<'a> {
    /// The encoded upload key (`fed1:<member>:<raw>`), which carries the member.
    pub upload_key: &'a str,
    /// The federation key the completed object will be recorded under.
    pub object_key: &'a str,
    /// The member that owns the upload; must be the one the key names.
    pub member_id: &'a str,
    /// The key the member really stores the object at.
    pub physical_key: &'a str,
    /// Bytes this upload claims on the member right now. Must be non-zero.
    pub reserved_bytes: u64,
    /// Part size the object is cut at, when the caller knows it.
    pub layout_part_size: Option<u64>,
    /// Total object size the layout assumed, when the caller knows it.
    pub layout_object_size: Option<u64>,
    /// Object version this upload expects to produce over, when it is an
    /// overwrite of a revision the caller holds.
    pub expected_version: Option<u64>,
    /// Replace an upload already open for the same object key. The old row is
    /// deleted (and its claim released) and handed back so the caller can abort
    /// that upload at the member.
    pub replace_open: bool,
}

impl<'a> MultipartBegin<'a> {
    /// A begin with no layout, no expected version and no replacement, claiming
    /// `reserved_bytes` on `member_id`.
    #[must_use]
    pub fn new(
        upload_key: &'a str,
        object_key: &'a str,
        member_id: &'a str,
        physical_key: &'a str,
        reserved_bytes: u64,
    ) -> Self {
        Self {
            upload_key,
            object_key,
            member_id,
            physical_key,
            reserved_bytes,
            layout_part_size: None,
            layout_object_size: None,
            expected_version: None,
            replace_open: false,
        }
    }

    /// Record how the object was cut, so a later part can be refused against the
    /// ceiling without asking the member.
    #[must_use]
    pub fn with_layout(mut self, part_size: u64, object_size: u64) -> Self {
        self.layout_part_size = Some(part_size);
        self.layout_object_size = Some(object_size);
        self
    }

    /// Record the revision the upload expects to produce over.
    #[must_use]
    pub fn expecting(mut self, version: u64) -> Self {
        self.expected_version = Some(version);
        self
    }

    /// Clear an upload already open for the same object key instead of refusing.
    #[must_use]
    pub fn replacing_open_upload(mut self) -> Self {
        self.replace_open = true;
        self
    }
}

/// What [`multipart_begin`] left behind: the row it wrote, and the row it
/// replaced when the caller asked it to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BegunUpload {
    /// The row now in the map.
    pub row: MultipartRow,
    /// The upload that was open for the same object key and is gone now, if the
    /// caller passed [`MultipartBegin::replacing_open_upload`]. Its member still
    /// knows it: abort it there with the raw id `decode_upload_id` returns.
    pub replaced: Option<MultipartRow>,
}

// ---------------------------------------------------------------------------
// the map: reads
// ---------------------------------------------------------------------------

/// The columns `MultipartRow::from_row` reads, in one place: the mapper looks rows
/// up by name, so the statement has to ask for the names it asks for.
const ROW_COLUMNS: &str = "upload_key, object_key, member_id, physical_key, layout_part_size, \
     layout_object_size, bytes_reserved, expected_version, started_at_ms, touched_at_ms";

/// The row of `multipart` for one upload key.
///
/// # Errors
///
/// sqlite failures, or [`FederationError::CorruptRow`] for a row this build cannot
/// interpret.
pub fn multipart_get(conn: &Connection, upload_key: &str) -> CatalogResult<Option<MultipartRow>> {
    let mut statement = conn.prepare(&format!(
        "SELECT {ROW_COLUMNS} FROM multipart WHERE upload_key = ?1"
    ))?;
    let mut rows = statement.query(params![upload_key])?;
    match rows.next()? {
        Some(row) => MultipartRow::from_row(row).map(Some),
        None => Ok(None),
    }
}

/// Every upload in flight for one object key, oldest first.
///
/// This is the resume query: after a crash it answers "did we leave an upload
/// behind for this file", which is the one question a member cannot answer without
/// a bucket walk. Normally zero or one row — more than one is a state
/// [`multipart_begin`] only produces when a caller asked it to replace and the
/// write that followed died.
///
/// # Errors
///
/// sqlite failures, or [`FederationError::CorruptRow`] for a row this build cannot
/// interpret.
pub fn open_uploads_for_key(
    conn: &Connection,
    object_key: &str,
) -> CatalogResult<Vec<MultipartRow>> {
    let mut statement = conn.prepare(&format!(
        "SELECT {ROW_COLUMNS} FROM multipart WHERE object_key = ?1 ORDER BY started_at_ms, \
         upload_key"
    ))?;
    let mut rows = statement.query(params![object_key])?;
    let mut uploads = Vec::new();
    while let Some(row) = rows.next()? {
        uploads.push(MultipartRow::from_row(row)?);
    }
    Ok(uploads)
}

/// The uploads nobody has touched since `older_than_ms`, plus the ones stamped in
/// the *future*.
///
/// A stamp ahead of the clock counts as stale: this repo has already paid for a
/// recovery pass that could not see a future-stamped row, and the cost of treating
/// it as live is an upload that never gets cleaned up. `older_than_ms` is a cutoff,
/// not a duration — the caller owns the grace period and passes `now - grace`.
///
/// What to *do* with a stale upload is not this file's decision: the member may
/// still hold the upload (abort it, or resume it), and its claim is released by
/// [`multipart_end`] either way.
///
/// # Errors
///
/// sqlite failures, [`FederationError::TimestampOutOfRange`] for a bound that does
/// not fit the column, or [`FederationError::CorruptRow`].
pub fn stale_uploads(
    conn: &Connection,
    older_than_ms: u64,
    now_ms: u64,
) -> CatalogResult<Vec<MultipartRow>> {
    let cutoff = ms_to_i64(older_than_ms)?;
    let now = ms_to_i64(now_ms)?;
    let mut statement = conn.prepare(&format!(
        "SELECT {ROW_COLUMNS} FROM multipart WHERE touched_at_ms < ?1 OR touched_at_ms > ?2 \
         ORDER BY touched_at_ms, upload_key"
    ))?;
    let mut rows = statement.query(params![cutoff, now])?;
    let mut uploads = Vec::new();
    while let Some(row) = rows.next()? {
        uploads.push(MultipartRow::from_row(row)?);
    }
    Ok(uploads)
}

/// The last part number this upload can have.
///
/// From the recorded layout when there is one — the map stores how the object was
/// cut so a part past the end is refused here, with no round trip to the member —
/// and from the provider ceiling ([`MAX_PART_NUMBER`]) when the caller never said.
#[must_use]
pub fn part_ceiling(row: &MultipartRow) -> u32 {
    match (row.layout_object_size, row.layout_part_size) {
        (Some(size), Some(part)) if part > 0 && size > 0 => u32::try_from(size.div_ceil(part))
            .unwrap_or(MAX_PART_NUMBER)
            .min(MAX_PART_NUMBER),
        _ => MAX_PART_NUMBER,
    }
}

// ---------------------------------------------------------------------------
// the map: writes
// ---------------------------------------------------------------------------

/// Record a started upload, claiming its bytes.
///
/// The row is the claim: once this commits, the member's free number is smaller by
/// `reserved_bytes` and stays that way until [`multipart_end`]. Everything is
/// checked before a single write, so a refusal leaves the caller's transaction
/// empty.
///
/// # Errors
///
/// [`MultipartError::UploadKey`] for a key this build cannot route,
/// [`MultipartError::MemberMismatch`] when the key names another member,
/// [`MultipartError::UnknownMember`], [`MultipartError::NothingReserved`],
/// [`MultipartError::IncompleteLayout`]/[`MultipartError::ZeroPartSize`]/
/// [`MultipartError::ZeroObjectSize`], [`MultipartError::DuplicateUploadKey`],
/// [`MultipartError::UploadAlreadyOpen`] when the object already has an upload and
/// the caller did not ask to replace it, [`MultipartError::Catalog`] for a refused
/// key or a sqlite failure.
pub fn multipart_begin(
    tx: &Transaction<'_>,
    begin: MultipartBegin<'_>,
    now_ms: u64,
) -> Result<BegunUpload, MultipartError> {
    let (key_member, _raw) = decode_upload_id(begin.upload_key)?;
    if key_member != begin.member_id {
        return Err(MultipartError::MemberMismatch {
            from_key: key_member,
            asked: shown(begin.member_id),
        });
    }
    validate_key("object key", begin.object_key)?;
    validate_key("physical key", begin.physical_key)?;
    check_layout(begin.layout_part_size, begin.layout_object_size)?;
    if begin.reserved_bytes == 0 {
        return Err(MultipartError::NothingReserved {
            upload_key: shown(begin.upload_key),
        });
    }
    ensure_member(tx, begin.member_id)?;

    if multipart_get(tx, begin.upload_key)?.is_some() {
        return Err(MultipartError::DuplicateUploadKey {
            upload_key: shown(begin.upload_key),
        });
    }

    let mut replaced = None;
    if let Some(first) = open_uploads_for_key(tx, begin.object_key)?
        .into_iter()
        .next()
    {
        if !begin.replace_open {
            return Err(MultipartError::UploadAlreadyOpen {
                key: shown(begin.object_key),
                upload_key: shown(&first.upload_key),
            });
        }
        // the claim leaves with the row, in this transaction: a replaced upload
        // must not keep a slice of the member's free number. Every row for the key
        // goes, not just the oldest — a second open row for one key is already a
        // state to repair, and it is the caller's abort that settles the member.
        tx.execute(
            "DELETE FROM multipart WHERE object_key = ?1",
            params![begin.object_key],
        )?;
        replaced = Some(first);
    }

    let now = ms_to_i64(now_ms)?;
    let claimed = stored_bytes(begin.reserved_bytes, begin.upload_key, 0)?;
    let layout_part_size = begin
        .layout_part_size
        .map(|value| stored_bytes(value, begin.upload_key, 0))
        .transpose()?;
    let layout_object_size = begin
        .layout_object_size
        .map(|value| stored_bytes(value, begin.upload_key, 0))
        .transpose()?;
    let expected_version = begin
        .expected_version
        .map(i64::try_from)
        .transpose()
        .map_err(|_| FederationError::CorruptRow {
            table: "multipart",
            id: shown(begin.upload_key),
            reason: "the expected version does not fit the signed 64-bit column".to_owned(),
        })?;

    tx.execute(
        "INSERT INTO multipart(upload_key, object_key, member_id, physical_key,
                layout_part_size, layout_object_size, bytes_reserved, expected_version,
                started_at_ms, touched_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?9)",
        params![
            begin.upload_key,
            begin.object_key,
            begin.member_id,
            begin.physical_key,
            layout_part_size,
            layout_object_size,
            claimed,
            expected_version,
            now,
        ],
    )?;

    Ok(BegunUpload {
        row: MultipartRow {
            upload_key: begin.upload_key.to_owned(),
            object_key: begin.object_key.to_owned(),
            member_id: begin.member_id.to_owned(),
            physical_key: begin.physical_key.to_owned(),
            layout_part_size: begin.layout_part_size,
            layout_object_size: begin.layout_object_size,
            bytes_reserved: begin.reserved_bytes,
            expected_version: begin.expected_version,
            started_at_ms: now_ms,
            touched_at_ms: now_ms,
        },
        replaced,
    })
}

/// Record that one part landed: add its bytes to the claim and refresh the lease.
///
/// Call this **after** the member accepted the part, and once per part — the row
/// holds an aggregate, not a part list, so it cannot tell a retry from a second
/// part of the same number. The part list is the fs journal's (`journal_parts`),
/// which is where a resume reads it from.
///
/// A part that failed needs no call: its bytes never entered the claim, and the
/// upload stays alive (a failed part keeps the upload; only a complete failure
/// aborts it).
///
/// The stamp never moves backwards, the same rule the ledger's own touch follows:
/// a clock that jumped back must not make a live upload look stale.
///
/// # Errors
///
/// [`MultipartError::UploadNotMapped`], [`MultipartError::PartOutOfRange`],
/// [`MultipartError::BytesOverflow`] for a claim that would not fit the column, or
/// [`MultipartError::Catalog`].
pub fn multipart_touch(
    tx: &Transaction<'_>,
    upload_key: &str,
    part_number: PartNumber,
    added_bytes: u64,
    now_ms: u64,
) -> Result<MultipartRow, MultipartError> {
    let row = multipart_get(tx, upload_key)?.ok_or_else(|| MultipartError::UploadNotMapped {
        upload_key: shown(upload_key),
    })?;
    let ceiling = part_ceiling(&row);
    if part_number.get() > ceiling {
        return Err(MultipartError::PartOutOfRange {
            part_number: part_number.get(),
            ceiling,
        });
    }
    let claimed_after = row.bytes_reserved.checked_add(added_bytes).ok_or_else(|| {
        MultipartError::BytesOverflow {
            upload_key: shown(upload_key),
            current: row.bytes_reserved,
            added: added_bytes,
        }
    })?;
    let claimed_stored = stored_bytes(claimed_after, upload_key, row.bytes_reserved)?;
    let touched = row.touched_at_ms.max(now_ms);

    tx.execute(
        "UPDATE multipart SET bytes_reserved = ?2, touched_at_ms = ?3 WHERE upload_key = ?1",
        params![upload_key, claimed_stored, ms_to_i64(touched)?],
    )?;

    Ok(MultipartRow {
        bytes_reserved: claimed_after,
        touched_at_ms: touched,
        ..row
    })
}

/// Forget an upload: complete or abort, the map's side is the same.
///
/// The row is deleted, and with it the claim it held — so a complete and an abort
/// both give back exactly what is left, without the caller summing parts. The row
/// comes back so the caller can log what it released and know which member to
/// forward the complete/abort to.
///
/// Idempotent: an upload a sweep already ended answers `None`, which is the desired
/// end state either way and not an error.
///
/// # Errors
///
/// sqlite failures, or [`FederationError::CorruptRow`] for a row this build cannot
/// interpret.
pub fn multipart_end(
    tx: &Transaction<'_>,
    upload_key: &str,
) -> CatalogResult<Option<MultipartRow>> {
    let Some(row) = multipart_get(tx, upload_key)? else {
        return Ok(None);
    };
    tx.execute(
        "DELETE FROM multipart WHERE upload_key = ?1",
        params![upload_key],
    )?;
    Ok(Some(row))
}

// ---------------------------------------------------------------------------
// internals
// ---------------------------------------------------------------------------

/// Both layout numbers or neither, and neither of them zero.
fn check_layout(part_size: Option<u64>, object_size: Option<u64>) -> Result<(), MultipartError> {
    match (part_size, object_size) {
        (None, None) => Ok(()),
        (Some(part), Some(object)) => {
            if part == 0 {
                return Err(MultipartError::ZeroPartSize);
            }
            if object == 0 {
                return Err(MultipartError::ZeroObjectSize);
            }
            Ok(())
        }
        _ => Err(MultipartError::IncompleteLayout {
            part_size,
            object_size,
        }),
    }
}

/// A member the row can point at. The schema has the foreign key; naming it here
/// is what turns a refusal into a sentence a caller can print.
fn ensure_member(tx: &Transaction<'_>, member_id: &str) -> Result<(), MultipartError> {
    let found: Option<i64> = tx
        .query_row(
            "SELECT 1 FROM members WHERE id = ?1",
            params![member_id],
            |row| row.get(0),
        )
        .optional()?;
    match found {
        Some(_) => Ok(()),
        None => Err(MultipartError::UnknownMember {
            member: shown(member_id),
        }),
    }
}

/// A byte count or a size as the signed integer the columns store.
fn stored_bytes(value: u64, upload_key: &str, current: u64) -> Result<i64, MultipartError> {
    i64::try_from(value).map_err(|_| MultipartError::BytesOverflow {
        upload_key: shown(upload_key),
        current,
        added: value,
    })
}

/// A millisecond timestamp that does not fit sqlite's signed 64-bit integer is a
/// caller bug, not a schema problem.
fn ms_to_i64(ms: u64) -> CatalogResult<i64> {
    i64::try_from(ms).map_err(|_| FederationError::TimestampOutOfRange { value: ms })
}
