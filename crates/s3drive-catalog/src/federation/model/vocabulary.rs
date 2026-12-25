//! The vocabulary the pool catalog stores: the strings it refuses, the checksum
//! spelling, and the enums the schema's `TEXT` columns are written in.
//!
//! Member ids, provider names, health, lifecycle and failure domains stay
//! `String`s in the rows deliberately. Their vocabulary belongs to `s3drive-pool`:
//! a pool crate that learns a new health value must not need a catalog migration,
//! and the schema stores those columns as plain `TEXT` for exactly that reason.
//! What the catalog itself owns the spelling of — object state and origin,
//! location role and state, journal op and state — is an enum here, because every
//! write path and every reader in this crate has to agree on it.

use std::fmt;

use serde::{Deserialize, Serialize};

use super::super::error::{FederationError, Result};

// ---------------------------------------------------------------------------
// validation: the strings a pool may store
// ---------------------------------------------------------------------------

/// The longest object key the pool accepts.
///
/// S3 itself allows 1024 bytes; a longer key cannot be honoured by at least one
/// member of any pool, so the catalog refuses it at the door instead of failing a
/// write after the bytes have been sent.
pub const MAX_KEY_BYTES: usize = 1024;

/// The longest pool name the catalog accepts.
pub const MAX_POOL_NAME_CHARS: usize = 64;

/// Refuse an object key or a physical key this catalog cannot hold: empty, over
/// [`MAX_KEY_BYTES`], or carrying a control character.
///
/// Control characters are refused rather than escaped because a key ends up in
/// listings, log lines and journal detail; a `\r` in a key is a forged log line
/// waiting to happen.
///
/// # Errors
///
/// [`FederationError::InvalidKey`] naming `field` and the offending value.
pub fn validate_key(field: &'static str, value: &str) -> Result<()> {
    if value.is_empty() {
        return Err(invalid_key(field, value, "it is empty"));
    }
    if value.len() > MAX_KEY_BYTES {
        return Err(invalid_key(field, value, "it is longer than 1024 bytes"));
    }
    if value.chars().any(char::is_control) {
        return Err(invalid_key(field, value, "it carries a control character"));
    }
    Ok(())
}

/// Refuse a member id that is not `[a-z0-9._-]{1,32}`.
///
/// This is the pool crate's own spelling of a member id; checking it here means a
/// catalog written through this crate can never hold an id the pool would refuse
/// to read back, and a CLI never has to guess which half was wrong.
///
/// # Errors
///
/// [`FederationError::InvalidMemberId`] naming the offending value.
pub fn validate_member_id(value: &str) -> Result<()> {
    let mut chars = value.chars();
    let Some(first) = chars.next() else {
        return Err(FederationError::InvalidMemberId {
            value: shown(value),
            reason: "it is empty",
        });
    };
    let allowed =
        |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '.' | '_' | '-');
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return Err(FederationError::InvalidMemberId {
            value: shown(value),
            reason: "it must start with a lowercase letter or a digit",
        });
    }
    if value.len() > 32 {
        return Err(FederationError::InvalidMemberId {
            value: shown(value),
            reason: "it is longer than 32 characters",
        });
    }
    if !value.chars().all(allowed) {
        return Err(FederationError::InvalidMemberId {
            value: shown(value),
            reason: "it may only hold a-z, 0-9, '.', '_' and '-'",
        });
    }
    Ok(())
}

/// Escape and shorten a value so it is safe to put in an error, a log line or a
/// report. Control characters become their `\u{..}` form; long values are cut.
pub(crate) fn shown(value: &str) -> String {
    const LIMIT: usize = 60;
    let mut out = String::with_capacity(value.len() + 2);
    for (index, c) in value.chars().enumerate() {
        if index == LIMIT {
            out.push('…');
            break;
        }
        if c.is_control() {
            out.extend(c.escape_debug());
        } else {
            out.push(c);
        }
    }
    format!("{out:?}")
}

pub(crate) fn invalid_key(
    field: &'static str,
    value: &str,
    reason: &'static str,
) -> FederationError {
    FederationError::InvalidKey {
        field,
        value: shown(value),
        reason,
    }
}

// ---------------------------------------------------------------------------
// checksums: one TEXT column, "algorithm:value"
// ---------------------------------------------------------------------------

/// A content checksum, stored as `algorithm:value`.
///
/// The algorithm tag travels with the value because a pool mixes members that
/// report different ones (SHA-256 locally, CRC32C from one provider, a composite
/// checksum for a multipart object); a bare digest would be unverifiable.
///
/// The *value* is the algorithm's wire form — the base64 spelling an
/// `x-amz-checksum-<algorithm>` header carries (see `s3drive_core::Checksum`).
/// The row keeps it as a string because a catalog can outlive a build: a value
/// written by an older release has to be *readable* before it can be judged, and
/// [`Checksum::to_core`] is where the judgement happens.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Checksum {
    /// Algorithm tag, `[a-z0-9]{1,32}` (`sha256`, `crc32c`, ...).
    pub algorithm: String,
    /// The digest in the algorithm's wire form (base64), exactly as the member or
    /// the hasher spelled it.
    pub value: String,
}

/// Why a stored digest cannot be compared with one this build computes.
///
/// Two cases, and only one of them is a defect: a tag this build has no algorithm
/// for is *unverifiable* (the caller carries on without a check), while a value in
/// the wrong shape is a refusal. Neither is ever "re-encode it and see": a digest
/// compared in two spellings would pass or fail by accident.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DigestShape {
    /// The tag names an algorithm this build cannot compute.
    #[error("this build has no {0} checksum")]
    UnknownAlgorithm(String),
    /// The value is not the wire form its algorithm requires.
    #[error("{value:?} is not the wire form of {algorithm} (expected {expected})")]
    NotWire {
        /// The algorithm the row names.
        algorithm: s3drive_core::ChecksumAlgorithm,
        /// What the row holds.
        value: String,
        /// What that algorithm's value looks like.
        expected: String,
    },
}

impl Checksum {
    /// Read a stored `algorithm:value`, splitting on the first colon so a value
    /// that contains one still round-trips.
    ///
    /// # Errors
    ///
    /// [`FederationError::InvalidChecksum`] when the tag or the value is empty,
    /// the tag is not `[a-z0-9]`, or either half carries a control character.
    pub fn parse(text: &str) -> Result<Self> {
        let refused = |reason| FederationError::InvalidChecksum {
            value: shown(text),
            reason,
        };
        let (algorithm, value) = text
            .split_once(':')
            .ok_or_else(|| refused("it is not `algorithm:value`"))?;
        if algorithm.is_empty() {
            return Err(refused("the algorithm tag is empty"));
        }
        if algorithm.len() > 32
            || !algorithm
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        {
            return Err(refused("the algorithm tag is not a-z0-9 (at most 32)"));
        }
        if value.is_empty() {
            return Err(refused("the value is empty"));
        }
        if value.chars().any(|c| c.is_control() || c.is_whitespace()) {
            return Err(refused("the value carries a control character or a space"));
        }
        Ok(Self {
            algorithm: algorithm.to_owned(),
            value: value.to_owned(),
        })
    }

    /// Read an optional stored checksum (`NULL` stays `None`).
    ///
    /// # Errors
    ///
    /// as [`Checksum::parse`].
    pub fn parse_optional(text: Option<&str>) -> Result<Option<Self>> {
        text.map(Self::parse).transpose()
    }

    /// The row to store for a checksum this build computed: the tag in the catalog's
    /// lower-case spelling, the value exactly as the wire carries it.
    #[must_use]
    pub fn from_core(checksum: &s3drive_core::Checksum) -> Self {
        let algorithm = checksum.clone().algorithm();
        Self {
            algorithm: algorithm.to_string().to_ascii_lowercase(),
            value: checksum.value().to_owned(),
        }
    }

    /// The provider checksum this row names, or why it is not one this build can read.
    ///
    /// # Errors
    ///
    /// [`DigestShape::UnknownAlgorithm`] when the tag is one this build has no
    /// algorithm for, [`DigestShape::NotWire`] when the value is not that
    /// algorithm's base64 wire form (a hex digest stored by an older build, say).
    pub fn to_core(&self) -> std::result::Result<s3drive_core::Checksum, DigestShape> {
        let algorithm = s3drive_core::algorithm_of_tag(&self.algorithm).ok_or_else(|| {
            DigestShape::UnknownAlgorithm(self.algorithm.trim().to_ascii_uppercase())
        })?;
        s3drive_core::Checksum::new(algorithm, self.value.clone()).map_err(|_| {
            DigestShape::NotWire {
                algorithm,
                value: self.value.clone(),
                expected: algorithm.wire_form(),
            }
        })
    }
}

impl fmt::Display for Checksum {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.algorithm, self.value)
    }
}

// ---------------------------------------------------------------------------
// the vocabulary the catalog owns
// ---------------------------------------------------------------------------

/// Whether an object row is the live copy or a tombstone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ObjectState {
    /// The object exists and its locations hold bytes.
    Live,
    /// The object was deleted: the row stays so a key cannot silently come back to
    /// life as a different object, and so a sweep can still find the physical
    /// copies to verify away.
    Deleted,
}

impl ObjectState {
    /// The spelling stored in `objects.state`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::Deleted => "deleted",
        }
    }

    pub(crate) fn from_db(value: &str) -> Option<Self> {
        match value {
            "live" => Some(Self::Live),
            "deleted" => Some(Self::Deleted),
            _ => None,
        }
    }
}

/// Where an object row came from. A pool that cannot say which bytes it adopted on
/// an import cannot be told apart from a pool that lost track of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ObjectOrigin {
    /// Written through the pool.
    Created,
    /// Found by `pool import` in a member's keys and adopted.
    Imported,
    /// Attached from an existing bucket without moving the bytes.
    Attached,
}

impl ObjectOrigin {
    /// The spelling stored in `objects.origin`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::Imported => "imported",
            Self::Attached => "attached",
        }
    }

    pub(crate) fn from_db(value: &str) -> Option<Self> {
        match value {
            "created" => Some(Self::Created),
            "imported" => Some(Self::Imported),
            "attached" => Some(Self::Attached),
            _ => None,
        }
    }
}

/// Whether a location is the copy reads prefer or an extra one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LocationRole {
    /// The copy the write path created first.
    Primary,
    /// An additional copy made for a replication policy.
    Replica,
}

impl LocationRole {
    /// The spelling stored in `locations.role`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Primary => "primary",
            Self::Replica => "replica",
        }
    }

    pub(crate) fn from_db(value: &str) -> Option<Self> {
        match value {
            "primary" => Some(Self::Primary),
            "replica" => Some(Self::Replica),
            _ => None,
        }
    }
}

/// What the catalog currently believes about one copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LocationState {
    /// Verified against the member: the bytes are there.
    Present,
    /// The member (or a verify pass) said the bytes are gone. The only state a
    /// repair may act on.
    Missing,
    /// Written but never verified — the normal state right after a commit.
    Unverified,
    /// Verified earlier, and the member has moved on since (`member_etag`
    /// differs).
    Stale,
}

impl LocationState {
    /// The spelling stored in `locations.state`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Present => "present",
            Self::Missing => "missing",
            Self::Unverified => "unverified",
            Self::Stale => "stale",
        }
    }

    pub(crate) fn from_db(value: &str) -> Option<Self> {
        match value {
            "present" => Some(Self::Present),
            "missing" => Some(Self::Missing),
            "unverified" => Some(Self::Unverified),
            "stale" => Some(Self::Stale),
            _ => None,
        }
    }
}

/// What a journal row describes. One journal, six shapes of work: the intent is
/// always written before the bytes move, so recovery can ask a member a question
/// instead of trusting memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum JournalOp {
    /// Put a new object, or overwrite an existing one, onto one member.
    Place,
    /// Copy an object to another member and swap the catalog's reference.
    Move,
    /// Remove an object's copies from the pool.
    Delete,
    /// Add an extra copy of an object onto another member.
    Replicate,
    /// Adopt a key that already exists in a member's bucket.
    Import,
    /// Drain a member out of the pool.
    Detach,
}

impl JournalOp {
    /// The spelling stored in `journal.op`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Place => "place",
            Self::Move => "move",
            Self::Delete => "delete",
            Self::Replicate => "replicate",
            Self::Import => "import",
            Self::Detach => "detach",
        }
    }

    pub(crate) fn from_db(value: &str) -> Option<Self> {
        match value {
            "place" => Some(Self::Place),
            "move" => Some(Self::Move),
            "delete" => Some(Self::Delete),
            "replicate" => Some(Self::Replicate),
            "import" => Some(Self::Import),
            "detach" => Some(Self::Detach),
            _ => None,
        }
    }

    /// Does this op have to name a physical key on the destination member before
    /// any bytes are sent? `delete` and `detach` do not (there is nothing to
    /// place), the rest do.
    #[must_use]
    pub const fn needs_dst_physical(self) -> bool {
        matches!(self, Self::Place | Self::Move | Self::Replicate)
    }
}

/// Where a journal row is in its life. `committed` and `abandoned` are terminal; a
/// recovery pass reads everything else.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum JournalState {
    /// Written, bytes not sent yet (or in flight).
    Pending,
    /// The member accepted the bytes; the catalog rows are not updated yet.
    Applied,
    /// The catalog rows for this operation are in place.
    Committed,
    /// The attempt failed but the operation may be retried.
    Failed,
    /// Given up on: the destination copy, if any, is to be discarded.
    Abandoned,
}

impl JournalState {
    /// The spelling stored in `journal.state`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Applied => "applied",
            Self::Committed => "committed",
            Self::Failed => "failed",
            Self::Abandoned => "abandoned",
        }
    }

    /// Is this row finished, one way or the other?
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Committed | Self::Abandoned)
    }

    pub(crate) fn from_db(value: &str) -> Option<Self> {
        match value {
            "pending" => Some(Self::Pending),
            "applied" => Some(Self::Applied),
            "committed" => Some(Self::Committed),
            "failed" => Some(Self::Failed),
            "abandoned" => Some(Self::Abandoned),
            _ => None,
        }
    }
}
