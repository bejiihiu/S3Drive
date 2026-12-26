//! Row types of the v2 tables the migration reads: `pool_state`, `members`,
//! `objects`, `locations`, each with its `from_row` beside the fields it must
//! not drift from. The value checks are the same the old catalog enforced on
//! the way in; a row that fails one is a [`LegacyError::CorruptRow`](super::LegacyError::CorruptRow),
//! never a guessed default.

use rusqlite::Row;

use crate::pool::model::{MAX_POOL_NAME_CHARS, validate_member_id, validate_text_key};

use super::{LEGACY_FORMAT_VERSION, LegacyError, cell, corrupt, opt_u64_of, u8_of, u32_of, u64_of};

/// The single row of `pool_state`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegacyState {
    /// Pool name the old catalog was created for.
    pub name: String,
    /// Old catalog epoch; the v3 catalog gets a fresh one.
    pub epoch: String,
    /// Snapshot watermark of the old journal.
    pub seq: u64,
    /// Old format stamp.
    pub format_version: u32,
    /// Old membership epoch.
    pub membership_epoch: u64,
    /// When the catalog was created, ms since the epoch.
    pub created_at_ms: u64,
    /// When `pool_state` last changed, ms since the epoch.
    pub updated_at_ms: u64,
}

impl LegacyState {
    pub(super) fn from_row(row: &Row<'_>) -> Result<Self, LegacyError> {
        const TABLE: &str = "pool_state";
        let name: String = cell(row, "name", TABLE, "1")?;
        validate_text_key("pool name", &name)
            .map_err(|error| corrupt(TABLE, "1", error.to_string()))?;
        if name.chars().count() > MAX_POOL_NAME_CHARS {
            return Err(corrupt(
                TABLE,
                "1",
                "the pool name is longer than 64 characters",
            ));
        }
        let epoch: String = cell(row, "epoch", TABLE, "1")?;
        if epoch.is_empty() || epoch.chars().any(char::is_control) {
            return Err(corrupt(
                TABLE,
                "1",
                "the epoch is empty or carries a control character",
            ));
        }
        let format_version = u32_of(
            cell(row, "format_version", TABLE, "1")?,
            TABLE,
            "1",
            "format_version",
        )?;
        if format_version != LEGACY_FORMAT_VERSION {
            return Err(corrupt(
                TABLE,
                "1",
                format!(
                    "format_version {format_version} is not the v2 format {LEGACY_FORMAT_VERSION}"
                ),
            ));
        }
        Ok(Self {
            seq: u64_of(cell(row, "seq", TABLE, "1")?, TABLE, "1", "seq")?,
            membership_epoch: u64_of(
                cell(row, "membership_epoch", TABLE, "1")?,
                TABLE,
                "1",
                "membership_epoch",
            )?,
            created_at_ms: u64_of(
                cell(row, "created_at_ms", TABLE, "1")?,
                TABLE,
                "1",
                "created_at_ms",
            )?,
            updated_at_ms: u64_of(
                cell(row, "updated_at_ms", TABLE, "1")?,
                TABLE,
                "1",
                "updated_at_ms",
            )?,
            name,
            epoch,
            format_version,
        })
    }
}

/// How a v2 member stored object keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LegacyMemberMode {
    /// Managed keys under the service prefix.
    Managed,
    /// Foreign keys imported by hand.
    Import,
    /// Whole-object passthrough; refused by v3 and by the migration.
    Attach,
}

impl LegacyMemberMode {
    /// The spelling stored in `members.mode`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Managed => "managed",
            Self::Import => "import",
            Self::Attach => "attach",
        }
    }

    fn from_db(value: &str) -> Option<Self> {
        match value {
            "managed" => Some(Self::Managed),
            "import" => Some(Self::Import),
            "attach" => Some(Self::Attach),
            _ => None,
        }
    }
}

/// One row of `members`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegacyMember {
    /// Member id.
    pub id: String,
    /// Provider kind.
    pub provider: String,
    /// Endpoint.
    pub endpoint: String,
    /// Region.
    pub region: String,
    /// Bucket.
    pub bucket: String,
    /// Key prefix inside the bucket.
    pub prefix: String,
    /// managed / import / attach.
    pub mode: LegacyMemberMode,
    /// Placement weight.
    pub weight: u32,
    /// Configured capacity ceiling.
    pub capacity_limit: Option<u64>,
    /// Failure domain.
    pub failure_domain: String,
    /// Last observed health.
    pub health: String,
    /// Lifecycle at the last write.
    pub lifecycle: String,
    /// When health was last measured.
    pub health_at_ms: Option<u64>,
    /// When the member joined.
    pub added_at_ms: u64,
    /// When the member was detached.
    pub detached_at_ms: Option<u64>,
}

impl LegacyMember {
    pub(super) fn from_row(row: &Row<'_>) -> Result<Self, LegacyError> {
        const TABLE: &str = "members";
        let id: String = cell(row, "id", TABLE, "?")?;
        validate_member_id(&id).map_err(|error| corrupt(TABLE, &id, error.to_string()))?;
        let prefix: String = cell(row, "prefix", TABLE, &id)?;
        if prefix.starts_with('/') {
            return Err(corrupt(TABLE, &id, "prefix must not start with '/'"));
        }
        if !prefix.is_empty() {
            validate_text_key("member prefix", &prefix)
                .map_err(|error| corrupt(TABLE, &id, error.to_string()))?;
        }
        let mode_text: String = cell(row, "mode", TABLE, &id)?;
        let mode = LegacyMemberMode::from_db(&mode_text)
            .ok_or_else(|| corrupt(TABLE, &id, format!("unknown mode {mode_text:?}")))?;
        Ok(Self {
            provider: cell(row, "provider", TABLE, &id)?,
            endpoint: cell(row, "endpoint", TABLE, &id)?,
            region: cell(row, "region", TABLE, &id)?,
            bucket: cell(row, "bucket", TABLE, &id)?,
            prefix,
            mode,
            weight: u32_of(cell(row, "weight", TABLE, &id)?, TABLE, &id, "weight")?,
            capacity_limit: opt_u64_of(
                cell(row, "capacity_limit", TABLE, &id)?,
                TABLE,
                &id,
                "capacity_limit",
            )?,
            failure_domain: cell(row, "failure_domain", TABLE, &id)?,
            health: cell(row, "health", TABLE, &id)?,
            lifecycle: cell(row, "lifecycle", TABLE, &id)?,
            health_at_ms: opt_u64_of(
                cell(row, "health_at_ms", TABLE, &id)?,
                TABLE,
                &id,
                "health_at_ms",
            )?,
            added_at_ms: u64_of(
                cell(row, "added_at_ms", TABLE, &id)?,
                TABLE,
                &id,
                "added_at_ms",
            )?,
            detached_at_ms: opt_u64_of(
                cell(row, "detached_at_ms", TABLE, &id)?,
                TABLE,
                &id,
                "detached_at_ms",
            )?,
            id,
        })
    }
}

/// Whether a v2 object row is live or a tombstone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LegacyObjectState {
    /// The object exists.
    Live,
    /// The object was deleted; the row is a tombstone.
    Deleted,
}

/// Where a v2 object row came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LegacyOrigin {
    /// Created through the mount.
    Created,
    /// Imported from an existing member key.
    Imported,
    /// Attached in place.
    Attached,
}

/// One row of `objects`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegacyObject {
    /// Logical key the fs layer used.
    pub key: String,
    /// Logical size in bytes.
    pub size: u64,
    /// Pool revision.
    pub version: u64,
    /// Content checksum as stored (`algorithm:value`), when known.
    pub checksum: Option<String>,
    /// Content type as recorded.
    pub content_type: Option<String>,
    /// Creation time, ms since the epoch.
    pub created_at_ms: u64,
    /// Last write time, ms since the epoch.
    pub modified_at_ms: u64,
    /// Live or tombstone.
    pub state: LegacyObjectState,
    /// When the tombstone was written.
    pub deleted_at_ms: Option<u64>,
    /// Copies the policy asked for at the last write.
    pub copies_expected: u8,
    /// Where the row came from.
    pub origin: LegacyOrigin,
}

impl LegacyObject {
    /// Is this row a tombstone?
    #[must_use]
    pub const fn is_deleted(&self) -> bool {
        matches!(self.state, LegacyObjectState::Deleted)
    }

    pub(super) fn from_row(row: &Row<'_>) -> Result<Self, LegacyError> {
        const TABLE: &str = "objects";
        let key: String = cell(row, "key", TABLE, "?")?;
        validate_text_key("object key", &key)
            .map_err(|error| corrupt(TABLE, &key, error.to_string()))?;
        let state_text: String = cell(row, "state", TABLE, &key)?;
        let state = match state_text.as_str() {
            "live" => LegacyObjectState::Live,
            "deleted" => LegacyObjectState::Deleted,
            other => return Err(corrupt(TABLE, &key, format!("unknown state {other:?}"))),
        };
        let origin_text: String = cell(row, "origin", TABLE, &key)?;
        let origin = match origin_text.as_str() {
            "created" => LegacyOrigin::Created,
            "imported" => LegacyOrigin::Imported,
            "attached" => LegacyOrigin::Attached,
            other => return Err(corrupt(TABLE, &key, format!("unknown origin {other:?}"))),
        };
        let checksum: Option<String> = cell(row, "checksum", TABLE, &key)?;
        if let Some(checksum) = &checksum
            && checksum.chars().any(char::is_control)
        {
            return Err(corrupt(TABLE, &key, "checksum carries a control character"));
        }
        Ok(Self {
            size: u64_of(cell(row, "size", TABLE, &key)?, TABLE, &key, "size")?,
            version: u64_of(cell(row, "version", TABLE, &key)?, TABLE, &key, "version")?,
            checksum,
            content_type: cell(row, "content_type", TABLE, &key)?,
            created_at_ms: u64_of(
                cell(row, "created_at_ms", TABLE, &key)?,
                TABLE,
                &key,
                "created_at_ms",
            )?,
            modified_at_ms: u64_of(
                cell(row, "modified_at_ms", TABLE, &key)?,
                TABLE,
                &key,
                "modified_at_ms",
            )?,
            state,
            deleted_at_ms: opt_u64_of(
                cell(row, "deleted_at_ms", TABLE, &key)?,
                TABLE,
                &key,
                "deleted_at_ms",
            )?,
            copies_expected: u8_of(
                cell(row, "copies_expected", TABLE, &key)?,
                TABLE,
                &key,
                "copies_expected",
            )?,
            origin,
            key,
        })
    }
}

/// Which copy a v2 location row was.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LegacyLocationRole {
    /// First copy.
    Primary,
    /// Extra copy.
    Replica,
}

/// What v2 believed about one copy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LegacyLocationState {
    /// Verified against the member.
    Present,
    /// The member said the bytes are gone.
    Missing,
    /// Written and recorded, never verified.
    Unverified,
    /// Verified once, moved since.
    Stale,
}

impl LegacyLocationState {
    /// Prefer a copy the old build had verified over one it only wrote; the
    /// states that promise nothing sort last.
    #[must_use]
    pub const fn read_rank(self) -> u8 {
        match self {
            Self::Present => 0,
            Self::Unverified => 1,
            Self::Missing | Self::Stale => 2,
        }
    }
}

/// One row of `locations`: a copy of a v2 object at one member.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegacyLocation {
    /// Object the copy belongs to.
    pub object_key: String,
    /// Member holding the bytes.
    pub member_id: String,
    /// Key the member stores (never re-derived).
    pub physical_key: String,
    /// Digest of the old key derivation, when the row carried one.
    pub key_digest: Option<String>,
    /// Old endpoint fingerprint.
    pub endpoint_fingerprint: Option<String>,
    /// The member's own etag at last verification: the etag every delete of
    /// this old copy is conditional on.
    pub member_etag: Option<String>,
    /// Size the member reported, when it did.
    pub member_size: Option<u64>,
    /// Primary or replica.
    pub role: LegacyLocationRole,
    /// What v2 believed about the copy.
    pub state: LegacyLocationState,
    /// When the copy was last verified.
    pub verified_at_ms: Option<u64>,
    /// When the copy was written.
    pub written_at_ms: u64,
}

impl LegacyLocation {
    pub(super) fn from_row(row: &Row<'_>) -> Result<Self, LegacyError> {
        const TABLE: &str = "locations";
        let key: String = cell(row, "object_key", TABLE, "?")?;
        validate_text_key("object key", &key)
            .map_err(|error| corrupt(TABLE, &key, error.to_string()))?;
        let member_id: String = cell(row, "member_id", TABLE, &key)?;
        let id = format!("{key}@{member_id}");
        validate_member_id(&member_id).map_err(|error| corrupt(TABLE, &id, error.to_string()))?;
        let physical_key: String = cell(row, "physical_key", TABLE, &id)?;
        validate_text_key("physical key", &physical_key)
            .map_err(|error| corrupt(TABLE, &id, error.to_string()))?;
        let role_text: String = cell(row, "role", TABLE, &id)?;
        let role = match role_text.as_str() {
            "primary" => LegacyLocationRole::Primary,
            "replica" => LegacyLocationRole::Replica,
            other => return Err(corrupt(TABLE, &id, format!("unknown role {other:?}"))),
        };
        let state_text: String = cell(row, "state", TABLE, &id)?;
        let state = match state_text.as_str() {
            "present" => LegacyLocationState::Present,
            "missing" => LegacyLocationState::Missing,
            "unverified" => LegacyLocationState::Unverified,
            "stale" => LegacyLocationState::Stale,
            other => return Err(corrupt(TABLE, &id, format!("unknown state {other:?}"))),
        };
        let opt_key = |column: &'static str| -> Result<Option<String>, LegacyError> {
            let value: Option<String> = cell(row, column, TABLE, &id)?;
            if let Some(value) = &value {
                validate_text_key(column, value)
                    .map_err(|error| corrupt(TABLE, &id, error.to_string()))?;
            }
            Ok(value)
        };
        Ok(Self {
            key_digest: opt_key("key_digest")?,
            endpoint_fingerprint: opt_key("endpoint_fingerprint")?,
            member_etag: opt_key("member_etag")?,
            member_size: opt_u64_of(
                cell(row, "member_size", TABLE, &id)?,
                TABLE,
                &id,
                "member_size",
            )?,
            role,
            state,
            verified_at_ms: opt_u64_of(
                cell(row, "verified_at_ms", TABLE, &id)?,
                TABLE,
                &id,
                "verified_at_ms",
            )?,
            written_at_ms: u64_of(
                cell(row, "written_at_ms", TABLE, &id)?,
                TABLE,
                &id,
                "written_at_ms",
            )?,
            object_key: key,
            member_id,
            physical_key,
        })
    }
}
