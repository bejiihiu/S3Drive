//! Typed failures of the pool catalog.
//!
//! Two families, kept apart on purpose: a *schema* refusal (the file on disk is
//! not one this build may touch) and a *value* refusal (the caller handed the
//! catalog a key or a member id the pool's vocabulary cannot hold). Both name
//! what was wrong, because the caller is a CLI that has to say it out loud, and
//! because a control character smuggled into a key must not reach a log line
//! unescaped.
//!
//! This is the catalog's own error, not [`crate::CatalogError`]: the discovery
//! and mirror side keeps its type, so nothing that already compiled changes
//! meaning.

/// Convenience alias for the fallible pool-catalog operations.
pub type Result<T> = std::result::Result<T, FederationError>;

/// Everything that can go wrong opening or reading a pool catalog.
#[derive(Debug, thiserror::Error)]
pub enum FederationError {
    /// The underlying sqlite database complained; source preserved.
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    /// The file was written by a newer build: refuse instead of guessing at
    /// columns this binary does not know.
    #[error(
        "pool catalog schema version {found} is newer than supported version {supported}; \
         upgrade S3Drive to use this catalog"
    )]
    SchemaTooNew {
        /// `PRAGMA user_version` found in the file.
        found: i64,
        /// Highest version this build understands.
        supported: u32,
    },
    /// A file that already existed claims no schema (a zero-byte file, or some
    /// other sqlite database entirely). Adopting it would mean writing our
    /// tables into somebody else's file, so the open refuses instead.
    #[error(
        "pool catalog schema version {found} is older than required version {supported}: \
         this file exists but holds no pool catalog (refusing to adopt it)"
    )]
    SchemaTooOld {
        /// `PRAGMA user_version` found in the file.
        found: i64,
        /// Lowest version this build can read.
        supported: u32,
    },
    /// `SCHEMA_VERSION` claims a step the migration table does not hold. The two
    /// are asserted equal at compile time, so this answers a table built
    /// somewhere else, not a shape a shipped build reaches.
    #[error(
        "no migration step for schema version {version}: the table holds {steps} step(s) \
         but the build claims {supported}"
    )]
    MissingMigration {
        /// Version the runner asked for.
        version: i64,
        /// Number of steps actually in the table.
        steps: usize,
        /// Highest version this build claims to support.
        supported: u32,
    },
    /// The catalog stores a `format_version` this build does not understand.
    /// Separate from the schema number because a snapshot cannot be migrated in
    /// place.
    #[error("pool catalog format version {found} is newer than supported version {supported}")]
    FormatTooNew {
        /// `pool_state.format_version` found in the file.
        found: u32,
        /// Highest format this build understands.
        supported: u32,
    },
    /// The catalog belongs to a different pool than the caller asked for. Two
    /// pools sharing one file would be one ledger, which is not a merge anyone
    /// asked for.
    #[error("this pool catalog belongs to pool {stored:?}, not {requested:?}")]
    PoolNameMismatch {
        /// Pool name stored in `pool_state`.
        stored: String,
        /// Pool name the caller requested.
        requested: String,
    },
    /// A caller-supplied string the pool cannot hold: empty, too long, or
    /// carrying a control character that would corrupt a log line or a listing.
    #[error("{field} {value} is not usable: {reason}")]
    InvalidKey {
        /// Which argument it was (`object key`, `physical key`, `pool name`).
        field: &'static str,
        /// The offending value, escaped and shortened for a log line.
        value: String,
        /// What was wrong with it.
        reason: &'static str,
    },
    /// The catalog was asked about a member it does not hold. A well-formed id
    /// that was never registered is a caller bug, not a lookup that may answer
    /// "nothing": a health write for a member nobody knows would otherwise be a
    /// silent no-op.
    #[error("member {member} is not in this pool catalog")]
    UnknownMember {
        /// The member the caller named.
        member: String,
    },
    /// A member id that is not `[a-z0-9._-]{1,32}` — the pool's own spelling,
    /// checked here so a catalog written through this crate can never hold an
    /// id the pool crate would refuse to read back.
    #[error("member id {value} is not usable: {reason}")]
    InvalidMemberId {
        /// The offending value, escaped and shortened for a log line.
        value: String,
        /// What was wrong with it.
        reason: &'static str,
    },
    /// A checksum that is not `algorithm:value` with a plain algorithm tag.
    #[error("checksum {value} is not usable: {reason}")]
    InvalidChecksum {
        /// The offending value, escaped and shortened for a log line.
        value: String,
        /// What was wrong with it.
        reason: &'static str,
    },
    /// A row holds a value this build cannot interpret — hand-edited file, a
    /// partial write by another tool, whatever. Loud, never silent.
    #[error("corrupt row in {table} (id {id:?}): {reason}")]
    CorruptRow {
        /// Table the bad row came from.
        table: &'static str,
        /// Row id or key, as stored.
        id: String,
        /// What was wrong with it.
        reason: String,
    },
    /// A millisecond timestamp that does not fit sqlite's signed 64-bit integer.
    #[error("timestamp {value} ms is outside the storable range")]
    TimestampOutOfRange {
        /// The offending timestamp.
        value: u64,
    },
    /// A counter that does not fit the signed 64-bit column it is stored in. Clamping
    /// would turn a wrapped count into a plausible number nobody can explain.
    #[error("counter {column} value {value} does not fit the column it is stored in")]
    CounterOutOfRange {
        /// The column the value was going to.
        column: &'static str,
        /// The offending value.
        value: u64,
    },
    /// The pool dropped a member that still holds copies, so it cannot be detached
    /// yet: its `locations` rows point at it and the operator has to drain it first.
    /// Nothing was written — the whole sync is refused, not half-applied.
    #[error("member {member} still holds {locations} location(s): drain it before detaching")]
    MemberStillHoldsData {
        /// The member the pool no longer declares.
        member: String,
        /// How many `locations` rows still point at it.
        locations: u64,
    },
    /// A reload tried to drop a member that still has work in flight: an open
    /// journal row, a reservation or an unfinished multipart upload points at it
    /// even though it holds no copies. Nothing was written — the sync and the
    /// epoch bump are one transaction.
    #[error(
        "member {member} still has {what} in flight: let it finish or drain it before detaching"
    )]
    MemberStillBusy {
        /// The member the pool no longer declares.
        member: String,
        /// What still depends on it, in a short clause.
        what: String,
    },
    /// A member asks for a place another member already holds in the catalog: the
    /// schema's `UNIQUE (endpoint, bucket, prefix)` one row up, refused by name before
    /// sqlite has to.
    ///
    /// The place is one pre-spelled string rather than three fields: this error travels
    /// inside [`super::objects::ObjectError`] and [`StoreError`](crate), and an `Err`
    /// variant big enough to be boxed would be a tax on every call for a message.
    #[error("member {member} cannot take place {place}, member {holder} already holds it")]
    MemberLocationTaken {
        /// The member the pool declares now.
        member: String,
        /// The member the catalog already has at that place.
        holder: String,
        /// The place, escaped: endpoint, bucket and prefix in one clause.
        place: String,
    },
}

impl FederationError {
    /// Does this failure mean "come back later" (a lock, not a verdict)?
    ///
    /// A schema or value refusal is final; a busy database is not, which is what
    /// `busy_timeout` exists to absorb and what a retry loop above this crate
    /// should key off.
    #[must_use]
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Sqlite(rusqlite::Error::SqliteFailure(failure, _)) => matches!(
                failure.code,
                rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
            ),
            _ => false,
        }
    }
}
