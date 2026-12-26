//! Errors for the metadata store.
//!
//! namespace-shape problems reuse the namespace crate's typed
//! [`IndexError`]s verbatim (wrapped here), so a parity test can compare
//! variants across the in-memory and sqlite implementations. sqlite
//! failures keep the original [`rusqlite::Error`] attached as the source.

use std::path::PathBuf;

use s3drive_namespace::IndexError;
use uuid::Uuid;

use crate::journal::JournalState;

/// Convenience alias for fallible metadata operations.
pub type Result<T> = std::result::Result<T, MetadataError>;

/// Everything that can go wrong talking to the metadata store.
#[derive(Debug, thiserror::Error)]
pub enum MetadataError {
    /// A namespace rule violation, identical to the in-memory index's.
    #[error(transparent)]
    Index(#[from] IndexError),
    /// The underlying sqlite database complained. source preserved.
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    /// No journal operation with this id.
    #[error("journal operation {id} not found")]
    JournalNotFound {
        /// The missing journal operation id.
        id: Uuid,
    },
    /// The requested journal transition is not the next step in
    /// pending -> staged -> uploading -> committed -> cleaned.
    #[error(
        "journal operation {id} is {from}; cannot move to {to} (must follow pending->staged->uploading->committed->cleaned)"
    )]
    InvalidTransition {
        /// The operation id.
        id: Uuid,
        /// Its current state.
        from: JournalState,
        /// The requested (illegal) target state.
        to: JournalState,
    },
    /// No staging file registered under this path.
    #[error("staging file {path:?} not found")]
    StagingNotFound {
        /// The missing staging path.
        path: PathBuf,
    },
    /// The on-disk schema is newer than this binary understands; refusing
    /// to touch it instead of guessing.
    #[error("database schema version {found} is newer than supported version {supported}")]
    SchemaTooNew {
        /// user_version found in the database file.
        found: i64,
        /// Highest user_version this build knows.
        supported: i64,
    },
    /// The on-disk schema is older than this build needs. A read-only reader
    /// cannot migrate it, and walking a shape it does not know is how a reader
    /// trips over a missing column later instead of saying what is wrong.
    #[error(
        "database schema version {found} is older than required version {supported}; open it writable once to migrate"
    )]
    SchemaTooOld {
        /// user_version found in the database file.
        found: i64,
        /// Lowest user_version this build can read.
        supported: i64,
    },
    /// `adopt_file` binds an explicit object key to an entry. Native mode has
    /// no such thing: its key is the path and is derived, never stored.
    #[error(
        "an explicit object key can only be adopted in managed mode; native keys follow the path"
    )]
    AdoptRequiresManaged,
    /// The database was created for a different namespace mode (native vs
    /// managed, different prefix, ...) than the one requested at open.
    #[error("database was created with namespace mode {stored:?}, not {requested:?}")]
    ModeMismatch {
        /// Mode JSON stored in the meta table.
        stored: String,
        /// Mode JSON the caller asked for.
        requested: String,
    },
    /// `SCHEMA_VERSION` claims a step the migration table does not hold. The
    /// two are asserted equal at compile time, so this is a last-resort answer
    /// for a table built somewhere else, not a shape a shipped build reaches.
    #[error(
        "no migration step for schema version {version}: the table holds {steps} step(s) but the build claims {supported}"
    )]
    MissingMigration {
        /// Version the runner asked for.
        version: i64,
        /// Number of steps actually in the table.
        steps: usize,
        /// Highest version this build claims to support.
        supported: i64,
    },
    /// The journal operation is for a different kind of work than the
    /// caller assumes (e.g. `commit_file` handed a delete operation).
    #[error("journal operation {id} has op type {op_type:?}; this operation requires {expected}")]
    WrongOpType {
        /// The operation id.
        id: Uuid,
        /// Its actual op type, debug-rendered (`put`/`delete`).
        op_type: String,
        /// What the caller needed.
        expected: &'static str,
    },
    /// A staging path that is not valid UTF-8 cannot be a primary key here.
    #[error("staging path {path:?} is not valid UTF-8")]
    InvalidStagingPath {
        /// The offending path.
        path: PathBuf,
    },
    /// JSON (de)serialization of stored mode / dirty-range data failed.
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    /// A timestamp does not fit sqlite's signed 64-bit nanosecond range.
    #[error("timestamp {value:?} is outside the storable range (1677..2262 CE)")]
    TimestampOutOfRange {
        /// The offending timestamp.
        value: std::time::SystemTime,
    },
    /// A row holds a value this build cannot interpret — hand-edited db,
    /// partial write from some other tool, whatever. loud, not silent.
    #[error("corrupt row in {table} (id {id:?}): {reason}")]
    CorruptRow {
        /// Table the bad row came from.
        table: &'static str,
        /// Row primary key, as stored.
        id: String,
        /// What was wrong with it.
        reason: String,
    },
}
