//! Persistent local metadata for S3Drive: a sqlite (WAL) mirror of the
//! namespace index plus the transaction journal that makes uploads
//! crash-recoverable.
//!
//! ## what lives here (and what does not)
//!
//! five tables, metadata only — file contents never become blobs here:
//!
//! - `entries` — one row per namespace entry, mirroring the namespace
//!   crate's `EntryRecord` field for field (id, parent, name + case-fold
//!   key, kind, size, times, etag/version-id, object key, state including
//!   delete-pending). the unique index on `(parent_id, name_fold)` is the
//!   hardware backstop for the collision rules the store enforces in code.
//! - `journal_operations` — one row per upload/delete operation with the
//!   lifecycle `pending -> staged -> uploading -> committed -> cleaned`.
//!   after a crash, everything not `cleaned` is unfinished business:
//!   `recover_journal` finds it and bumps the retry count. the transition
//!   into `committed` for a put happens in the same sqlite transaction as
//!   the entry's size/revision update (`commit_file`), so the journal and
//!   the index cannot disagree about what is remote.
//! - `journal_parts` — the parts a multipart upload has landed, one row per
//!   `(op_id, part_number)`. recording a part is one upsert, reading them is
//!   one `SELECT`, and the rows go with their operation (foreign key). a
//!   part list is a hint a resume re-checks against the provider.
//! - `staging_files` — local staging paths with size, dirty ranges, and a
//!   pinned flag. eviction must never take a dirty or pinned file; the
//!   registry is how the cache layer asks before it deletes bytes.
//! - `meta` — the namespace mode this database was created for (a mismatch
//!   is refused at open) and the schema version's side data.
//!
//! ## threading / resource shape
//!
//! no background threads, no connection pool, no timers — an idle process
//! spends exactly zero cpu on this crate. one [`MetadataDb`] owns one
//! sqlite connection (`Send`, deliberately not `Sync`): hand the whole
//! store to a single dedicated db thread and pass messages to it, the way
//! the workspace budget prescribes for blocking sqlite work. extra
//! readers open their own connections with
//! [`MetadataDb::open_read_only`]; in WAL mode they read a consistent
//! snapshot while the writer works, kept apart by `busy_timeout` instead
//! of erroring out.
//!
//! ## durability: WAL + synchronous FULL
//!
//! journal mode is WAL (readers don't block the single writer, commits
//! append to a sequential log), `foreign_keys` is on, the page cache is
//! capped at 2 MiB, and `busy_timeout` defaults to 5 s.
//!
//! `synchronous` defaults to **FULL**, not NORMAL, and that choice is
//! load-bearing: this database is the crash-recovery source of truth. in
//! WAL mode NORMAL still survives an application crash, but an OS crash
//! or power loss can drop the most recent commits — exactly the journal
//! rows you would open the database after a crash to find. FULL fsyncs
//! every commit, so a journal row that a caller was told about exists
//! after the machine dies. the cost is one fsync per metadata commit,
//! and metadata commits are tiny and rare compared to the data path
//! (which never touches this database), so the trade is lopsided in
//! FULL's favour. callers who only need process-crash durability can
//! opt into NORMAL via [`OpenOptions`].
//!
//! migrations are a small hand-rolled runner gated by
//! `PRAGMA user_version` (one transaction per step, idempotent on
//! reopen, refuses databases newer than the binary). a migration crate
//! would be a worse fit here — the off-the-shelf one pins an older
//! rusqlite and the two cannot coexist in one build.
//!
//! ## errors
//!
//! namespace rule violations surface as the namespace crate's own
//! [`s3drive_namespace::IndexError`] variants (wrapped in
//! [`MetadataError::Index`]), identical to the in-memory index's, so
//! behaviour is portable between the two implementations. sqlite
//! failures propagate as [`MetadataError::Sqlite`] with the original
//! `rusqlite::Error` preserved as the source.

#![warn(missing_docs)]

pub mod db;
pub mod error;
pub mod journal;
pub mod namespace_store;
pub mod staging;

pub use db::{MetadataDb, OpenOptions, SCHEMA_VERSION, Synchronous};
pub use error::{MetadataError, Result};
pub use journal::{
    JournalOpType, JournalOperation, JournalState, JournalStore, MultipartProgress, PartRecord,
};
pub use namespace_store::NamespaceStore;
pub use staging::{StagingFile, StagingStore};
