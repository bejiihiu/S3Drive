//! Snapshots: writing the catalog out in a streamed, bounded-memory document, and
//! restoring an empty catalog from one.
//!
//! A snapshot carries the epoch, the watermark (`seq`), the format version, the
//! members, the live objects with their locations (tombstones pruned) and the tail
//! of the journal. Restoring refuses a document from another epoch, and refuses a
//! snapshot whose `seq` is contradicted by control-area records that came after it
//! — a restore that guesses is worse than one that says what disagrees.
//!
//! ## the writer streams, the reader does not
//!
//! [`snapshot_write`] walks the catalog in key batches and serialises one object at
//! a time, so a catalog of fifty thousand objects is written by a process that
//! never holds more than a batch of rows. The document goes straight into the
//! caller's sink: a file, a hash, a socket.
//!
//! [`snapshot_restore`] makes the opposite trade on purpose: it parses the whole
//! document before a single row is written, because "nothing is written unless the
//! whole document validates", and a snapshot is exactly the size of the catalog it
//! rebuilds. It is the same shape the namespace restore has (`crate::restore`).
//!
//! ## the watermark is copied, not computed
//!
//! `seq` is `pool_state.seq`, the number the committing paths bump. This file
//! copies it and does not derive a second opinion from the journal: a snapshot that
//! guessed at its own watermark would be the silent merge a restore exists to
//! refuse.
//!
//! ## what a snapshot does not carry
//!
//! Reservations, in-flight multipart uploads and the placement counters describe
//! work in progress on a machine that died, so they are not in the document. A
//! restored catalog holds every object, every copy, and a `capacity.indexed_used`
//! recomputed from those copies — the ledger is derived, never authored, here as
//! everywhere else.
//!
//! ## the format is the wire, and it is one shape
//!
//! The document's JSON is spelled by the wire structs in `wire`, which is also what
//! [`SnapshotDoc`] serialises through, so the streamed writer and the derived writer
//! cannot drift: a snapshot written by either parses into the same document. A
//! checksum travels as `{"algorithm":..,"value":..}` — the two halves the column
//! stores as `algorithm:value` — and a spelling the catalog itself would refuse is
//! refused on restore.

mod restore;
mod wire;

use std::io::{Read, Write};

use rusqlite::{Connection, params};

use self::wire::{MemberWire, SnapshotObjectWire, encode, write_field};
use super::control::ControlRecord;
use super::error::FederationError;
use super::model::{JournalRow, LocationRow, MemberRow, ObjectRow, PoolStateRow};
use super::objects::locations_of;
use super::schema::FORMAT_VERSION;

/// The journal record shape the control area signs and stores; the snapshot and the
/// control record carry the same rows, so they spell them the same way.
pub(crate) use self::wire::JournalWire;

pub use restore::{snapshot_check, snapshot_restore};

/// How many journal rows the tail of a snapshot holds.
///
/// The tail is context, not the journal: a restore rebuilds the catalog from the
/// object and location rows, and the open intents a recovery pass needs are the
/// ones written in the last few seconds of the dead machine's life. Two hundred and
/// fifty-six rows is the chosen order of magnitude — large enough that those last
/// intents are in it, small enough that the document does not carry a second copy of
/// the whole journal. The "few seconds" part is a guess about how fast a pool
/// journals, not a measurement.
pub const JOURNAL_TAIL: usize = 256;

/// How many rows [`snapshot_write`] reads from sqlite at a time.
///
/// This is the bound on the writer's memory: one batch of objects, plus the copies
/// of the object being serialised. Keyset pagination (`key > last`) rather than
/// `OFFSET`, so page twenty thousand costs what page one cost.
pub const WRITE_BATCH: usize = 256;

/// Everything [`snapshot_write`] and [`snapshot_restore`] can refuse.
#[derive(Debug, thiserror::Error)]
pub enum SnapshotError {
    /// The catalog itself refused: sqlite trouble, a key or member id this pool
    /// cannot spell, a stored row this build cannot read.
    #[error(transparent)]
    Catalog(#[from] FederationError),
    /// Writing the document failed: the sink is full, the disk is gone, the caller
    /// hung up.
    #[error("the snapshot could not be written: {0}")]
    Io(#[from] std::io::Error),
    /// The document is not the JSON this build writes.
    #[error("the snapshot is not the JSON this build writes: {0}")]
    Malformed(String),
    /// A document from a newer build: the fields it carries are not ones this build
    /// would write back, so it is refused rather than half-read.
    #[error("snapshot format {found} is newer than supported format {supported}")]
    FormatTooNew {
        /// Format stamp found in the document.
        found: u32,
        /// Highest format this build understands.
        supported: u32,
    },
    /// A document older than this build. There is no down-conversion: a format this
    /// build no longer writes is not one it can promise to rebuild.
    #[error("snapshot format {found} is older than supported format {supported}")]
    FormatTooOld {
        /// Format stamp found in the document.
        found: u32,
        /// Format this build writes.
        supported: u32,
    },
    /// A document that belongs to another catalog. Merging two catalogs is not a
    /// restore, and a shared `seq` between them means nothing.
    #[error("the snapshot belongs to catalog {found:?}, not {expected:?}")]
    ForeignEpoch {
        /// The epoch the caller (or a control record) expects.
        expected: String,
        /// The epoch the document carries.
        found: String,
    },
    /// The snapshot stops before a control record whose journal row it does not
    /// contain, or contains differently: the bucket knows something the snapshot
    /// does not.
    #[error(
        "the snapshot stops at seq {snapshot} but the control area holds record {journal}, \
         which the snapshot does not agree with"
    )]
    SnapshotDisagrees {
        /// The snapshot's watermark.
        snapshot: u64,
        /// The record's (or the record's row's) seq.
        journal: u64,
    },
    /// The same federation key twice. The column is a primary key, so this document
    /// was not written by this build.
    #[error("the snapshot lists object {key} twice")]
    DuplicateKey {
        /// The repeated key, escaped for a log line.
        key: String,
    },
    /// Two copies of one object on one member: the schema's own invariant, and one a
    /// restore must not be the first to break.
    #[error("the snapshot lists a copy of {key} on member {member} twice")]
    DuplicateLocation {
        /// The object the copies belong to, escaped for a log line.
        key: String,
        /// The member holding both.
        member: String,
    },
    /// The same member id twice.
    #[error("the snapshot lists member {id} twice")]
    DuplicateMember {
        /// The repeated member id.
        id: String,
    },
    /// A copy on a member the document's own member set does not declare. The
    /// foreign key would refuse the insert; naming it here says which row.
    #[error("object {key} is stored on member {member}, which the snapshot does not declare")]
    UnknownMember {
        /// The object, escaped for a log line.
        key: String,
        /// The member that is not in the member set.
        member: String,
    },
    /// A tombstone in a document that promises to prune them.
    #[error("the snapshot carries a tombstone for {key}; deleted rows are pruned")]
    TombstoneInSnapshot {
        /// The tombstoned key, escaped for a log line.
        key: String,
    },
    /// A journal tail longer than [`JOURNAL_TAIL`].
    #[error("the snapshot carries {rows} journal rows; the tail is at most {limit}")]
    JournalTailTooLong {
        /// How many rows the document carries.
        rows: usize,
        /// What this build writes.
        limit: usize,
    },
    /// A document that is internally consistent JSON and still cannot be a catalog:
    /// a version of zero, a live object with no copy, a journal row missing the
    /// field recovery needs, a number past the storable range.
    #[error("the snapshot is not a catalog: {reason}")]
    Inconsistent {
        /// What does not add up, in one clause.
        reason: String,
    },
    /// A restore only ever writes a fresh file: an existing path might be the
    /// catalog the user is trying to recover, and overwriting it would lose the
    /// thing the snapshot was a backup of.
    #[error("{path} is not empty; a restore only writes a fresh file")]
    TargetExists {
        /// The path the caller named.
        path: String,
    },
}

/// Convenience alias for the fallible snapshot operations.
pub type Result<T> = std::result::Result<T, SnapshotError>;

// sqlite answers the statements below directly, and wrapping it by hand is cheaper
// than a second `#[from]` variant that would say the same thing
impl From<rusqlite::Error> for SnapshotError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Catalog(FederationError::from(error))
    }
}

/// One object of a snapshot, with the copies that hold it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotObject {
    /// The object row. Always live: a snapshot prunes tombstones.
    pub object: ObjectRow,
    /// Every copy the catalog knew of, in [`locations_of`]'s order (primary first).
    pub locations: Vec<LocationRow>,
}

/// A whole catalog as one document.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotDoc {
    /// Format stamp, see [`FORMAT_VERSION`].
    pub format_version: u32,
    /// Catalog identity. A restore into a catalog with another epoch is refused.
    pub epoch: String,
    /// Pool name, so the restored file can refuse to be another pool's catalog.
    pub pool: String,
    /// Monotone membership epoch at the watermark.
    pub membership_epoch: u64,
    /// The watermark: `pool_state.seq` when the document was written.
    pub seq: u64,
    /// The member set the locations below are checked against.
    pub members: Vec<MemberRow>,
    /// Every live object with its copies.
    pub objects: Vec<SnapshotObject>,
    /// The last [`JOURNAL_TAIL`] journal rows, oldest first.
    pub journal: Vec<JournalRow>,
}

impl SnapshotDoc {
    /// Refuse a document this build cannot promise to rebuild.
    ///
    /// # Errors
    ///
    /// [`SnapshotError::FormatTooNew`] or [`SnapshotError::FormatTooOld`].
    pub fn check_format(&self) -> Result<()> {
        if self.format_version > FORMAT_VERSION {
            return Err(SnapshotError::FormatTooNew {
                found: self.format_version,
                supported: FORMAT_VERSION,
            });
        }
        if self.format_version < FORMAT_VERSION {
            return Err(SnapshotError::FormatTooOld {
                found: self.format_version,
                supported: FORMAT_VERSION,
            });
        }
        Ok(())
    }
}

/// What a snapshot holds, as [`snapshot_write`] left it in the sink.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotReport {
    /// The watermark the document carries.
    pub seq: u64,
    /// Members in the document.
    pub members: usize,
    /// Live objects in the document.
    pub objects: usize,
    /// Copies across those objects.
    pub locations: usize,
    /// Journal rows in the tail.
    pub journal: usize,
}

/// What a restore built, as the new file holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreReport {
    /// The catalog identity the file now carries.
    pub epoch: String,
    /// The watermark the file now carries: the job of recovery is to settle
    /// everything the control area holds after it.
    pub seq: u64,
    /// The membership epoch the file now carries.
    pub membership_epoch: u64,
    /// Members written.
    pub members: usize,
    /// Live objects written.
    pub objects: usize,
    /// Copies written.
    pub locations: usize,
    /// Journal rows written.
    pub journal: usize,
}

/// What the caller already knows about the catalog being restored.
///
/// A restore that checked nothing would accept whatever document it was handed, so
/// every witness the caller has is compared: the epoch it expects (a command-line
/// argument, or the one the surviving control records carry) and the records
/// themselves. When a witness disagrees the restore refuses; it never averages.
#[derive(Debug, Clone, Copy)]
pub struct RestoreCheck<'a> {
    /// The catalog epoch the caller expects, when it has one.
    pub epoch: Option<&'a str>,
    /// The control records read from the bucket, oldest first. A record of another
    /// epoch, or one whose journal row the snapshot does not agree with, is a
    /// refusal.
    pub records: &'a [ControlRecord],
}

impl<'a> RestoreCheck<'a> {
    /// A restore with nothing to compare against: a first restore on a machine that
    /// has neither a catalog nor a control journal. The document is still checked
    /// against itself.
    #[must_use]
    pub const fn bare() -> Self {
        Self {
            epoch: None,
            records: &[],
        }
    }
}

// ---------------------------------------------------------------------------
// writing
// ---------------------------------------------------------------------------

/// Write the catalog as a snapshot document into `out`.
///
/// Rows are read in [`WRITE_BATCH`] batches and serialised one at a time, so the
/// peak the writer holds is a batch of objects plus the copies of the object in
/// hand — not the catalog. The caller owns the sink and is expected to be a local
/// file: the control area's `put` wants one body, so it assembles a document from
/// bytes rather than from a stream ([`super::control::ControlArea`]).
///
/// # Errors
///
/// [`SnapshotError::Io`] when the sink fails, [`SnapshotError::Malformed`] when a
/// row cannot be encoded, and [`SnapshotError::Catalog`] for sqlite trouble or a row
/// this build cannot read.
pub fn snapshot_write(conn: &Connection, out: &mut impl Write) -> Result<SnapshotReport> {
    let state = read_pool_state(conn)?;
    let members = read_members(conn)?;
    let journal = read_journal_tail(conn, JOURNAL_TAIL)?;

    out.write_all(b"{")?;
    write_field(out, true, "format_version", &FORMAT_VERSION)?;
    write_field(out, false, "epoch", &state.epoch)?;
    write_field(out, false, "pool", &state.name)?;
    write_field(out, false, "membership_epoch", &state.membership_epoch)?;
    write_field(out, false, "seq", &state.seq)?;

    out.write_all(b",\"members\":[")?;
    for (index, member) in members.iter().enumerate() {
        if index > 0 {
            out.write_all(b",")?;
        }
        encode(out, &MemberWire::from(member))?;
    }
    out.write_all(b"]")?;

    out.write_all(b",\"objects\":[")?;
    let mut objects = 0usize;
    let mut locations = 0usize;
    let mut first = true;
    let mut after: Option<String> = None;
    loop {
        let batch = read_live_objects(conn, after.as_deref(), WRITE_BATCH)?;
        if batch.is_empty() {
            break;
        }
        for object in &batch {
            let copies = locations_of(conn, &object.key)?;
            locations += copies.len();
            if !first {
                out.write_all(b",")?;
            }
            first = false;
            let wire = SnapshotObjectWire::new(object, &copies);
            encode(out, &wire)?;
            objects += 1;
        }
        // keyset pagination: the next batch starts after the last key of this one,
        // so the cost of a page does not depend on how many pages came before it
        after = batch.last().map(|object| object.key.clone());
    }
    out.write_all(b"]")?;

    out.write_all(b",\"journal\":[")?;
    for (index, row) in journal.iter().enumerate() {
        if index > 0 {
            out.write_all(b",")?;
        }
        encode(out, &JournalWire::from(row))?;
    }
    out.write_all(b"]")?;
    out.write_all(b"}")?;
    out.flush()?;

    Ok(SnapshotReport {
        seq: state.seq,
        members: members.len(),
        objects,
        locations,
        journal: journal.len(),
    })
}

/// The whole catalog as snapshot bytes, for a caller whose sink is one object (the
/// control area) instead of a local file.
///
/// Same writer as [`snapshot_write`], same document; this only owns the buffer, so the
/// two cannot drift into two formats.
///
/// # Errors
///
/// as [`snapshot_write`].
pub fn snapshot_bytes(conn: &Connection) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    snapshot_write(conn, &mut out)?;
    Ok(out)
}

// ---------------------------------------------------------------------------
// reading and restoring
// ---------------------------------------------------------------------------
/// Parse a snapshot document. Does not check the format: that is
/// [`SnapshotDoc::check_format`], because a caller comparing epochs wants the
/// document in hand before it refuses it.
///
/// # Errors
///
/// [`SnapshotError::Malformed`] for anything that is not this build's JSON —
/// including a row missing a field.
pub fn snapshot_read(reader: impl Read) -> Result<SnapshotDoc> {
    serde_json::from_reader(reader).map_err(|error| SnapshotError::Malformed(error.to_string()))
}

// the file-building half is next door in `restore`, and the document's spelling
// (shared with the control area's journal records) in `wire`

// ---------------------------------------------------------------------------
// sqlite reads the writer streams from
// ---------------------------------------------------------------------------

fn read_pool_state(conn: &Connection) -> Result<PoolStateRow> {
    let mut statement = conn.prepare("SELECT * FROM pool_state WHERE id = 1")?;
    let mut rows = statement.query([])?;
    match rows.next()? {
        Some(row) => Ok(PoolStateRow::from_row(row)?),
        // a catalog without its identity row was written by hand or by a
        // half-migrated build; there is nothing to guess at
        None => Err(FederationError::CorruptRow {
            table: "pool_state",
            id: "1".to_owned(),
            reason: "the row is missing".to_owned(),
        }
        .into()),
    }
}

fn read_members(conn: &Connection) -> Result<Vec<MemberRow>> {
    let mut statement = conn.prepare("SELECT * FROM members ORDER BY id")?;
    let mut rows = statement.query([])?;
    let mut members = Vec::new();
    while let Some(row) = rows.next()? {
        members.push(MemberRow::from_row(row)?);
    }
    Ok(members)
}

/// One batch of live objects, starting after `after` (the empty string sorts before
/// every legal key, and [`validate_key`](super::validate_key) refuses an empty one,
/// so the first batch can
/// use the same statement as the rest).
fn read_live_objects(
    conn: &Connection,
    after: Option<&str>,
    limit: usize,
) -> Result<Vec<ObjectRow>> {
    let limit = i64::try_from(limit).unwrap_or(i64::MAX);
    let mut statement = conn
        .prepare("SELECT * FROM objects WHERE state = 'live' AND key > ?1 ORDER BY key LIMIT ?2")?;
    let mut rows = statement.query(params![after.unwrap_or(""), limit])?;
    let mut objects = Vec::new();
    while let Some(row) = rows.next()? {
        objects.push(ObjectRow::from_row(row)?);
    }
    Ok(objects)
}

/// The last `limit` journal rows, oldest first.
fn read_journal_tail(conn: &Connection, limit: usize) -> Result<Vec<JournalRow>> {
    let limit = i64::try_from(limit).unwrap_or(i64::MAX);
    let mut statement = conn.prepare("SELECT * FROM journal ORDER BY seq DESC LIMIT ?1")?;
    let mut rows = statement.query(params![limit])?;
    let mut tail = Vec::new();
    while let Some(row) = rows.next()? {
        tail.push(JournalRow::from_row(row)?);
    }
    tail.reverse();
    Ok(tail)
}
