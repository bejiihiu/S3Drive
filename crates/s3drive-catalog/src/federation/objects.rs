//! Object rows and location rows: what a pool object is, and where its bytes are.
//!
//! This file owns the statements that change those rows: [`object_get`],
//! [`locations_of`], [`commit_put`] (atomic — object version bump, location upsert
//! and reservation release in one transaction), [`commit_delete`],
//! [`swap_location`], [`mark_location`], and the pool conditions (`CreateNew` /
//! `MatchEtag("\"pN\"")` / `Unconditional`) checked against `objects.version`.
//!
//! Two rules that come from the schema and are not negotiable here: a member holds
//! at most one copy of an object (`PRIMARY KEY (object_key, member_id)`), and every
//! insert or delete of a location row adjusts `capacity.indexed_used` in the same
//! transaction — the ledger is derived, never authored. There is exactly one hook
//! that moves that number, [`super::PoolCatalog::adjust_indexed`], and these paths call
//! it: a location row has no second way to change it.
//!
//! The delta every write hands that hook is the difference between the rows the
//! object has now and the rows it will have once the statement lands, both keyed by
//! member. That shape is the point: a *list* of copies can name one member twice (a
//! move onto a member that already holds a copy, a commit that names the same
//! destination for a primary and a replica), and the table will hold one row for it.
//! Walking the two lists and summing an incremental delta would count the copy
//! twice and hand `Free` a number no row explains.
//!
//! ## The condition is checked before the first write
//!
//! A condition is a statement about [`ObjectRow::version`], never about a member's
//! etag: the layer above sends the pool revision back as `"p<version>"`, this file
//! parses it, and a condition that does not hold returns
//! [`ObjectError::ConditionNotMet`] or [`ObjectError::VersionConflict`] before
//! anything is written. The caller then drops (or rolls back) its transaction and
//! the file is exactly what it was: no location row, no version bump, no ledger
//! adjustment to undo.
//!
//! ## A copy does not move the revision
//!
//! `objects.version` moves when the *content* changes or when the primary copy
//! lands somewhere new. A replica written after the primary, a re-commit of the
//! same bytes on the same member, or a move between members change no content and
//! so leave the revision alone — that is what keeps open handles and cached blocks
//! valid across a rebalance and what makes a member-side etag change unable to
//! forge a conflict.
//!
//! The rows themselves are in [`crate::federation::model`]; the error type here is
//! this module's own because a failed *condition* is a different fact from a
//! broken catalog, and the write path above has to tell them apart.

use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{Connection, Transaction, params};
use s3drive_core::{Etag, WriteCondition};

use super::error::{FederationError, Result as CatalogResult};
use super::ledger::{LedgerError, adjust_indexed_in};
use super::model::{
    Checksum, LocationRole, LocationRow, LocationState, ObjectOrigin, ObjectRow, shown,
    validate_key, validate_member_id,
};

/// Everything a commit of [`commit_put`] can fail with.
///
/// A conflict (the condition did not hold) is not a broken catalog: the write
/// path above maps [`ObjectError::ConditionNotMet`] and
/// [`ObjectError::VersionConflict`] to a precondition answer, while everything
/// else is a failure worth naming in a log.
#[derive(Debug, thiserror::Error)]
pub enum ObjectError {
    /// The catalog itself refused: a bad key, a bad member id, a broken row.
    #[error(transparent)]
    Catalog(#[from] FederationError),
    /// The object the caller asked about is not there (never written, or a
    /// tombstone, which is not a file any more).
    #[error("object {key} does not exist")]
    ObjectNotFound {
        /// The federation key, escaped for a log line.
        key: String,
    },
    /// The object exists but no copy of it lives on that member.
    #[error("object {key} has no copy on member {member}")]
    LocationNotFound {
        /// The federation key, escaped for a log line.
        key: String,
        /// The member the caller expected the copy on.
        member: String,
    },
    /// The write condition does not hold against the current row.
    #[error("the condition does not hold for {key}: {reason}")]
    ConditionNotMet {
        /// The federation key, escaped for a log line.
        key: String,
        /// Why the condition failed, in one clause.
        reason: &'static str,
    },
    /// The caller expected one revision and the object is at another.
    #[error("object {key} is at version {found}, but the write expected {expected}")]
    VersionConflict {
        /// The federation key, escaped for a log line.
        key: String,
        /// Version the caller's condition named.
        expected: u64,
        /// Version the row actually carries.
        found: u64,
    },
    /// A commit that names no location at all: an object with no copy is not a
    /// file, and the catalog must not claim one exists.
    #[error("commit of {key} names no location")]
    NoLocation {
        /// The federation key, escaped for a log line.
        key: String,
    },
    /// The ledger refused to move `capacity.indexed_used`: a delta that would take
    /// it below zero (a double release, or a delta for a row this commit never
    /// added) or a member the catalog does not hold. Refused, never clamped — a
    /// clamp would hide exactly the drift `reconcile` exists to find.
    #[error(transparent)]
    Ledger(#[from] LedgerError),
}

impl ObjectError {
    /// Is this the answer to a condition, rather than a failure of the catalog?
    ///
    /// The write path above turns `true` into a precondition response; `false` is
    /// a real error.
    #[must_use]
    pub const fn is_conflict(&self) -> bool {
        matches!(
            self,
            Self::ConditionNotMet { .. } | Self::VersionConflict { .. }
        )
    }
}

// sqlite answers a statement directly in these paths, and wrapping it by hand is
// cheaper than a second `#[from]` variant that would say the same thing
impl From<rusqlite::Error> for ObjectError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Catalog(FederationError::Sqlite(error))
    }
}

/// One copy a put commit records: where the bytes actually went.
///
/// The catalog stores what the caller says and derives nothing, because the
/// physical key is a placement decision and the member's etag is the member's own
/// word. `state` is normally [`LocationState::Unverified`] right after a write and
/// only becomes `Present` when a verify pass has looked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommittedLocation {
    /// Member holding the copy, `[a-z0-9._-]{1,32}`.
    pub member: String,
    /// The key the member really stores.
    pub physical_key: String,
    /// Digest of the derivation that produced `physical_key`, when the caller
    /// derived it (see the schema's comment on `locations.key_digest`).
    pub key_digest: Option<String>,
    /// Fingerprint of the member endpoint as it was when the copy was written.
    pub endpoint_fingerprint: Option<String>,
    /// The member's own etag, when the member answered one.
    pub member_etag: Option<String>,
    /// Size the member reported, when it did.
    pub member_size: Option<u64>,
    /// The copy reads prefer, or an extra one.
    pub role: LocationRole,
    /// What the catalog is told to believe about this copy.
    pub state: LocationState,
}

impl CommittedLocation {
    /// A copy with nothing known about it beyond where it landed: no digest, no
    /// fingerprint, no member etag, no member size, state `unverified`.
    #[must_use]
    pub fn new(
        member: impl Into<String>,
        physical_key: impl Into<String>,
        role: LocationRole,
    ) -> Self {
        Self {
            member: member.into(),
            physical_key: physical_key.into(),
            key_digest: None,
            endpoint_fingerprint: None,
            member_etag: None,
            member_size: None,
            role,
            state: LocationState::Unverified,
        }
    }
}

/// One successful put, ready to be recorded: the object's new content identity,
/// the copies that hold it, and what the caller expected to find.
///
/// The `condition` is checked first and nothing is written when it fails, so the
/// caller's transaction is still untouched.
#[derive(Debug, Clone)]
pub struct CommittedPut {
    /// The federation key the fs layer uses.
    pub key: String,
    /// Logical size in bytes.
    pub size: u64,
    /// Content checksum when the writer computed one. Two writes of the same size
    /// are indistinguishable without it, and the generation rule leans on it.
    pub checksum: Option<Checksum>,
    /// Content type as recorded on the write, when the caller had one.
    pub content_type: Option<String>,
    /// How many copies the policy asked for at this write.
    pub copies_expected: u8,
    /// Where the object row came from; kept as it was on an overwrite.
    pub origin: ObjectOrigin,
    /// What the caller expects the current revision to be.
    pub condition: WriteCondition,
    /// The copies to record: the primary and any replicas that landed. At least
    /// one; an object with no copy is not a file.
    pub locations: Vec<CommittedLocation>,
    /// Reservations this commit consumes, by id. Releasing an id that the expiry
    /// sweep already released is a no-op, not an error.
    pub release_reservations: Vec<String>,
    /// When the commit happened, ms since the unix epoch (the caller's clock).
    pub now_ms: u64,
}

impl CommittedPut {
    /// A put of `size` bytes at `key`, with no copies and no condition yet — the
    /// caller fills in what it knows.
    #[must_use]
    pub fn new(key: impl Into<String>, size: u64, origin: ObjectOrigin, now_ms: u64) -> Self {
        Self {
            key: key.into(),
            size,
            checksum: None,
            content_type: None,
            copies_expected: 1,
            origin,
            condition: WriteCondition::Unconditional,
            locations: Vec::new(),
            release_reservations: Vec::new(),
            now_ms,
        }
    }
}

/// What [`commit_put`] left behind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitOutcome {
    /// The federation key that was committed.
    pub key: String,
    /// The revision the object now carries; `"p<version>"` is its etag.
    pub version: u64,
    /// Did the revision move? A replica write, a re-commit of the same bytes, or a
    /// first put that found nothing to replace answer `false`/`1` accordingly.
    pub bumped: bool,
    /// Was there no live row before this commit (a fresh key, or one coming back
    /// after a delete)?
    pub created: bool,
    /// How many location rows the commit wrote.
    pub locations: usize,
}

/// What [`commit_delete`] left behind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeleteOutcome {
    /// The federation key the delete was about.
    pub key: String,
    /// Did this call write the tombstone? `false` means there was nothing live to
    /// delete (a repeated delete, or a key that never existed) and the row was not
    /// touched.
    pub tombstoned: bool,
    /// How many copies the delete dropped.
    pub locations_removed: usize,
    /// How many copies the caller asked to keep, and that therefore still name bytes on
    /// a member (see [`commit_delete_keeping`]).
    pub locations_kept: usize,
}

/// A move commit: one copy of an object leaves one member and arrives on another.
///
/// The revision does not change — that is the whole point of a move — so the
/// caller states the revision it believes the object is at and the commit refuses
/// if the catalog disagrees.
#[derive(Debug, Clone)]
pub struct LocationSwap {
    /// The federation key being moved.
    pub key: String,
    /// Member the bytes leave.
    pub from: String,
    /// Member the bytes land on.
    pub to: String,
    /// Key the destination member stores.
    pub physical_key: String,
    /// Digest of the destination derivation, when the mover derived it.
    pub key_digest: Option<String>,
    /// Fingerprint of the destination endpoint.
    pub endpoint_fingerprint: Option<String>,
    /// The destination member's own etag, when it answered one.
    pub member_etag: Option<String>,
    /// Size the destination member reported, when it did.
    pub member_size: Option<u64>,
    /// The revision the move was planned against.
    pub expected_version: u64,
    /// When the swap happened, ms since the unix epoch (the caller's clock).
    pub now_ms: u64,
}

// ---------------------------------------------------------------------------
// reads: usable from a &Connection and, by deref, from a &Transaction
// ---------------------------------------------------------------------------

/// The row of `objects` for `key`, tombstone included.
///
/// A tombstone comes back rather than `None`: the caller has to be able to tell
/// "never existed" from "deleted", and the second is a different answer to a
/// create.
///
/// # Errors
///
/// sqlite failures, or [`FederationError::CorruptRow`] for a row this build
/// cannot interpret.
pub fn object_get(conn: &Connection, key: &str) -> CatalogResult<Option<ObjectRow>> {
    let mut statement = conn.prepare(
        "SELECT key, size, version, checksum, content_type, created_at_ms, modified_at_ms,
                state, deleted_at_ms, copies_expected, origin
           FROM objects
          WHERE key = ?1",
    )?;
    let mut rows = statement.query(params![key])?;
    match rows.next()? {
        Some(row) => ObjectRow::from_row(row).map(Some),
        None => Ok(None),
    }
}

/// Every copy of `key`, primary first and then by member id.
///
/// Deterministic order because two callers that ask the same question must get the
/// same list (the read path picks the first live copy).
///
/// # Errors
///
/// sqlite failures, or [`FederationError::CorruptRow`] for a row this build
/// cannot interpret.
pub fn locations_of(conn: &Connection, key: &str) -> CatalogResult<Vec<LocationRow>> {
    let mut statement = conn.prepare(
        "SELECT object_key, member_id, physical_key, key_digest, endpoint_fingerprint,
                member_etag, member_size, role, state, verified_at_ms, written_at_ms
           FROM locations
          WHERE object_key = ?1
          ORDER BY role, member_id",
    )?;
    let mut rows = statement.query(params![key])?;
    let mut locations = Vec::new();
    while let Some(row) = rows.next()? {
        locations.push(LocationRow::from_row(row)?);
    }
    Ok(locations)
}

// ---------------------------------------------------------------------------
// the pool condition
// ---------------------------------------------------------------------------

/// The revision an etag spells: `"p7"` -> `7`, `p7` -> `7`, anything else -> `None`.
///
/// Quotes are optional on the way in because [`Etag`] keeps whatever
/// the caller built, but the pool always *renders* the quoted form. An etag that
/// is not a pool revision (a member's own `"e5"`, a stray string) is refused by
/// the caller rather than matched against a version it cannot name.
///
/// Public because the two places that have to agree on this grammar are here (a
/// write condition checked against `objects.version`) and the store's read path (a
/// read condition translated into a member condition): two parsers would drift,
/// and the drift would be a silently accepted condition.
pub fn pool_version_of(etag: &Etag) -> Option<u64> {
    let raw = etag.as_str();
    let inner = raw
        .strip_prefix('"')
        .and_then(|rest| rest.strip_suffix('"'))
        .unwrap_or(raw);
    let digits = inner.strip_prefix('p')?;
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

/// Check a write condition against the row the catalog holds, *before* writing.
fn check_condition(
    key: &str,
    row: Option<&ObjectRow>,
    condition: &WriteCondition,
) -> Result<(), ObjectError> {
    match condition {
        WriteCondition::Unconditional => Ok(()),
        WriteCondition::CreateNew => match row {
            Some(existing) if !existing.is_deleted() => {
                Err(condition_not_met(key, "the object already exists"))
            }
            _ => Ok(()),
        },
        WriteCondition::MatchEtag(etag) => check_version(key, row, etag),
        WriteCondition::MatchRevision(revision) => match revision.etag.as_ref() {
            Some(etag) => check_version(key, row, etag),
            None => Err(condition_not_met(key, "the revision carries no etag")),
        },
    }
}

fn check_version(key: &str, row: Option<&ObjectRow>, etag: &Etag) -> Result<(), ObjectError> {
    let Some(expected) = pool_version_of(etag) else {
        return Err(condition_not_met(
            key,
            "the etag is not a pool revision like \"p7\"",
        ));
    };
    match row {
        Some(existing) if !existing.is_deleted() => {
            if existing.version == expected {
                Ok(())
            } else {
                Err(ObjectError::VersionConflict {
                    key: shown(key),
                    expected,
                    found: existing.version,
                })
            }
        }
        // a delete marker is not the revision the caller believes it has: the
        // object is gone, so nothing matches, however the version numbers line up
        _ => Err(condition_not_met(key, "the object is not live")),
    }
}

fn condition_not_met(key: &str, reason: &'static str) -> ObjectError {
    ObjectError::ConditionNotMet {
        key: shown(key),
        reason,
    }
}

// ---------------------------------------------------------------------------
// the write paths
// ---------------------------------------------------------------------------

/// Record a successful put in one transaction: the object row, its copies, the
/// ledger, and the reservations the commit consumes.
///
/// The object row is created when the key is new (or comes back after a delete)
/// and updated otherwise; `origin` is kept from the first write. `version` moves
/// only when the content changes or the primary copy moves — see the module doc.
///
/// # Errors
///
/// [`ObjectError::ConditionNotMet`] / [`ObjectError::VersionConflict`] before any
/// write when the condition does not hold, [`ObjectError::NoLocation`] for a
/// commit that names no copy, [`ObjectError::Catalog`] for a refused key/member or
/// a ledger that has drifted from the locations.
pub fn commit_put(
    tx: &mut Transaction<'_>,
    put: CommittedPut,
) -> Result<CommitOutcome, ObjectError> {
    validate_key("object key", &put.key)?;
    if put.locations.is_empty() {
        return Err(ObjectError::NoLocation {
            key: shown(&put.key),
        });
    }
    for location in &put.locations {
        validate_member_id(&location.member)?;
        validate_key("physical key", &location.physical_key)?;
    }

    // everything the condition and the generation rule need, read before a single
    // write so a refusal leaves the transaction empty
    let existing = object_get(tx, &put.key)?;
    check_condition(&put.key, existing.as_ref(), &put.condition)?;
    let previous = locations_of(tx, &put.key)?;
    let (version, bumped) = next_version(existing.as_ref(), &put, &previous)?;
    let created = !matches!(existing.as_ref(), Some(row) if !row.is_deleted());

    let now = ms_to_i64(put.now_ms)?;
    let checksum = if bumped {
        put.checksum.clone()
    } else {
        put.checksum
            .clone()
            .or_else(|| existing.as_ref().and_then(|row| row.checksum.clone()))
    };
    let content_type = put
        .content_type
        .clone()
        .or_else(|| existing.as_ref().and_then(|row| row.content_type.clone()));

    // the ledger delta, per member, from the rows this object has now against the
    // rows the commit will leave behind
    let deltas = ledger_deltas(
        &put.key,
        &previous,
        existing.as_ref().map(|row| row.size),
        &put.locations,
        put.size,
    )?;
    // the table holds one row per member, whatever the list said: the count is the
    // rows this commit writes, not the copies it named
    let written = committed_members(&put.locations).len();

    tx.execute(
        "INSERT INTO objects(key, size, version, checksum, content_type, created_at_ms,
                modified_at_ms, state, deleted_at_ms, copies_expected, origin)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6, 'live', NULL, ?7, ?8)
         ON CONFLICT(key) DO UPDATE SET
             size = excluded.size,
             version = excluded.version,
             checksum = excluded.checksum,
             content_type = excluded.content_type,
             modified_at_ms = excluded.modified_at_ms,
             state = 'live',
             deleted_at_ms = NULL,
             copies_expected = excluded.copies_expected",
        params![
            put.key,
            i64::try_from(put.size).map_err(|_| size_out_of_range(&put.key))?,
            i64::try_from(version).map_err(|_| size_out_of_range(&put.key))?,
            checksum.map(|value| value.to_string()),
            content_type,
            now,
            i64::from(put.copies_expected),
            put.origin.as_str(),
        ],
    )?;

    for location in &put.locations {
        write_location(tx, &put.key, location, put.now_ms)?;
    }

    // the ledger is derived, never authored: this is the only place its number
    // moves for a put, and it moves inside the same transaction
    for (member, delta) in &deltas {
        adjust_indexed_in(tx, member, *delta)?;
    }

    for id in &put.release_reservations {
        // idempotent on purpose: the expiry sweep may have released it already,
        // and the commit is the desired end state either way
        tx.execute("DELETE FROM reservations WHERE id = ?1", params![id])?;
    }

    Ok(CommitOutcome {
        key: put.key,
        version,
        bumped,
        created,
        locations: written,
    })
}

/// Tombstone an object and drop every copy of it, in one transaction.
///
/// The revision does not change: a delete is not a write of new content, and the
/// tombstone keeps the version so a create after it has to move forward rather
/// than reuse a revision a cached block still points at. Deleting a key that is
/// already a tombstone is a no-op — it never comes back because somebody deleted
/// it twice.
///
/// This is [`commit_delete_keeping`] with nothing kept: every copy row goes and the
/// ledger gives its bytes back.
///
/// # Errors
///
/// [`ObjectError::ConditionNotMet`] / [`ObjectError::VersionConflict`] before any
/// write when the expectation does not hold, [`ObjectError::Catalog`] for a
/// refused key or a drifted ledger.
pub fn commit_delete(
    tx: &mut Transaction<'_>,
    key: &str,
    expectation: &WriteCondition,
    now_ms: u64,
) -> Result<DeleteOutcome, ObjectError> {
    commit_delete_keeping(tx, key, expectation, &[], now_ms)
}

/// Tombstone an object, dropping the copies the caller can account for and keeping the
/// rest as `unverified`.
///
/// The case this exists for: a delete reaches every member but one, and that member is
/// offline — so its bytes are still there and nobody can say otherwise. Dropping its
/// location row would take those bytes out of the ledger and leave them as orphans no
/// catalog row can ever point at again. Keeping the row says exactly what is true: the
/// object is gone from the namespace, and one copy of it still occupies a bucket until
/// somebody deletes it there. The keep decision is the caller's, because only the caller
/// knows which members it could reach.
///
/// A kept row is stamped [`LocationState::Unverified`] — nobody has looked at those bytes
/// since the delete — and its bytes stay in `capacity.indexed_used` (see
/// [`super::ledger`]): a bucket holding an orphan is a bucket with less room. An id in
/// `keep` that holds no copy of this key is ignored, and a key that is already a tombstone
/// is a no-op whatever `keep` says.
///
/// # Errors
///
/// as [`commit_delete`].
pub fn commit_delete_keeping(
    tx: &mut Transaction<'_>,
    key: &str,
    expectation: &WriteCondition,
    keep: &[&str],
    now_ms: u64,
) -> Result<DeleteOutcome, ObjectError> {
    validate_key("object key", key)?;
    let existing = object_get(tx, key)?;
    check_condition(key, existing.as_ref(), expectation)?;
    let no_op = DeleteOutcome {
        key: key.to_owned(),
        tombstoned: false,
        locations_removed: 0,
        locations_kept: 0,
    };
    let Some(row) = existing else {
        // nothing was ever there: an unconditional delete of a missing key is
        // already the desired end state
        return Ok(no_op);
    };
    if row.is_deleted() {
        return Ok(no_op);
    }

    let previous = locations_of(tx, key)?;
    let mut deltas: BTreeMap<String, i64> = BTreeMap::new();
    let mut removed = 0_usize;
    let mut kept = 0_usize;
    for location in &previous {
        if keep.contains(&location.member_id.as_str()) {
            // the bytes may still be on that member, so the row stays and the ledger keeps
            // counting them: what a delete could not confirm must not look like free space
            mark_location(
                tx,
                key,
                &location.member_id,
                LocationState::Unverified,
                now_ms,
            )?;
            kept += 1;
            continue;
        }
        let size = accounted(location.accounted_size(row.size), key)?;
        add_delta(&mut deltas, &location.member_id, -size, key)?;
        tx.execute(
            "DELETE FROM locations WHERE object_key = ?1 AND member_id = ?2",
            params![key, location.member_id],
        )?;
        removed += 1;
    }

    let now = ms_to_i64(now_ms)?;
    tx.execute(
        "UPDATE objects SET state = 'deleted', deleted_at_ms = ?2 WHERE key = ?1",
        params![key, now],
    )?;
    for (member, delta) in &deltas {
        adjust_indexed_in(tx, member, *delta)?;
    }

    Ok(DeleteOutcome {
        key: key.to_owned(),
        tombstoned: true,
        locations_removed: removed,
        locations_kept: kept,
    })
}

/// Drop one copy the member confirmed it deleted.
///
/// The tombstone row a delete writes keeps every copy ([`commit_delete_keeping`]) because
/// only a *confirmed* delete may take a row away: the bytes are still in that bucket until
/// the member says otherwise, and a row that goes early takes them out of `indexed_used`
/// and turns them into an orphan no catalog row can name again. This is the confirmation —
/// the member answered, and the copy is not there any more. The row goes, and the bytes it
/// accounted for go with it.
///
/// Idempotent: a copy this catalog does not hold (a second delete, a row a sweep already
/// dropped) is already the desired end state.
///
/// # Errors
///
/// [`ObjectError::Catalog`] for a refused key or member, or a ledger that has drifted.
pub fn commit_deleted_copy(
    tx: &mut Transaction<'_>,
    key: &str,
    member: &str,
) -> Result<(), ObjectError> {
    validate_key("object key", key)?;
    validate_member_id(member)?;
    let Some(row) = object_get(tx, key)? else {
        return Ok(());
    };
    let Some(copy) = locations_of(tx, key)?
        .into_iter()
        .find(|location| location.member_id == member)
    else {
        return Ok(());
    };
    let size = accounted(copy.accounted_size(row.size), key)?;
    tx.execute(
        "DELETE FROM locations WHERE object_key = ?1 AND member_id = ?2",
        params![key, member],
    )?;
    adjust_indexed_in(tx, member, -size)?;
    Ok(())
}

/// Move one copy from one member to another, keeping the revision.
///
/// A swap is the catalog half of a rebalance: the mover copied and verified the
/// bytes, and this call flips the location. The destination is recorded as
/// `present` (the mover verified it before asking) and the object row is not
/// touched at all, so open handles and cached blocks stay valid.
///
/// # Errors
///
/// [`ObjectError::ObjectNotFound`] when the key is not live,
/// [`ObjectError::VersionConflict`] when the object is not at
/// [`LocationSwap::expected_version`], [`ObjectError::LocationNotFound`] when the
/// source copy is not on `from`, and [`ObjectError::Catalog`] for a refused
/// key/member or a drifted ledger.
pub fn swap_location(tx: &mut Transaction<'_>, swap: LocationSwap) -> Result<(), ObjectError> {
    validate_key("object key", &swap.key)?;
    validate_member_id(&swap.from)?;
    validate_member_id(&swap.to)?;
    validate_key("physical key", &swap.physical_key)?;

    let Some(row) = object_get(tx, &swap.key)? else {
        return Err(ObjectError::ObjectNotFound {
            key: shown(&swap.key),
        });
    };
    if row.is_deleted() {
        return Err(ObjectError::ObjectNotFound {
            key: shown(&swap.key),
        });
    }
    if row.version != swap.expected_version {
        return Err(ObjectError::VersionConflict {
            key: shown(&swap.key),
            expected: swap.expected_version,
            found: row.version,
        });
    }

    let previous = locations_of(tx, &swap.key)?;
    let Some(source) = previous
        .iter()
        .find(|location| location.member_id == swap.from)
    else {
        return Err(ObjectError::LocationNotFound {
            key: shown(&swap.key),
            member: shown(&swap.from),
        });
    };
    let role = source.role;

    // the destination is a committed copy: the mover read it back and checked it
    // before asking for the swap, so it is recorded as verified, not unverified
    let destination = CommittedLocation {
        member: swap.to.clone(),
        physical_key: swap.physical_key.clone(),
        key_digest: swap.key_digest,
        endpoint_fingerprint: swap.endpoint_fingerprint,
        member_etag: swap.member_etag,
        member_size: swap.member_size,
        role,
        state: LocationState::Present,
    };

    // the ledger delta for a swap, from the rows the object has now against the ones
    // it will have left: the source row leaves, the destination row arrives, and a
    // copy already sitting on the destination member is replaced, not added to. The
    // object's size does not move here, so both sides are priced with it
    let before = contributions(
        &swap.key,
        previous
            .iter()
            .map(|location| (location.member_id.as_str(), location.member_size)),
        row.size,
    )?;
    let mut after = before.clone();
    after.remove(&swap.from);
    after.insert(
        destination.member.clone(),
        accounted(destination.member_size.unwrap_or(row.size), &swap.key)?,
    );
    let deltas = deltas_between(&before, &after);

    tx.execute(
        "DELETE FROM locations WHERE object_key = ?1 AND member_id = ?2",
        params![swap.key, swap.from],
    )?;
    write_location(tx, &swap.key, &destination, swap.now_ms)?;
    for (member, delta) in &deltas {
        adjust_indexed_in(tx, member, *delta)?;
    }
    Ok(())
}

/// Record what a verify pass or a failed read believes about one copy.
///
/// This touches the location row and nothing else. A copy going
/// [`LocationState::Missing`] is not a lost file: the object row stays live and
/// `copies_expected` stays what the policy asked for, because the pool's job is to
/// report under-replication (and repair it) rather than to forget the object.
///
/// # Errors
///
/// [`ObjectError::LocationNotFound`] when the object has no copy on that member,
/// [`ObjectError::Catalog`] for a refused key/member.
pub fn mark_location(
    tx: &mut Transaction<'_>,
    key: &str,
    member: &str,
    state: LocationState,
    now_ms: u64,
) -> Result<(), ObjectError> {
    validate_key("object key", key)?;
    validate_member_id(member)?;
    // `verified_at_ms` answers "when was this copy last checked against the
    // member", so every state that is itself a check stamps it; `unverified` is
    // the absence of a check and leaves the last stamp alone
    let verified_at = match state {
        LocationState::Present | LocationState::Stale | LocationState::Missing => {
            Some(ms_to_i64(now_ms)?)
        }
        LocationState::Unverified => None,
    };
    let changed = tx.execute(
        "UPDATE locations
            SET state = ?3,
                verified_at_ms = CASE WHEN ?4 IS NULL THEN verified_at_ms ELSE ?4 END
          WHERE object_key = ?1 AND member_id = ?2",
        params![key, member, state.as_str(), verified_at],
    )?;
    if changed == 0 {
        return Err(ObjectError::LocationNotFound {
            key: shown(key),
            member: shown(member),
        });
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// internals
// ---------------------------------------------------------------------------

/// The revision a commit produces, and whether it moved.
fn next_version(
    existing: Option<&ObjectRow>,
    put: &CommittedPut,
    previous: &[LocationRow],
) -> Result<(u64, bool), ObjectError> {
    let Some(row) = existing else {
        return Ok((1, true));
    };
    let bumped = row
        .version
        .checked_add(1)
        .ok_or_else(|| version_exhausted(&put.key))?;
    if row.is_deleted() {
        // a key coming back after a delete is a new revision, whatever its bytes:
        // reusing the old number would hand a cached block stale bytes
        return Ok((bumped, true));
    }
    let content_same = row.size == put.size && row.checksum == put.checksum;
    let primary_moved = put
        .locations
        .iter()
        .find(|location| location.role == LocationRole::Primary)
        .is_some_and(|primary| {
            !previous.iter().any(|old| {
                old.role == LocationRole::Primary
                    && old.member_id == primary.member
                    && old.physical_key == primary.physical_key
            })
        });
    if content_same && !primary_moved {
        Ok((row.version, false))
    } else {
        Ok((bumped, true))
    }
}

/// Insert or replace one location row.
///
/// `PRIMARY KEY (object_key, member_id)` is what makes a second copy on one member
/// a replacement instead of a duplicate, and this is the statement that leans on
/// it.
fn write_location(
    conn: &Connection,
    object_key: &str,
    location: &CommittedLocation,
    now_ms: u64,
) -> Result<(), ObjectError> {
    let now = ms_to_i64(now_ms)?;
    let verified_at = match location.state {
        LocationState::Present => Some(now),
        _ => None,
    };
    conn.execute(
        "INSERT INTO locations(object_key, member_id, physical_key, key_digest,
                endpoint_fingerprint, member_etag, member_size, role, state,
                verified_at_ms, written_at_ms)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
         ON CONFLICT(object_key, member_id) DO UPDATE SET
             physical_key = excluded.physical_key,
             key_digest = excluded.key_digest,
             endpoint_fingerprint = excluded.endpoint_fingerprint,
             member_etag = excluded.member_etag,
             member_size = excluded.member_size,
             role = excluded.role,
             state = excluded.state,
             verified_at_ms = excluded.verified_at_ms,
             written_at_ms = excluded.written_at_ms",
        params![
            object_key,
            location.member,
            location.physical_key,
            location.key_digest,
            location.endpoint_fingerprint,
            location.member_etag,
            location
                .member_size
                .map(i64::try_from)
                .transpose()
                .map_err(|_| size_out_of_range(object_key))?,
            location.role.as_str(),
            location.state.as_str(),
            verified_at,
            now,
        ],
    )?;
    Ok(())
}

/// The per-member change in `capacity.indexed_used` a put implies.
///
/// Both sides are what the object's copies add up to per member: the rows it has
/// now, priced with the size it had, and the rows it will have once the rows are
/// written, priced with the size it is getting. A copy contributes `member_size`
/// when the member reported one and the object's own size otherwise, so a commit
/// that changes the object's size moves every copy that has no size of its own —
/// including the ones this commit does not touch.
///
/// One member is one row (`PRIMARY KEY (object_key, member_id)`), so both sides are
/// maps, and a member the commit names twice — or names a copy that is already
/// there — collapses into one difference instead of counting a copy twice.
fn ledger_deltas(
    key: &str,
    previous: &[LocationRow],
    previous_size: Option<u64>,
    committed: &[CommittedLocation],
    new_size: u64,
) -> Result<BTreeMap<String, i64>, ObjectError> {
    // a location row only exists under an object row, so `previous_size` is `Some`
    // whenever this runs; the fallback keeps the arithmetic total
    let before = contributions(
        key,
        previous
            .iter()
            .map(|location| (location.member_id.as_str(), location.member_size)),
        previous_size.unwrap_or(new_size),
    )?;
    let mut after = contributions(
        key,
        previous
            .iter()
            .map(|location| (location.member_id.as_str(), location.member_size)),
        new_size,
    )?;
    for location in committed {
        after.insert(
            location.member.clone(),
            accounted(location.member_size.unwrap_or(new_size), key)?,
        );
    }
    Ok(deltas_between(&before, &after))
}

/// What a set of copies adds up to per member, keyed by member.
///
/// The input is the shape the tables hand back — one `(member, member_size)` per
/// row — and a repeat of a member replaces the earlier one, which is exactly what
/// the location upsert does with the second row for that member.
fn contributions<'a>(
    key: &str,
    rows: impl IntoIterator<Item = (&'a str, Option<u64>)>,
    object_size: u64,
) -> Result<BTreeMap<String, i64>, ObjectError> {
    let mut contributions: BTreeMap<String, i64> = BTreeMap::new();
    for (member, member_size) in rows {
        contributions.insert(
            member.to_owned(),
            accounted(member_size.unwrap_or(object_size), key)?,
        );
    }
    Ok(contributions)
}

/// `after - before` per member, over the members either side names.
///
/// This is the one place the ledger's delta is derived: a member on both sides
/// contributes its difference and nothing else, so no number reaches
/// `indexed_used` that is not the size of a row that exists.
fn deltas_between(
    before: &BTreeMap<String, i64>,
    after: &BTreeMap<String, i64>,
) -> BTreeMap<String, i64> {
    let mut deltas: BTreeMap<String, i64> = BTreeMap::new();
    for member in before.keys().chain(after.keys()) {
        let delta =
            after.get(member).copied().unwrap_or(0) - before.get(member).copied().unwrap_or(0);
        // the entry stays even at zero: the row this member holds is rewritten by
        // the same transaction either way, and a skipped write is one more path
        // where the two can drift apart
        deltas.insert(member.clone(), delta);
    }
    deltas
}

/// The distinct members a commit writes a row for, in id order.
fn committed_members(committed: &[CommittedLocation]) -> BTreeSet<&str> {
    committed
        .iter()
        .map(|location| location.member.as_str())
        .collect()
}

fn add_delta(
    deltas: &mut BTreeMap<String, i64>,
    member: &str,
    delta: i64,
    key: &str,
) -> Result<(), ObjectError> {
    let entry = deltas.entry(member.to_owned()).or_insert(0);
    *entry = entry.checked_add(delta).ok_or_else(|| {
        ObjectError::Catalog(FederationError::CorruptRow {
            table: "capacity",
            id: shown(member),
            reason: format!("the ledger delta for {key} overflows a signed 64-bit integer"),
        })
    })?;
    Ok(())
}

/// A byte count as a signed integer, which is how every size and counter is stored.
fn accounted(size: u64, key: &str) -> Result<i64, ObjectError> {
    i64::try_from(size).map_err(|_| size_out_of_range(key))
}

fn size_out_of_range(key: &str) -> ObjectError {
    ObjectError::Catalog(FederationError::CorruptRow {
        table: "objects",
        id: shown(key),
        reason: "a size or version does not fit the signed 64-bit column".to_owned(),
    })
}

fn version_exhausted(key: &str) -> ObjectError {
    ObjectError::Catalog(FederationError::CorruptRow {
        table: "objects",
        id: shown(key),
        reason: "the version counter is at its ceiling".to_owned(),
    })
}

/// A millisecond timestamp that does not fit sqlite's signed 64-bit integer is a
/// caller bug, not a schema problem.
fn ms_to_i64(ms: u64) -> CatalogResult<i64> {
    i64::try_from(ms).map_err(|_| FederationError::TimestampOutOfRange { value: ms })
}
