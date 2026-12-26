//! Rebuilding a fresh catalog file from a snapshot document.
//!
//! The document is parsed, its format checked, its epoch and every journal row it
//! shares with the control records compared, and every row checked against the
//! schema's own rules — all of it before the file exists. A document that fails any
//! of it leaves no file behind, and a write that fails after the file exists takes
//! the file away again: a restore promises one of two states, never half a catalog.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;
use std::path::Path;

use rusqlite::{TransactionBehavior, params};

use super::super::control::ControlRecord;
use super::super::db::{PoolCatalog, PoolMeta};
use super::super::model::{Checksum, JournalRow, shown, validate_key, validate_member_id};
use super::wire::{optional_quantity, quantity};
use super::{
    JOURNAL_TAIL, RestoreCheck, RestoreReport, Result, SnapshotDoc, SnapshotError, snapshot_read,
};

/// Rebuild a fresh catalog file at `path` from a snapshot document.
///
/// The path must not exist. The document is parsed, its format checked, its epoch
/// and every journal row it shares with `check.records` compared, and every row
/// checked against the schema's own rules — all of that before the file is created.
/// A document that fails any of it leaves no file behind.
///
/// The journal tail and the control records are the *base* for the recovery pass
/// above this crate: restoring does not replay records, it produces the catalog they
/// will be replayed onto.
///
/// # Errors
///
/// [`SnapshotError::TargetExists`] for a path that is already there,
/// [`SnapshotError::Malformed`] for a document this build cannot read,
/// [`SnapshotError::FormatTooNew`] / [`SnapshotError::FormatTooOld`],
/// [`SnapshotError::ForeignEpoch`], [`SnapshotError::SnapshotDisagrees`], and the
/// row refusals [`SnapshotError::DuplicateKey`], [`SnapshotError::DuplicateMember`],
/// [`SnapshotError::DuplicateLocation`], [`SnapshotError::UnknownMember`],
/// [`SnapshotError::TombstoneInSnapshot`], [`SnapshotError::JournalTailTooLong`],
/// [`SnapshotError::Inconsistent`].
pub fn snapshot_restore(
    path: &Path,
    reader: impl Read,
    check: &RestoreCheck<'_>,
    now_ms: u64,
) -> Result<RestoreReport> {
    if path.exists() {
        return Err(SnapshotError::TargetExists {
            path: path.display().to_string(),
        });
    }
    let doc = snapshot_read(reader)?;
    snapshot_check(&doc, check)?;

    let mut catalog = PoolCatalog::open(path, PoolMeta::new(doc.pool.clone()), now_ms)?;
    match insert_doc(&mut catalog, &doc, now_ms) {
        Ok(report) => Ok(report),
        Err(error) => {
            // a half-built file is worse than none: the restore promised a fresh
            // path, so the path it made goes away with the failure. the connection
            // has to close first or windows keeps the file open.
            drop(catalog);
            let _ = std::fs::remove_file(path);
            Err(error)
        }
    }
}

/// Every check [`snapshot_restore`] runs on a parsed document, without creating a
/// file: the format, the epoch the caller expects, agreement with the control
/// records, and every row rule.
///
/// A dry run calls this so "what would be restored" is the verdict the real restore
/// would give, not a second opinion: a refused document leaves nothing behind because
/// nothing was made yet.
///
/// # Errors
///
/// as [`snapshot_restore`], minus [`SnapshotError::TargetExists`] and
/// [`SnapshotError::Malformed`].
pub fn snapshot_check(doc: &SnapshotDoc, check: &RestoreCheck<'_>) -> Result<()> {
    doc.check_format()?;
    check_epoch(doc, check)?;
    check_against_records(doc, check.records)?;
    validate_doc(doc)
}

/// Every witness the caller has must name the document's epoch.
fn check_epoch(doc: &SnapshotDoc, check: &RestoreCheck<'_>) -> Result<()> {
    if let Some(expected) = check.epoch
        && doc.epoch != expected
    {
        return Err(SnapshotError::ForeignEpoch {
            expected: expected.to_owned(),
            found: doc.epoch.clone(),
        });
    }
    for record in check.records {
        if record.epoch != doc.epoch {
            return Err(SnapshotError::ForeignEpoch {
                expected: doc.epoch.clone(),
                found: record.epoch.clone(),
            });
        }
    }
    Ok(())
}

/// A control record may extend a snapshot (rows past its watermark) but never
/// contradict it: a row the snapshot also holds has to be the same row.
fn check_against_records(doc: &SnapshotDoc, records: &[ControlRecord]) -> Result<()> {
    let known: BTreeMap<u64, &JournalRow> = doc.journal.iter().map(|row| (row.seq, row)).collect();
    for record in records {
        for row in &record.rows {
            if row.seq > doc.seq {
                // the snapshot is the base these rows are replayed onto, not a
                // second opinion about them
                continue;
            }
            match known.get(&row.seq) {
                Some(mine) if *mine == row => {}
                _ => {
                    return Err(SnapshotError::SnapshotDisagrees {
                        snapshot: doc.seq,
                        journal: row.seq,
                    });
                }
            }
        }
    }
    Ok(())
}

/// Check every row of the document against the rules the schema and this crate
/// already hold. Nothing is written before this has passed.
fn validate_doc(doc: &SnapshotDoc) -> Result<()> {
    let mut members: BTreeSet<&str> = BTreeSet::new();
    for member in &doc.members {
        member.validate()?;
        if !members.insert(member.id.as_str()) {
            return Err(SnapshotError::DuplicateMember {
                id: shown(&member.id),
            });
        }
    }

    let mut keys: BTreeSet<&str> = BTreeSet::new();
    for entry in &doc.objects {
        let object = &entry.object;
        validate_key("object key", &object.key)?;
        if object.is_deleted() {
            return Err(SnapshotError::TombstoneInSnapshot {
                key: shown(&object.key),
            });
        }
        if object.version == 0 {
            return Err(SnapshotError::Inconsistent {
                reason: format!("object {} is at version 0", shown(&object.key)),
            });
        }
        if let Some(checksum) = &object.checksum {
            // the column stores `algorithm:value`; a document that spells it in a
            // way this crate would refuse must not become a row
            Checksum::parse(&checksum.to_string())?;
        }
        if !keys.insert(object.key.as_str()) {
            return Err(SnapshotError::DuplicateKey {
                key: shown(&object.key),
            });
        }
        if entry.locations.is_empty() {
            return Err(SnapshotError::Inconsistent {
                reason: format!("object {} is live and names no copy", shown(&object.key)),
            });
        }
        let mut held: BTreeSet<&str> = BTreeSet::new();
        for location in &entry.locations {
            validate_member_id(&location.member_id)?;
            validate_key("physical key", &location.physical_key)?;
            if !members.contains(location.member_id.as_str()) {
                return Err(SnapshotError::UnknownMember {
                    key: shown(&object.key),
                    member: shown(&location.member_id),
                });
            }
            if location.object_key != object.key {
                return Err(SnapshotError::Inconsistent {
                    reason: format!(
                        "a copy of {} is filed under {}",
                        shown(&object.key),
                        shown(&location.object_key)
                    ),
                });
            }
            if !held.insert(location.member_id.as_str()) {
                return Err(SnapshotError::DuplicateLocation {
                    key: shown(&object.key),
                    member: shown(&location.member_id),
                });
            }
        }
    }

    if doc.journal.len() > JOURNAL_TAIL {
        return Err(SnapshotError::JournalTailTooLong {
            rows: doc.journal.len(),
            limit: JOURNAL_TAIL,
        });
    }
    for row in &doc.journal {
        validate_key("object key", &row.object_key)?;
        for member in [row.src_member.as_deref(), row.dst_member.as_deref()]
            .into_iter()
            .flatten()
        {
            validate_member_id(member)?;
        }
        for physical in [row.src_physical.as_deref(), row.dst_physical.as_deref()]
            .into_iter()
            .flatten()
        {
            validate_key("physical key", physical)?;
        }
        if let Some(checksum) = &row.checksum {
            Checksum::parse(&checksum.to_string())?;
        }
        if row.op.needs_dst_physical() && row.dst_physical.is_none() {
            return Err(SnapshotError::Inconsistent {
                reason: format!(
                    "a {} intent for {} names no destination key, which recovery needs",
                    row.op.as_str(),
                    shown(&row.object_key)
                ),
            });
        }
    }
    for pair in doc.journal.windows(2) {
        if pair[0].seq >= pair[1].seq {
            return Err(SnapshotError::Inconsistent {
                reason: format!(
                    "the journal tail is not in seq order: {} then {}",
                    pair[0].seq, pair[1].seq
                ),
            });
        }
    }
    Ok(())
}

/// Write the document into the fresh file, in one transaction.
///
/// `capacity.indexed_used` is recomputed here from the copies rather than carried
/// in the document: it is derived from the locations on every other write path, and
/// a restore that stored a number the rows do not add up to would show up as drift
/// in the very `doctor` pass the user runs next.
fn insert_doc(catalog: &mut PoolCatalog, doc: &SnapshotDoc, now_ms: u64) -> Result<RestoreReport> {
    let tx = catalog
        .conn_mut()
        .transaction_with_behavior(TransactionBehavior::Immediate)?;
    tx.execute(
        "UPDATE pool_state
            SET name = ?1, epoch = ?2, seq = ?3, format_version = ?4, membership_epoch = ?5,
                updated_at_ms = ?6
          WHERE id = 1",
        params![
            doc.pool,
            doc.epoch,
            quantity(doc.seq, "seq")?,
            i64::from(doc.format_version),
            quantity(doc.membership_epoch, "membership_epoch")?,
            quantity(now_ms, "now_ms")?,
        ],
    )?;

    let mut index: BTreeMap<&str, u64> = BTreeMap::new();
    for member in &doc.members {
        tx.execute(
            "INSERT INTO members(id, provider, endpoint, region, bucket, prefix, mode, weight,
                 capacity_limit, failure_domain, health, lifecycle, health_at_ms, added_at_ms,
                 detached_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
            params![
                member.id,
                member.provider,
                member.endpoint,
                member.region,
                member.bucket,
                member.prefix,
                member.mode,
                i64::from(member.weight),
                optional_quantity(member.capacity_limit, "capacity_limit")?,
                member.failure_domain,
                member.health,
                member.lifecycle,
                optional_quantity(member.health_at_ms, "health_at_ms")?,
                quantity(member.added_at_ms, "added_at_ms")?,
                optional_quantity(member.detached_at_ms, "detached_at_ms")?,
            ],
        )?;
        index.insert(member.id.as_str(), 0);
    }

    let mut locations = 0usize;
    for entry in &doc.objects {
        let object = &entry.object;
        tx.execute(
            "INSERT INTO objects(key, size, version, checksum, content_type, created_at_ms,
                 modified_at_ms, state, deleted_at_ms, copies_expected, origin)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                object.key,
                quantity(object.size, "size")?,
                quantity(object.version, "version")?,
                object.checksum.as_ref().map(ToString::to_string),
                object.content_type,
                quantity(object.created_at_ms, "created_at_ms")?,
                quantity(object.modified_at_ms, "modified_at_ms")?,
                object.state.as_str(),
                optional_quantity(object.deleted_at_ms, "deleted_at_ms")?,
                i64::from(object.copies_expected),
                object.origin.as_str(),
            ],
        )?;
        for location in &entry.locations {
            tx.execute(
                "INSERT INTO locations(object_key, member_id, physical_key, key_digest,
                     endpoint_fingerprint, member_etag, member_size, role, state,
                     verified_at_ms, written_at_ms)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
                params![
                    location.object_key,
                    location.member_id,
                    location.physical_key,
                    location.key_digest,
                    location.endpoint_fingerprint,
                    location.member_etag,
                    optional_quantity(location.member_size, "member_size")?,
                    location.role.as_str(),
                    location.state.as_str(),
                    optional_quantity(location.verified_at_ms, "verified_at_ms")?,
                    quantity(location.written_at_ms, "written_at_ms")?,
                ],
            )?;
            locations += 1;
            let taken = location.accounted_size(object.size);
            if let Some(total) = index.get_mut(location.member_id.as_str()) {
                *total = total.saturating_add(taken);
            }
        }
    }

    for row in &doc.journal {
        tx.execute(
            "INSERT INTO journal(seq, op, object_key, src_member, dst_member, src_physical,
                 dst_physical, expected_version, bytes, checksum, state, attempts,
                 created_at_ms, touched_at_ms, detail)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)",
            params![
                quantity(row.seq, "seq")?,
                row.op.as_str(),
                row.object_key,
                row.src_member,
                row.dst_member,
                row.src_physical,
                row.dst_physical,
                optional_quantity(row.expected_version, "expected_version")?,
                optional_quantity(row.bytes, "bytes")?,
                row.checksum.as_ref().map(ToString::to_string),
                row.state.as_str(),
                i64::from(row.attempts),
                quantity(row.created_at_ms, "created_at_ms")?,
                quantity(row.touched_at_ms, "touched_at_ms")?,
                row.detail,
            ],
        )?;
    }

    for (member, bytes) in &index {
        tx.execute(
            "INSERT INTO capacity(member_id, indexed_used) VALUES (?1, ?2)",
            params![*member, quantity(*bytes, "indexed_used")?],
        )?;
    }
    tx.commit()?;

    Ok(RestoreReport {
        epoch: doc.epoch.clone(),
        seq: doc.seq,
        membership_epoch: doc.membership_epoch,
        members: doc.members.len(),
        objects: doc.objects.len(),
        locations,
        journal: doc.journal.len(),
    })
}
