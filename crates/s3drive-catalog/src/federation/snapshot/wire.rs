//! The document's spelling: one struct per row, and the conversions to and from
//! the row types in [`super::super::model`].
//!
//! This is a format, not a mapper. A snapshot is read by a build that may not have
//! this one's in-memory row shape, so the field names are spelled here on purpose:
//! a column added to a row breaks this file's compile, and that is the point.
//!
//! [`super::SnapshotDoc`] serialises through [`DocWire`] as well, so the streamed
//! writer in [`super`] and the derived one cannot spell the document differently.

use std::io::Write;

use serde::{Deserialize, Serialize};

use super::super::model::{
    Checksum, JournalOp, JournalRow, JournalState, LocationRole, LocationRow, LocationState,
    MemberRow, ObjectOrigin, ObjectRow, ObjectState,
};
use super::{Result, SnapshotDoc, SnapshotError, SnapshotObject};

// ---------------------------------------------------------------------------
// the wire: the document's spelling, in one place
// ---------------------------------------------------------------------------

/// Encode one value into the sink, keeping a sink failure a sink failure.
pub(crate) fn encode<T: Serialize + ?Sized>(out: &mut impl Write, value: &T) -> Result<()> {
    serde_json::to_writer(&mut *out, value).map_err(|error| {
        error.io_error_kind().map_or_else(
            || SnapshotError::Malformed(error.to_string()),
            |kind| SnapshotError::Io(std::io::Error::from(kind)),
        )
    })
}

/// One `"name":value` field of the envelope. `first` says whether the separating
/// comma goes before it, so the object opens with `{` and every later field is
/// written by the same code.
pub(crate) fn write_field<T: Serialize + ?Sized>(
    out: &mut impl Write,
    first: bool,
    name: &str,
    value: &T,
) -> Result<()> {
    if !first {
        out.write_all(b",")?;
    }
    out.write_all(b"\"")?;
    out.write_all(name.as_bytes())?;
    out.write_all(b"\":")?;
    encode(out, value)
}

/// `u64` as the signed integer sqlite stores.
pub(crate) fn quantity(value: u64, field: &'static str) -> Result<i64> {
    i64::try_from(value).map_err(|_| SnapshotError::Inconsistent {
        reason: format!("{field} {value} does not fit the catalog's signed 64-bit integer"),
    })
}

pub(crate) fn optional_quantity(value: Option<u64>, field: &'static str) -> Result<Option<i64>> {
    value.map(|inner| quantity(inner, field)).transpose()
}

#[derive(Serialize, Deserialize)]
pub(crate) struct DocWire {
    format_version: u32,
    epoch: String,
    pool: String,
    membership_epoch: u64,
    seq: u64,
    members: Vec<MemberWire>,
    objects: Vec<SnapshotObjectWire>,
    journal: Vec<JournalWire>,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct SnapshotObjectWire {
    object: ObjectWire,
    locations: Vec<LocationWire>,
}

impl SnapshotObjectWire {
    /// One object with its copies, as the writer streams it: the caller has the row
    /// and the copies, this is what puts them on the wire.
    pub(crate) fn new(object: &ObjectRow, locations: &[LocationRow]) -> Self {
        Self {
            object: ObjectWire::from(object),
            locations: locations.iter().map(LocationWire::from).collect(),
        }
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct MemberWire {
    id: String,
    provider: String,
    endpoint: String,
    region: String,
    bucket: String,
    prefix: String,
    mode: String,
    weight: u32,
    capacity_limit: Option<u64>,
    failure_domain: String,
    health: String,
    lifecycle: String,
    health_at_ms: Option<u64>,
    added_at_ms: u64,
    detached_at_ms: Option<u64>,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct ObjectWire {
    key: String,
    size: u64,
    version: u64,
    checksum: Option<Checksum>,
    content_type: Option<String>,
    created_at_ms: u64,
    modified_at_ms: u64,
    state: ObjectState,
    deleted_at_ms: Option<u64>,
    copies_expected: u8,
    origin: ObjectOrigin,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct LocationWire {
    object_key: String,
    member_id: String,
    physical_key: String,
    key_digest: Option<String>,
    endpoint_fingerprint: Option<String>,
    member_etag: Option<String>,
    member_size: Option<u64>,
    role: LocationRole,
    state: LocationState,
    verified_at_ms: Option<u64>,
    written_at_ms: u64,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct JournalWire {
    seq: u64,
    op: JournalOp,
    object_key: String,
    src_member: Option<String>,
    dst_member: Option<String>,
    src_physical: Option<String>,
    dst_physical: Option<String>,
    expected_version: Option<u64>,
    bytes: Option<u64>,
    checksum: Option<Checksum>,
    state: JournalState,
    attempts: u32,
    created_at_ms: u64,
    touched_at_ms: u64,
    detail: Option<String>,
}

// the row structs in `model` are mappers, not a wire format: a snapshot is read by
// a build that may not have this one's in-memory shape, so the field names are
// spelled here on purpose. a field added to a row breaks this file's compile, which
// is the point.

impl From<&SnapshotDoc> for DocWire {
    fn from(doc: &SnapshotDoc) -> Self {
        Self {
            format_version: doc.format_version,
            epoch: doc.epoch.clone(),
            pool: doc.pool.clone(),
            membership_epoch: doc.membership_epoch,
            seq: doc.seq,
            members: doc.members.iter().map(MemberWire::from).collect(),
            objects: doc
                .objects
                .iter()
                .map(|entry| SnapshotObjectWire {
                    object: ObjectWire::from(&entry.object),
                    locations: entry.locations.iter().map(LocationWire::from).collect(),
                })
                .collect(),
            journal: doc.journal.iter().map(JournalWire::from).collect(),
        }
    }
}

impl From<DocWire> for SnapshotDoc {
    fn from(wire: DocWire) -> Self {
        Self {
            format_version: wire.format_version,
            epoch: wire.epoch,
            pool: wire.pool,
            membership_epoch: wire.membership_epoch,
            seq: wire.seq,
            members: wire.members.into_iter().map(MemberRow::from).collect(),
            objects: wire
                .objects
                .into_iter()
                .map(|entry| SnapshotObject {
                    object: ObjectRow::from(entry.object),
                    locations: entry.locations.into_iter().map(LocationRow::from).collect(),
                })
                .collect(),
            journal: wire.journal.into_iter().map(JournalRow::from).collect(),
        }
    }
}

/// A snapshot is serialised through its wire form, so the streamed writer and this
/// one cannot spell the document differently.
impl Serialize for SnapshotDoc {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        DocWire::from(self).serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for SnapshotDoc {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        Ok(DocWire::deserialize(deserializer)?.into())
    }
}

impl From<&MemberRow> for MemberWire {
    fn from(row: &MemberRow) -> Self {
        Self {
            id: row.id.clone(),
            provider: row.provider.clone(),
            endpoint: row.endpoint.clone(),
            region: row.region.clone(),
            bucket: row.bucket.clone(),
            prefix: row.prefix.clone(),
            mode: row.mode.clone(),
            weight: row.weight,
            capacity_limit: row.capacity_limit,
            failure_domain: row.failure_domain.clone(),
            health: row.health.clone(),
            lifecycle: row.lifecycle.clone(),
            health_at_ms: row.health_at_ms,
            added_at_ms: row.added_at_ms,
            detached_at_ms: row.detached_at_ms,
        }
    }
}

impl From<MemberWire> for MemberRow {
    fn from(wire: MemberWire) -> Self {
        Self {
            id: wire.id,
            provider: wire.provider,
            endpoint: wire.endpoint,
            region: wire.region,
            bucket: wire.bucket,
            prefix: wire.prefix,
            mode: wire.mode,
            weight: wire.weight,
            capacity_limit: wire.capacity_limit,
            failure_domain: wire.failure_domain,
            health: wire.health,
            lifecycle: wire.lifecycle,
            health_at_ms: wire.health_at_ms,
            added_at_ms: wire.added_at_ms,
            detached_at_ms: wire.detached_at_ms,
        }
    }
}

impl From<&ObjectRow> for ObjectWire {
    fn from(row: &ObjectRow) -> Self {
        Self {
            key: row.key.clone(),
            size: row.size,
            version: row.version,
            checksum: row.checksum.clone(),
            content_type: row.content_type.clone(),
            created_at_ms: row.created_at_ms,
            modified_at_ms: row.modified_at_ms,
            state: row.state,
            deleted_at_ms: row.deleted_at_ms,
            copies_expected: row.copies_expected,
            origin: row.origin,
        }
    }
}

impl From<ObjectWire> for ObjectRow {
    fn from(wire: ObjectWire) -> Self {
        Self {
            key: wire.key,
            size: wire.size,
            version: wire.version,
            checksum: wire.checksum,
            content_type: wire.content_type,
            created_at_ms: wire.created_at_ms,
            modified_at_ms: wire.modified_at_ms,
            state: wire.state,
            deleted_at_ms: wire.deleted_at_ms,
            copies_expected: wire.copies_expected,
            origin: wire.origin,
        }
    }
}

impl From<&LocationRow> for LocationWire {
    fn from(row: &LocationRow) -> Self {
        Self {
            object_key: row.object_key.clone(),
            member_id: row.member_id.clone(),
            physical_key: row.physical_key.clone(),
            key_digest: row.key_digest.clone(),
            endpoint_fingerprint: row.endpoint_fingerprint.clone(),
            member_etag: row.member_etag.clone(),
            member_size: row.member_size,
            role: row.role,
            state: row.state,
            verified_at_ms: row.verified_at_ms,
            written_at_ms: row.written_at_ms,
        }
    }
}

impl From<LocationWire> for LocationRow {
    fn from(wire: LocationWire) -> Self {
        Self {
            object_key: wire.object_key,
            member_id: wire.member_id,
            physical_key: wire.physical_key,
            key_digest: wire.key_digest,
            endpoint_fingerprint: wire.endpoint_fingerprint,
            member_etag: wire.member_etag,
            member_size: wire.member_size,
            role: wire.role,
            state: wire.state,
            verified_at_ms: wire.verified_at_ms,
            written_at_ms: wire.written_at_ms,
        }
    }
}

impl From<&JournalRow> for JournalWire {
    fn from(row: &JournalRow) -> Self {
        Self {
            seq: row.seq,
            op: row.op,
            object_key: row.object_key.clone(),
            src_member: row.src_member.clone(),
            dst_member: row.dst_member.clone(),
            src_physical: row.src_physical.clone(),
            dst_physical: row.dst_physical.clone(),
            expected_version: row.expected_version,
            bytes: row.bytes,
            checksum: row.checksum.clone(),
            state: row.state,
            attempts: row.attempts,
            created_at_ms: row.created_at_ms,
            touched_at_ms: row.touched_at_ms,
            detail: row.detail.clone(),
        }
    }
}

impl From<JournalWire> for JournalRow {
    fn from(wire: JournalWire) -> Self {
        Self {
            seq: wire.seq,
            op: wire.op,
            object_key: wire.object_key,
            src_member: wire.src_member,
            dst_member: wire.dst_member,
            src_physical: wire.src_physical,
            dst_physical: wire.dst_physical,
            expected_version: wire.expected_version,
            bytes: wire.bytes,
            checksum: wire.checksum,
            state: wire.state,
            attempts: wire.attempts,
            created_at_ms: wire.created_at_ms,
            touched_at_ms: wire.touched_at_ms,
            detail: wire.detail,
        }
    }
}
