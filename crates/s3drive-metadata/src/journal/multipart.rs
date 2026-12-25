//! Multipart progress: which provider upload an operation writes into, how the
//! file was cut, and which parts the provider already accepted.
//!
//! A multipart upload is three or more calls, and a crash between any two of
//! them used to mean starting over: the upload id lived in a local variable and
//! died with the process, so the next attempt created a second upload and sent
//! every byte again. Recording the id and the accepted parts here turns that
//! into a resume: the next attempt asks the provider what it has, sends only
//! what is missing, and completes.
//!
//! The record is deliberately plain — part number, etag, size, checksum — the
//! four things a `ListParts` page can be compared against. `object_size` and
//! `part_size` are the layout the parts were cut with: a file re-cut with a
//! different part size has different boundaries, so a remembered part list is
//! not evidence about the new one.

use std::time::SystemTime;

use rusqlite::params;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::db::{MetadataDb, ts_to_i64};
use crate::error::{MetadataError, Result};

use super::model::{JournalOperation, fetch_required_on};

/// One part the provider accepted.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartRecord {
    /// Part number, 1-based and consecutive.
    pub part_number: u32,
    /// Etag the provider answered for this part, exactly as it spelled it.
    pub etag: String,
    /// Bytes this part carried.
    pub size: u64,
    /// Checksum sent with the part, in the provider's spelling (base64).
    /// Missing when the endpoint never confirmed a checksum algorithm.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checksum: Option<String>,
}

/// What a journal row knows about its multipart upload.
///
/// All-empty is the normal state for a small write (one conditional put has no
/// multipart lifecycle at all) and for an operation that has not reached the
/// upload yet.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MultipartProgress {
    /// Provider upload id, once one exists.
    pub upload_id: Option<String>,
    /// Size of the file the parts were cut from.
    pub object_size: Option<u64>,
    /// Bytes per part (the last one may be shorter).
    pub part_size: Option<u64>,
    /// Parts the provider already accepted, ascending by part number.
    pub parts: Vec<PartRecord>,
}

impl MultipartProgress {
    /// Whether there is an upload a later attempt could continue.
    #[must_use]
    pub fn is_resumable(&self) -> bool {
        self.upload_id.is_some()
    }

    /// The record for one part number, if this operation has one.
    #[must_use]
    pub fn part(&self, part_number: u32) -> Option<&PartRecord> {
        self.parts
            .iter()
            .find(|record| record.part_number == part_number)
    }

    /// Remember a part, replacing any older record for the same number (a part
    /// re-uploaded after a mismatch is the same number with a new etag).
    pub fn push(&mut self, record: PartRecord) {
        match self
            .parts
            .iter_mut()
            .find(|known| known.part_number == record.part_number)
        {
            Some(known) => *known = record,
            None => {
                self.parts.push(record);
                self.parts.sort_by_key(|known| known.part_number);
            }
        }
    }

    /// Whether the layout matches a commit of `object_size` bytes cut with
    /// `part_size`. A layout change invalidates the remembered parts: the
    /// provider holds bytes for different boundaries, and completing with them
    /// would assemble the wrong file.
    #[must_use]
    pub fn matches_layout(&self, object_size: u64, part_size: u64) -> bool {
        self.object_size == Some(object_size) && self.part_size == Some(part_size)
    }
}

/// The stored spelling of a part list (`[]` when empty).
pub(crate) fn encode_parts(parts: &[PartRecord]) -> Result<String> {
    Ok(serde_json::to_string(parts)?)
}

/// Read a stored part list. A garbage blob is a corrupt row, not an empty
/// list: silently treating it as "no parts yet" would re-upload a file the
/// provider may already have most of, and hide the damage.
pub(crate) fn decode_parts(row_id: &str, raw: &str) -> Result<Vec<PartRecord>> {
    serde_json::from_str(raw).map_err(|error| MetadataError::CorruptRow {
        table: "journal_operations",
        id: row_id.to_owned(),
        reason: format!("parts_done is not a part list: {error}"),
    })
}

/// Point an operation at a fresh multipart upload. Any parts remembered from a
/// previous upload are dropped: a new upload id has nothing in it yet.
pub(super) fn set_journal_multipart(
    db: &mut MetadataDb,
    id: Uuid,
    upload_id: &str,
    object_size: u64,
    part_size: u64,
    now: SystemTime,
) -> Result<JournalOperation> {
    let _ = fetch_required_on(db.conn(), id)?;
    let object_size = as_i64(id, "object_size", object_size)?;
    let part_size = as_i64(id, "part_size", part_size)?;
    db.conn_mut().execute(
        "UPDATE journal_operations SET upload_id = ?2, parts_done = '[]', \
         object_size = ?3, part_size = ?4, updated_at = ?5 WHERE id = ?1",
        params![
            id.to_string(),
            upload_id,
            object_size,
            part_size,
            ts_to_i64(now)?
        ],
    )?;
    fetch_required_on(db.conn(), id)
}

/// Remember one part the provider accepted. Replacing a record for the same
/// number is normal: a part re-sent after a mismatch keeps its number.
pub(super) fn record_journal_part(
    db: &mut MetadataDb,
    id: Uuid,
    part: &PartRecord,
    now: SystemTime,
) -> Result<JournalOperation> {
    let current = fetch_required_on(db.conn(), id)?;
    let mut parts = current.multipart.parts.clone();
    match parts
        .iter_mut()
        .find(|known| known.part_number == part.part_number)
    {
        Some(known) => *known = part.clone(),
        None => {
            parts.push(part.clone());
            parts.sort_by_key(|known| known.part_number);
        }
    }
    let encoded = encode_parts(&parts)?;
    db.conn_mut().execute(
        "UPDATE journal_operations SET parts_done = ?2, updated_at = ?3 WHERE id = ?1",
        params![id.to_string(), encoded, ts_to_i64(now)?],
    )?;
    fetch_required_on(db.conn(), id)
}

/// Forget the multipart state: the upload is gone (aborted, expired, or
/// superseded by a single put) and nothing about it can be resumed.
pub(super) fn clear_journal_multipart(
    db: &mut MetadataDb,
    id: Uuid,
    now: SystemTime,
) -> Result<JournalOperation> {
    let _ = fetch_required_on(db.conn(), id)?;
    db.conn_mut().execute(
        "UPDATE journal_operations SET upload_id = NULL, parts_done = '[]', \
         object_size = NULL, part_size = NULL, updated_at = ?2 WHERE id = ?1",
        params![id.to_string(), ts_to_i64(now)?],
    )?;
    fetch_required_on(db.conn(), id)
}

/// Sizes are `u64` in the model and `INTEGER` in sqlite; a value that does not
/// fit is a caller bug, said out loud instead of stored wrapped.
fn as_i64(id: Uuid, column: &str, value: u64) -> Result<i64> {
    i64::try_from(value).map_err(|_| MetadataError::CorruptRow {
        table: "journal_operations",
        id: id.to_string(),
        reason: format!("{column} {value} does not fit i64"),
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    fn part(number: u32, size: u64) -> PartRecord {
        PartRecord {
            part_number: number,
            etag: format!("\"p{number}\""),
            size,
            checksum: Some(format!("c{number}")),
        }
    }

    #[test]
    fn parts_roundtrip() {
        let parts = vec![part(1, 10), part(2, 5)];
        let text = encode_parts(&parts).unwrap();
        assert_eq!(decode_parts("row", &text).unwrap(), parts);
        assert_eq!(decode_parts("row", "[]").unwrap(), Vec::new());
    }

    #[test]
    fn a_garbage_blob_is_a_corrupt_row() {
        let error = decode_parts("row-7", "{not json}").unwrap_err();
        assert!(
            matches!(&error, MetadataError::CorruptRow { id, .. } if id == "row-7"),
            "got {error:?}"
        );
    }

    #[test]
    fn push_keeps_part_order_and_replaces_repeats() {
        let mut progress = MultipartProgress::default();
        progress.push(part(3, 1));
        progress.push(part(1, 1));
        progress.push(part(2, 1));
        assert_eq!(
            progress
                .parts
                .iter()
                .map(|record| record.part_number)
                .collect::<Vec<_>>(),
            vec![1, 2, 3]
        );

        let replaced = PartRecord {
            part_number: 2,
            etag: "\"again\"".to_owned(),
            size: 9,
            checksum: None,
        };
        progress.push(replaced.clone());
        assert_eq!(progress.parts.len(), 3, "a repeat replaces, never appends");
        assert_eq!(progress.part(2), Some(&replaced));
        assert_eq!(progress.part(4), None);
    }

    #[test]
    fn a_layout_change_invalidates_the_remembered_parts() {
        let progress = MultipartProgress {
            upload_id: Some("u1".to_owned()),
            object_size: Some(100),
            part_size: Some(10),
            parts: vec![part(1, 10)],
        };
        assert!(progress.is_resumable());
        assert!(progress.matches_layout(100, 10));
        assert!(
            !progress.matches_layout(100, 20),
            "the same bytes cut differently are different parts"
        );
        assert!(!progress.matches_layout(200, 10));
        assert!(!MultipartProgress::default().matches_layout(0, 10));
    }
}
