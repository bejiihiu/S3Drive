//! The atomic put-commit: journal `uploading -> committed` and the entry's
//! size/revision update in one sqlite transaction.

use std::time::SystemTime;

use rusqlite::params;
use s3drive_namespace::{EntryKind, EntryRecord, EntryState, IndexError, Revision};
use uuid::Uuid;

use crate::db::{MetadataDb, fetch_entry_on, ts_to_i64};
use crate::error::{MetadataError, Result};

use super::model::{JournalOperation, fetch_required_on};
use super::state::{JournalOpType, JournalState};

pub(super) fn commit_file(
    db: &mut MetadataDb,
    id: Uuid,
    size: u64,
    revision: Revision,
    now: SystemTime,
) -> Result<(EntryRecord, JournalOperation)> {
    let size_i64 = i64::try_from(size).map_err(|_| MetadataError::CorruptRow {
        table: "entries",
        id: id.to_string(),
        reason: "size does not fit i64".to_owned(),
    })?;
    let tx = db
        .conn_mut()
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let current = fetch_required_on(&tx, id)?;
    if current.op_type != JournalOpType::Put {
        return Err(MetadataError::WrongOpType {
            id,
            op_type: current.op_type.as_str().to_owned(),
            expected: "put",
        });
    }
    if current.state != JournalState::Uploading {
        return Err(MetadataError::InvalidTransition {
            id,
            from: current.state,
            to: JournalState::Committed,
        });
    }
    // journal first, entry second: if the entry update below refuses,
    // dropping `tx` rolls this write back too. that ordering is the
    // whole atomicity story, don't "optimize" it away.
    tx.execute(
        "UPDATE journal_operations SET state = 'committed', local_etag = ?2, \
         local_version_id = ?3, updated_at = ?4 WHERE id = ?1 AND state = 'uploading'",
        params![
            id.to_string(),
            revision.etag,
            revision.version_id,
            ts_to_i64(now)?
        ],
    )?;
    let entry = fetch_entry_on(&tx, current.entry_id)?.ok_or_else(|| {
        MetadataError::Index(IndexError::EntryNotFound {
            id: current.entry_id,
        })
    })?;
    if entry.kind != EntryKind::File {
        return Err(MetadataError::Index(IndexError::InvalidState {
            id: entry.id,
            state: entry.state,
            expected: "a regular file".to_owned(),
        }));
    }
    if entry.state != EntryState::Active {
        return Err(MetadataError::Index(IndexError::InvalidState {
            id: entry.id,
            state: entry.state,
            expected: "an active file".to_owned(),
        }));
    }
    tx.execute(
        "UPDATE entries SET size = ?2, etag = ?3, version_id = ?4, \
         modified_at = ?5 WHERE id = ?1",
        params![
            entry.id.to_string(),
            size_i64,
            revision.etag,
            revision.version_id,
            ts_to_i64(now)?
        ],
    )?;
    let op = fetch_required_on(&tx, id)?;
    tx.commit()?;
    let entry = fetch_entry_on(db.conn(), current.entry_id)?.ok_or_else(|| {
        MetadataError::Index(IndexError::EntryNotFound {
            id: current.entry_id,
        })
    })?;
    Ok((entry, op))
}
