//! Read-side journal queries: one row by id, the recovery to-do list, and
//! the recovery sweep itself.

use std::time::SystemTime;

use rusqlite::params;
use uuid::Uuid;

use crate::db::{MetadataDb, ts_to_i64};
use crate::error::Result;

use super::model::{
    JOURNAL_COLUMNS, JournalOperation, fetch_journal_on, journal_from_raw, raw_journal,
};

pub(super) fn get_journal(db: &MetadataDb, id: Uuid) -> Result<Option<JournalOperation>> {
    fetch_journal_on(db.conn(), id)
}

pub(super) fn list_pending_journal(db: &MetadataDb) -> Result<Vec<JournalOperation>> {
    let sql = format!(
        "SELECT {JOURNAL_COLUMNS} FROM journal_operations \
         WHERE state <> 'cleaned' ORDER BY created_at ASC, id ASC"
    );
    let mut stmt = db.conn().prepare(&sql)?;
    let rows = stmt.query_map([], raw_journal)?;
    let mut out = Vec::new();
    for row in rows {
        out.push(journal_from_raw(row?)?);
    }
    Ok(out)
}

pub(super) fn recover_journal(
    db: &mut MetadataDb,
    now: SystemTime,
    stale_before: SystemTime,
) -> Result<Vec<JournalOperation>> {
    let stale_i64 = ts_to_i64(stale_before)?;
    let now_i64 = ts_to_i64(now)?;
    let tx = db
        .conn_mut()
        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let pending = {
        // freshness is a guard against racing a live writer: a row touched
        // `min_age` ago or more is nobody's in-flight work. a stamp *ahead*
        // of our clock is the opposite failure -- a clock that ran ahead and
        // came back leaves operations that will never be "old enough", for as
        // long as the skew lasts -- and a writer reading this clock cannot
        // have touched such a row. so a future stamp is recovered too, on the
        // same footing as a stale one.
        let sql = format!(
            "SELECT {JOURNAL_COLUMNS} FROM journal_operations \
             WHERE state <> 'cleaned' AND (updated_at < ?1 OR updated_at > ?2) \
             ORDER BY created_at ASC, id ASC"
        );
        let mut stmt = tx.prepare(&sql)?;
        let rows = stmt.query_map(params![stale_i64, now_i64], raw_journal)?;
        let mut collected = Vec::new();
        for row in rows {
            collected.push(row?);
        }
        collected
    };
    let mut recovered = Vec::with_capacity(pending.len());
    for raw in &pending {
        tx.execute(
            "UPDATE journal_operations SET retry_count = retry_count + 1, \
             updated_at = ?2 WHERE id = ?1",
            params![raw.id, now_i64],
        )?;
    }
    tx.commit()?;
    for raw in pending {
        let mut op = journal_from_raw(raw)?;
        op.retry_count = op.retry_count.saturating_add(1);
        op.updated_at = now;
        recovered.push(op);
    }
    Ok(recovered)
}
