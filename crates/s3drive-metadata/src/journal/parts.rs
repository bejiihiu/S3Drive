//! The parts one multipart upload has landed, one row each.
//!
//! A part list used to be a JSON array on the operation row (`parts_done`), and
//! recording part N meant reading the array, appending, re-encoding and writing
//! it back: every part cost a write as large as the list it grew. A 10 000-part
//! object rewrote ~5.7 GB of JSON in total, and the last single update was over
//! a megabyte for one etag. One row per part (`journal_parts`, schema v4) makes
//! recording a part one upsert of ~60 bytes, reading the set one SELECT, and
//! dropping the set one DELETE. The old column stays behind, emptied by the
//! migration, so an old database cannot answer from a stale list.
//!
//! The rows are a *hint*, not the truth: a resume compares them against the
//! provider's `ListParts` and re-sends whatever does not match. Losing a row
//! costs a re-upload of one part; gaining a wrong one is caught by the compare.

use std::collections::HashMap;

use rusqlite::{Connection, params, params_from_iter};
use uuid::Uuid;

use crate::error::{MetadataError, Result};

use super::multipart::PartRecord;

/// How many operation ids go into one `IN (...)` list. Well under sqlite's
/// variable limit, and a recovery list is normally far shorter than this.
const ID_CHUNK: usize = 256;

/// Part sizes are `u64` in the model and `INTEGER` in sqlite (rusqlite's
/// `u64` support is behind a feature this workspace does not enable), so the
/// two conversions are spelled out: a size that does not fit is said out loud
/// instead of stored wrapped.
fn size_to_sql(size: u64) -> Result<i64> {
    i64::try_from(size).map_err(|_| MetadataError::CorruptRow {
        table: "journal_parts",
        id: "size".to_owned(),
        reason: format!("part size {size} does not fit i64"),
    })
}

fn size_from_sql(raw: i64) -> rusqlite::Result<u64> {
    u64::try_from(raw).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(1, raw))
}

/// One part row, by column name (both queries below select the same names).
fn part_record(row: &rusqlite::Row<'_>) -> rusqlite::Result<PartRecord> {
    Ok(PartRecord {
        part_number: row.get("part_number")?,
        etag: row.get("etag")?,
        size: size_from_sql(row.get("size")?)?,
        checksum: row.get("checksum")?,
    })
}

/// Every part of one operation, ascending by part number.
pub(super) fn fetch_on(conn: &Connection, op_id: Uuid) -> Result<Vec<PartRecord>> {
    let mut stmt = conn.prepare(
        "SELECT part_number, etag, size, checksum FROM journal_parts \
         WHERE op_id = ?1 ORDER BY part_number",
    )?;
    let rows = stmt.query_map(params![op_id.to_string()], part_record)?;
    let mut parts = Vec::new();
    for row in rows {
        parts.push(row?);
    }
    Ok(parts)
}

/// The parts of several operations at once, keyed by operation id. The recovery
/// scans need this: one query for the whole to-do list, not one per operation.
pub(super) fn by_op(conn: &Connection, ids: &[String]) -> Result<HashMap<String, Vec<PartRecord>>> {
    let mut out: HashMap<String, Vec<PartRecord>> = HashMap::new();
    for chunk in ids.chunks(ID_CHUNK) {
        let placeholders = vec!["?"; chunk.len()].join(", ");
        let sql = format!(
            "SELECT op_id, part_number, etag, size, checksum FROM journal_parts \
             WHERE op_id IN ({placeholders}) ORDER BY op_id, part_number"
        );
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(params_from_iter(chunk.iter()), |row| {
            Ok((row.get::<_, String>("op_id")?, part_record(row)?))
        })?;
        for row in rows {
            let (op_id, record) = row?;
            out.entry(op_id).or_default().push(record);
        }
    }
    Ok(out)
}

/// Remember one part. A part re-sent after an etag mismatch keeps its number,
/// so the row is replaced, never duplicated.
pub(super) fn upsert_on(conn: &Connection, op_id: Uuid, part: &PartRecord) -> Result<()> {
    conn.prepare(
        "INSERT INTO journal_parts(op_id, part_number, etag, size, checksum) \
         VALUES (?1, ?2, ?3, ?4, ?5) \
         ON CONFLICT(op_id, part_number) DO UPDATE SET \
           etag = excluded.etag, size = excluded.size, checksum = excluded.checksum",
    )?
    .execute(params![
        op_id.to_string(),
        part.part_number,
        part.etag,
        size_to_sql(part.size)?,
        part.checksum
    ])?;
    Ok(())
}

/// Forget every part of one operation — its upload is gone or replaced, so
/// nothing it holds is evidence about the next one.
pub(super) fn delete_on(conn: &Connection, op_id: Uuid) -> Result<()> {
    conn.prepare("DELETE FROM journal_parts WHERE op_id = ?1")?
        .execute(params![op_id.to_string()])?;
    Ok(())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use std::time::SystemTime;

    use s3drive_namespace::{NamespaceMode, Revision};

    use crate::db::MetadataDb;
    use crate::journal::JournalStore;

    use super::*;

    fn part(number: u32, size: u64) -> PartRecord {
        PartRecord {
            part_number: number,
            etag: format!("\"p{number}\""),
            size,
            checksum: Some(format!("c{number}")),
        }
    }

    /// The reads a recovery pass makes: one operation's parts by id, and a
    /// whole list of operations in one query.
    #[test]
    fn parts_are_read_back_per_operation_and_in_bulk() {
        let mut db = MetadataDb::open_in_memory(
            NamespaceMode::Managed(Default::default()),
            SystemTime::UNIX_EPOCH,
        )
        .unwrap();
        let now = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(10);
        let first = db
            .begin_journal(
                db.root_id(),
                crate::journal::JournalOpType::Put,
                Revision::none(),
                None,
                now,
            )
            .unwrap();
        let second = db
            .begin_journal(
                db.root_id(),
                crate::journal::JournalOpType::Put,
                Revision::none(),
                None,
                now,
            )
            .unwrap();
        db.set_journal_multipart(first.id, "u1", 20, 5, now)
            .unwrap();
        db.set_journal_multipart(second.id, "u2", 10, 5, now)
            .unwrap();

        upsert_on(db.conn(), first.id, &part(2, 5)).unwrap();
        upsert_on(db.conn(), first.id, &part(1, 5)).unwrap();
        upsert_on(db.conn(), second.id, &part(1, 10)).unwrap();

        assert_eq!(
            fetch_on(db.conn(), first.id).unwrap(),
            vec![part(1, 5), part(2, 5)],
            "ascending, whatever order they arrived in"
        );
        assert!(fetch_on(db.conn(), second.id).unwrap().len() == 1);

        let ids = vec![
            first.id.to_string(),
            second.id.to_string(),
            Uuid::nil().to_string(),
        ];
        let grouped = by_op(db.conn(), &ids).unwrap();
        assert_eq!(grouped.get(&first.id.to_string()).map(Vec::len), Some(2));
        assert_eq!(
            grouped.get(&second.id.to_string()),
            Some(&vec![part(1, 10)])
        );
        assert_eq!(grouped.get(&Uuid::nil().to_string()), None);

        delete_on(db.conn(), first.id).unwrap();
        assert!(fetch_on(db.conn(), first.id).unwrap().is_empty());
    }
}
