//! Subtree walks: which entries live under a node, whether one node is
//! under another, and the key rewrite a native rename owes its descendants.
//!
//! these run inside the caller's transaction, on the caller's connection,
//! so they stay free functions rather than methods.

use rusqlite::{Connection, params};
use s3drive_namespace::{EntryId, EntryState, IndexError, NamespaceMapper};

use super::idx;
use super::queries::path_of_on;
use crate::db::{fetch_entry_on, update_entry_on};
use crate::error::{MetadataError, Result};

/// Every id in the subtree rooted at `id`, the root included.
pub(super) fn subtree_ids_on(conn: &Connection, id: EntryId) -> Result<Vec<EntryId>> {
    // recursive CTE: sqlite walks the subtree for us, indexes do the rest
    let mut stmt = conn.prepare(
        "WITH RECURSIVE subtree(id) AS (
             SELECT ?1
             UNION ALL
             SELECT e.id FROM entries e JOIN subtree s ON e.parent_id = s.id
         ) SELECT id FROM subtree",
    )?;
    let rows = stmt.query_map(params![id.to_string()], |row| row.get::<_, String>(0))?;
    let mut out = Vec::new();
    for row in rows {
        let text = row?;
        let parsed = text
            .parse::<EntryId>()
            .map_err(|e| MetadataError::CorruptRow {
                table: "entries",
                id: text.clone(),
                reason: e.to_string(),
            })?;
        out.push(parsed);
    }
    Ok(out)
}

/// Is `ancestor` somewhere on the parent chain of `node`?
pub(super) fn is_ancestor_on(
    conn: &Connection,
    ancestor: EntryId,
    mut node: EntryId,
) -> Result<bool> {
    // bound the walk by the entry count, same trick as path_of_on: a
    // hand-corrupted parent cycle must error out, not spin forever.
    let bound: i64 = conn.query_row("SELECT COUNT(*) FROM entries", [], |row| row.get(0))?;
    for _ in 0..=bound {
        match fetch_entry_on(conn, node)? {
            Some(rec) => match rec.parent_id {
                None => return Ok(false),
                Some(parent) => {
                    if parent == ancestor {
                        return Ok(true);
                    }
                    node = parent;
                }
            },
            None => return Ok(false),
        }
    }
    idx(IndexError::InvalidState {
        id: node,
        state: EntryState::Active,
        expected: "an acyclic parent chain".to_owned(),
    })
}

/// Recompute object keys for a whole subtree on `conn` (which may be a
/// transaction). free function, not a method: callers hold the connection
/// borrowed by their transaction while this runs.
///
/// managed keys are id-shaped (`.s3drive/data/<id>`), so a path change does
/// not move them: walking the subtree would rewrite every descendant row to
/// the string it already holds. skip it — a managed rename is O(1) in rows by
/// design. the renamed entry's own new path is validated for the
/// service-prefix reservation in `rename`/`move_to`, and `check_user_path`
/// only looks at leading segments, which descendants share.
///
/// native keys *are* the path, so every descendant's key follows the rename —
/// that walk stays, and it is the honest signal the caller owes s3 copies.
pub(super) fn refresh_subtree_keys_on(
    conn: &Connection,
    mapper: &NamespaceMapper,
    root_id: EntryId,
    id: EntryId,
) -> Result<()> {
    if matches!(mapper, NamespaceMapper::Managed(_)) {
        return Ok(());
    }
    // cycle guard for the parent walk below; only the native path needs it,
    // and counting the whole table is not free — do it after the early exit.
    let bound: i64 = conn.query_row("SELECT COUNT(*) FROM entries", [], |row| row.get(0))?;
    let bound = usize::try_from(bound).unwrap_or(usize::MAX);
    let policy = mapper.case_policy();
    for node in subtree_ids_on(conn, id)? {
        let path = path_of_on(conn, root_id, node, bound)?;
        let rec = fetch_entry_on(conn, node)?
            .ok_or_else(|| MetadataError::Index(IndexError::EntryNotFound { id: node }))?;
        let key = mapper
            .entry_key(&path, rec.kind, node)
            .map_err(|e| MetadataError::Index(IndexError::from(e)))?;
        let mut updated = rec.clone();
        updated.object_key = key;
        update_entry_on(conn, &updated, &policy.comparison_key(&updated.name))?;
    }
    Ok(())
}
