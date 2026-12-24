//! The migration runner: ordered steps gated by `PRAGMA user_version`.
//!
//! hand-rolled on purpose (a migration crate would pin a different
//! rusqlite, and the two cannot coexist in one build). one transaction per
//! step, the version bumped inside that same transaction: a crash mid-run
//! leaves either the old version or the new one, never half a step.

use rusqlite::Connection;

use super::schema::{MIGRATIONS, SCHEMA_VERSION};
use crate::error::{MetadataError, Result};

/// `PRAGMA user_version` — the schema version the file is actually at.
pub(super) fn user_version(conn: &Connection) -> Result<i64> {
    Ok(conn.query_row("PRAGMA user_version", [], |row| row.get(0))?)
}

/// Run pending migrations, one transaction per step, gated by
/// `PRAGMA user_version`. idempotent: a db already at the current version
/// is left untouched, and re-running sees nothing to do.
pub(super) fn migrate(conn: &mut Connection) -> Result<()> {
    let mut version = user_version(conn)?;
    if version > SCHEMA_VERSION {
        return Err(MetadataError::SchemaTooNew {
            found: version,
            supported: SCHEMA_VERSION,
        });
    }
    if version < 0 {
        // a negative user_version is hand-corrupted state, not a schema
        // this build knows how to walk down from. fail loud instead of
        // indexing the migration slice with a wrapped-around cast.
        return Err(MetadataError::CorruptRow {
            table: "meta",
            id: "user_version".to_owned(),
            reason: format!("negative schema version {version}"),
        });
    }
    while version < SCHEMA_VERSION {
        let sql = MIGRATIONS[version as usize];
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        tx.execute_batch(sql)?;
        tx.pragma_update(None, "user_version", version + 1)?;
        tx.commit()?;
        version += 1;
    }
    Ok(())
}
