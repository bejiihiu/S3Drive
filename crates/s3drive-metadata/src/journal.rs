//! The transaction journal: write-ahead state for uploads.
//!
//! every file write gets a row before any bytes move:
//! `pending -> staged -> uploading -> committed -> cleaned`. after a
//! crash, whatever is not `cleaned` is unfinished business —
//! [`JournalStore::recover_journal`] finds it, bumps its retry count, and
//! hands it back to the caller to resume or redo. `committed` is the one
//! transition with a side effect on the namespace index (the entry's
//! size/revision), and that pair of writes happens in a single sqlite
//! transaction via [`JournalStore::commit_file`] so the index can never
//! claim a revision the journal does not agree with (or vice versa).

use std::fmt;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use rusqlite::{Connection, OptionalExtension, params};
use s3drive_namespace::{EntryId, EntryKind, EntryRecord, EntryState, IndexError, Revision};
use uuid::Uuid;

use crate::db::{MetadataDb, fetch_entry_on, ts_from_i64, ts_to_i64};
use crate::error::{MetadataError, Result};
use crate::staging::staging_path_text;

/// Lifecycle state of one journal operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum JournalState {
    /// Row exists, nothing staged yet.
    Pending,
    /// Staged bytes are on local disk, ready to upload.
    Staged,
    /// Upload in flight (or interrupted mid-flight).
    Uploading,
    /// Remote object confirmed; entry revision already updated if the
    /// caller used `commit_file`.
    Committed,
    /// Staging bytes cleaned up. terminal — recovery ignores these.
    Cleaned,
}

impl JournalState {
    /// The only legal next state, or `None` for the terminal state.
    #[must_use]
    pub fn next(self) -> Option<Self> {
        match self {
            Self::Pending => Some(Self::Staged),
            Self::Staged => Some(Self::Uploading),
            Self::Uploading => Some(Self::Committed),
            Self::Committed => Some(Self::Cleaned),
            Self::Cleaned => None,
        }
    }

    /// Stored text form.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Staged => "staged",
            Self::Uploading => "uploading",
            Self::Committed => "committed",
            Self::Cleaned => "cleaned",
        }
    }

    pub(crate) fn from_db(text: &str) -> Option<Self> {
        match text {
            "pending" => Some(Self::Pending),
            "staged" => Some(Self::Staged),
            "uploading" => Some(Self::Uploading),
            "committed" => Some(Self::Committed),
            "cleaned" => Some(Self::Cleaned),
            _ => None,
        }
    }
}

impl fmt::Display for JournalState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What kind of remote work a journal row tracks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum JournalOpType {
    /// Write file content to its object key.
    Put,
    /// Remove the entry's object.
    Delete,
}

impl JournalOpType {
    /// Stored text form.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Put => "put",
            Self::Delete => "delete",
        }
    }

    pub(crate) fn from_db(text: &str) -> Option<Self> {
        match text {
            "put" => Some(Self::Put),
            "delete" => Some(Self::Delete),
            _ => None,
        }
    }
}

/// One journal row, start to finish.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JournalOperation {
    /// Operation id (uuidv7, time-ordered like the journal itself).
    pub id: Uuid,
    /// Entry this operation works on.
    pub entry_id: EntryId,
    /// Object key snapshot taken at `begin` time.
    pub object_key: String,
    /// put vs delete.
    pub op_type: JournalOpType,
    /// Remote revision the entry matched when the operation began
    /// (the optimistic-concurrency base).
    pub base_revision: Revision,
    /// Remote revision after a successful put commit; `none()` before.
    pub local_revision: Revision,
    /// Local staging file path, once known.
    pub staging_path: Option<PathBuf>,
    /// Current lifecycle state.
    pub state: JournalState,
    /// How many times recovery has resurrected this operation.
    pub retry_count: u32,
    /// When the operation began.
    pub created_at: SystemTime,
    /// Last state change (or recovery bump).
    pub updated_at: SystemTime,
}

/// Journal persistence contract.
///
/// plain transitions are strict: only the immediate next state is legal,
/// `cleaned` is terminal. the one expressive transition is
/// [`commit_file`](JournalStore::commit_file), which lands
/// `uploading -> committed` and the entry's new size/revision in the same
/// sqlite transaction.
pub trait JournalStore {
    /// Open a new operation in `pending` for an existing entry. the object
    /// key is snapshotted from the entry now, so a later rename cannot
    /// retroactively rewrite what this operation was uploading to.
    ///
    /// # Errors
    ///
    /// [`IndexError::EntryNotFound`] if the entry does not exist,
    /// [`MetadataError::InvalidStagingPath`] for non-UTF-8 staging paths.
    fn begin_journal(
        &mut self,
        entry_id: EntryId,
        op_type: JournalOpType,
        base_revision: Revision,
        staging_path: Option<PathBuf>,
        now: SystemTime,
    ) -> Result<JournalOperation>;
    /// Fetch one operation by id.
    ///
    /// # Errors
    ///
    /// sqlite failures / corrupt rows.
    fn get_journal(&self, id: Uuid) -> Result<Option<JournalOperation>>;
    /// Move an operation to its next state — and only that state.
    ///
    /// # Errors
    ///
    /// [`MetadataError::JournalNotFound`],
    /// [`MetadataError::InvalidTransition`] for skips/backwards moves.
    fn transition_journal(
        &mut self,
        id: Uuid,
        to: JournalState,
        now: SystemTime,
    ) -> Result<JournalOperation>;
    /// Attach (or replace) the staging path, e.g. when pending becomes
    /// staged and the path only becomes known then.
    ///
    /// # Errors
    ///
    /// [`MetadataError::JournalNotFound`],
    /// [`MetadataError::InvalidStagingPath`] for non-UTF-8 paths.
    fn set_journal_staging_path(
        &mut self,
        id: Uuid,
        staging_path: Option<PathBuf>,
        now: SystemTime,
    ) -> Result<JournalOperation>;
    /// The atomic put-commit: journal `uploading -> committed` (recording
    /// `revision` as the local revision) *and* the entry's size/revision
    /// update, in one transaction. either both land or neither does.
    ///
    /// # Errors
    ///
    /// [`MetadataError::JournalNotFound`],
    /// [`MetadataError::WrongOpType`] for delete operations,
    /// [`MetadataError::InvalidTransition`] unless currently `uploading`,
    /// [`IndexError::InvalidState`] if the entry is not an active file.
    fn commit_file(
        &mut self,
        id: Uuid,
        size: u64,
        revision: Revision,
        now: SystemTime,
    ) -> Result<(EntryRecord, JournalOperation)>;
    /// Forget an operation that will never run. only a `pending` row may be
    /// discarded: nothing has been staged and nothing was sent, so there is
    /// no remote state to forget. a row that already reached `uploading`
    /// owns bytes somewhere and stays.
    ///
    /// # Errors
    ///
    /// [`MetadataError::JournalNotFound`] for an unknown id, and
    /// [`MetadataError::InvalidTransition`] (target `pending`) when the row
    /// already left `pending`.
    fn discard_journal(&mut self, id: Uuid) -> Result<()>;
    /// Give up on an operation whose remote work will never happen, from
    /// any non-`cleaned` state, landing it in `cleaned`.
    ///
    /// This is the one deliberate bypass of the one-step rule, and it exists
    /// because recovery has no other exit: a `pending` or `staged` operation
    /// that the user (or a policy) decides not to upload cannot legally walk
    /// the whole chain to `cleaned`, and leaving it non-`cleaned` means every
    /// future recovery sweep resurrects it forever. Callers that still owe a
    /// remote write must not call this; abandoning is for work being thrown
    /// away, not for work being skipped this round.
    ///
    /// [`discard_journal`](Self::discard_journal) is the other, narrower
    /// exit: it deletes a `pending` row outright, which is for a caller that
    /// must not leave anything behind (the delete-cancel path unfreezes a
    /// name right after). An abandoned row stays in the table as history.
    ///
    /// # Errors
    ///
    /// [`MetadataError::JournalNotFound`],
    /// [`MetadataError::InvalidTransition`] if the operation is already
    /// `cleaned`.
    fn abandon_journal(&mut self, id: Uuid, now: SystemTime) -> Result<JournalOperation>;

    /// Every operation not yet `cleaned`, oldest first — the
    /// crash-recovery to-do list.
    ///
    /// # Errors
    ///
    /// sqlite failures / corrupt rows.
    fn list_pending_journal(&self) -> Result<Vec<JournalOperation>>;
    /// Recovery sweep: every non-`cleaned` operation untouched since
    /// `stale_before` gets `retry_count += 1` and `updated_at = now`, and
    /// is returned (oldest first) for the caller to resume. fresh and
    /// cleaned operations are left alone.
    ///
    /// # Errors
    ///
    /// sqlite failures / corrupt rows.
    fn recover_journal(
        &mut self,
        now: SystemTime,
        stale_before: SystemTime,
    ) -> Result<Vec<JournalOperation>>;
}

const JOURNAL_COLUMNS: &str = "id, entry_id, object_key, op_type, base_etag, \
    base_version_id, local_etag, local_version_id, staging_path, state, \
    retry_count, created_at, updated_at";

#[derive(Debug)]
struct RawJournal {
    id: String,
    entry_id: String,
    object_key: String,
    op_type: String,
    base_etag: Option<String>,
    base_version_id: Option<String>,
    local_etag: Option<String>,
    local_version_id: Option<String>,
    staging_path: Option<String>,
    state: String,
    retry_count: i64,
    created_at: i64,
    updated_at: i64,
}

fn raw_journal(row: &rusqlite::Row<'_>) -> rusqlite::Result<RawJournal> {
    Ok(RawJournal {
        id: row.get("id")?,
        entry_id: row.get("entry_id")?,
        object_key: row.get("object_key")?,
        op_type: row.get("op_type")?,
        base_etag: row.get("base_etag")?,
        base_version_id: row.get("base_version_id")?,
        local_etag: row.get("local_etag")?,
        local_version_id: row.get("local_version_id")?,
        staging_path: row.get("staging_path")?,
        state: row.get("state")?,
        retry_count: row.get("retry_count")?,
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
    })
}

fn journal_from_raw(raw: RawJournal) -> Result<JournalOperation> {
    let corrupt = |reason: String| MetadataError::CorruptRow {
        table: "journal_operations",
        id: raw.id.clone(),
        reason,
    };
    let id = Uuid::parse_str(&raw.id).map_err(|e| corrupt(e.to_string()))?;
    let entry_id = raw
        .entry_id
        .parse::<EntryId>()
        .map_err(|e| corrupt(e.to_string()))?;
    let op_type = JournalOpType::from_db(&raw.op_type)
        .ok_or_else(|| corrupt(format!("unknown op_type {:?}", raw.op_type)))?;
    let state = JournalState::from_db(&raw.state)
        .ok_or_else(|| corrupt(format!("unknown state {:?}", raw.state)))?;
    let retry_count =
        u32::try_from(raw.retry_count).map_err(|_| corrupt("negative retry_count".to_owned()))?;
    Ok(JournalOperation {
        id,
        entry_id,
        object_key: raw.object_key,
        op_type,
        base_revision: Revision {
            etag: raw.base_etag,
            version_id: raw.base_version_id,
        },
        local_revision: Revision {
            etag: raw.local_etag,
            version_id: raw.local_version_id,
        },
        staging_path: raw.staging_path.map(PathBuf::from),
        state,
        retry_count,
        created_at: ts_from_i64(raw.created_at),
        updated_at: ts_from_i64(raw.updated_at),
    })
}

pub(crate) fn fetch_journal_on(conn: &Connection, id: Uuid) -> Result<Option<JournalOperation>> {
    let sql = format!("SELECT {JOURNAL_COLUMNS} FROM journal_operations WHERE id = ?1");
    let raw = conn
        .query_row(&sql, params![id.to_string()], raw_journal)
        .optional()?;
    raw.map(journal_from_raw).transpose()
}

fn fetch_required_on(conn: &Connection, id: Uuid) -> Result<JournalOperation> {
    fetch_journal_on(conn, id)?.ok_or(MetadataError::JournalNotFound { id })
}

/// Stored text form of an optional staging path. non-UTF-8 paths are an
/// error here, same as in the staging registry — silently lossy-converting
/// a recovery path would point recovery at the wrong file.
fn staging_text(path: Option<&Path>) -> Result<Option<String>> {
    path.map(staging_path_text).transpose()
}

impl JournalStore for MetadataDb {
    fn begin_journal(
        &mut self,
        entry_id: EntryId,
        op_type: JournalOpType,
        base_revision: Revision,
        staging_path: Option<PathBuf>,
        now: SystemTime,
    ) -> Result<JournalOperation> {
        let entry = fetch_entry_on(self.conn(), entry_id)?
            .ok_or_else(|| MetadataError::Index(IndexError::EntryNotFound { id: entry_id }))?;
        let staging_text = staging_text(staging_path.as_deref())?;
        let op = JournalOperation {
            id: Uuid::now_v7(),
            entry_id,
            object_key: entry.object_key,
            op_type,
            base_revision,
            local_revision: Revision::none(),
            staging_path,
            state: JournalState::Pending,
            retry_count: 0,
            created_at: now,
            updated_at: now,
        };
        self.conn_mut().execute(
            "INSERT INTO journal_operations(id, entry_id, object_key, op_type, \
             base_etag, base_version_id, local_etag, local_version_id, \
             staging_path, state, retry_count, created_at, updated_at) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, NULL, NULL, ?7, 'pending', 0, ?8, ?8)",
            params![
                op.id.to_string(),
                entry_id.to_string(),
                op.object_key,
                op_type.as_str(),
                op.base_revision.etag,
                op.base_revision.version_id,
                staging_text,
                ts_to_i64(now)?,
            ],
        )?;
        Ok(op)
    }

    fn get_journal(&self, id: Uuid) -> Result<Option<JournalOperation>> {
        fetch_journal_on(self.conn(), id)
    }

    fn transition_journal(
        &mut self,
        id: Uuid,
        to: JournalState,
        now: SystemTime,
    ) -> Result<JournalOperation> {
        let current = fetch_required_on(self.conn(), id)?;
        if current.state.next() != Some(to) {
            return Err(MetadataError::InvalidTransition {
                id,
                from: current.state,
                to,
            });
        }
        self.conn_mut().execute(
            "UPDATE journal_operations SET state = ?2, updated_at = ?3 \
             WHERE id = ?1 AND state = ?4",
            params![
                id.to_string(),
                to.as_str(),
                ts_to_i64(now)?,
                current.state.as_str()
            ],
        )?;
        fetch_required_on(self.conn(), id)
    }

    fn set_journal_staging_path(
        &mut self,
        id: Uuid,
        staging_path: Option<PathBuf>,
        now: SystemTime,
    ) -> Result<JournalOperation> {
        let _ = fetch_required_on(self.conn(), id)?;
        let staging_text = staging_text(staging_path.as_deref())?;
        self.conn_mut().execute(
            "UPDATE journal_operations SET staging_path = ?2, updated_at = ?3 WHERE id = ?1",
            params![id.to_string(), staging_text, ts_to_i64(now)?],
        )?;
        fetch_required_on(self.conn(), id)
    }

    fn commit_file(
        &mut self,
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
        let tx = self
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
        let entry = fetch_entry_on(self.conn(), current.entry_id)?.ok_or_else(|| {
            MetadataError::Index(IndexError::EntryNotFound {
                id: current.entry_id,
            })
        })?;
        Ok((entry, op))
    }

    fn discard_journal(&mut self, id: Uuid) -> Result<()> {
        let current = fetch_required_on(self.conn(), id)?;
        if current.state != JournalState::Pending {
            return Err(MetadataError::InvalidTransition {
                id,
                from: current.state,
                to: JournalState::Pending,
            });
        }
        self.conn_mut().execute(
            "DELETE FROM journal_operations WHERE id = ?1 AND state = 'pending'",
            params![id.to_string()],
        )?;
        Ok(())
    }

    fn abandon_journal(&mut self, id: Uuid, now: SystemTime) -> Result<JournalOperation> {
        let current = fetch_required_on(self.conn(), id)?;
        if current.state == JournalState::Cleaned {
            return Err(MetadataError::InvalidTransition {
                id,
                from: current.state,
                to: JournalState::Cleaned,
            });
        }
        self.conn_mut().execute(
            "UPDATE journal_operations SET state = 'cleaned', updated_at = ?2 \
             WHERE id = ?1 AND state <> 'cleaned'",
            params![id.to_string(), ts_to_i64(now)?],
        )?;
        fetch_required_on(self.conn(), id)
    }

    fn list_pending_journal(&self) -> Result<Vec<JournalOperation>> {
        let sql = format!(
            "SELECT {JOURNAL_COLUMNS} FROM journal_operations \
             WHERE state <> 'cleaned' ORDER BY created_at ASC, id ASC"
        );
        let mut stmt = self.conn().prepare(&sql)?;
        let rows = stmt.query_map([], raw_journal)?;
        let mut out = Vec::new();
        for row in rows {
            out.push(journal_from_raw(row?)?);
        }
        Ok(out)
    }

    fn recover_journal(
        &mut self,
        now: SystemTime,
        stale_before: SystemTime,
    ) -> Result<Vec<JournalOperation>> {
        let stale_i64 = ts_to_i64(stale_before)?;
        let now_i64 = ts_to_i64(now)?;
        let tx = self
            .conn_mut()
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let pending = {
            let sql = format!(
                "SELECT {JOURNAL_COLUMNS} FROM journal_operations \
                 WHERE state <> 'cleaned' AND updated_at < ?1 \
                 ORDER BY created_at ASC, id ASC"
            );
            let mut stmt = tx.prepare(&sql)?;
            let rows = stmt.query_map(params![stale_i64], raw_journal)?;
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
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::db::MetadataDb;
    use crate::namespace_store::NamespaceStore;
    use s3drive_namespace::{EntryId, EntryState, NamespaceMode, Revision};

    fn ts(secs: u64) -> SystemTime {
        SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(secs)
    }

    fn test_db(tag: &str) -> (MetadataDb, std::path::PathBuf) {
        let nanos = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let path = std::env::temp_dir().join(format!(
            "s3drive-metadata-test-journal-{tag}-{}-{nanos}.db",
            std::process::id()
        ));
        let db = MetadataDb::open(
            &path,
            NamespaceMode::Managed(Default::default()),
            ts(1_000_000_000),
        )
        .unwrap();
        (db, path)
    }

    fn cleanup(path: &std::path::Path) {
        let _ = std::fs::remove_file(path);
        let _ = std::fs::remove_file(path.with_extension("db-wal"));
        let _ = std::fs::remove_file(path.with_extension("db-shm"));
    }

    fn put_file(db: &mut MetadataDb, name: &str, now: SystemTime) -> EntryId {
        let root = db.root_id();
        let rec = db
            .create_file(root, name, 0, Revision::none(), now)
            .unwrap();
        rec.id
    }

    #[test]
    fn abandon_lands_in_cleaned_from_any_live_state() {
        let (mut db, path) = test_db("abandon");
        let file_id = put_file(&mut db, "a.txt", ts(1));

        // pending -> cleaned in one hop
        let pending = db
            .begin_journal(file_id, JournalOpType::Put, Revision::none(), None, ts(10))
            .unwrap();
        let abandoned = db.abandon_journal(pending.id, ts(11)).unwrap();
        assert_eq!(abandoned.state, JournalState::Cleaned);

        // staged -> cleaned too (the discard-staged path)
        let staged = db
            .begin_journal(file_id, JournalOpType::Put, Revision::none(), None, ts(20))
            .unwrap();
        let _ = db
            .transition_journal(staged.id, JournalState::Staged, ts(21))
            .unwrap();
        let abandoned = db.abandon_journal(staged.id, ts(22)).unwrap();
        assert_eq!(abandoned.state, JournalState::Cleaned);

        // abandoned ops drop out of the recovery to-do list
        assert!(db.list_pending_journal().unwrap().is_empty());

        // cleaning twice is a caller bug, not a silent no-op
        let err = db.abandon_journal(pending.id, ts(30)).unwrap_err();
        assert!(
            matches!(err, MetadataError::InvalidTransition { .. }),
            "got {err:?}"
        );
        cleanup(&path);
    }

    #[test]
    fn transition_only_advances_one_step() {
        let (mut db, path) = test_db("transition");
        let file_id = put_file(&mut db, "a.txt", ts(1));
        let op = db
            .begin_journal(file_id, JournalOpType::Put, Revision::none(), None, ts(1))
            .unwrap();
        assert_eq!(op.state, JournalState::Pending);

        let op = db
            .transition_journal(op.id, JournalState::Staged, ts(2))
            .unwrap();
        assert_eq!(op.state, JournalState::Staged);

        // skipping staged -> committed is illegal
        let err = db
            .transition_journal(op.id, JournalState::Committed, ts(3))
            .unwrap_err();
        assert!(
            matches!(err, MetadataError::InvalidTransition { .. }),
            "got {err:?}"
        );
        // going backwards is illegal too
        let err = db
            .transition_journal(op.id, JournalState::Pending, ts(4))
            .unwrap_err();
        assert!(
            matches!(err, MetadataError::InvalidTransition { .. }),
            "got {err:?}"
        );
        cleanup(&path);
    }

    #[test]
    fn transition_unknown_id_is_not_found() {
        let (mut db, path) = test_db("unknown");
        let err = db
            .transition_journal(uuid::Uuid::nil(), JournalState::Staged, ts(1))
            .unwrap_err();
        assert!(
            matches!(err, MetadataError::JournalNotFound { .. }),
            "got {err:?}"
        );
        cleanup(&path);
    }

    #[test]
    fn recover_bumps_retry_count_for_stale_ops_only() {
        let (mut db, path) = test_db("recover");
        let file_id = put_file(&mut db, "a.txt", ts(1));

        // stale operation: updated long ago
        let old = db
            .begin_journal(file_id, JournalOpType::Put, Revision::none(), None, ts(100))
            .unwrap();
        let old_id = old.id;

        // fresh operation: updated just now
        let fresh = db
            .begin_journal(
                file_id,
                JournalOpType::Put,
                Revision::none(),
                None,
                ts(1000),
            )
            .unwrap();
        let fresh_id = fresh.id;

        // cleaned operation: terminal, recovery ignores it
        let _cleaned = db
            .begin_journal(
                file_id,
                JournalOpType::Put,
                Revision::none(),
                None,
                ts(1000),
            )
            .unwrap();
        let cleaned_id = _cleaned.id;
        let _cleaned = db
            .transition_journal(cleaned_id, JournalState::Staged, ts(1001))
            .unwrap();
        let _ = db
            .transition_journal(cleaned_id, JournalState::Uploading, ts(1002))
            .unwrap();
        let _ = db
            .transition_journal(cleaned_id, JournalState::Committed, ts(1003))
            .unwrap();
        let _ = db
            .transition_journal(cleaned_id, JournalState::Cleaned, ts(1004))
            .unwrap();

        // anything older than ts(500) is stale: old (ts 100) qualifies,
        // fresh (ts 1000) and cleaned (ts 1004) do not.
        let recovered = db.recover_journal(ts(2000), ts(500)).unwrap();
        let recovered_ids: Vec<_> = recovered.iter().map(|o| o.id).collect();
        assert!(recovered_ids.contains(&old_id), "stale op is recovered");
        assert!(
            !recovered_ids.contains(&fresh_id),
            "fresh op is not recovered"
        );
        assert!(
            !recovered_ids.contains(&cleaned_id),
            "cleaned op is not recovered"
        );

        let old_again = db.get_journal(old_id).unwrap().unwrap();
        assert_eq!(old_again.retry_count, 1, "retry count bumped");
        let fresh_again = db.get_journal(fresh_id).unwrap().unwrap();
        assert_eq!(fresh_again.retry_count, 0, "fresh op untouched");
        cleanup(&path);
    }

    #[test]
    fn commit_file_updates_entry_and_journal_together() {
        let (mut db, path) = test_db("commit");
        let file_id = put_file(&mut db, "a.txt", ts(1));

        let op = db
            .begin_journal(file_id, JournalOpType::Put, Revision::none(), None, ts(10))
            .unwrap();
        let op_id = op.id;
        let _ = db
            .transition_journal(op_id, JournalState::Staged, ts(20))
            .unwrap();
        let _ = db
            .transition_journal(op_id, JournalState::Uploading, ts(30))
            .unwrap();

        let new_rev = Revision::new(Some("\"etag-2\""), Some("v2"));
        let (entry, op) = db.commit_file(op_id, 42, new_rev.clone(), ts(40)).unwrap();
        assert_eq!(entry.size, 42);
        assert_eq!(entry.revision.etag.as_deref(), Some("etag-2"));
        assert_eq!(op.state, JournalState::Committed);
        assert_eq!(
            op.local_revision.etag.as_deref(),
            Some("etag-2"),
            "journal records the local revision"
        );

        // re-read the entry to confirm it persisted
        let entry_again = db.get_entry(file_id).unwrap().unwrap();
        assert_eq!(entry_again.size, 42);
        assert_eq!(entry_again.revision.etag.as_deref(), Some("etag-2"));
        cleanup(&path);
    }

    #[test]
    fn commit_file_requires_put_op_and_uploading_state() {
        let (mut db, path) = test_db("commit-bad");
        let file_id = put_file(&mut db, "a.txt", ts(1));

        // delete operation: commit_file is wrong op type
        let del_op = db
            .begin_journal(
                file_id,
                JournalOpType::Delete,
                Revision::none(),
                None,
                ts(10),
            )
            .unwrap();
        let err = db
            .commit_file(del_op.id, 42, Revision::none(), ts(20))
            .unwrap_err();
        assert!(
            matches!(err, MetadataError::WrongOpType { .. }),
            "got {err:?}"
        );

        // put operation but not yet uploading: wrong state
        let put_op = db
            .begin_journal(file_id, JournalOpType::Put, Revision::none(), None, ts(10))
            .unwrap();
        let err = db
            .commit_file(put_op.id, 42, Revision::none(), ts(20))
            .unwrap_err();
        assert!(
            matches!(err, MetadataError::InvalidTransition { .. }),
            "got {err:?}"
        );
        cleanup(&path);
    }

    #[test]
    fn commit_file_rolls_back_on_bad_entry() {
        let (mut db, path) = test_db("rollback");
        let file_id = put_file(&mut db, "a.txt", ts(1));

        let op = db
            .begin_journal(file_id, JournalOpType::Put, Revision::none(), None, ts(10))
            .unwrap();
        let op_id = op.id;
        let _ = db
            .transition_journal(op_id, JournalState::Staged, ts(20))
            .unwrap();
        let _ = db
            .transition_journal(op_id, JournalState::Uploading, ts(30))
            .unwrap();

        // mark the entry delete-pending so commit_file's entry update refuses
        let _ = db.delete(file_id, ts(35)).unwrap();

        let err = db
            .commit_file(op_id, 42, Revision::none(), ts(40))
            .unwrap_err();
        assert!(
            matches!(err, crate::error::MetadataError::Index(_)),
            "got {err:?}"
        );

        // both the journal state and the entry must be unchanged: the whole
        // transaction rolled back.
        let op_again = db.get_journal(op_id).unwrap().unwrap();
        assert_eq!(op_again.state, JournalState::Uploading);
        let entry_again = db.get_entry(file_id).unwrap().unwrap();
        assert_eq!(entry_again.state, EntryState::DeletePending);
        cleanup(&path);
    }
}
