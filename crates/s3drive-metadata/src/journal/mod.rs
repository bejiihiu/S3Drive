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
//!
//! The pieces live in `state` (the state machine), `model` (the row and its
//! mapping), `transitions` (plain moves), `queries` (list/recovery scans)
//! and `commit` (the atomic put-commit). This module is the contract and the
//! thin wiring onto [`MetadataDb`].

mod commit;
mod model;
mod multipart;
mod parts;
mod queries;
mod state;
mod transitions;

#[cfg(test)]
mod tests;

use std::path::PathBuf;
use std::time::SystemTime;

use s3drive_namespace::{EntryId, EntryRecord, Revision};
use uuid::Uuid;

use crate::db::MetadataDb;
use crate::error::Result;

pub use model::JournalOperation;
pub use multipart::{MultipartProgress, PartRecord};
pub use state::{JournalOpType, JournalState};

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
    /// [`s3drive_namespace::IndexError::EntryNotFound`] if the entry does not exist,
    /// [`crate::error::MetadataError::InvalidStagingPath`] for non-UTF-8 staging paths.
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
    /// [`crate::error::MetadataError::JournalNotFound`],
    /// [`crate::error::MetadataError::InvalidTransition`] for skips/backwards moves.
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
    /// [`crate::error::MetadataError::JournalNotFound`],
    /// [`crate::error::MetadataError::InvalidStagingPath`] for non-UTF-8 paths.
    fn set_journal_staging_path(
        &mut self,
        id: Uuid,
        staging_path: Option<PathBuf>,
        now: SystemTime,
    ) -> Result<JournalOperation>;
    /// Record the multipart upload this operation now writes into, and the
    /// layout its parts were cut with. Any parts remembered from an earlier
    /// upload are dropped — a different upload id has nothing in it.
    ///
    /// # Errors
    ///
    /// [`crate::error::MetadataError::JournalNotFound`], sqlite failures.
    fn set_journal_multipart(
        &mut self,
        id: Uuid,
        upload_id: &str,
        object_size: u64,
        part_size: u64,
        now: SystemTime,
    ) -> Result<JournalOperation>;
    /// Remember one part the provider accepted, so a resumed attempt does not
    /// send it again. A record for the same part number is replaced.
    ///
    /// One row per part: the call is `O(1)` in the number of parts already
    /// recorded and returns nothing — a caller that wants the whole set reads
    /// it with [`get_journal`](Self::get_journal) once, not per part.
    ///
    /// # Errors
    ///
    /// [`crate::error::MetadataError::JournalNotFound`], sqlite failures.
    fn record_journal_part(&mut self, id: Uuid, part: &PartRecord, now: SystemTime) -> Result<()>;
    /// Forget the multipart state — the upload is aborted, expired, or
    /// superseded. Nothing about it can be resumed afterwards.
    ///
    /// # Errors
    ///
    /// [`crate::error::MetadataError::JournalNotFound`], sqlite failures.
    fn clear_journal_multipart(&mut self, id: Uuid, now: SystemTime) -> Result<JournalOperation>;
    /// The atomic put-commit: journal `uploading -> committed` (recording
    /// `revision` as the local revision) *and* the entry's size/revision
    /// update, in one transaction. either both land or neither does.
    ///
    /// # Errors
    ///
    /// [`crate::error::MetadataError::JournalNotFound`],
    /// [`crate::error::MetadataError::WrongOpType`] for delete operations,
    /// [`crate::error::MetadataError::InvalidTransition`] unless currently `uploading`,
    /// [`s3drive_namespace::IndexError::InvalidState`] if the entry is not an active file.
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
    /// [`crate::error::MetadataError::JournalNotFound`] for an unknown id, and
    /// [`crate::error::MetadataError::InvalidTransition`] (target `pending`) when the row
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
    /// [`crate::error::MetadataError::JournalNotFound`],
    /// [`crate::error::MetadataError::InvalidTransition`] if the operation is already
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
    /// cleaned operations are left alone. an operation stamped *in the
    /// future* -- a clock that ran ahead and came back -- counts as stale:
    /// it cannot be a live writer's recent touch, and leaving it invisible
    /// would park the work until wall clock caught up with the stamp.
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

impl JournalStore for MetadataDb {
    fn begin_journal(
        &mut self,
        entry_id: EntryId,
        op_type: JournalOpType,
        base_revision: Revision,
        staging_path: Option<PathBuf>,
        now: SystemTime,
    ) -> Result<JournalOperation> {
        transitions::begin_journal(self, entry_id, op_type, base_revision, staging_path, now)
    }

    fn get_journal(&self, id: Uuid) -> Result<Option<JournalOperation>> {
        queries::get_journal(self, id)
    }

    fn transition_journal(
        &mut self,
        id: Uuid,
        to: JournalState,
        now: SystemTime,
    ) -> Result<JournalOperation> {
        transitions::transition_journal(self, id, to, now)
    }

    fn set_journal_staging_path(
        &mut self,
        id: Uuid,
        staging_path: Option<PathBuf>,
        now: SystemTime,
    ) -> Result<JournalOperation> {
        transitions::set_journal_staging_path(self, id, staging_path, now)
    }

    fn set_journal_multipart(
        &mut self,
        id: Uuid,
        upload_id: &str,
        object_size: u64,
        part_size: u64,
        now: SystemTime,
    ) -> Result<JournalOperation> {
        multipart::set_journal_multipart(self, id, upload_id, object_size, part_size, now)
    }

    fn record_journal_part(&mut self, id: Uuid, part: &PartRecord, now: SystemTime) -> Result<()> {
        multipart::record_journal_part(self, id, part, now)
    }

    fn clear_journal_multipart(&mut self, id: Uuid, now: SystemTime) -> Result<JournalOperation> {
        multipart::clear_journal_multipart(self, id, now)
    }

    fn commit_file(
        &mut self,
        id: Uuid,
        size: u64,
        revision: Revision,
        now: SystemTime,
    ) -> Result<(EntryRecord, JournalOperation)> {
        commit::commit_file(self, id, size, revision, now)
    }

    fn discard_journal(&mut self, id: Uuid) -> Result<()> {
        transitions::discard_journal(self, id)
    }

    fn abandon_journal(&mut self, id: Uuid, now: SystemTime) -> Result<JournalOperation> {
        transitions::abandon_journal(self, id, now)
    }

    fn list_pending_journal(&self) -> Result<Vec<JournalOperation>> {
        queries::list_pending_journal(self)
    }

    fn recover_journal(
        &mut self,
        now: SystemTime,
        stale_before: SystemTime,
    ) -> Result<Vec<JournalOperation>> {
        queries::recover_journal(self, now, stale_before)
    }
}
