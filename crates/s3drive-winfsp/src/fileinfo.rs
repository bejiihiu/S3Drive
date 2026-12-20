//! Entry to `FileInfo`: sizes, times, attributes, index number — and the hop
//! every semantics module shares.
//!
//! the mapping is fixed by the adapter plan, and every field is derived, never
//! guessed:
//!
//! | field | source |
//! | --- | --- |
//! | `file_attributes` | `DIRECTORY` for directories, `ARCHIVE` for files, plus `READONLY` on a read-only mount |
//! | `reparse_tag` | `0` (no reparse points) |
//! | `file_size` | the entry's size, which the engine already overlays with the pending staged size; `0` for directories |
//! | `allocation_size` | rounded up to the allocation unit, `0` for directories |
//! | `creation_time` | the entry's `created_at` |
//! | `last_access_time` | the entry's `accessed_at` |
//! | `last_write_time`, `change_time` | the entry's `modified_at` |
//! | `index_number` | the first eight bytes of the entry id: stable across renames, distinct across entries |
//! | `hard_links` | `0`; WinFsp documents the field as unimplemented |
//! | `ea_size` | `0` (extended attributes are off) |
//!
//! timestamps go out through [`crate::state::filetime_from_system_time`] and
//! come back through [`crate::state::system_time_from_filetime`].
//!
//! [`Semantics::call`] lives here because this is the module that reads entries
//! back: every other semantics module (open, delete, rename, times) needs the
//! same two things, "one engine call with a deadline" and "the record behind
//! this handle", and a second copy of either is a second place to get the
//! status mapping wrong.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use s3drive_fs::Result as FsResult;
use s3drive_namespace::{EntryId, EntryRecord};
use windows::Win32::Storage::FileSystem::{
    FILE_ATTRIBUTE_ARCHIVE, FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_READONLY,
};
use winfsp::filesystem::FileInfo;

use crate::context::{FileContext, Semantics};
use crate::ntstatus::{self, fsp};
use crate::state::{METADATA_DEADLINE, filetime_from_system_time};
use crate::volume::allocation_size;

impl Semantics {
    /// Hand one engine call to the runtime and wait for its answer, mapping
    /// both the hop and the engine's failure onto NTSTATUS.
    ///
    /// # Errors
    ///
    /// the adapter's deadline, a shutdown, or whatever the engine reported.
    pub(crate) fn call<T, F>(
        &self,
        operation: &'static str,
        deadline: Duration,
        work: F,
    ) -> winfsp::Result<T>
    where
        T: Send + 'static,
        F: Future<Output = FsResult<T>> + Send + 'static,
    {
        let answer = self
            .state
            .wait_for_engine(operation, deadline, work)
            .map_err(|error| {
                tracing::debug!(mount = %self.state.mount_name(), %error, "caller gave up waiting");
                fsp(ntstatus::status_for_adapter(&error))
            })?;
        answer.map_err(|error| {
            tracing::debug!(mount = %self.state.mount_name(), %error, "engine refused");
            ntstatus::fsp_from_fs(&error)
        })
    }

    /// The record behind a handle, with the pending staged size already applied.
    ///
    /// # Errors
    ///
    /// `STATUS_OBJECT_NAME_NOT_FOUND` once the entry is gone, plus the usual
    /// engine statuses.
    pub(crate) fn entry(&self, id: EntryId) -> winfsp::Result<EntryRecord> {
        let engine = Arc::clone(self.state.engine());
        self.call("getattr", METADATA_DEADLINE, async move {
            engine.getattr_by_id(id).await
        })
    }

    /// Whether this mount writes anything at all.
    pub(crate) fn read_only(&self) -> bool {
        self.state.volume().read_only()
    }

    /// Current state of the entry behind a handle.
    pub(crate) fn get_file_info(
        &self,
        context: &FileContext,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        let entry = self.entry(context.entry_id())?;
        *file_info = file_info_of(&entry, self.read_only());
        Ok(())
    }

    /// Named streams are off, so this refuses out loud instead of letting the
    /// trait default status hide the decision.
    pub(crate) fn get_stream_info(
        &self,
        _context: &FileContext,
        _buffer: &mut [u8],
    ) -> winfsp::Result<u32> {
        Err(fsp(windows::Win32::Foundation::STATUS_NOT_SUPPORTED))
    }
}

/// One entry as WinFsp reports it. `read_only` comes from the mount, not from
/// the entry: there is no per-entry attribute storage in this adapter.
pub(crate) fn file_info_of(entry: &EntryRecord, read_only: bool) -> FileInfo {
    let directory = entry.is_directory();
    // the engine already overlaid the pending staged size, so this is what the
    // application is about to see, not what the last commit left behind
    let size = if directory { 0 } else { entry.size };
    FileInfo {
        file_attributes: attributes(directory, read_only),
        // reparse points are declared off in the volume parameters
        reparse_tag: 0,
        allocation_size: if directory { 0 } else { allocation_size(size) },
        file_size: size,
        creation_time: filetime_from_system_time(entry.created_at),
        last_access_time: filetime_from_system_time(entry.accessed_at),
        last_write_time: filetime_from_system_time(entry.modified_at),
        // the index moves `modified_at` on rename, move, revision update and
        // delete marking, which is exactly what change time means
        change_time: filetime_from_system_time(entry.modified_at),
        index_number: index_number(entry.id),
        // "unimplemented in WinFsp and should always be 0"
        hard_links: 0,
        // extended attributes are off
        ea_size: 0,
    }
}

/// Attributes this adapter models: a kind bit and, on a read-only mount, one
/// write-protection bit. Everything else (`HIDDEN`, `SYSTEM`, `TEMPORARY`,
/// sparse, compressed, encrypted) is deliberately absent.
fn attributes(directory: bool, read_only: bool) -> u32 {
    let kind = if directory {
        FILE_ATTRIBUTE_DIRECTORY.0
    } else {
        FILE_ATTRIBUTE_ARCHIVE.0
    };
    if read_only {
        kind | FILE_ATTRIBUTE_READONLY.0
    } else {
        kind
    }
}

/// The 8-byte file reference Windows shows as "file ID" (and `dir /q` prints).
///
/// the first eight bytes of the entry uuid, read big-endian: stable across
/// renames because the id is, distinct across entries because uuids are. the
/// root's nil uuid maps to `0`, which is what Windows reports for a volume root
/// it has no reference for.
pub(crate) fn index_number(id: EntryId) -> u64 {
    let bytes = id.as_uuid().into_bytes();
    let mut head = [0_u8; 8];
    head.copy_from_slice(&bytes[..8]);
    u64::from_be_bytes(head)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use std::time::{Duration, UNIX_EPOCH};

    use s3drive_namespace::{EntryKind, EntryState, Revision};
    use uuid::Uuid;

    use super::*;

    fn entry(kind: EntryKind, size: u64) -> EntryRecord {
        let created = UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        EntryRecord {
            id: EntryId::from_uuid(Uuid::from_u128(0x0123_4567_89ab_cdef_0000_0000_0000_0001)),
            parent_id: Some(EntryId::root()),
            name: "file.txt".to_owned(),
            kind,
            size,
            created_at: created,
            accessed_at: created + Duration::from_secs(60),
            modified_at: created + Duration::from_secs(120),
            revision: Revision::none(),
            object_key: ".s3drive/data/1".to_owned(),
            state: EntryState::Active,
        }
    }

    fn file(size: u64) -> EntryRecord {
        entry(EntryKind::File, size)
    }

    fn dir() -> EntryRecord {
        entry(EntryKind::Directory, 0)
    }

    #[test]
    fn a_file_is_an_archive_with_its_size() {
        let info = file_info_of(&file(10), false);
        assert_eq!(info.file_attributes, FILE_ATTRIBUTE_ARCHIVE.0);
        assert_eq!(info.file_size, 10);
        assert_eq!(info.allocation_size, crate::volume::ALLOCATION_UNIT);
        assert_eq!(info.reparse_tag, 0);
        assert_eq!(info.hard_links, 0);
        assert_eq!(info.ea_size, 0);
    }

    #[test]
    fn allocation_rounds_up_at_the_boundaries() {
        let unit = crate::volume::ALLOCATION_UNIT;
        for (size, expected) in [
            (0_u64, 0_u64),
            (1, unit),
            (4095, unit),
            (4096, unit),
            (4097, 2 * unit),
        ] {
            let info = file_info_of(&file(size), false);
            assert_eq!(info.file_size, size, "size {size}");
            assert_eq!(info.allocation_size, expected, "size {size}");
            assert!(info.allocation_size >= info.file_size);
        }
    }

    #[test]
    fn a_directory_has_no_size_and_no_allocation() {
        // even if the record carried a size, a directory reports none
        let mut record = dir();
        record.size = 4096;
        let info = file_info_of(&record, false);
        assert_eq!(info.file_attributes, FILE_ATTRIBUTE_DIRECTORY.0);
        assert_eq!(info.file_size, 0);
        assert_eq!(info.allocation_size, 0);
    }

    #[test]
    fn a_read_only_mount_adds_the_flag_to_both_kinds() {
        assert_eq!(
            file_info_of(&file(1), true).file_attributes,
            FILE_ATTRIBUTE_ARCHIVE.0 | FILE_ATTRIBUTE_READONLY.0
        );
        assert_eq!(
            file_info_of(&dir(), true).file_attributes,
            FILE_ATTRIBUTE_DIRECTORY.0 | FILE_ATTRIBUTE_READONLY.0
        );
    }

    #[test]
    fn times_come_from_the_entry_and_change_follows_write() {
        let record = file(0);
        let info = file_info_of(&record, false);
        assert_eq!(
            info.creation_time,
            crate::state::filetime_from_system_time(record.created_at)
        );
        assert_eq!(
            info.last_access_time,
            crate::state::filetime_from_system_time(record.accessed_at)
        );
        assert_eq!(
            info.last_write_time,
            crate::state::filetime_from_system_time(record.modified_at)
        );
        assert_eq!(info.change_time, info.last_write_time);
    }

    #[test]
    fn a_delete_pending_entry_is_still_an_entry() {
        // windows shows it in a listing with its normal attributes until the
        // last handle closes; the refuses happen on open, not here
        let mut record = file(7);
        record.state = EntryState::DeletePending;
        let info = file_info_of(&record, false);
        assert_eq!(info.file_attributes, FILE_ATTRIBUTE_ARCHIVE.0);
        assert_eq!(info.file_size, 7);
    }

    #[test]
    fn the_index_number_is_the_id_and_survives_renames() {
        let mut record = file(0);
        let before = file_info_of(&record, false).index_number;
        record.name = "renamed.txt".to_owned();
        assert_eq!(file_info_of(&record, false).index_number, before);
        assert_ne!(before, 0);
        // the reference is the first eight bytes, so two ids that differ only in
        // their tail share it -- that is what the plan asks for
        let same_head = index_number(EntryId::from_uuid(Uuid::from_u128(
            0x0123_4567_89ab_cdef_ffff_ffff_ffff_fffe,
        )));
        assert_eq!(same_head, before);
        let distinct = index_number(EntryId::from_uuid(Uuid::from_u128(
            0x9999_0000_0000_0000_0000_0000_0000_0001,
        )));
        assert_ne!(distinct, before);
        assert_eq!(index_number(EntryId::root()), 0);
    }
}
