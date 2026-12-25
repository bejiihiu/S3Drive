//! Disposition: delete marking, size changes, attribute and time changes.
//!
//! classic Windows delete semantics, which is what the index models: `set_delete`
//! only marks, `cleanup` with the delete flag finishes, and the engine decides
//! whether the purge happens now or at the last close because it is the only
//! layer that knows the handle count. `supports_posix_unlink_rename` is off in
//! the volume parameters for the same reason.
//!
//! three flags matter at cleanup, and they come from the driver: set allocation
//! size, set archive bit, and the three set-time flags. attributes are derived
//! (directory or archive, plus read-only from the mount configuration), so a
//! request to change them is refused rather than quietly dropped; times go to
//! the engine, which stores them in the index.
//!
//! ## what lives here besides the delete
//!
//! the two operations that change a file *in place* and belong to nobody else:
//! truncation (through the engine's staging, so the durability story stays the
//! engine's) and the attribute-word check that `create`, `overwrite` and
//! `set_basic_info` all need before they do anything.

use std::sync::Arc;
use std::time::SystemTime;

use s3drive_fs::{Access, DeleteOutcome, FsError, SetTimes};
use s3drive_namespace::{EntryId, EntryState, IndexError};
use windows::Win32::Foundation::STATUS_ACCESS_DENIED;
use windows::Win32::Storage::FileSystem::{
    FILE_ATTRIBUTE_ARCHIVE, FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_READONLY,
    INVALID_FILE_ATTRIBUTES,
};
use winfsp::U16CStr;
use winfsp::constants::FspCleanupFlags;
use winfsp::filesystem::FileInfo;

use crate::admission::Class;
use crate::context::{FileContext, Semantics};
use crate::fileinfo::file_info_of;
use crate::ntstatus::{self, fsp};
use crate::state::system_time_from_filetime;

/// One timestamp from a FILETIME field, where Windows spells "leave it alone" as
/// zero (and a few callers as `-1`). a real FILETIME is never either.
fn timestamp(ticks: u64) -> Option<SystemTime> {
    match ticks {
        0 | u64::MAX => None,
        ticks => Some(system_time_from_filetime(ticks)),
    }
}

/// The timestamps one `set_basic_info` asks to change.
///
/// change time has no storage of its own: this adapter reports the entry's
/// `modified_at` as both, so a request that only names change time lands on
/// `modified_at` instead of being dropped on the floor.
pub(crate) fn times_from(creation: u64, access: u64, write: u64, change: u64) -> SetTimes {
    SetTimes {
        created: timestamp(creation),
        accessed: timestamp(access),
        modified: timestamp(write).or(timestamp(change)),
    }
}

impl Semantics {
    /// Attributes and timestamps. a silent no-op would be a lie, so an
    /// unimplemented path refuses.
    // the argument list is WinFsp's: one attribute word and four timestamps
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn set_basic_info(
        &self,
        context: &FileContext,
        file_attributes: u32,
        creation_time: u64,
        last_access_time: u64,
        last_write_time: u64,
        last_change_time: u64,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        self.attribute_change(file_attributes)?;
        let times = times_from(
            creation_time,
            last_access_time,
            last_write_time,
            last_change_time,
        );
        let id = context.entry_id();
        let entry =
            if times.created.is_none() && times.accessed.is_none() && times.modified.is_none() {
                // nothing asked to change: report what is there, do not move it
                self.entry(id)?
            } else {
                let engine = Arc::clone(self.state.engine());
                self.call("set_times", Class::Metadata, async move {
                    engine.set_times(id, times).await
                })?
            };
        *file_info = file_info_of(&entry, self.read_only());
        Ok(())
    }

    /// Truncate or extend. compilers, databases and log rotation all depend on
    /// this one actually working.
    ///
    /// `set_allocation_size` asks to reserve space, not to change content: the
    /// allocation this adapter reports is derived from the size, so there is
    /// nothing to store and nothing to lie about — the size stays where it is.
    pub(crate) fn set_file_size(
        &self,
        context: &FileContext,
        new_size: u64,
        set_allocation_size: bool,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        if context.handle().is_none() {
            return Err(ntstatus::fsp_from_fs(&FsError::NotAFile {
                id: context.entry_id(),
            }));
        }
        if !set_allocation_size {
            self.truncate_entry(context.entry_id(), new_size)?;
        }
        let entry = self.entry(context.entry_id())?;
        *file_info = file_info_of(&entry, self.read_only());
        Ok(())
    }

    /// Mark for deletion. never delete here: that is cleanup's job.
    ///
    /// the engine decides whether the purge happens now or at the last close,
    /// because it is the only layer that counts handles.
    pub(crate) fn set_delete(
        &self,
        context: &FileContext,
        _file_name: &U16CStr,
        delete_file: bool,
    ) -> winfsp::Result<()> {
        let id = context.entry_id();
        let engine = Arc::clone(self.state.engine());
        if delete_file {
            self.call("mark_delete", Class::Commit, async move {
                engine.mark_delete(id).await
            })?;
        } else {
            // `SetDispositionInfo(FALSE)`: the marking is taken back, which is
            // how Explorer's "undo delete" and the second half of a move work
            self.call("cancel_delete", Class::Commit, async move {
                engine.cancel_delete(id).await
            })?;
        }
        Ok(())
    }

    /// The end of one handle's life: finish a pending delete, apply the size
    /// and time flags, let the last writer's close publish staged bytes.
    ///
    /// a commit is `close`'s job (`post_cleanup_when_modified_only` keeps this
    /// call rare), so this one only owns the delete branch.
    pub(crate) fn cleanup(&self, context: &FileContext, _file_name: Option<&U16CStr>, flags: u32) {
        // a read in flight for a handle that is going away should give up
        // instead of lingering; the writes run to their deadline by design
        context.cancel().cancel();
        let asked = flags & FspCleanupFlags::FspCleanupDelete as u32 != 0;
        if !asked && !context.delete_on_close() {
            return;
        }
        let id = context.entry_id();
        match self.delete_entry(id) {
            Ok(DeleteOutcome::Purged) => {
                tracing::debug!(entry = %id, "cleanup purged the entry");
            }
            Ok(DeleteOutcome::Deferred) => {
                tracing::debug!(entry = %id, "delete waits for the last handle to close");
            }
            Err(error) => {
                // cleanup has no status to return: the entry stays delete-pending
                // and `s3drive status` is where the user learns about it
                tracing::warn!(entry = %id, %error, "cleanup could not finish the delete");
            }
        }
    }

    /// Mark the entry if the marking is not already there, then finish it.
    ///
    /// `FILE_DELETE_ON_CLOSE` arrives at open time and never as a `set_delete`,
    /// so by cleanup the marking may or may not exist; a second marking is not
    /// an error for this path, it is the expected half of the pair.
    fn delete_entry(&self, id: EntryId) -> winfsp::Result<DeleteOutcome> {
        let engine = Arc::clone(self.state.engine());
        self.call("delete", Class::Commit, async move {
            if let Err(error) = engine.mark_delete(id).await
                && !matches!(
                    &error,
                    FsError::Index(IndexError::InvalidState {
                        state: EntryState::DeletePending,
                        ..
                    })
                )
            {
                return Err(error);
            }
            engine.finish_defer(id).await
        })
    }

    /// `CREATE_ALWAYS` / `OPEN_ALWAYS` on an entry that already exists:
    /// the atomic-save and "save as" pattern every editor uses.
    ///
    /// the driver opens the file first and then calls this with the handle it
    /// got, so "already open by somebody else" is the driver's share-mode
    /// question, not ours. what is ours: the handle has to be a file handle with
    /// write access (a read-only open cannot truncate), and the entry ends at
    /// size zero with the attributes we already derived.
    pub(crate) fn overwrite(
        &self,
        context: &FileContext,
        file_attributes: u32,
        _replace_file_attributes: bool,
        allocation_size: u64,
        extra_buffer: Option<&[u8]>,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        if extra_buffer.is_some() {
            // an extended-attribute or reparse buffer on overwrite; neither is
            // modelled
            return Err(fsp(windows::Win32::Foundation::STATUS_NOT_SUPPORTED));
        }
        // allocation is derived from the size, so the hint changes nothing here
        let _ = allocation_size;
        self.attribute_change(file_attributes)?;
        if context.handle().is_none() {
            return Err(super::ntstatus::fsp_from_fs(&FsError::NotAFile {
                id: context.entry_id(),
            }));
        }
        if !context.access().can_write() {
            return Err(super::ntstatus::fsp_from_fs(&FsError::NotWritable {
                id: context.entry_id(),
            }));
        }
        self.truncate_entry(context.entry_id(), 0)?;
        let entry = self.entry(context.entry_id())?;
        *file_info = crate::fileinfo::file_info_of(&entry, self.read_only());
        Ok(())
    }

    /// Truncate or extend through the engine's staging path.
    ///
    /// the handle inside the context cannot be moved into the runtime's future
    /// (WinFsp only lends us `&FileContext`, and a spawned task has to be
    /// `'static`), but staging belongs to the *entry*, not to the handle. so a
    /// short-lived second handle does the truncate and closes; the application's
    /// own handle keeps the entry open, which is also why that close commits
    /// nothing — the handle count never reaches zero.
    pub(crate) fn truncate_entry(&self, id: EntryId, size: u64) -> winfsp::Result<()> {
        let engine = Arc::clone(self.state.engine());
        self.call("truncate", Class::Commit, async move {
            let entry = engine.getattr_by_id(id).await?;
            if entry.is_directory() {
                return Err(FsError::NotAFile { id });
            }
            let handle = engine.open_entry(entry, Access::Write).await?;
            let truncated = handle.truncate(size).await;
            // even a failed truncate must not leak the handle: dropping it
            // unclosed is the one thing the engine asks us not to do
            let closed = handle.close().await;
            truncated?;
            closed?;
            Ok(())
        })
    }

    /// A request to store attributes this adapter does not model.
    ///
    /// attributes are derived (directory or archive, plus read-only from the
    /// mount mode), so anything beyond that word is a refusal rather than a
    /// silent no-op. the `ARCHIVE` bit every "save as" passes matches what we
    /// derive anyway, which is why it is accepted.
    ///
    /// two words mean "the caller did not ask to change the attributes" and are
    /// accepted as such: `0` (`FileAttributes` unset) and
    /// [`INVALID_FILE_ATTRIBUTES`], the `0xFFFFFFFF` the driver puts there when
    /// the request is a `SetFileInformation(FileBasicInformation)` that only
    /// names a time. reading the second one as a request for every unmodelled
    /// bit refused the whole call, so no application could change a timestamp.
    pub(crate) fn attribute_change(&self, attributes: u32) -> winfsp::Result<()> {
        if attributes == 0 || attributes == INVALID_FILE_ATTRIBUTES {
            return Ok(());
        }
        let modelled =
            FILE_ATTRIBUTE_ARCHIVE.0 | FILE_ATTRIBUTE_DIRECTORY.0 | FILE_ATTRIBUTE_READONLY.0;
        let unmodelled = attributes & !modelled;
        let wants_read_only = attributes & FILE_ATTRIBUTE_READONLY.0 != 0 && !self.read_only();
        if unmodelled != 0 || wants_read_only {
            tracing::debug!(
                attributes,
                unmodelled,
                "attribute change refused: this adapter derives attributes from the mount mode"
            );
            return Err(fsp(STATUS_ACCESS_DENIED));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use s3drive_fs::Access;
    use windows::Win32::Foundation::{STATUS_ACCESS_DENIED, STATUS_DELETE_PENDING};
    use windows::Win32::Storage::FileSystem::{FILE_ATTRIBUTE_ARCHIVE, FILE_ATTRIBUTE_READONLY};
    use winfsp::U16CString;
    use winfsp::constants::FspCleanupFlags;

    use crate::fileinfo::tests::Volume;

    use super::*;

    #[test]
    fn a_timestamp_field_of_zero_or_minus_one_means_leave_it() {
        let at = |seconds: u64| {
            crate::state::filetime_from_system_time(
                std::time::UNIX_EPOCH + std::time::Duration::from_secs(seconds),
            )
        };
        let none = times_from(0, 0, 0, 0);
        assert!(none.created.is_none());
        assert!(none.accessed.is_none());
        assert!(none.modified.is_none());

        let untouched = times_from(u64::MAX, u64::MAX, u64::MAX, u64::MAX);
        assert!(untouched.created.is_none());
        assert!(untouched.modified.is_none());

        let write = times_from(0, 0, at(1_700_000_000), 0);
        let expected = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
        assert_eq!(write.modified, Some(expected));
        assert!(write.created.is_none());

        // change time is stored as the entry's modified time
        let change_only = times_from(0, 0, 0, at(1_700_000_000));
        assert_eq!(change_only.modified, Some(expected));
        // and a write time wins when both are given
        let both = times_from(0, 0, at(1_600_000_000), at(1_700_000_000));
        assert_eq!(
            both.modified,
            Some(std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_600_000_000))
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn set_file_size_truncates_and_extends_what_was_staged() {
        let volume = Volume::new().await;
        let file = volume.create_file("a.txt").await;
        // the handle is dropped on purpose: this test is about truncating bytes
        // nobody is writing any more
        drop(volume.stage(file.id, b"0123456789").await);
        let context = volume
            .semantics
            .context_for(&file, &volume.path("\\a.txt"), 0, Access::ReadWrite)
            .unwrap();
        let mut info = winfsp::filesystem::FileInfo::default();

        volume
            .semantics
            .set_file_size(&context, 4, false, &mut info)
            .expect("truncate");
        assert_eq!(info.file_size, 4);

        volume
            .semantics
            .set_file_size(&context, 16, false, &mut info)
            .expect("extend");
        assert_eq!(info.file_size, 16);
        assert_eq!(volume.semantics.entry(file.id).unwrap().size, 16);

        // an allocation-only request reserves nothing we can store: the size
        // stays where it was
        volume
            .semantics
            .set_file_size(&context, 4096, true, &mut info)
            .expect("allocation hint");
        assert_eq!(info.file_size, 16);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn set_file_size_on_a_directory_is_refused() {
        let volume = Volume::new().await;
        volume.engine.create_dir("", "docs").await.unwrap();
        let docs = volume.semantics.entry_at("docs").unwrap();
        let context = volume
            .semantics
            .context_for(
                &docs,
                &volume.path("\\docs"),
                crate::dir::FILE_DIRECTORY_FILE,
                Access::Read,
            )
            .unwrap();
        let mut info = winfsp::filesystem::FileInfo::default();
        let error = volume
            .semantics
            .set_file_size(&context, 0, false, &mut info)
            .expect_err("a directory has no size");
        assert_eq!(
            error.to_ntstatus(),
            windows::Win32::Foundation::STATUS_FILE_IS_A_DIRECTORY.0
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn set_basic_info_writes_the_time_it_was_given() {
        let volume = Volume::new().await;
        let file = volume.create_file("a.txt").await;
        let context = volume
            .semantics
            .context_for(&file, &volume.path("\\a.txt"), 0, Access::ReadWrite)
            .unwrap();
        let mut info = winfsp::filesystem::FileInfo::default();

        let when = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_650_000_000);
        let ticks = crate::state::filetime_from_system_time(when);
        volume
            .semantics
            .set_basic_info(&context, 0, 0, 0, ticks, 0, &mut info)
            .expect("set the write time");

        let stored = volume.semantics.entry(file.id).unwrap();
        assert_eq!(stored.modified_at, when);
        // change time is reported from the same field
        assert_eq!(info.last_write_time, ticks);
        assert_eq!(info.change_time, ticks);

        // an attribute word we cannot store is refused rather than dropped
        let error = volume
            .semantics
            .set_basic_info(&context, FILE_ATTRIBUTE_READONLY.0, 0, 0, 0, 0, &mut info)
            .expect_err("read-only is the mount's business");
        assert_eq!(error.to_ntstatus(), STATUS_ACCESS_DENIED.0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_driver_sentinel_for_no_attribute_change_still_sets_the_time() {
        let volume = Volume::new().await;
        let file = volume.create_file("a.txt").await;
        let context = volume
            .semantics
            .context_for(&file, &volume.path("\\a.txt"), 0, Access::ReadWrite)
            .unwrap();
        let mut info = winfsp::filesystem::FileInfo::default();

        // a `SetFileInformation(FileBasicInformation)` that only names a time
        // arrives with `INVALID_FILE_ATTRIBUTES` in the attribute word -- that
        // is the driver saying "leave the attributes alone", not a request for
        // every bit this volume does not model
        let when = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_650_000_000);
        let ticks = crate::state::filetime_from_system_time(when);
        volume
            .semantics
            .set_basic_info(
                &context,
                windows::Win32::Storage::FileSystem::INVALID_FILE_ATTRIBUTES,
                0,
                0,
                ticks,
                0,
                &mut info,
            )
            .expect("the sentinel means 'no attribute change'");

        let stored = volume.semantics.entry(file.id).unwrap();
        assert_eq!(stored.modified_at, when, "the write time did not move");
        assert_eq!(
            stored.created_at, file.created_at,
            "the creation time moved"
        );
        // and the attributes stay the ones the mount derives
        assert_eq!(info.file_attributes, FILE_ATTRIBUTE_ARCHIVE.0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn attribute_words_we_do_not_store_are_refused() {
        let volume = Volume::new().await;
        // what a "save as" passes: the archive bit we derive anyway
        assert!(
            volume
                .semantics
                .attribute_change(FILE_ATTRIBUTE_ARCHIVE.0)
                .is_ok()
        );
        assert!(volume.semantics.attribute_change(0).is_ok());
        let hidden = volume
            .semantics
            .attribute_change(FILE_ATTRIBUTE_ARCHIVE.0 | 0x2)
            .expect_err("HIDDEN is not modelled");
        assert_eq!(hidden.to_ntstatus(), STATUS_ACCESS_DENIED.0);
        let read_only = volume
            .semantics
            .attribute_change(FILE_ATTRIBUTE_READONLY.0)
            .expect_err("a writable mount cannot make one file read-only");
        assert_eq!(read_only.to_ntstatus(), STATUS_ACCESS_DENIED.0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn set_delete_marks_and_cleanup_finishes_an_empty_directory() {
        let volume = Volume::new().await;
        volume.engine.create_dir("", "docs").await.unwrap();
        let docs = volume.semantics.entry_at("docs").unwrap();
        let context = volume
            .semantics
            .context_for(
                &docs,
                &volume.path("\\docs"),
                crate::dir::FILE_DIRECTORY_FILE,
                Access::Read,
            )
            .unwrap();
        let wide = U16CString::from_str("\\docs").unwrap();

        volume
            .semantics
            .set_delete(&context, wide.as_ucstr(), true)
            .expect("marking a directory needs no object");
        assert!(
            volume
                .semantics
                .entry_at("docs")
                .unwrap()
                .is_delete_pending()
        );

        // a second marking is exactly the status windows reports for it
        let again = volume
            .semantics
            .set_delete(&context, wide.as_ucstr(), true)
            .expect_err("already marked");
        assert_eq!(again.to_ntstatus(), STATUS_DELETE_PENDING.0);

        // an empty directory has no object and no open handle, so cleanup is
        // the end of it
        volume
            .semantics
            .cleanup(&context, None, FspCleanupFlags::FspCleanupDelete as u32);
        assert!(volume.semantics.entry_at("docs").is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn set_delete_false_takes_the_marking_back() {
        let volume = Volume::new().await;
        let file = volume.create_file("a.txt").await;
        let context = volume
            .semantics
            .context_for(&file, &volume.path("\\a.txt"), 0, Access::ReadWrite)
            .unwrap();
        let wide = U16CString::from_str("\\a.txt").unwrap();

        volume
            .semantics
            .set_delete(&context, wide.as_ucstr(), true)
            .expect("mark");
        assert!(
            volume
                .semantics
                .entry_at("a.txt")
                .unwrap()
                .is_delete_pending()
        );

        // Explorer's "undo delete": the name is usable again
        volume
            .semantics
            .set_delete(&context, wide.as_ucstr(), false)
            .expect("unmark");
        assert!(
            !volume
                .semantics
                .entry_at("a.txt")
                .unwrap()
                .is_delete_pending()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn cleanup_without_the_delete_flag_leaves_the_entry_alone() {
        let volume = Volume::new().await;
        let file = volume.create_file("a.txt").await;
        let context = volume
            .semantics
            .context_for(&file, &volume.path("\\a.txt"), 0, Access::ReadWrite)
            .unwrap();
        volume.semantics.cleanup(&context, None, 0);
        assert!(
            !volume
                .semantics
                .entry_at("a.txt")
                .unwrap()
                .is_delete_pending()
        );
        // and the handle's token is spent, so a read in flight would give up
        assert!(context.cancel().is_cancelled());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn delete_on_close_is_marked_and_deferred_to_the_last_close() {
        let volume = Volume::new().await;
        let file = volume.create_file("a.txt").await;
        let context = volume
            .semantics
            .context_for(
                &file,
                &volume.path("\\a.txt"),
                crate::dir::FILE_DELETE_ON_CLOSE,
                Access::ReadWrite,
            )
            .unwrap();
        assert!(context.delete_on_close());
        // the driver never sends set_delete for this flag; cleanup is the moment
        volume.semantics.cleanup(&context, None, 0);
        let pending = volume.semantics.entry_at("a.txt").unwrap();
        assert!(pending.is_delete_pending());
        // the handle is still open, so the purge waits for it
        assert!(volume.semantics.entry_at("a.txt").is_ok());
    }
}
