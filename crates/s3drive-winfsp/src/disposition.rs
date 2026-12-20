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

use s3drive_fs::{Access, FsError};
use s3drive_namespace::EntryId;
use windows::Win32::Foundation::STATUS_ACCESS_DENIED;
use windows::Win32::Storage::FileSystem::{
    FILE_ATTRIBUTE_ARCHIVE, FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_READONLY,
};
use winfsp::U16CStr;
use winfsp::filesystem::FileInfo;

use crate::context::{FileContext, Semantics};
use crate::ntstatus::fsp;
use crate::state::STORE_DEADLINE;

impl Semantics {
    /// Attributes and timestamps. a silent no-op would be a lie, so an
    /// unimplemented path refuses.
    // the argument list is WinFsp's: one attribute word and four timestamps
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn set_basic_info(
        &self,
        _context: &FileContext,
        _file_attributes: u32,
        _creation_time: u64,
        _last_access_time: u64,
        _last_write_time: u64,
        _last_change_time: u64,
        _file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        Err(self.refuse("set_basic_info"))
    }

    /// Truncate or extend. compilers, databases and log rotation all depend on
    /// this one actually working.
    pub(crate) fn set_file_size(
        &self,
        _context: &FileContext,
        _new_size: u64,
        _set_allocation_size: bool,
        _file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        Err(self.refuse("set_file_size"))
    }

    /// Mark for deletion. never delete here: that is cleanup's job.
    pub(crate) fn set_delete(
        &self,
        _context: &FileContext,
        _file_name: &U16CStr,
        _delete_file: bool,
    ) -> winfsp::Result<()> {
        Err(self.refuse("set_delete"))
    }

    /// The end of one handle's life: finish a pending delete, apply the size
    /// and time flags, let staged bytes commit at the last close.
    pub(crate) fn cleanup(&self, context: &FileContext, _file_name: Option<&U16CStr>, _flags: u32) {
        tracing::debug!(
            entry = %context.entry_id(),
            "cleanup before the semantics stream landed; nothing is finished here"
        );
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
        self.call("truncate", STORE_DEADLINE, async move {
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
    pub(crate) fn attribute_change(&self, attributes: u32) -> winfsp::Result<()> {
        if attributes == 0 {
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

    use windows::Win32::Foundation::STATUS_ACCESS_DENIED;
    use windows::Win32::Storage::FileSystem::{FILE_ATTRIBUTE_ARCHIVE, FILE_ATTRIBUTE_READONLY};

    use crate::fileinfo::tests::Volume;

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
}
