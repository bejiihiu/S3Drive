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
//! the engine once it can store them.

use winfsp::U16CStr;
use winfsp::filesystem::FileInfo;

use crate::context::{FileContext, Semantics};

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
}
