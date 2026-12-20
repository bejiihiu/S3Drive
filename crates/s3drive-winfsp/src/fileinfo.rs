//! Entry to `FileInfo`: sizes, times, attributes, index number.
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

use winfsp::filesystem::FileInfo;

use crate::context::{FileContext, Semantics};
use crate::ntstatus::fsp;

impl Semantics {
    /// Current state of the entry behind a handle.
    pub(crate) fn get_file_info(
        &self,
        _context: &FileContext,
        _file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        Err(self.refuse("get_file_info"))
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
