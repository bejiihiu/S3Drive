//! Opening, creating and listing: the namespace-facing entry operations.
//!
//! everything that resolves a name to an entry and hands WinFsp a handle or a
//! directory buffer lives here: `open`, `create`, `overwrite`,
//! `read_directory` and the single-name lookup `get_dir_info_by_name`.
//!
//! two framework contracts shape this module:
//!
//! - the marker handed to `read_directory` is "last name returned", not a
//!   numeric offset (`directory_marker_as_next_offset(false)`), so a rename
//!   between two calls resumes in a sane place instead of shifting a window;
//! - `pass_query_directory_pattern(false)` and
//!   `pass_query_directory_filename(true)` mean WinFsp does the wildcard
//!   matching itself but a single-name lookup costs one index read here
//!   instead of a full page walk.
//!
//! a created entry reports its own `FileInfo` back in `open`/`create` (that is
//! what `OpenFileInfo` is for), and a name that differs only in case from an
//! existing sibling is rejected by the index, not by a second case fold here.

use std::ffi::c_void;

use winfsp::U16CStr;
use winfsp::filesystem::{DirInfo, DirMarker, FileInfo, OpenFileInfo};

use crate::context::{FileContext, Semantics};

impl Semantics {
    /// Open an existing entry.
    pub(crate) fn open(
        &self,
        _file_name: &U16CStr,
        _create_options: u32,
        _granted_access: u32,
        _file_info: &mut OpenFileInfo,
    ) -> winfsp::Result<FileContext> {
        Err(self.refuse("open"))
    }

    /// Create a file or a directory and open it.
    // the argument list is WinFsp's, not ours: the trait signature is fixed by
    // bindgen and every parameter is used by the create path
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create(
        &self,
        _file_name: &U16CStr,
        _create_options: u32,
        _granted_access: u32,
        _file_attributes: u32,
        _security_descriptor: Option<&[c_void]>,
        _allocation_size: u64,
        _extra_buffer: Option<&[u8]>,
        _extra_buffer_is_reparse_point: bool,
        _file_info: &mut OpenFileInfo,
    ) -> winfsp::Result<FileContext> {
        Err(self.refuse("create"))
    }

    /// `CREATE_ALWAYS` / `OPEN_ALWAYS` on an entry that already exists:
    /// the atomic-save and "save as" pattern every editor uses.
    pub(crate) fn overwrite(
        &self,
        _context: &FileContext,
        _file_attributes: u32,
        _replace_file_attributes: bool,
        _allocation_size: u64,
        _extra_buffer: Option<&[u8]>,
        _file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        Err(self.refuse("overwrite"))
    }

    /// Fill the caller's buffer with one page of entries, resuming after the
    /// marker.
    pub(crate) fn read_directory(
        &self,
        _context: &FileContext,
        _pattern: Option<&U16CStr>,
        _marker: DirMarker,
        _buffer: &mut [u8],
    ) -> winfsp::Result<u32> {
        Err(self.refuse("read_directory"))
    }

    /// A single child by name, without walking the directory.
    pub(crate) fn get_dir_info_by_name(
        &self,
        _context: &FileContext,
        _file_name: &U16CStr,
        _out_dir_info: &mut DirInfo,
    ) -> winfsp::Result<()> {
        Err(self.refuse("get_dir_info_by_name"))
    }
}
