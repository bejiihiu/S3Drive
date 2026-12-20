//! Rename and move.
//!
//! managed mounts rename by moving the index entry: no object is copied, the
//! object key is id-shaped and does not change, and the whole thing is one
//! index transaction. native mounts cannot do that in this wave because the
//! key *is* the path, so a rename would be a multi-object copy with no atomic
//! story; they refuse with a status the user can read instead of half-doing it.
//!
//! `replace_if_exists` is the `MOVEFILE_REPLACE_EXISTING` case, and it is the
//! shape "save as over an existing file" takes. the root cannot be renamed at
//! all: the index says so, and that maps to an access denial.

use winfsp::U16CStr;

use crate::context::{FileContext, Semantics};

impl Semantics {
    /// Rename or move one entry.
    pub(crate) fn rename(
        &self,
        _context: &FileContext,
        _file_name: &U16CStr,
        _new_file_name: &U16CStr,
        _replace_if_exists: bool,
    ) -> winfsp::Result<()> {
        Err(self.refuse("rename"))
    }
}
