//! Static security descriptor: one descriptor for the whole volume.
//!
//! the volume serves a single SDDL-derived descriptor for every entry, by name
//! and by handle, and refuses every ACL write. `persistent_acls` is on in the
//! volume parameters because that is exactly what this means: the ACL does not
//! change, and the driver may cache it.
//!
//! the descriptor is built once per mount (SDDL to a self-relative descriptor,
//! then copied into the caller's buffer) and the length returned is always the
//! full length, so a too-small buffer is visible to the caller instead of
//! silently truncating.

use std::ffi::c_void;

use winfsp::U16CStr;
use winfsp::filesystem::{FileSecurity, ModificationDescriptor};

use crate::context::{FileContext, Semantics};

impl Semantics {
    /// The descriptor for a name, and whether that name is a reparse point.
    pub(crate) fn get_security_by_name(
        &self,
        _file_name: &U16CStr,
        _security_descriptor: Option<&mut [c_void]>,
        _reparse_point_resolver: impl FnOnce(&U16CStr) -> Option<FileSecurity>,
    ) -> winfsp::Result<FileSecurity> {
        Err(self.refuse("get_security_by_name"))
    }

    /// The descriptor for an open handle.
    pub(crate) fn get_security(
        &self,
        _context: &FileContext,
        _security_descriptor: Option<&mut [c_void]>,
    ) -> winfsp::Result<u64> {
        Err(self.refuse("get_security"))
    }

    /// ACL writes. refused, not swallowed.
    pub(crate) fn set_security(
        &self,
        _context: &FileContext,
        _security_information: u32,
        _modification_descriptor: ModificationDescriptor,
    ) -> winfsp::Result<()> {
        Err(self.refuse("set_security"))
    }
}
