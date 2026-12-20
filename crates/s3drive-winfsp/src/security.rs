//! Static security descriptor: one descriptor for the whole volume.
//!
//! the volume serves a single SDDL-derived descriptor for every entry, by name
//! and by handle, and refuses every ACL write. `persistent_acls` is on in the
//! volume parameters because that is exactly what this means: the ACL does not
//! change, and the driver may cache it.
//!
//! ## who gets what
//!
//! three trustees, all local: `SYSTEM`, `BUILTIN\Administrators` (which owns the
//! object) and `Authenticated Users`, which is how "the user who mounted this"
//! is spelled without asking the token for a SID. every local account is
//! authenticated, and a drive letter is a local surface: the mount has no
//! per-user story, and pretending otherwise would mean a token query on every
//! open for a descriptor that never differs.
//!
//! a writable mount grants `FILE_ALL_ACCESS`; a read-only mount grants
//! `FILE_GENERIC_READ` to all three, so the ACL agrees with the volume the
//! driver refuses writes on.
//!
//! the descriptor is built on demand — it is 120 bytes of arithmetic, cheaper
//! than keeping one buffer in `AdapterState` and copying it out anyway — and the
//! length returned is always the full length, so a too-small buffer is visible
//! to the caller instead of silently truncating.

use std::ffi::c_void;

use windows::Win32::Foundation::STATUS_ACCESS_DENIED;
use windows::Win32::Security::{SE_DACL_PRESENT, SE_SELF_RELATIVE};
use windows::Win32::Storage::FileSystem::{FILE_ALL_ACCESS, FILE_GENERIC_READ};
use winfsp::U16CStr;
use winfsp::filesystem::{FileSecurity, ModificationDescriptor};

use crate::context::{FileContext, Semantics};
use crate::fileinfo::file_info_of;
use crate::names;
use crate::ntstatus::fsp;

/// Bytes of the self-relative header before owner/group/SACL/DACL offsets.
const HEADER_LEN: usize = 20;
/// Bytes of the ACL header before its ACEs.
const ACL_HEADER_LEN: usize = 8;
/// Bytes of one `ACCESS_ALLOWED_ACE` before its SID.
const ACE_HEADER_LEN: usize = 8;

/// `S-1-5-18`: the local system account.
const SID_LOCAL_SYSTEM: &[u8] = &[1, 1, 0, 0, 0, 0, 0, 5, 18, 0, 0, 0];
/// `S-1-5-32-544`: the builtin administrators group.
const SID_BUILTIN_ADMINS: &[u8] = &[1, 2, 0, 0, 0, 0, 0, 5, 32, 0, 0, 0, 32, 2, 0, 0];
/// `S-1-5-11`: every account that logged on, which on a local drive means the
/// user who owns the session.
const SID_AUTHENTICATED_USERS: &[u8] = &[1, 1, 0, 0, 0, 0, 0, 5, 11, 0, 0, 0];

/// The self-relative security descriptor this volume serves.
///
/// `read_only` picks the mask, not the trustees: the same three principals read
/// either volume, and nobody writes a read-only one because the driver refuses
/// first.
pub(crate) fn descriptor(read_only: bool) -> Vec<u8> {
    let mask = if read_only {
        FILE_GENERIC_READ.0
    } else {
        FILE_ALL_ACCESS.0
    };
    let trustees = [
        SID_LOCAL_SYSTEM,
        SID_BUILTIN_ADMINS,
        SID_AUTHENTICATED_USERS,
    ];
    let owner = SID_BUILTIN_ADMINS;
    let group = SID_LOCAL_SYSTEM;
    let acl_len = ACL_HEADER_LEN + trustees.len() * ACE_HEADER_LEN + sids_len(&trustees);
    let dacl_offset = HEADER_LEN + owner.len() + group.len();
    // every field below is a constant of this module: 120 bytes, no arithmetic
    // error to guard against at run time
    #[allow(clippy::cast_possible_truncation)]
    let mut out = Vec::with_capacity(dacl_offset + acl_len);

    // SECURITY_DESCRIPTOR_RELATIVE
    out.push(1); // revision
    out.push(0); // sbz1
    out.extend_from_slice(&(SE_SELF_RELATIVE | SE_DACL_PRESENT).0.to_le_bytes());
    out.extend_from_slice(&(HEADER_LEN as u32).to_le_bytes()); // owner
    out.extend_from_slice(&((HEADER_LEN + owner.len()) as u32).to_le_bytes()); // group
    out.extend_from_slice(&0_u32.to_le_bytes()); // no SACL: this is not an audit story
    out.extend_from_slice(&(dacl_offset as u32).to_le_bytes());
    out.extend_from_slice(owner);
    out.extend_from_slice(group);

    // ACL
    out.push(2); // ACL_REVISION
    out.push(0); // sbz1
    out.extend_from_slice(&(acl_len as u16).to_le_bytes());
    out.extend_from_slice(&(trustees.len() as u16).to_le_bytes());
    out.extend_from_slice(&0_u16.to_le_bytes());
    for sid in trustees {
        out.push(0); // ACCESS_ALLOWED_ACE_TYPE
        out.push(0); // no inheritance flags: one flat volume
        out.extend_from_slice(&((ACE_HEADER_LEN + sid.len()) as u16).to_le_bytes());
        out.extend_from_slice(&mask.to_le_bytes());
        out.extend_from_slice(sid);
    }
    out
}

fn sids_len(sids: &[&[u8]]) -> usize {
    sids.iter().map(|sid| sid.len()).sum()
}

/// Copy the descriptor into the caller's buffer, as far as it fits, and report
/// the full length either way.
///
/// `None` means the driver only asked "how big is it", which is the first call
/// of every security query.
// the trait hands us `&mut [c_void]`, and a byte view of it is the one thing
// this crate cannot express without a raw pointer: `c_void` is one byte wide
// with no safe conversion. the block is three lines long and the buffer comes
// from the driver, which allocated it for exactly this copy.
#[allow(unsafe_code)]
fn write_into(target: Option<&mut [c_void]>, descriptor: &[u8]) -> u64 {
    if let Some(target) = target {
        // SAFETY: `target` is the driver's buffer of `target.len()` c_voids,
        // i.e. as many bytes; the copy is clamped to that length.
        let bytes = unsafe {
            std::slice::from_raw_parts_mut(target.as_mut_ptr().cast::<u8>(), target.len())
        };
        let len = bytes.len().min(descriptor.len());
        bytes[..len].copy_from_slice(&descriptor[..len]);
    }
    descriptor.len() as u64
}

impl Semantics {
    /// The descriptor for a name, and whether that name is a reparse point.
    ///
    /// # Errors
    ///
    /// the usual resolution statuses: a name that does not resolve has no
    /// security to report.
    pub(crate) fn get_security_by_name(
        &self,
        file_name: &U16CStr,
        security_descriptor: Option<&mut [c_void]>,
        reparse_point_resolver: impl FnOnce(&U16CStr) -> Option<FileSecurity>,
    ) -> winfsp::Result<FileSecurity> {
        // reparse points are off in the volume parameters, so this answers
        // `None`; asking keeps the contract honest for the day they are on
        if let Some(resolved) = reparse_point_resolver(file_name) {
            return Ok(resolved);
        }
        let path = names::parse(file_name)?;
        let entry = self.entry_at(&path.posix())?;
        let descriptor = descriptor(self.read_only());
        let length = write_into(security_descriptor, &descriptor);
        Ok(FileSecurity {
            // the path walked here had no reparse point in it
            reparse: false,
            sz_security_descriptor: length,
            attributes: file_info_of(&entry, self.read_only()).file_attributes,
        })
    }

    /// The descriptor for an open handle.
    ///
    /// # Errors
    ///
    /// nothing today: the answer is static. the signature keeps the length
    /// separate because the caller's buffer may be smaller.
    pub(crate) fn get_security(
        &self,
        _context: &FileContext,
        security_descriptor: Option<&mut [c_void]>,
    ) -> winfsp::Result<u64> {
        let descriptor = descriptor(self.read_only());
        Ok(write_into(security_descriptor, &descriptor))
    }

    /// ACL writes. refused, not swallowed: the descriptor is the volume's, and
    /// an application that believes it changed an ACL would be lied to.
    pub(crate) fn set_security(
        &self,
        context: &FileContext,
        _security_information: u32,
        _modification_descriptor: ModificationDescriptor,
    ) -> winfsp::Result<()> {
        tracing::debug!(
            entry = %context.entry_id(),
            "set_security refused: the volume serves one descriptor"
        );
        Err(fsp(STATUS_ACCESS_DENIED))
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, unsafe_code)]

    use super::*;

    fn be32(bytes: &[u8], at: usize) -> u32 {
        u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap())
    }

    fn be16(bytes: &[u8], at: usize) -> u16 {
        u16::from_le_bytes(bytes[at..at + 2].try_into().unwrap())
    }

    #[test]
    fn the_descriptor_is_self_relative_with_a_dacl() {
        let bytes = descriptor(false);
        assert_eq!(bytes[0], 1, "revision");
        let control = be16(&bytes, 2);
        assert_eq!(control & SE_SELF_RELATIVE.0, SE_SELF_RELATIVE.0);
        assert_eq!(control & SE_DACL_PRESENT.0, SE_DACL_PRESENT.0);
        // no SACL: auditing is not a thing this volume does
        assert_eq!(be32(&bytes, 12), 0);
    }

    #[test]
    fn every_offset_points_inside_the_descriptor() {
        let bytes = descriptor(false);
        let owner = be32(&bytes, 4) as usize;
        let group = be32(&bytes, 8) as usize;
        let dacl = be32(&bytes, 16) as usize;
        assert!(owner < bytes.len());
        assert!(group < bytes.len());
        assert!(dacl < bytes.len());
        // the owner and group slots hold the SID bytes verbatim
        assert_eq!(
            &bytes[owner..owner + SID_BUILTIN_ADMINS.len()],
            SID_BUILTIN_ADMINS
        );
        assert_eq!(
            &bytes[group..group + SID_LOCAL_SYSTEM.len()],
            SID_LOCAL_SYSTEM
        );
        // and the ACL ends exactly where the descriptor does
        let acl_len = be16(&bytes, dacl + 2) as usize;
        assert_eq!(dacl + acl_len, bytes.len());
    }

    #[test]
    fn all_three_trustees_are_granted_in_a_writable_volume() {
        let bytes = descriptor(false);
        let dacl = be32(&bytes, 16) as usize;
        assert_eq!(be16(&bytes, dacl), 2, "ACL revision 2");
        let aces = be16(&bytes, dacl + 4);
        assert_eq!(aces, 3);

        let mut at = dacl + ACL_HEADER_LEN;
        for expected in [
            SID_LOCAL_SYSTEM,
            SID_BUILTIN_ADMINS,
            SID_AUTHENTICATED_USERS,
        ] {
            assert_eq!(bytes[at], 0, "ACCESS_ALLOWED_ACE_TYPE");
            let size = be16(&bytes, at + 2) as usize;
            assert_eq!(size, ACE_HEADER_LEN + expected.len());
            assert_eq!(be32(&bytes, at + 4), FILE_ALL_ACCESS.0, "full access");
            assert_eq!(&bytes[at + ACE_HEADER_LEN..at + size], expected);
            at += size;
        }
        assert_eq!(at, bytes.len(), "no bytes left over after the last ace");
    }

    #[test]
    fn a_read_only_volume_grants_read_and_nothing_else() {
        let bytes = descriptor(true);
        let dacl = be32(&bytes, 16) as usize;
        let mut at = dacl + ACL_HEADER_LEN;
        for _ in 0..3 {
            let size = be16(&bytes, at + 2) as usize;
            let mask = be32(&bytes, at + 4);
            assert_eq!(mask, FILE_GENERIC_READ.0);
            assert_eq!(mask & 0x0000_0002, 0, "no FILE_WRITE_DATA");
            at += size;
        }
    }

    #[test]
    fn a_short_buffer_keeps_the_full_length_visible() {
        let descriptor = descriptor(false);
        let mut buffer = vec![0_u8; 16];
        let c_voids: &mut [c_void] = unsafe {
            std::slice::from_raw_parts_mut(buffer.as_mut_ptr().cast::<c_void>(), buffer.len())
        };
        let length = write_into(Some(c_voids), &descriptor);
        assert_eq!(length as usize, descriptor.len());
        assert_eq!(
            &buffer[..16],
            &descriptor[..16],
            "as much as fits was copied"
        );

        // no buffer at all: the caller asked for the size
        assert_eq!(write_into(None, &descriptor) as usize, descriptor.len());
    }

    #[test]
    fn a_large_enough_buffer_gets_the_whole_descriptor() {
        let descriptor = descriptor(false);
        let mut buffer = vec![0_u8; descriptor.len()];
        let c_voids: &mut [c_void] = unsafe {
            std::slice::from_raw_parts_mut(buffer.as_mut_ptr().cast::<c_void>(), buffer.len())
        };
        assert_eq!(
            write_into(Some(c_voids), &descriptor) as usize,
            descriptor.len()
        );
        assert_eq!(buffer, descriptor);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_descriptor_is_served_by_name_and_by_handle() {
        use windows::Win32::Storage::FileSystem::FILE_ATTRIBUTE_ARCHIVE;
        use winfsp::U16CString;
        use winfsp::filesystem::FileSecurity;

        use crate::fileinfo::tests::Volume;

        let volume = Volume::new().await;
        let entry = volume.create_file("a.txt").await;
        let wide = U16CString::from_str("\\a.txt").unwrap();

        // the first call of every security query: no buffer, size only
        let by_name = volume
            .semantics
            .get_security_by_name(wide.as_ucstr(), None, |_| None)
            .expect("an existing name has a descriptor");
        assert_eq!(
            by_name.sz_security_descriptor as usize,
            descriptor(false).len()
        );
        assert_eq!(by_name.attributes, FILE_ATTRIBUTE_ARCHIVE.0);
        assert!(!by_name.reparse);

        let context = volume
            .semantics
            .context_for(&entry, &volume.path("\\a.txt"), 0, s3drive_fs::Access::Read)
            .expect("an open handle");
        assert_eq!(
            volume
                .semantics
                .get_security(&context, None)
                .expect("size only") as usize,
            descriptor(false).len()
        );

        // a name that does not resolve has no security to report
        let missing = U16CString::from_str("\\gone.txt").unwrap();
        assert!(
            volume
                .semantics
                .get_security_by_name(missing.as_ucstr(), None, |_| None)
                .is_err()
        );

        // an ACL write is refused, never swallowed; the descriptor type itself
        // cannot be built outside the crate, so only the resolver case is left
        // to exercise from here

        // a reparse point the resolver knows about answers instead of us
        let resolved = volume
            .semantics
            .get_security_by_name(wide.as_ucstr(), None, |_| {
                Some(FileSecurity {
                    reparse: true,
                    sz_security_descriptor: 7,
                    attributes: 0,
                })
            });
        let resolved = resolved.expect("the resolver answered");
        assert!(resolved.reparse);
        assert_eq!(resolved.sz_security_descriptor, 7);
    }
}
