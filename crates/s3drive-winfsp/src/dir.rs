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
//!
//! ## what the adapter decides and what it refuses
//!
//! `CreateFile` carries a disposition (what to do when the name exists) and a
//! set of create options. the disposition decides between open, open-and-
//! truncate, create and collision; the options decide file versus directory and
//! whether the handle dies with its last close. neither is invented here —
//! [`Disposition`] is a straight reading of the `NtCreateFile` values.
//!
//! three things are deliberately not stored: the allocation size (derived from
//! the file size), the security descriptor passed to `create` (one static
//! descriptor for the volume, see the `security` module) and any attribute other
//! than archive/directory/read-only (refused, not silently dropped — the mount
//! mode is what makes a file read-only here).

use std::ffi::c_void;
use std::sync::Arc;

use s3drive_fs::{Access, FileHandle, FsError};
use s3drive_namespace::{EntryId, EntryRecord, IndexError};
use tokio_util::sync::CancellationToken;
use windows::Win32::Foundation::{
    GENERIC_READ, GENERIC_WRITE, STATUS_DELETE_PENDING, STATUS_NOT_SUPPORTED,
    STATUS_OBJECT_NAME_COLLISION, STATUS_OBJECT_NAME_INVALID, STATUS_OBJECT_NAME_NOT_FOUND,
};
use windows::Win32::Storage::FileSystem::{FILE_APPEND_DATA, FILE_READ_DATA, FILE_WRITE_DATA};
use winfsp::U16CStr;
use winfsp::filesystem::{DirInfo, DirMarker, OpenFileInfo, WideNameInfo};

use crate::admission::Class;
use crate::context::{FileContext, Semantics};
use crate::fileinfo::{file_info_of, fill, listing, listing_page};
use crate::names::{self, FsPath};
use crate::ntstatus::{self, fsp};

/// `NtCreateFile` create options. windows-rs does not re-export these (they are
/// not a Win32 API and have no `FILE_*` handle-rights spelling), so they are
/// spelled out with the header's values.
pub(crate) const FILE_DIRECTORY_FILE: u32 = 0x0000_0001;
/// The open insists on a file.
pub(crate) const FILE_NON_DIRECTORY_FILE: u32 = 0x0000_0040;
/// Delete the entry when its last handle is cleaned up. arrives at open time,
/// never as a `set_delete` call.
pub(crate) const FILE_DELETE_ON_CLOSE: u32 = 0x0000_1000;

const DISPOSITION_MASK: u32 = 0x00FF_0000;
const DISPOSITION_SHIFT: u32 = 16;

/// The disposition half of `create_options`: what `CreateFile` asked for when
/// the name is already there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Disposition {
    /// Replace the file: open it and truncate. `CREATE_ALWAYS`.
    Supersede,
    /// Only open it: a miss is name-not-found.
    Open,
    /// Only create it: an existing name collides.
    Create,
    /// Open when it exists, create when it does not.
    OpenIf,
    /// Truncate when it exists, name-not-found when it does not.
    Overwrite,
    /// Truncate when it exists, create when it does not.
    OverwriteIf,
}

/// What to do with a name that is already taken.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OnExisting {
    /// Open as it is.
    Open,
    /// Open and truncate.
    OpenAndTruncate,
    /// The caller did not allow an existing name.
    Collision,
}

/// What to do when nothing answers to the name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OnMissing {
    /// Create a new entry.
    Create,
    /// The caller asked for an existing file only.
    NotFound,
}

impl Disposition {
    /// Read the disposition out of the option word.
    pub(crate) fn from_options(create_options: u32) -> Self {
        match (create_options & DISPOSITION_MASK) >> DISPOSITION_SHIFT {
            0 => Self::Supersede,
            1 => Self::Open,
            2 => Self::Create,
            3 => Self::OpenIf,
            4 => Self::Overwrite,
            // 5 is FILE_OVERWRITE_IF, and a value a future driver invents gets
            // the same forgiving treatment: truncate if there, create if not
            _ => Self::OverwriteIf,
        }
    }

    /// The decision for a name that exists.
    pub(crate) fn on_existing(self) -> OnExisting {
        match self {
            Self::Open | Self::OpenIf => OnExisting::Open,
            Self::Supersede | Self::Overwrite | Self::OverwriteIf => OnExisting::OpenAndTruncate,
            Self::Create => OnExisting::Collision,
        }
    }

    /// The decision for a name that does not exist.
    pub(crate) fn on_missing(self) -> OnMissing {
        match self {
            Self::Open | Self::Overwrite => OnMissing::NotFound,
            Self::Create | Self::OpenIf | Self::Supersede | Self::OverwriteIf => OnMissing::Create,
        }
    }
}

/// What the application asked to do with the handle, in the engine's vocabulary.
///
/// `granted_access` is a rights mask, not a mode: `GENERIC_READ` covers content
/// reads, `FILE_READ_DATA` names them specifically, and a metadata-only open
/// (`FILE_READ_ATTRIBUTES`) lands on `Read` because a handle that may read is
/// harmless for one that only queries attributes.
pub(crate) fn access_from(granted_access: u32) -> Access {
    let read = granted_access & (GENERIC_READ.0 | FILE_READ_DATA.0) != 0;
    let write = granted_access & (GENERIC_WRITE.0 | FILE_WRITE_DATA.0 | FILE_APPEND_DATA.0) != 0;
    match (read, write) {
        (true, true) => Access::ReadWrite,
        (false, true) => Access::Write,
        _ => Access::Read,
    }
}

/// Whether the engine means "nothing answers to that path".
///
/// the same namespace error arrives in two spellings: the in-memory index
/// reports [`FsError::Index`], the sqlite store wraps it in
/// [`FsError::Metadata`]. a create path cannot care which one it got.
fn is_missing(error: &FsError) -> bool {
    let missing = |error: &IndexError| {
        matches!(
            error,
            IndexError::NotFound { .. }
                | IndexError::EntryNotFound { .. }
                | IndexError::ParentNotFound { .. }
        )
    };
    match error {
        FsError::Index(error) => missing(error),
        FsError::Metadata(s3drive_metadata::MetadataError::Index(error)) => missing(error),
        _ => false,
    }
}

impl Semantics {
    /// Open an existing entry.
    pub(crate) fn open(
        &self,
        file_name: &U16CStr,
        create_options: u32,
        granted_access: u32,
        file_info: &mut OpenFileInfo,
    ) -> winfsp::Result<FileContext> {
        let path = names::parse(file_name)?;
        let entry = self.entry_at(&path.posix())?;
        let context =
            self.context_for(&entry, &path, create_options, access_from(granted_access))?;
        self.report(&entry, file_info);
        Ok(context)
    }

    /// Create a file or a directory and open it.
    // the argument list is WinFsp's, not ours: the trait signature is fixed by
    // bindgen and every parameter is used by the create path
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn create(
        &self,
        file_name: &U16CStr,
        create_options: u32,
        granted_access: u32,
        file_attributes: u32,
        security_descriptor: Option<&[c_void]>,
        allocation_size: u64,
        extra_buffer: Option<&[u8]>,
        extra_buffer_is_reparse_point: bool,
        file_info: &mut OpenFileInfo,
    ) -> winfsp::Result<FileContext> {
        let path = names::parse(file_name)?;
        if extra_buffer_is_reparse_point && extra_buffer.is_some() {
            // reparse points are declared off in the volume parameters
            return Err(fsp(STATUS_NOT_SUPPORTED));
        }
        if security_descriptor.is_some() {
            tracing::debug!(
                path = %path.posix(),
                "ignoring the security descriptor on create: the volume serves one descriptor"
            );
        }
        // allocation is derived from the size, so the hint changes nothing here
        let _ = allocation_size;
        self.attribute_change(file_attributes)?;

        let entry = self.create_target(&path, create_options)?;
        let context =
            self.context_for(&entry, &path, create_options, access_from(granted_access))?;
        self.report(&entry, file_info);
        Ok(context)
    }

    /// The record behind a path.
    ///
    /// # Errors
    ///
    /// as [`Semantics::entry`].
    pub(crate) fn entry_at(&self, path: &str) -> winfsp::Result<EntryRecord> {
        let engine = Arc::clone(self.state.engine());
        let posix = path.to_owned();
        self.call("getattr", Class::Metadata, async move {
            engine.getattr(&posix).await
        })
    }

    /// What a create should end up opening: an existing entry, a truncated one,
    /// or a new one. the disposition decides, the engine does.
    fn create_target(&self, path: &FsPath, create_options: u32) -> winfsp::Result<EntryRecord> {
        let disposition = Disposition::from_options(create_options);
        match self.entry_if_present(&path.posix())? {
            Some(existing) => match disposition.on_existing() {
                OnExisting::Open => Ok(existing),
                OnExisting::OpenAndTruncate => {
                    if existing.is_directory() {
                        tracing::debug!(
                            path = %path.posix(),
                            "create asked to overwrite a directory; truncating nothing"
                        );
                        return Err(ntstatus::fsp_from_fs(&FsError::NotAFile {
                            id: existing.id,
                        }));
                    }
                    self.truncate_entry(existing.id, 0)?;
                    self.entry(existing.id)
                }
                OnExisting::Collision => {
                    tracing::debug!(path = %path.posix(), "create collided with an existing entry");
                    Err(fsp(STATUS_OBJECT_NAME_COLLISION))
                }
            },
            None => {
                if disposition.on_missing() == OnMissing::NotFound {
                    return Err(fsp(STATUS_OBJECT_NAME_NOT_FOUND));
                }
                self.create_entry(path, create_options & FILE_DIRECTORY_FILE != 0)
            }
        }
    }

    /// The record behind a path, `None` when nothing is there.
    ///
    /// # Errors
    ///
    /// everything except "not found".
    pub(crate) fn entry_if_present(&self, path: &str) -> winfsp::Result<Option<EntryRecord>> {
        let engine = Arc::clone(self.state.engine());
        let posix = path.to_owned();
        self.call("getattr", Class::Metadata, async move {
            match engine.getattr(&posix).await {
                Ok(entry) => Ok(Some(entry)),
                Err(error) if is_missing(&error) => Ok(None),
                Err(error) => Err(error),
            }
        })
    }

    /// Create the entry the name points at.
    fn create_entry(&self, path: &FsPath, directory: bool) -> winfsp::Result<EntryRecord> {
        let Some(parent) = path.parent() else {
            // the volume root is not creatable
            tracing::debug!("create of the volume root refused");
            return Err(fsp(STATUS_OBJECT_NAME_INVALID));
        };
        let Some(name) = path.file_name() else {
            return Err(fsp(STATUS_OBJECT_NAME_INVALID));
        };
        let parent = parent.to_posix();
        let name = name.to_owned();
        // a miss on the way to the name is a *path* miss on windows, and
        // applications branch on the difference (`CreateDirectory` and
        // `CreateFile` report different text). the engine reports both as "not
        // found", so the parent is checked instead of guessed from the status.
        if self.entry_if_present(&parent)?.is_none() {
            tracing::debug!(parent = %parent, "create under a missing directory");
            return Err(fsp(
                windows::Win32::Foundation::STATUS_OBJECT_PATH_NOT_FOUND,
            ));
        }
        let engine = Arc::clone(self.state.engine());
        self.call("create", Class::Metadata, async move {
            if directory {
                engine.create_dir(&parent, &name).await
            } else {
                engine.create_file(&parent, &name).await
            }
        })
    }

    /// Turn a resolved entry into the handle WinFsp keeps.
    pub(crate) fn context_for(
        &self,
        entry: &EntryRecord,
        path: &FsPath,
        create_options: u32,
        access: Access,
    ) -> winfsp::Result<FileContext> {
        if entry.is_delete_pending() {
            // the entry keeps its name until the last handle closes, but no new
            // open is accepted: that is the whole point of the marking
            tracing::debug!(entry = %entry.id, "open of a delete-pending entry refused");
            return Err(fsp(STATUS_DELETE_PENDING));
        }
        let directory = entry.is_directory();
        if path.directory_only && !directory {
            // the application ended the name with a separator
            return Err(fsp(STATUS_OBJECT_NAME_INVALID));
        }
        if create_options & FILE_NON_DIRECTORY_FILE != 0 && directory {
            return Err(ntstatus::fsp_from_fs(&FsError::NotAFile { id: entry.id }));
        }
        // directories live in the index only: no staging, no content handle
        let handle = if directory {
            None
        } else {
            Some(self.open_handle(entry, access)?)
        };
        Ok(FileContext::new(
            entry.id,
            handle,
            access,
            create_options & FILE_DELETE_ON_CLOSE != 0,
            // the token is this handle's own: cleanup trips it so a read in
            // flight for a closed handle gives up instead of lingering
            CancellationToken::new(),
        ))
    }

    /// Open the engine handle that owns this entry's staging.
    fn open_handle(&self, entry: &EntryRecord, access: Access) -> winfsp::Result<FileHandle> {
        let engine = Arc::clone(self.state.engine());
        let record = entry.clone();
        self.call("open", Class::Metadata, async move {
            engine.open_entry(record, access).await
        })
    }

    /// Fill the `FileInfo` WinFsp shows for the entry just opened.
    fn report(&self, entry: &EntryRecord, file_info: &mut OpenFileInfo) {
        *file_info.as_mut() = file_info_of(entry, self.read_only());
    }

    /// Fill the caller's buffer with one page of entries, resuming after the
    /// marker.
    pub(crate) fn read_directory(
        &self,
        context: &FileContext,
        pattern: Option<&U16CStr>,
        marker: DirMarker,
        buffer: &mut [u8],
    ) -> winfsp::Result<u32> {
        if let Some(pattern) = pattern {
            // `pass_query_directory_pattern` is off, so WinFsp matched the
            // pattern itself and this is a trace line, never a filter
            tracing::trace!(
                pattern = %pattern.to_string_lossy(),
                "the driver is listing with a pattern it already applied"
            );
        }
        let marker = marker.inner_as_cstr().map(names::marker_name).transpose()?;
        let (own, parent, children) = self.listing_records(context.entry_id())?;
        let listing = listing(&own, parent.as_ref(), &children, self.read_only());
        let page = listing_page(&listing, marker.as_deref());
        fill(buffer, page)
    }

    /// The three records one listing needs, in one hop: the directory itself,
    /// its parent (for `..`) and one page of children.
    ///
    /// # Errors
    ///
    /// `STATUS_NOT_A_DIRECTORY` for a file handle, plus the usual engine
    /// statuses.
    pub(crate) fn listing_records(
        &self,
        id: EntryId,
    ) -> winfsp::Result<(EntryRecord, Option<EntryRecord>, Vec<EntryRecord>)> {
        let engine = Arc::clone(self.state.engine());
        self.call("read_directory", Class::Metadata, async move {
            let own = engine.getattr_by_id(id).await?;
            if !own.is_directory() {
                return Err(FsError::NotADirectory { id });
            }
            let parent = match own.parent_id {
                Some(parent) => Some(engine.getattr_by_id(parent).await?),
                None => None,
            };
            let path = {
                let index = engine.index();
                let guard = index.lock().await;
                guard.path_of(id).map_err(FsError::from)?
            };
            let children = engine.list(&path.to_posix()).await?;
            Ok((own, parent, children))
        })
    }

    /// A single child by name, without walking the directory.
    ///
    /// `pass_query_directory_filename` is on, so Explorer and `dir` ask for one
    /// name at a time; answering costs one index read instead of a page walk.
    pub(crate) fn get_dir_info_by_name(
        &self,
        context: &FileContext,
        file_name: &U16CStr,
        out_dir_info: &mut DirInfo,
    ) -> winfsp::Result<()> {
        let path = names::parse(file_name)?;
        let entry = self.entry_at(&path.posix())?;
        if entry.parent_id != Some(context.entry_id()) {
            // the driver asked this handle for a name that is not its child
            tracing::debug!(
                path = %path.posix(),
                handle = %context.entry_id(),
                "single-name lookup outside the handle's directory"
            );
            return Err(fsp(STATUS_OBJECT_NAME_NOT_FOUND));
        }
        out_dir_info.reset();
        out_dir_info.set_name(&entry.name)?;
        *out_dir_info.file_info_mut() = file_info_of(&entry, self.read_only());
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use s3drive_fs::Access;
    use windows::Win32::Storage::FileSystem::{FILE_ATTRIBUTE_ARCHIVE, FILE_ATTRIBUTE_DIRECTORY};
    use winfsp::U16CString;

    use crate::fileinfo::tests::Volume;

    use super::*;

    fn status(error: winfsp::FspError) -> i32 {
        error.to_ntstatus()
    }

    #[test]
    fn access_follows_the_rights_the_application_asked_for() {
        assert_eq!(access_from(GENERIC_READ.0), Access::Read);
        assert_eq!(access_from(GENERIC_WRITE.0), Access::Write);
        assert_eq!(
            access_from(GENERIC_READ.0 | GENERIC_WRITE.0),
            Access::ReadWrite
        );
        // the specific rights, with no generic bit set
        assert_eq!(access_from(FILE_READ_DATA.0), Access::Read);
        assert_eq!(access_from(FILE_WRITE_DATA.0), Access::Write);
        assert_eq!(access_from(FILE_APPEND_DATA.0), Access::Write);
        // a metadata-only open is harmless as `Read`
        assert_eq!(access_from(0), Access::Read);
    }

    #[test]
    fn a_disposition_decides_open_truncate_create_or_collide() {
        let cases = [
            (0x0000_0000, Disposition::Supersede),
            (0x0001_0000, Disposition::Open),
            (0x0002_0000, Disposition::Create),
            (0x0003_0000, Disposition::OpenIf),
            (0x0004_0000, Disposition::Overwrite),
            (0x0005_0000, Disposition::OverwriteIf),
        ];
        for (options, expected) in cases {
            assert_eq!(Disposition::from_options(options), expected);
        }
        // the other option bits do not leak into the disposition
        assert_eq!(
            Disposition::from_options(0x0003_0000 | FILE_DIRECTORY_FILE | FILE_DELETE_ON_CLOSE),
            Disposition::OpenIf
        );

        assert_eq!(Disposition::Open.on_existing(), OnExisting::Open);
        assert_eq!(Disposition::Create.on_existing(), OnExisting::Collision);
        assert_eq!(
            Disposition::Supersede.on_existing(),
            OnExisting::OpenAndTruncate
        );
        assert_eq!(
            Disposition::OverwriteIf.on_existing(),
            OnExisting::OpenAndTruncate
        );

        assert_eq!(Disposition::Open.on_missing(), OnMissing::NotFound);
        assert_eq!(Disposition::Overwrite.on_missing(), OnMissing::NotFound);
        assert_eq!(Disposition::Create.on_missing(), OnMissing::Create);
        assert_eq!(Disposition::OpenIf.on_missing(), OnMissing::Create);
        assert_eq!(Disposition::Supersede.on_missing(), OnMissing::Create);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_created_file_opens_with_a_handle_and_no_size() {
        let volume = Volume::new().await;
        let path = volume.path("\\a.txt");
        let entry = volume.semantics.create_entry(&path, false).unwrap();
        assert_eq!(entry.name, "a.txt");
        assert!(!entry.is_directory());

        let context = volume
            .semantics
            .context_for(&entry, &path, FILE_NON_DIRECTORY_FILE, Access::ReadWrite)
            .unwrap();
        assert_eq!(context.entry_id(), entry.id);
        assert!(
            context.handle().is_some(),
            "a file open owns a content handle"
        );
        assert_eq!(context.access(), Access::ReadWrite);
        assert!(!context.delete_on_close());

        let stored = volume.semantics.entry(entry.id).unwrap();
        let info = file_info_of(&stored, false);
        assert_eq!(info.file_size, 0);
        assert_eq!(info.file_attributes, FILE_ATTRIBUTE_ARCHIVE.0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_created_directory_opens_without_a_handle() {
        let volume = Volume::new().await;
        let path = volume.path("\\docs\\");
        let entry = volume.semantics.create_entry(&path, true).unwrap();
        assert!(entry.is_directory());

        let context = volume
            .semantics
            .context_for(&entry, &path, FILE_DIRECTORY_FILE, Access::Read)
            .unwrap();
        assert!(context.handle().is_none(), "a directory has no staging");
        assert_eq!(
            file_info_of(&entry, false).file_attributes,
            FILE_ATTRIBUTE_DIRECTORY.0
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_directory_opened_as_a_file_is_refused() {
        let volume = Volume::new().await;
        let path = volume.path("\\docs");
        let entry = volume.semantics.create_entry(&path, true).unwrap();
        let error = volume
            .semantics
            .context_for(&entry, &path, FILE_NON_DIRECTORY_FILE, Access::Read)
            .err()
            .expect("FILE_NON_DIRECTORY_FILE on a directory");
        assert_eq!(
            status(error),
            windows::Win32::Foundation::STATUS_FILE_IS_A_DIRECTORY.0
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_file_opened_with_a_trailing_separator_is_refused() {
        let volume = Volume::new().await;
        let entry = volume.create_file("a.txt").await;
        let path = volume.path("\\a.txt\\");
        assert!(path.directory_only);
        let error = volume
            .semantics
            .context_for(&entry, &path, 0, Access::Read)
            .err()
            .expect("a file cannot be opened as a directory");
        assert_eq!(status(error), STATUS_OBJECT_NAME_INVALID.0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn create_of_an_existing_name_follows_the_disposition() {
        let volume = Volume::new().await;
        let path = volume.path("\\a.txt");
        volume.semantics.create_entry(&path, false).unwrap();

        let collided = volume
            .semantics
            .create_target(&path, 0x0002_0000)
            .expect_err("FILE_CREATE on an existing name");
        assert_eq!(status(collided), STATUS_OBJECT_NAME_COLLISION.0);

        // FILE_OPEN_IF finds it
        let opened = volume.semantics.create_target(&path, 0x0003_0000).unwrap();
        assert_eq!(opened.name, "a.txt");

        // and a disposition that wants an existing file says so
        let missing = volume.path("\\gone.txt");
        let error = volume
            .semantics
            .create_target(&missing, 0x0001_0000)
            .expect_err("FILE_OPEN on a missing name");
        assert_eq!(status(error), STATUS_OBJECT_NAME_NOT_FOUND.0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn create_of_a_missing_name_creates_a_file_or_a_directory() {
        let volume = Volume::new().await;
        let file = volume
            .semantics
            .create_target(&volume.path("\\deep\\file.txt"), 0x0002_0002)
            .expect_err("the parent directory does not exist");
        // the miss is in the middle of the path, and the engine says so
        assert_eq!(
            status(file),
            windows::Win32::Foundation::STATUS_OBJECT_PATH_NOT_FOUND.0
        );

        let dir = volume
            .semantics
            .create_target(&volume.path("\\deep"), FILE_DIRECTORY_FILE)
            .unwrap();
        assert!(dir.is_directory());
        let file = volume
            .semantics
            .create_target(&volume.path("\\deep\\file.txt"), 0x0002_0000)
            .unwrap();
        assert!(!file.is_directory());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn supersede_truncates_what_was_staged() {
        let volume = Volume::new().await;
        let path = volume.path("\\a.txt");
        let entry = volume.semantics.create_entry(&path, false).unwrap();
        // the writer stays open: a staged size is the entry's answer only while
        // somebody holds it
        let _staged = volume.stage(entry.id, b"0123456789").await;
        // the pending staged size is what an application sees
        assert_eq!(volume.semantics.entry(entry.id).unwrap().size, 10);

        let replaced = volume.semantics.create_target(&path, 0x0000_0000).unwrap();
        assert_eq!(replaced.id, entry.id);
        assert_eq!(volume.semantics.entry(entry.id).unwrap().size, 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn delete_on_close_is_remembered_on_the_handle() {
        let volume = Volume::new().await;
        let entry = volume.create_file("a.txt").await;
        let path = volume.path("\\a.txt");
        let context = volume
            .semantics
            .context_for(&entry, &path, FILE_DELETE_ON_CLOSE, Access::ReadWrite)
            .unwrap();
        assert!(context.delete_on_close());
        let plain = volume
            .semantics
            .context_for(&entry, &path, 0, Access::Read)
            .unwrap();
        assert!(!plain.delete_on_close());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_delete_pending_entry_is_not_openable() {
        let volume = Volume::new().await;
        let entry = volume.create_file("a.txt").await;
        volume.engine.mark_delete(entry.id).await.unwrap();
        // an open resolves the name and gets the frozen record, not a stale one
        let frozen = volume
            .semantics
            .entry_at(&volume.path("\\a.txt").posix())
            .unwrap();
        assert!(frozen.is_delete_pending());
        let path = volume.path("\\a.txt");
        let error = volume
            .semantics
            .context_for(&frozen, &path, 0, Access::Read)
            .err()
            .expect("a delete-pending entry accepts no new open");
        assert_eq!(status(error), STATUS_DELETE_PENDING.0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_directory_listing_walks_the_index() {
        let volume = Volume::new().await;
        volume.engine.create_dir("", "docs").await.unwrap();
        volume.engine.create_file("docs", "b.txt").await.unwrap();
        volume.engine.create_file("docs", "a.txt").await.unwrap();
        let docs = volume.semantics.entry_at("docs").unwrap();
        assert!(docs.is_directory());

        let (own, parent, children) = volume.semantics.listing_records(docs.id).unwrap();
        assert_eq!(own.id, docs.id);
        assert_eq!(
            parent.as_ref().map(|record| record.id),
            Some(EntryId::root())
        );
        let mut names: Vec<&str> = children.iter().map(|child| child.name.as_str()).collect();
        names.sort_unstable();
        assert_eq!(names, ["a.txt", "b.txt"]);

        // and the page the driver gets starts with `.` and `..`
        let page = listing(&own, parent.as_ref(), &children, false);
        assert_eq!(page[0].name, ".");
        assert_eq!(page[1].name, "..");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_listing_of_a_file_is_not_a_directory() {
        let volume = Volume::new().await;
        let file = volume.create_file("a.txt").await;
        let error = volume
            .semantics
            .listing_records(file.id)
            .expect_err("a file has no children");
        assert_eq!(
            status(error),
            windows::Win32::Foundation::STATUS_NOT_A_DIRECTORY.0
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_single_name_lookup_answers_only_for_direct_children() {
        let volume = Volume::new().await;
        volume.engine.create_dir("", "docs").await.unwrap();
        volume.engine.create_file("docs", "a.txt").await.unwrap();
        volume.create_file("outside.txt").await;
        let docs = volume.semantics.entry_at("docs").unwrap();
        let context = volume
            .semantics
            .context_for(
                &docs,
                &volume.path("\\docs"),
                FILE_DIRECTORY_FILE,
                Access::Read,
            )
            .unwrap();

        let mut info = DirInfo::new();
        let child = U16CString::from_str("\\docs\\a.txt").unwrap();
        volume
            .semantics
            .get_dir_info_by_name(&context, child.as_ucstr(), &mut info)
            .expect("the child of this handle");
        assert_eq!(info.file_info_mut().file_size, 0);

        let missing = U16CString::from_str("\\docs\\gone.txt").unwrap();
        let error = volume
            .semantics
            .get_dir_info_by_name(&context, missing.as_ucstr(), &mut info)
            .expect_err("no such child");
        assert_eq!(status(error), STATUS_OBJECT_NAME_NOT_FOUND.0);

        // a name that exists but belongs to another directory is not this
        // handle's business: the driver asked the wrong handle
        let elsewhere = U16CString::from_str("\\outside.txt").unwrap();
        let error = volume
            .semantics
            .get_dir_info_by_name(&context, elsewhere.as_ucstr(), &mut info)
            .expect_err("not a child of this handle");
        assert_eq!(status(error), STATUS_OBJECT_NAME_NOT_FOUND.0);
    }
}
