//! The single implementation of `FileSystemContext` and
//! `AsyncFileSystemContext`, and nothing else.
//!
//! a trait can only be implemented once, so it is implemented here and every
//! body is a one-line forward to an inherent method of the same name on one of
//! three sub-objects:
//!
//! - `semantics` — the synchronous calls that need the namespace: security,
//!   open/create, directory listings, file info, disposition, rename. the module
//!   that owns the behaviour also owns the body (`dir`, `fileinfo`, `security`,
//!   `disposition`, `rename`);
//! - `io` — read, write, flush, close and the async variants, plus `spawn_task`
//!   (`io`, `bridge`, `admission`);
//! - `mount_state` — volume info, the volume label and `dispatcher_stopped`
//!   (`volume`, `mount`).
//!
//! which method forwards where is part of the adapter plan, not of anyone's
//! implementation freedom. adding a body never edits this file: the forward
//! already points at an inherent method that exists.

use std::ffi::c_void;
use std::future::Future;
use std::sync::Arc;

use s3drive_fs::{Access, FileHandle};
use s3drive_namespace::EntryId;
use tokio_util::sync::CancellationToken;
use winfsp::U16CStr;
use winfsp::filesystem::{
    AsyncFileSystemContext, DirInfo, DirMarker, FileInfo, FileSecurity, FileSystemContext,
    ModificationDescriptor, OpenFileInfo, VolumeInfo,
};

use crate::ntstatus::unsupported;
use crate::state::AdapterState;

/// What WinFsp hands back into every later callback for one open handle.
///
/// it carries the entry id, the engine handle that owns the staged bytes, the
/// access mode the handle was opened with, the delete flag the framework
/// attached at open time, and a per-handle token `cleanup`/`close` trips.
///
/// it must be `Sync`: with the default `FineGuard` strategy WinFsp calls any
/// method on any thread through a shared reference.
///
/// the handle sits behind an `Arc` because the two paths need it differently:
/// the async vtable borrows it for the length of a call, while the synchronous
/// callbacks hand the work to the runtime and therefore need to own what they
/// hand over. the context still holds one logical owner, so the release reaches
/// the engine exactly once -- `close` unwraps the `Arc` and calls the engine,
/// and only a handle that a read still holds fails to unwrap, which the close
/// path reports rather than hides.
pub struct FileContext {
    pub(crate) entry: EntryId,
    /// `None` for handles that never touch file content: the root, plain
    /// directory opens, and anything opened metadata-only.
    pub(crate) handle: Option<Arc<FileHandle>>,
    pub(crate) access: Access,
    /// The `FILE_DELETE_ON_CLOSE` flag arrives at open time, not as a
    /// `set_delete` call, so it is recorded here and converted to a delete at
    /// cleanup.
    pub(crate) delete_on_close: bool,
    pub(crate) cancel: CancellationToken,
}

impl FileContext {
    /// Build a handle context. callers are the open/create paths.
    #[must_use]
    pub fn new(
        entry: EntryId,
        handle: Option<FileHandle>,
        access: Access,
        delete_on_close: bool,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            entry,
            handle: handle.map(Arc::new),
            access,
            delete_on_close,
            cancel,
        }
    }

    /// The entry this handle refers to.
    #[must_use]
    pub fn entry_id(&self) -> EntryId {
        self.entry
    }

    /// The engine handle, when this open owns one.
    #[must_use]
    pub fn handle(&self) -> Option<&FileHandle> {
        self.handle.as_deref()
    }

    /// The engine handle, shareable: the hop to the runtime has to own the work
    /// it hands over.
    #[must_use]
    pub(crate) fn handle_arc(&self) -> Option<Arc<FileHandle>> {
        self.handle.clone()
    }

    /// The access mode the handle was opened with.
    #[must_use]
    pub fn access(&self) -> Access {
        self.access
    }

    /// Whether the handle was opened with `FILE_DELETE_ON_CLOSE`.
    #[must_use]
    pub fn delete_on_close(&self) -> bool {
        self.delete_on_close
    }

    /// The per-handle cancellation token.
    #[must_use]
    pub fn cancel(&self) -> &CancellationToken {
        &self.cancel
    }
}

/// The filesystem context WinFsp talks to: shared state plus the three
/// sub-objects whose inherent methods carry the behaviour.
pub struct AdapterContext {
    state: Arc<AdapterState>,
    semantics: Semantics,
    io: Io,
    mount_state: MountState,
}

impl AdapterContext {
    /// Build a context for one mounted volume.
    #[must_use]
    pub fn new(state: Arc<AdapterState>) -> Self {
        Self {
            semantics: Semantics {
                state: Arc::clone(&state),
            },
            io: Io {
                state: Arc::clone(&state),
            },
            mount_state: MountState {
                state: Arc::clone(&state),
            },
            state,
        }
    }

    /// The shared per-mount state.
    #[must_use]
    pub fn state(&self) -> &AdapterState {
        &self.state
    }
}

/// Behaviour owner for the synchronous, namespace-facing callbacks.
pub(crate) struct Semantics {
    pub(crate) state: Arc<AdapterState>,
}

/// Behaviour owner for read, write, flush, close and the async path.
pub(crate) struct Io {
    pub(crate) state: Arc<AdapterState>,
}

/// Behaviour owner for volume info and the dispatcher's lifecycle.
pub(crate) struct MountState {
    pub(crate) state: Arc<AdapterState>,
}

impl Semantics {
    /// Refuse a call, naming the volume in the trace so a live log says which
    /// mount refused instead of leaving an anonymous status.
    pub(crate) fn refuse(&self, what: &'static str) -> winfsp::FspError {
        tracing::debug!(
            mount = %self.state.mount_name(),
            callback = what,
            "adapter does not implement this call yet"
        );
        unsupported(what)
    }
}

impl Io {
    /// Refuse a call; see [`Semantics::refuse`].
    pub(crate) fn refuse(&self, what: &'static str) -> winfsp::FspError {
        tracing::debug!(
            mount = %self.state.mount_name(),
            callback = what,
            "adapter does not implement this call yet"
        );
        unsupported(what)
    }
}

impl MountState {
    pub(crate) fn state(&self) -> &AdapterState {
        &self.state
    }
}

impl FileSystemContext for AdapterContext {
    type FileContext = FileContext;

    fn get_security_by_name(
        &self,
        file_name: &U16CStr,
        security_descriptor: Option<&mut [c_void]>,
        reparse_point_resolver: impl FnOnce(&U16CStr) -> Option<FileSecurity>,
    ) -> winfsp::Result<FileSecurity> {
        self.semantics
            .get_security_by_name(file_name, security_descriptor, reparse_point_resolver)
    }

    fn open(
        &self,
        file_name: &U16CStr,
        create_options: u32,
        granted_access: u32,
        file_info: &mut OpenFileInfo,
    ) -> winfsp::Result<Self::FileContext> {
        self.semantics
            .open(file_name, create_options, granted_access, file_info)
    }

    fn close(&self, context: Self::FileContext) {
        self.io.close(context);
    }

    fn create(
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
    ) -> winfsp::Result<Self::FileContext> {
        self.semantics.create(
            file_name,
            create_options,
            granted_access,
            file_attributes,
            security_descriptor,
            allocation_size,
            extra_buffer,
            extra_buffer_is_reparse_point,
            file_info,
        )
    }

    fn cleanup(&self, context: &Self::FileContext, file_name: Option<&U16CStr>, flags: u32) {
        self.semantics.cleanup(context, file_name, flags);
    }

    fn flush(
        &self,
        context: Option<&Self::FileContext>,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        self.io.flush(context, file_info)
    }

    fn get_file_info(
        &self,
        context: &Self::FileContext,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        self.semantics.get_file_info(context, file_info)
    }

    fn get_security(
        &self,
        context: &Self::FileContext,
        security_descriptor: Option<&mut [c_void]>,
    ) -> winfsp::Result<u64> {
        self.semantics.get_security(context, security_descriptor)
    }

    fn set_security(
        &self,
        context: &Self::FileContext,
        security_information: u32,
        modification_descriptor: ModificationDescriptor,
    ) -> winfsp::Result<()> {
        self.semantics
            .set_security(context, security_information, modification_descriptor)
    }

    fn overwrite(
        &self,
        context: &Self::FileContext,
        file_attributes: u32,
        replace_file_attributes: bool,
        allocation_size: u64,
        extra_buffer: Option<&[u8]>,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        self.semantics.overwrite(
            context,
            file_attributes,
            replace_file_attributes,
            allocation_size,
            extra_buffer,
            file_info,
        )
    }

    fn read_directory(
        &self,
        context: &Self::FileContext,
        pattern: Option<&U16CStr>,
        marker: DirMarker,
        buffer: &mut [u8],
    ) -> winfsp::Result<u32> {
        self.semantics
            .read_directory(context, pattern, marker, buffer)
    }

    fn rename(
        &self,
        context: &Self::FileContext,
        file_name: &U16CStr,
        new_file_name: &U16CStr,
        replace_if_exists: bool,
    ) -> winfsp::Result<()> {
        self.semantics
            .rename(context, file_name, new_file_name, replace_if_exists)
    }

    fn set_basic_info(
        &self,
        context: &Self::FileContext,
        file_attributes: u32,
        creation_time: u64,
        last_access_time: u64,
        last_write_time: u64,
        last_change_time: u64,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        self.semantics.set_basic_info(
            context,
            file_attributes,
            creation_time,
            last_access_time,
            last_write_time,
            last_change_time,
            file_info,
        )
    }

    fn set_delete(
        &self,
        context: &Self::FileContext,
        file_name: &U16CStr,
        delete_file: bool,
    ) -> winfsp::Result<()> {
        self.semantics.set_delete(context, file_name, delete_file)
    }

    fn set_file_size(
        &self,
        context: &Self::FileContext,
        new_size: u64,
        set_allocation_size: bool,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        self.semantics
            .set_file_size(context, new_size, set_allocation_size, file_info)
    }

    fn read(
        &self,
        context: &Self::FileContext,
        buffer: &mut [u8],
        offset: u64,
    ) -> winfsp::Result<u32> {
        self.io.read(context, buffer, offset)
    }

    fn write(
        &self,
        context: &Self::FileContext,
        buffer: &[u8],
        offset: u64,
        write_to_eof: bool,
        constrained_io: bool,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<u32> {
        self.io.write(
            context,
            buffer,
            offset,
            write_to_eof,
            constrained_io,
            file_info,
        )
    }

    fn get_dir_info_by_name(
        &self,
        context: &Self::FileContext,
        file_name: &U16CStr,
        out_dir_info: &mut DirInfo,
    ) -> winfsp::Result<()> {
        self.semantics
            .get_dir_info_by_name(context, file_name, out_dir_info)
    }

    fn get_volume_info(&self, out_volume_info: &mut VolumeInfo) -> winfsp::Result<()> {
        self.mount_state.get_volume_info(out_volume_info)
    }

    fn set_volume_label(
        &self,
        volume_label: &U16CStr,
        volume_info: &mut VolumeInfo,
    ) -> winfsp::Result<()> {
        self.mount_state.set_volume_label(volume_label, volume_info)
    }

    fn get_stream_info(
        &self,
        context: &Self::FileContext,
        buffer: &mut [u8],
    ) -> winfsp::Result<u32> {
        self.semantics.get_stream_info(context, buffer)
    }

    fn dispatcher_stopped(&self, normally: bool) {
        self.mount_state.dispatcher_stopped(normally);
    }
}

impl AsyncFileSystemContext for AdapterContext {
    fn spawn_task(&self, future: impl Future<Output = ()> + Send + 'static) {
        self.io.spawn_task(future);
    }

    fn read_async(
        &self,
        context: &Self::FileContext,
        buffer: &mut [u8],
        offset: u64,
    ) -> impl Future<Output = winfsp::Result<u32>> + Send {
        self.io.read_async(context, buffer, offset)
    }

    fn write_async(
        &self,
        context: &Self::FileContext,
        buffer: &[u8],
        offset: u64,
        write_to_eof: bool,
        constrained_io: bool,
        file_info: &mut FileInfo,
    ) -> impl Future<Output = winfsp::Result<u32>> + Send {
        self.io.write_async(
            context,
            buffer,
            offset,
            write_to_eof,
            constrained_io,
            file_info,
        )
    }

    fn read_directory_async(
        &self,
        context: &Self::FileContext,
        pattern: Option<&U16CStr>,
        marker: DirMarker<'_>,
        buffer: &mut [u8],
    ) -> impl Future<Output = winfsp::Result<u32>> + Send {
        self.io
            .read_directory_async(context, pattern, marker, buffer)
    }
}

/// With the default `FineGuard` strategy the framework calls any method from
/// any dispatcher thread, so the handle and the context both have to be `Sync`.
const _: fn() = || {
    fn assert_sync<T: Sync>() {}
    assert_sync::<FileContext>();
    assert_sync::<AdapterContext>();
};
