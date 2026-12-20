//! Host lifecycle: mount, start the dispatcher, stop, unmount.
//!
//! the shape the spike proved on a live mount: a `FileSystemHost` built with
//! `new_with_options_async` (the async vtable is what makes read/write/listing
//! return `STATUS_PENDING`), mounted on a drive letter, and started with an
//! *explicit* thread count. the crate's default count was never isolated — an
//! idle spike process held 23 threads — and an unexplained thread count in idle
//! is not a number to ship blind.
//!
//! shutdown order matters: unmount, then stop, then trip the bridge's shutdown
//! signal and the engine's token. the framework drains in-flight tasks through a
//! condvar barrier on drop, so anything that can wait forever (an operation with
//! no deadline) hangs unmount rather than failing it.
//!
//! `dispatcher_stopped` is the framework telling us the dispatcher is gone, and
//! `normally` is false when the driver was unloaded or something else went
//! wrong. the callback must not call `FspFileSystemStopServiceIfNecessary`; the
//! driver does that itself after we return.

use crate::context::MountState;

impl MountState {
    /// The dispatcher has stopped. trip shutdown; the engine's token is
    /// permanent, so a remount builds a new engine rather than reusing this one.
    pub(crate) fn dispatcher_stopped(&self, normally: bool) {
        if normally {
            tracing::info!(mount = %self.state().mount_name(), "dispatcher stopped");
        } else {
            tracing::warn!(
                mount = %self.state().mount_name(),
                "dispatcher stopped abnormally: the driver was unloaded or the volume failed"
            );
        }
    }
}
