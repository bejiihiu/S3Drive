//! How `s3drive unmount` reaches the process that holds the drive letter.
//!
//! a mounted volume lives in the process that mounted it: the drive letter, the
//! host and the dispatcher are all owned there, and `FspFileSystemRemoveMountPoint`
//! cannot be called from outside. So the mounting process listens on a named
//! event (`Local\s3drive-unmount-<name>`) and the unmount command sets it. One
//! event per mount, in the caller's session namespace: two users may each have
//! their own `S:` and never see each other's signal.
//!
//! a name that has no listener is reported honestly -- "nothing is mounted under
//! that name" -- instead of pretending the drive came down.

#![allow(unsafe_code)]

use windows::Win32::Foundation::{CloseHandle, HANDLE, WAIT_OBJECT_0};
use windows::Win32::System::Threading::{
    CreateEventW, EVENT_MODIFY_STATE, INFINITE, OpenEventW, SetEvent, WaitForSingleObject,
};
use windows::core::PCWSTR;

use crate::error::CliError;

/// Name of the event one mount listens on. The session-local namespace is
/// deliberate: a drive letter belongs to a user's session, not to the machine.
#[must_use]
pub fn event_name(mount: &str) -> String {
    format!("Local\\s3drive-unmount-{mount}")
}

/// The listening end: one per mounted volume, alive for as long as it is.
pub struct StopSignal {
    handle: HANDLE,
    name: String,
}

// the handle is used only through the Win32 calls below, which are thread-safe
// for a manual-reset event
unsafe impl Send for StopSignal {}

impl StopSignal {
    /// Create the event the unmount command will set.
    ///
    /// # Errors
    ///
    /// the event cannot be created (a name collision with a different object,
    /// out of handles).
    pub fn create(mount: &str) -> Result<Self, CliError> {
        let name = event_name(mount);
        let wide: Vec<u16> = name.encode_utf16().chain(std::iter::once(0)).collect();
        // manual reset: once set it stays set, so a signal that arrives before
        // the wait starts is not lost
        let handle =
            unsafe { CreateEventW(None, true, false, PCWSTR(wide.as_ptr())) }.map_err(|error| {
                CliError::message(format!(
                    "could not create the stop signal for {mount:?}: {error}"
                ))
            })?;
        Ok(Self { handle, name })
    }

    /// The event name, for a log line that says what to signal.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Block until somebody sets the event. This is the whole body of a
    /// foreground `s3drive mount`: event-driven, so the process costs nothing
    /// while it waits.
    ///
    /// # Errors
    ///
    /// the wait itself fails (the handle was closed underneath it).
    pub fn wait(&self) -> Result<(), CliError> {
        let outcome = unsafe { WaitForSingleObject(self.handle, INFINITE) };
        if outcome == WAIT_OBJECT_0 {
            Ok(())
        } else {
            Err(CliError::message(format!(
                "waiting for the stop signal failed: {}",
                windows::core::Error::from_thread()
            )))
        }
    }
}

impl Drop for StopSignal {
    fn drop(&mut self) {
        if !self.handle.is_invalid() {
            unsafe {
                let _ = CloseHandle(self.handle);
            }
        }
    }
}

/// Signal a mounted volume to come down.
///
/// `Ok(false)` means nobody is listening: no process mounted that name in this
/// session, so there is nothing to unmount.
///
/// # Errors
///
/// the event exists but cannot be set.
pub fn trip(mount: &str) -> Result<bool, CliError> {
    let Some(handle) = open(mount) else {
        return Ok(false);
    };
    let set = unsafe { SetEvent(handle) };
    // the signalling side owns its handle for exactly this long
    unsafe {
        let _ = CloseHandle(handle);
    }
    set.map_err(|error| {
        CliError::message(format!(
            "the stop signal for {mount:?} could not be set: {error}"
        ))
    })?;
    Ok(true)
}

/// Whether anybody is listening for `mount`.
#[must_use]
pub fn is_listening(mount: &str) -> bool {
    let Some(handle) = open(mount) else {
        return false;
    };
    unsafe {
        let _ = CloseHandle(handle);
    }
    true
}

/// Open the event, or `None` when there is no such object.
fn open(mount: &str) -> Option<HANDLE> {
    let name = event_name(mount);
    let wide: Vec<u16> = name.encode_utf16().chain(std::iter::once(0)).collect();
    // ERROR_FILE_NOT_FOUND here means "no listener", which is an answer rather
    // than a failure
    unsafe { OpenEventW(EVENT_MODIFY_STATE, false, PCWSTR(wide.as_ptr())) }.ok()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn the_event_name_is_per_mount_and_session_scoped() {
        assert_eq!(event_name("work"), "Local\\s3drive-unmount-work");
        assert_ne!(event_name("work"), event_name("archive"));
        assert!(!event_name("work").contains(' '));
    }

    #[test]
    fn a_name_nobody_listens_on_is_not_a_failure_to_signal() {
        assert!(!is_listening("this-name-has-no-mount"));
        assert!(!trip("this-name-has-no-mount").unwrap());
    }

    #[test]
    fn a_live_signal_can_be_tripped_and_waited_on() {
        let name = format!("test-{}", std::process::id());
        let signal = StopSignal::create(&name).unwrap();
        assert_eq!(signal.name(), event_name(&name));
        assert!(is_listening(&name));
        assert!(trip(&name).unwrap(), "the listener was not found");
        // manual reset: the event stays set, so the wait returns immediately
        signal.wait().unwrap();
        drop(signal);
        assert!(!is_listening(&name), "the event outlived its listener");
    }
}
