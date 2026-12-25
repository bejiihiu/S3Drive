//! Windows service shell for S3Drive.
//!
//! Three jobs, kept apart on purpose:
//!
//! - [`control`] drives the SCM (`install`/`uninstall`/`start`/`stop`/`status`)
//!   through `sc.exe`, with the process boundary behind a trait so it is
//!   testable and so there is no `advapi32` FFI in this crate.
//! - [`runner`] hosts the service itself: the SCM dispatcher, the status
//!   reports and one cancellation token that a forced stop trips.
//! - [`autostart`] installs the logon task for interactive mode, which is the
//!   only mode that can mount a drive letter, and [`session`] is the guard
//!   that refuses mounts from the service session instead of faking them.
//!
//! Secrets never appear here: the service reads the same TOML document as the
//! CLI, and credentials live in the OS credential store, keyed per mount.

pub mod autostart;
pub mod control;
pub mod error;
pub mod session;

#[cfg(windows)]
pub mod runner;

pub use autostart::{Autostart, MOUNT_TASK_ARGS, MOUNT_TASK_NAME};
pub use control::{
    CommandOutput, CommandRunner, Installation, ServiceManager, ServiceStart, ServiceStatus,
};
pub use error::ServiceError;
pub use session::{RunMode, require_interactive};

#[cfg(windows)]
pub use control::SystemRunner;
#[cfg(windows)]
pub use runner::{SERVICE_NAME, run_service};

/// Display name written into the SCM at install time.
pub const DISPLAY_NAME: &str = "S3Drive virtual filesystem";

/// Machine-wide configuration document read by the service.
pub const CONFIG_FILE_NAME: &str = "config.toml";

/// Record of what setup put on the machine, read by repair and uninstall.
/// Lives here so the CLI can find it without the installer crate.
pub const INSTALL_MANIFEST_FILE_NAME: &str = "install-manifest.toml";

/// Folder under `%ProgramData%` holding the config and the default cache.
pub const DATA_DIR_NAME: &str = "S3Drive";
