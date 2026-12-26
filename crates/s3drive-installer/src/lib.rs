//! S3Drive setup.
//!
//! One program that takes a machine from "nothing installed" to "a mounted
//! bucket that comes back after a reboot", and back down again. The pieces:
//!
//! - [`cli`] is the program's command line, kept here so `s3drive setup` and a
//!   copy named `installer.exe` run one grammar.
//! - [`plan`] is the whole configuration the wizard collects, validated in one
//!   place and turned into the TOML document the service already reads.
//! - [`unattended`] reads the same plan out of a file, for imaging and fleet
//!   work where nobody is sitting in front of the screen.
//! - [`secret`] keeps the S3 keys out of the TOML document: DPAPI-encrypted,
//!   in a separate file, with an ACL nobody but SYSTEM/Administrators (plus
//!   the user in logon-task mode) can read.
//! - [`manifest`] records what setup actually put on the machine, so repair and
//!   uninstall do not have to guess.
//! - [`layout`] is where every artifact lives, and [`fsutil`] is how they are
//!   written without ever leaving a half file behind.
//! - [`report`] is what a scenario hands back: one line per step.

pub mod cli;
pub mod console;
pub mod datadir;
pub mod error;
pub mod fsutil;
pub mod install;
pub mod layout;
pub mod manifest;
pub mod plan;
pub mod privilege;
pub mod reconfigure;
pub mod repair;
pub mod report;
pub mod secret;
pub mod unattended;
pub mod uninstall;
pub mod winfsp;
pub mod wizard;

#[cfg(test)]
mod preview;
#[cfg(test)]
mod testkit;

pub use console::{CmdTerminal, Terminal, Theme};
pub use error::InstallerError;
pub use install::{Context, ProbeAnswer, ProbeQuestion, Prober, SERVICE_ARGS, Unavailable};
pub use layout::Layout;
pub use manifest::Manifest;
pub use plan::{AutostartMode, Credentials, InstallPlan, TelemetryLevel};
pub use reconfigure::reconfigure;
pub use repair::repair;
pub use report::{Line, Report, State};
pub use unattended::Unattended;
pub use uninstall::{UninstallOptions, uninstall};
pub use wizard::{Scenario, Wizard};

/// Version the manifest records, so repair can tell a stale install apart.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
