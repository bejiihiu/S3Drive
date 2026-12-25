//! Why a `pool` verb could not open its store, and how it says so.
//!
//! The adapters themselves live in [`crate::engine::pool`], next to the mount
//! that builds the same fleet: one `provider-s3` client per member, built from the
//! member's document entry and the keys the installer sealed for it. A verb and a
//! mount reach the members through one trait, so a test can hand either of them a
//! fake fleet and "this member lost a copy" stays exercisable without a network.
//!
//! [`Unavailable`] is the other half of that seam: a member whose keys will not
//! open (or a catalog from a newer build) is not a failed move, it is a store that
//! could not be built here, and the process leaves with exit 3.

use super::Report;
use crate::error::Outcome;

/// Why the store could not be opened, and the report that says so (exit 3).
#[derive(Debug)]
pub(crate) struct Unavailable {
    text: String,
}

impl Unavailable {
    pub(super) fn new(text: impl std::fmt::Display) -> Self {
        Self {
            text: format!("{text} (exit {})", crate::EXIT_ENGINE_NOT_LINKED),
        }
    }

    /// The line a refused verb prints, with the code the process leaves with.
    pub(crate) fn report(&self) -> Report {
        Report {
            text: self.text.clone(),
            outcome: Outcome::new(crate::EXIT_ENGINE_NOT_LINKED),
        }
    }
}
