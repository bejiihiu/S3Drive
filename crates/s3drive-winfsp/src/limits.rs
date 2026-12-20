//! The numbers one mounted volume runs under, and where they come from.
//!
//! every value here is a configuration fact: the concurrency cap is the global
//! `max_concurrent_requests`, the three deadlines are
//! `[mounts.<name>.deadlines]`, the thread count is `dispatcher_threads`. the
//! adapter reads them once at mount and never invents one of its own, so a
//! volume behaves like its document says even when the document is silent
//! (then it gets the defaults written down here).
//!
//! this module is compiled without the `winfsp-host` feature on purpose: the
//! values are configuration, not WinFsp API, and the crates that only want the
//! status table should not have to pull the bindings in to see them.

use std::time::Duration;

/// Admission limit a mount gets before the global configuration reaches the
/// adapter. it mirrors `global.max_concurrent_requests`, the number the config
/// layer defaults to, so an unwired mount behaves like a defaulted one.
pub const DEFAULT_MAX_CONCURRENT_REQUESTS: usize = 64;

/// How a request class budgets its wait.
///
/// one budget cannot serve both a metadata read and a multipart commit: the
/// short one keeps a stuck index call from parking a dispatcher thread for
/// minutes, the long one covers a legitimate upload on a slow link.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Class {
    /// Lookup, listing, file info: a couple of index calls at most.
    Metadata,
    /// One read or write of file content.
    Io,
    /// Commit or delete: the class that talks to the object store, and the one
    /// whose floor has to cover a multipart upload.
    Commit,
}

impl Class {
    /// The deadline one operation of this class gets under the default budgets.
    /// the mounted volume uses the budgets from the configuration instead --
    /// see [`Deadlines`].
    #[must_use]
    pub fn deadline(self) -> Duration {
        Deadlines::default().for_class(self)
    }
}

/// The ceiling each class of operation is allowed, in one value.
///
/// this is where the configuration lands: the adapter never invents a budget
/// of its own once a mount is up, it asks the bridge, and the bridge was built
/// from `[mounts.<name>.deadlines]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Deadlines {
    /// Lookup, listing, file info.
    pub metadata: Duration,
    /// One read or write of file content.
    pub io: Duration,
    /// Commit or delete, including a multipart upload.
    pub commit: Duration,
}

impl Default for Deadlines {
    fn default() -> Self {
        Self {
            metadata: Duration::from_secs(30),
            io: Duration::from_secs(120),
            commit: Duration::from_secs(300),
        }
    }
}

impl Deadlines {
    /// The budget one operation of `class` gets.
    #[must_use]
    pub fn for_class(self, class: Class) -> Duration {
        match class {
            Class::Metadata => self.metadata,
            Class::Io => self.io,
            Class::Commit => self.commit,
        }
    }

    /// Read the budgets out of the mount configuration. this is the only place
    /// the adapter touches `[mounts.<name>.deadlines]`.
    #[must_use]
    pub fn from_config(config: &s3drive_config::DeadlineConfig) -> Self {
        Self {
            metadata: Duration::from_millis(config.metadata_ms),
            io: Duration::from_millis(config.io_ms),
            commit: Duration::from_millis(config.commit_ms),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_default_budgets_are_the_documented_ones() {
        let deadlines = Deadlines::default();
        assert_eq!(
            deadlines.for_class(Class::Metadata),
            Duration::from_secs(30)
        );
        assert_eq!(deadlines.for_class(Class::Io), Duration::from_secs(120));
        assert_eq!(deadlines.for_class(Class::Commit), Duration::from_secs(300));
        assert_eq!(Class::Metadata.deadline(), Duration::from_secs(30));
        assert_eq!(DEFAULT_MAX_CONCURRENT_REQUESTS, 64);
    }

    #[test]
    fn the_configuration_wins_over_the_defaults() {
        let config = s3drive_config::DeadlineConfig {
            metadata_ms: 5_000,
            io_ms: 60_000,
            commit_ms: 600_000,
        };
        let deadlines = Deadlines::from_config(&config);
        assert_eq!(deadlines.for_class(Class::Metadata), Duration::from_secs(5));
        assert_eq!(deadlines.for_class(Class::Io), Duration::from_secs(60));
        assert_eq!(deadlines.for_class(Class::Commit), Duration::from_secs(600));
    }
}
