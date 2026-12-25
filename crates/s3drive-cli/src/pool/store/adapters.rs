//! Where a pool command gets its member adapters.
//!
//! Production uses [`Providers`]: one `provider-s3` client per member, built from
//! the member's document entry and the keys the installer sealed for it. A test
//! uses a fake fleet instead. Everything above this file talks to the [`Adapters`]
//! trait, so the verbs cannot tell the difference -- which is the whole point of
//! the seam: "this member lost a copy" has to be exercisable without a network.
//!
//! [`Unavailable`] is the other half: a member whose keys will not open (or whose
//! endpoint the SDK refuses) is not a failed move, it is a store that could not be
//! built here, and the process leaves with exit 3.

use std::path::Path;
use std::sync::Arc;

use s3drive_config::Config;
use s3drive_config::pool::PoolMember;
use s3drive_provider_s3::S3StoreConfig;
use s3drive_storage::ObjectStore;

use super::super::Report;
use crate::error::{CliError, Outcome};

/// One member's adapters, built from whatever the caller has.
///
/// `config` and `data_dir` are handed in per call because the real adapter reads
/// the global concurrency cap from the document and the sealed keys from the data
/// directory; a fake fleet ignores both.
pub(crate) trait Adapters: Send + Sync {
    /// The store that talks to one member's bucket.
    ///
    /// # Errors
    ///
    /// whatever the adapter could not open: a key file that is missing, an
    /// endpoint the SDK refuses.
    fn store(
        &self,
        member: &PoolMember,
        config: &Config,
        data_dir: &Path,
    ) -> Result<Arc<dyn ObjectStore>, CliError>;
}

/// The real adapters: one `provider-s3` client per member.
pub(crate) struct Providers;

impl Adapters for Providers {
    fn store(
        &self,
        member: &PoolMember,
        config: &Config,
        data_dir: &Path,
    ) -> Result<Arc<dyn ObjectStore>, CliError> {
        let limit = usize::try_from(config.global.max_concurrent_requests).unwrap_or(usize::MAX);
        let mut builder = S3StoreConfig::new(&member.bucket)
            .with_region(&member.region)
            .with_endpoint_url(&member.endpoint)
            .with_force_path_style(member.addressing.is_path_style())
            .with_capabilities(crate::provider::capabilities(&member.capabilities))
            .with_max_concurrent_requests(limit.max(1))
            .with_retry_policy(s3drive_config::RetryConfig::default().to_policy());
        if member.use_installer_credentials {
            // the same rule the mount path follows: a missing sealed file is an
            // error, never a quiet fall back to the SDK chain, because that would
            // sign as a different identity than the machine was set up with
            let path = match &member.credentials_file {
                Some(path) => path.clone(),
                None => s3drive_credentials::member_file_path(data_dir, &member.id).map_err(
                    |error| CliError::message(format!("member {:?} keys: {error}", member.id)),
                )?,
            };
            let keys = s3drive_credentials::read_member_file(&path, &member.id, &member.endpoint)
                .map_err(|error| {
                CliError::message(format!(
                    "member {:?} reads its keys from {}, which could not be opened: {error}. \
                         Store them with `pool member add --write-config`, or set \
                         `use_installer_credentials = false` to sign with the SDK's default chain",
                    member.id,
                    path.display()
                ))
            })?;
            builder = builder.with_static_credentials(keys.access_key(), keys.secret_key(), None);
        }
        Ok(Arc::new(builder.build()?))
    }
}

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
