//! The SDK's default credential chain, wrapped so store construction stays
//! synchronous.
//!
//! The chain itself has to be loaded inside an async context (aws-config
//! resolves region/profile/env and prepares the IMDS/ECS/SSO supporting
//! clients while building it), but a store is built wherever the embedding
//! application happens to be -- often before a runtime exists. So the chain
//! is loaded on the first signing attempt and cached for the life of the
//! store: one lazy load, no runtime requirement in `build()`, and no
//! credential value read, formatted or logged here (the SDK owns resolution
//! and its own refreshing cache).
//!
//! Resolution order is aws-config's, not ours: environment variables ->
//! shared config/credentials (including SSO profiles) -> web identity token
//! -> ECS container credentials -> EC2 IMDSv2.

use std::fmt;

use aws_credential_types::provider::error::CredentialsError;
use aws_credential_types::provider::future;
use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider};
use tokio::sync::OnceCell;

/// Lazy handle to the SDK default chain. Cheap to construct; resolves once.
#[derive(Default)]
pub(crate) struct DefaultChain {
    chain: OnceCell<SharedCredentialsProvider>,
}

impl DefaultChain {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    async fn provider(&self) -> Result<&SharedCredentialsProvider, CredentialsError> {
        self.chain
            .get_or_try_init(|| async {
                Ok::<_, CredentialsError>(SharedCredentialsProvider::new(
                    aws_config::default_provider::credentials::default_provider().await,
                ))
            })
            .await
    }
}

impl ProvideCredentials for DefaultChain {
    fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        future::ProvideCredentials::new(async move {
            let chain = self.provider().await?;
            chain.provide_credentials().await
        })
    }
}

impl fmt::Debug for DefaultChain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // nothing credential-shaped ever reaches a log line; whether the
        // chain has been loaded is the only useful fact about this handle.
        f.debug_struct("DefaultChain")
            .field("loaded", &self.chain.initialized())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;

    #[test]
    fn debug_output_never_mentions_a_key() {
        let rendered = format!("{:?}", DefaultChain::new());
        assert!(rendered.contains("loaded"), "{rendered}");
        assert!(!rendered.to_lowercase().contains("secret"), "{rendered}");
        assert!(!rendered.contains("key"), "{rendered}");
    }
}
