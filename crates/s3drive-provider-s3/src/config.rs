//! Adapter configuration and client construction.
//!
//! One `aws_sdk_s3::Client` per `S3Store`, built once here: client
//! construction spins up the connection pool, so building one per request
//! would be a defect (see the S3 client research in `docs/research/`). Credentials come in through a
//! provider interface -- static keys from the OS credential store / env at
//! startup, or the SDK default chain -- and are never read from files by
//! this crate and never logged.

use std::time::Duration;

use aws_credential_types::Credentials;
use aws_sdk_s3::config::retry::RetryConfig;
use aws_sdk_s3::config::{
    BehaviorVersion, ProvideCredentials, Region, RequestChecksumCalculation,
    SharedCredentialsProvider,
};
use s3drive_storage::StorageError;
use s3drive_storage::capabilities::{Capabilities, ConditionalWriteSupport};
use s3drive_utils::RetryPolicy;

use crate::convert::invalid;
use crate::credentials::DefaultChain;
use crate::store::S3Store;

/// Upper bound on simultaneous provider requests when the caller does not
/// say otherwise. Matches the `max_concurrent_requests` default in the
/// s3drive-config global section, so both layers agree by default.
pub const DEFAULT_MAX_CONCURRENT_REQUESTS: usize = 64;

/// Deadline for one provider attempt when the caller does not say otherwise:
/// covers the whole request, streamed body included. A member that accepts a
/// connection and then stalls (slowloris on headers or on a body chunk) is cut
/// here instead of holding a semaphore permit until the OS TCP timeout. The
/// retry budget may still run later attempts, each under its own deadline.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

/// Where signing credentials come from. Kept deliberately narrow: this
/// crate never opens secret files itself.
#[derive(Clone)]
pub enum CredentialsKind {
    /// The SDK's own default chain, installed as a real provider and
    /// resolved lazily on the first signing attempt: environment variables,
    /// shared config/credentials (SSO profiles included), web identity
    /// token, ECS container credentials, EC2 IMDSv2. The chain's file and
    /// HTTP access is the SDK's business, and nothing it reads is ever
    /// logged or formatted by this crate.
    DefaultChain,
    /// Static keys handed in by the embedding app (DPAPI blob, Credential
    /// Manager, test env...). Stored zeroized inside `Credentials`.
    Static(Credentials),
    /// Any caller-built credentials provider (rotating tokens, workload
    /// identity, ...).
    Provider(SharedCredentialsProvider),
}

/// Builder for [`S3Store`]: one bucket on one endpoint.
#[derive(Clone)]
pub struct S3StoreConfig {
    bucket: String,
    region: Option<String>,
    endpoint_url: Option<String>,
    force_path_style: bool,
    credentials: CredentialsKind,
    capabilities: Capabilities,
    /// Explicit answer for `DeleteObject` with `If-Match`; `None` derives
    /// `Confirmed` only for Amazon S3 endpoints and `Unknown` everywhere
    /// else. A capability probe may set either measured state.
    conditional_delete: Option<ConditionalWriteSupport>,
    max_concurrent_requests: usize,
    request_timeout: Duration,
    retry_policy: RetryPolicy,
}

impl S3StoreConfig {
    /// Config for `bucket` on AWS/provider defaults: default credential
    /// chain, virtual-hosted addressing, honest-unknown capabilities,
    /// centralized retry policy at its defaults.
    pub fn new(bucket: impl Into<String>) -> Self {
        Self {
            bucket: bucket.into(),
            region: None,
            endpoint_url: None,
            force_path_style: false,
            credentials: CredentialsKind::DefaultChain,
            capabilities: Capabilities::default(),
            conditional_delete: None,
            max_concurrent_requests: DEFAULT_MAX_CONCURRENT_REQUESTS,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            retry_policy: RetryPolicy::default(),
        }
    }

    /// Signing region. S3-compatible providers that do not model regions
    /// want `auto` (R2) or any fixed string (MinIO typically `us-east-1`).
    pub fn with_region(mut self, region: impl Into<String>) -> Self {
        self.region = Some(region.into());
        self
    }

    /// Custom endpoint base URL (`http://`/`https://`, no trailing slash).
    pub fn with_endpoint_url(mut self, endpoint_url: impl Into<String>) -> Self {
        self.endpoint_url = Some(endpoint_url.into());
        self
    }

    /// Force path-style addressing (`endpoint/bucket/key`). Required for a
    /// stock MinIO endpoint, pointless-but-harmless on AWS.
    pub fn with_force_path_style(mut self, force_path_style: bool) -> Self {
        self.force_path_style = force_path_style;
        self
    }

    /// Static access/secret keys (session token optional). The caller owns
    /// getting these out of DPAPI/Credential Manager/env; this crate only
    /// stores them inside the SDK's zeroizing credential type.
    pub fn with_static_credentials(
        mut self,
        access_key_id: impl Into<String>,
        secret_access_key: impl Into<String>,
        session_token: Option<String>,
    ) -> Self {
        self.credentials = CredentialsKind::Static(Credentials::new(
            access_key_id,
            secret_access_key,
            session_token,
            None,
            "S3DriveStatic",
        ));
        self
    }

    /// Keys from `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` /
    /// `AWS_SESSION_TOKEN` in the process environment. Env only -- no file
    /// reading, no logging of any value.
    pub fn with_env_credentials(self) -> Result<Self, StorageError> {
        let access_key_id = std::env::var("AWS_ACCESS_KEY_ID")
            .map_err(|_| invalid("AWS_ACCESS_KEY_ID is not set in the environment"))?;
        let secret_access_key = std::env::var("AWS_SECRET_ACCESS_KEY")
            .map_err(|_| invalid("AWS_SECRET_ACCESS_KEY is not set in the environment"))?;
        let session_token = std::env::var("AWS_SESSION_TOKEN")
            .ok()
            .filter(|v| !v.is_empty());
        Ok(self.with_static_credentials(access_key_id, secret_access_key, session_token))
    }

    /// Caller-built credentials provider (anything implementing the SDK's
    /// credentials trait). Wrapped once into a shared provider.
    pub fn with_credentials_provider(
        mut self,
        provider: impl ProvideCredentials + 'static,
    ) -> Self {
        self.credentials = CredentialsKind::Provider(SharedCredentialsProvider::new(provider));
        self
    }

    /// Reported capabilities for this endpoint. Defaults stay
    /// honest-unknown (`Unknown`/false) until a conformance probe flips
    /// them -- see `Capabilities` docs. Path-style is the one exception:
    /// it simply mirrors `force_path_style` here, because that part is a
    /// config fact, not a probe result.
    pub fn with_capabilities(mut self, capabilities: Capabilities) -> Self {
        self.capabilities = capabilities;
        self
    }

    /// Set the answer for conditional deletes (`DeleteObject` with
    /// `If-Match`). This is a separate axis from `capabilities.conditional_writes`
    /// (PUT/complete) and has no safe default guess: with nothing set, only
    /// an Amazon S3 endpoint is treated as `Confirmed`; every custom endpoint
    /// (`R2`, `B2`, `MinIO`, `custom`) stays `Unknown` until a probe measures
    /// it. `Unknown`/`Unavailable` means the adapter refuses to send a
    /// condition on a delete instead of risking an unconditional one.
    pub fn with_conditional_delete(mut self, support: ConditionalWriteSupport) -> Self {
        self.conditional_delete = Some(support);
        self
    }

    /// Cap on simultaneous in-flight provider requests (semaphore permits).
    pub fn with_max_concurrent_requests(mut self, limit: usize) -> Self {
        self.max_concurrent_requests = limit;
        self
    }

    /// Deadline for one provider attempt, body streaming included. Zero is
    /// refused at build time; the default is [`DEFAULT_REQUEST_TIMEOUT`].
    pub fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    /// The one retry budget for every logical operation. The SDK's own
    /// retry layer is disabled in `build`, so attempts cannot multiply.
    pub fn with_retry_policy(mut self, policy: RetryPolicy) -> Self {
        self.retry_policy = policy;
        self
    }

    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    pub fn force_path_style(&self) -> bool {
        self.force_path_style
    }

    pub fn max_concurrent_requests(&self) -> usize {
        self.max_concurrent_requests
    }

    pub fn request_timeout(&self) -> Duration {
        self.request_timeout
    }

    pub fn retry_policy(&self) -> &RetryPolicy {
        &self.retry_policy
    }

    /// Validate and build the store (and its single SDK client).
    pub fn build(self) -> Result<S3Store, StorageError> {
        validate_bucket(&self.bucket)?;
        if self.max_concurrent_requests == 0 {
            return Err(invalid("max_concurrent_requests must be at least 1"));
        }
        if self.request_timeout.is_zero() {
            return Err(invalid("request_timeout must be greater than zero"));
        }
        self.retry_policy
            .validate()
            .map_err(|e| invalid(format!("invalid retry policy: {e}")))?;
        // one budget per logical operation, total attempts capped at 5 --
        // the SDK layer below is disabled, so this number is the whole
        // story and it must stay small enough to never become a retry loop
        // against a sick endpoint.
        if self.retry_policy.max_attempts > 5 {
            return Err(invalid(format!(
                "retry_policy.max_attempts {} exceeds the cap of 5 total attempts",
                self.retry_policy.max_attempts
            )));
        }
        if let Some(region) = &self.region
            && region.trim().is_empty()
        {
            return Err(invalid("region must not be empty"));
        }
        if let Some(endpoint) = &self.endpoint_url {
            validate_endpoint(endpoint)?;
        }

        let mut capabilities = self.capabilities.clone();
        capabilities.path_style = self.force_path_style;
        let conditional_delete = self.conditional_delete.unwrap_or_else(|| {
            if is_amazon_s3_endpoint(self.endpoint_url.as_deref()) {
                ConditionalWriteSupport::Confirmed
            } else {
                ConditionalWriteSupport::Unknown
            }
        });

        let mut builder = aws_sdk_s3::config::Builder::new()
            // pinned explicitly: `latest()` would let an SDK minor silently
            // change retry/timeout semantics under us.
            .behavior_version(BehaviorVersion::v2026_12_14())
            // SDK-inner retries OFF: the adapter owns the single budget via
            // s3drive-utils::retry. Standard mode would triple-count every
            // logical operation.
            .retry_config(RetryConfig::disabled())
            // explicit checksums only: the SDK must not auto-send a default
            // CRC64NVME the provider may reject.
            .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
            .force_path_style(self.force_path_style);
        if let Some(region) = &self.region {
            builder = builder.region(Some(Region::new(region.clone())));
        }
        if let Some(endpoint) = &self.endpoint_url {
            builder = builder.endpoint_url(endpoint.clone());
        }
        builder = match self.credentials {
            // a real provider, not "leave it to the SDK": aws-sdk-s3's
            // config has no chain of its own, so an unset provider means an
            // unsigned request regardless of what the environment holds.
            CredentialsKind::DefaultChain => builder.credentials_provider(DefaultChain::new()),
            CredentialsKind::Static(creds) => builder.credentials_provider(creds),
            CredentialsKind::Provider(provider) => builder.credentials_provider(provider),
        };
        let client = aws_sdk_s3::Client::from_conf(builder.build());
        Ok(S3Store::from_parts(
            client,
            self.bucket,
            capabilities,
            conditional_delete,
            self.max_concurrent_requests,
            self.request_timeout,
            self.retry_policy,
        ))
    }
}

/// Whether a configured endpoint is Amazon S3 itself.
///
/// Only Amazon S3 documents and honours `DeleteObject` with `If-Match` as a
/// blanket contract; every other S3-compatible implementation is `Unknown`
/// until probed (R2/Wasabi undocumented, B2 refuses conditional writes).
/// No endpoint configured means the SDK's own Amazon S3 endpoint.
fn is_amazon_s3_endpoint(endpoint_url: Option<&str>) -> bool {
    let Some(endpoint) = endpoint_url else {
        return true;
    };
    let rest = endpoint
        .strip_prefix("https://")
        .or_else(|| endpoint.strip_prefix("http://"))
        .unwrap_or(endpoint);
    let authority = rest.split('/').next().unwrap_or_default();
    // drop any userinfo, then the port (an IPv6 literal cannot be an AWS host)
    let host = authority.rsplit('@').next().unwrap_or(authority);
    let host = host.split(':').next().unwrap_or(host).to_ascii_lowercase();
    host == "amazonaws.com" || host.ends_with(".amazonaws.com")
}

fn validate_bucket(bucket: &str) -> Result<(), StorageError> {
    if bucket.is_empty()
        || bucket.contains('/')
        || bucket.contains('\\')
        || bucket.chars().any(char::is_whitespace)
    {
        return Err(invalid(format!(
            "bucket name {bucket:?} is not a plain bucket name"
        )));
    }
    Ok(())
}

fn validate_endpoint(endpoint: &str) -> Result<(), StorageError> {
    if !(endpoint.starts_with("https://") || endpoint.starts_with("http://")) {
        return Err(invalid(format!(
            "endpoint {endpoint:?} must start with http:// or https://"
        )));
    }
    if endpoint.ends_with('/') || endpoint.chars().any(char::is_whitespace) {
        return Err(invalid(format!(
            "endpoint {endpoint:?} must not end with '/' or contain whitespace"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use s3drive_core::WriteCondition;
    use s3drive_storage::Capabilities;
    use s3drive_storage::ObjectStore as _;

    #[test]
    fn defaults_are_honest_unknown() {
        let store = S3StoreConfig::new("my-bucket").build().unwrap();
        let caps = store.capabilities();
        assert!(!caps.conditional_writes.is_confirmed());
        assert!(!caps.supports_condition(&WriteCondition::CreateNew));
        assert!(!caps.multipart && !caps.copy && !caps.range_reads);
        assert!(!caps.path_style);
        assert_eq!(store.bucket(), "my-bucket");
        assert_eq!(
            store.max_concurrent_requests(),
            DEFAULT_MAX_CONCURRENT_REQUESTS
        );
        assert_eq!(store.request_timeout(), DEFAULT_REQUEST_TIMEOUT);
        assert_eq!(store.retry_policy().max_attempts, 5);
    }

    #[test]
    fn path_style_capability_mirrors_config() {
        let store = S3StoreConfig::new("b")
            .with_force_path_style(true)
            .build()
            .unwrap();
        assert!(store.capabilities().path_style);
    }

    #[test]
    fn confirmed_capabilities_enable_conditions() {
        let caps = Capabilities {
            conditional_writes: s3drive_storage::ConditionalWriteSupport::Confirmed,
            ..Capabilities::default()
        };
        let store = S3StoreConfig::new("b")
            .with_capabilities(caps)
            .build()
            .unwrap();
        assert!(
            store
                .capabilities()
                .supports_condition(&WriteCondition::CreateNew)
        );
    }

    #[test]
    fn invalid_configs_are_rejected() {
        for bucket in ["", "a/b", "a\\b", "a b"] {
            assert!(
                matches!(
                    S3StoreConfig::new(bucket).build(),
                    Err(StorageError::InvalidRequest(_))
                ),
                "bucket {bucket:?}"
            );
        }
        assert!(
            S3StoreConfig::new("b")
                .with_max_concurrent_requests(0)
                .build()
                .is_err()
        );
        assert!(
            S3StoreConfig::new("b")
                .with_request_timeout(Duration::ZERO)
                .build()
                .is_err(),
            "a zero request timeout must be refused"
        );
        let timed = S3StoreConfig::new("b")
            .with_request_timeout(Duration::from_millis(250))
            .build()
            .unwrap();
        assert_eq!(timed.request_timeout(), Duration::from_millis(250));
        assert!(S3StoreConfig::new("b").with_region("  ").build().is_err());
        assert!(
            S3StoreConfig::new("b")
                .with_endpoint_url("example.com")
                .build()
                .is_err()
        );
        assert!(
            S3StoreConfig::new("b")
                .with_endpoint_url("https://example.com/")
                .build()
                .is_err()
        );
        let bad_policy = RetryPolicy {
            max_attempts: 0,
            ..RetryPolicy::default()
        };
        assert!(
            S3StoreConfig::new("b")
                .with_retry_policy(bad_policy)
                .build()
                .is_err()
        );
        // total attempts are capped at 5 (see build()): 6 is rejected, 5 is
        // the default and builds fine.
        let over_cap = RetryPolicy {
            max_attempts: 6,
            ..RetryPolicy::default()
        };
        assert!(
            S3StoreConfig::new("b")
                .with_retry_policy(over_cap)
                .build()
                .is_err()
        );
    }

    #[test]
    fn static_credentials_build_without_network() {
        // construction only: no request is issued, no secret is printed.
        let store = S3StoreConfig::new("b")
            .with_static_credentials("AKIAEXAMPLE", "secret-example", None)
            .build()
            .unwrap();
        assert_eq!(store.bucket(), "b");
    }

    #[test]
    fn conditional_delete_is_confirmed_only_for_amazon_s3_endpoints() {
        use s3drive_storage::ConditionalWriteSupport;
        // no endpoint -> SDK default AWS endpoint
        let aws_default = S3StoreConfig::new("b").build().unwrap();
        assert_eq!(
            aws_default.conditional_delete(),
            ConditionalWriteSupport::Confirmed
        );
        for endpoint in [
            "https://s3.amazonaws.com",
            "https://s3.us-east-1.amazonaws.com",
            "https://bucket.s3.eu-west-1.amazonaws.com",
        ] {
            let store = S3StoreConfig::new("b")
                .with_endpoint_url(endpoint)
                .build()
                .unwrap();
            assert_eq!(
                store.conditional_delete(),
                ConditionalWriteSupport::Confirmed,
                "{endpoint}"
            );
        }
        // everything else is honest-unknown: a custom endpoint nobody probed
        // must never be assumed to honour a conditional delete
        for endpoint in [
            "https://account.r2.cloudflarestorage.com",
            "https://s3.us-west-004.backblazeb2.com",
            "https://minio.example.com",
            "http://127.0.0.1:9000",
            "https://s3.evilamazonaws.com",
            "https://amazonaws.com.evil.example",
        ] {
            let store = S3StoreConfig::new("b")
                .with_endpoint_url(endpoint)
                .build()
                .unwrap();
            assert_eq!(
                store.conditional_delete(),
                ConditionalWriteSupport::Unknown,
                "{endpoint} must stay Unknown"
            );
        }
        // an explicit probe answer wins either way
        let probed = S3StoreConfig::new("b")
            .with_endpoint_url("https://minio.example.com")
            .with_conditional_delete(ConditionalWriteSupport::Confirmed)
            .build()
            .unwrap();
        assert_eq!(
            probed.conditional_delete(),
            ConditionalWriteSupport::Confirmed
        );
        let refused = S3StoreConfig::new("b")
            .with_conditional_delete(ConditionalWriteSupport::Unavailable)
            .build()
            .unwrap();
        assert_eq!(
            refused.conditional_delete(),
            ConditionalWriteSupport::Unavailable
        );
    }
}
