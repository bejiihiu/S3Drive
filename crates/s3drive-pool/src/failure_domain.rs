//! Failure domains: which members a copy must not share.
//!
//! A domain is a label, and two members with the same label are one domain.
//! Three shapes exist, and the label says which one it is:
//!
//! - `provider:aws` — every AWS member is one domain, whatever region or bucket;
//! - `bucket:<host>/<bucket>` — one domain per bucket on one endpoint host;
//! - `named:x` — an operator-chosen label, for anything the other two cannot say.
//!
//! The last one is a *declared* label, not a verified fact. Nothing in the S3
//! API tells us two buckets belong to the same account, so a pool that wants
//! "copies on different providers" is trusting the operator's declaration.
//! [`DomainScope`] is the other half: what a replication rule asks for.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::ids::MAX_MEMBER_ID_LEN;
use crate::member::MemberSpec;
use crate::provider::ProviderKind;

/// Why a failure domain label was refused.
/// `#[error]` carries the message; the enum is exempt from per-variant docs.
#[allow(missing_docs)]
#[derive(Debug, Error, PartialEq, Eq)]
pub enum DomainError {
    #[error("failure domain is empty")]
    Empty,
    #[error(
        "failure domain {raw:?} is not one of provider:<kind>, bucket:<host>/<bucket> or named:<label>"
    )]
    Shape { raw: String },
    #[error("unknown provider in failure domain: {label:?}")]
    Provider { label: String },
    #[error("bucket failure domain has no host or no bucket: {raw:?}")]
    Bucket { raw: String },
    #[error(
        "a named failure domain needs a label of at most {max} characters from a-z, 0-9, '.', '_' and '-': {label:?}"
    )]
    Named { label: String, max: usize },
}

/// The domain a member sits in.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub enum FailureDomain {
    /// one domain per provider kind.
    Provider(ProviderKind),
    /// one domain per `(endpoint host, bucket)`.
    Bucket {
        /// endpoint host, lower-case.
        host: String,
        /// bucket name.
        bucket: String,
    },
    /// an operator-chosen label.
    Named(String),
}

/// What a replication rule keeps distinct.
///
/// This is the rule, not a member's label: the label itself comes from
/// [`FailureDomain::derive`] or from what the operator wrote on the member.
#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
#[serde(rename_all = "lowercase")]
pub enum DomainScope {
    /// copies must sit with different providers.
    #[default]
    Provider,
    /// copies must sit in different buckets.
    Bucket,
    /// copies must carry different named labels.
    Named,
}

impl FailureDomain {
    /// The domain a member belongs to: its declared label, or one derived from
    /// its provider.
    ///
    /// Deriving from the provider is the default because it is the only
    /// statement that is true without asking the operator anything: two members
    /// of the same provider are one domain, and whether their buckets really
    /// share an account is not visible through S3.
    pub fn derive(spec: &MemberSpec) -> FailureDomain {
        spec.failure_domain
            .clone()
            .unwrap_or(FailureDomain::Provider(spec.provider))
    }

    /// Whether two members with these labels are one domain.
    pub fn same_domain(&self, other: &FailureDomain) -> bool {
        self == other
    }

    /// The label, as it would be written in a document.
    pub fn key(&self) -> String {
        match self {
            FailureDomain::Provider(provider) => format!("provider:{}", provider.domain_label()),
            FailureDomain::Bucket { host, bucket } => format!("bucket:{host}/{bucket}"),
            FailureDomain::Named(label) => format!("named:{label}"),
        }
    }

    /// Parse a label. The qualified form is required: `provider` alone is a
    /// scope ([`DomainScope`]), not a domain.
    pub fn parse(raw: &str) -> Result<Self, DomainError> {
        let raw = raw.trim();
        if raw.is_empty() {
            return Err(DomainError::Empty);
        }
        if let Some(label) = raw.strip_prefix("provider:") {
            return ProviderKind::from_label(label)
                .map(FailureDomain::Provider)
                .ok_or_else(|| DomainError::Provider {
                    label: label.to_owned(),
                });
        }
        if let Some(rest) = raw.strip_prefix("bucket:") {
            let (host, bucket) = rest.split_once('/').ok_or_else(|| DomainError::Bucket {
                raw: raw.to_owned(),
            })?;
            if host.is_empty() || bucket.is_empty() {
                return Err(DomainError::Bucket {
                    raw: raw.to_owned(),
                });
            }
            return Ok(FailureDomain::Bucket {
                host: host.to_ascii_lowercase(),
                bucket: bucket.to_owned(),
            });
        }
        if let Some(label) = raw.strip_prefix("named:") {
            let ok = !label.is_empty()
                && label.len() <= MAX_MEMBER_ID_LEN
                && label.bytes().all(|b| {
                    b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-')
                });
            if !ok {
                return Err(DomainError::Named {
                    label: label.to_owned(),
                    max: MAX_MEMBER_ID_LEN,
                });
            }
            return Ok(FailureDomain::Named(label.to_owned()));
        }
        Err(DomainError::Shape {
            raw: raw.to_owned(),
        })
    }
}

impl fmt::Display for FailureDomain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.key())
    }
}

impl From<FailureDomain> for String {
    fn from(domain: FailureDomain) -> String {
        domain.key()
    }
}

impl TryFrom<String> for FailureDomain {
    type Error = DomainError;

    fn try_from(raw: String) -> Result<Self, DomainError> {
        FailureDomain::parse(&raw)
    }
}

impl DomainScope {
    /// The label used in config.
    pub fn as_str(self) -> &'static str {
        match self {
            DomainScope::Provider => "provider",
            DomainScope::Bucket => "bucket",
            DomainScope::Named => "named",
        }
    }

    /// The class a member falls into under this scope, or `None` when the scope
    /// needs a label the member does not carry.
    ///
    /// A label the operator wrote on the member always wins, whatever the scope
    /// says: having stated a domain, they meant it.
    pub fn distinct_key(self, spec: &MemberSpec) -> Option<String> {
        if let Some(label) = &spec.failure_domain {
            return Some(label.key());
        }
        match self {
            DomainScope::Provider => Some(format!("provider:{}", spec.provider.domain_label())),
            DomainScope::Bucket => Some(format!("bucket:{}/{}", spec.endpoint.host(), spec.bucket)),
            DomainScope::Named => None,
        }
    }
}

impl fmt::Display for DomainScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for DomainScope {
    type Err = DomainError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim() {
            "provider" => Ok(DomainScope::Provider),
            "bucket" => Ok(DomainScope::Bucket),
            "named" => Ok(DomainScope::Named),
            _ => Err(DomainError::Shape {
                raw: raw.to_owned(),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::endpoint::{Endpoint, HostPolicy};

    fn member(id: &str, provider: ProviderKind, endpoint: &str, bucket: &str) -> MemberSpec {
        MemberSpec::new(
            crate::ids::MemberId::new(id).unwrap(),
            provider,
            Endpoint::parse(endpoint, &HostPolicy::strict()).unwrap(),
            "eu-central-1",
            bucket,
        )
        .unwrap()
    }

    #[test]
    fn labels_round_trip() {
        for raw in [
            "provider:aws",
            "provider:r2",
            "provider:minio",
            "bucket:minio.example.com/media",
            "named:eu-west",
        ] {
            let domain = FailureDomain::parse(raw).unwrap();
            assert_eq!(domain.key(), raw);
            assert_eq!(FailureDomain::parse(&domain.key()).unwrap(), domain);
        }
        assert_eq!(
            FailureDomain::parse("provider:aws").unwrap(),
            FailureDomain::Provider(ProviderKind::S3)
        );
    }

    #[test]
    fn bad_labels_are_refused_by_shape() {
        assert_eq!(FailureDomain::parse(""), Err(DomainError::Empty));
        assert_eq!(
            FailureDomain::parse("aws"),
            Err(DomainError::Shape { raw: "aws".into() })
        );
        assert_eq!(
            FailureDomain::parse("provider:wasabi"),
            Err(DomainError::Provider {
                label: "wasabi".into()
            })
        );
        assert!(matches!(
            FailureDomain::parse("bucket:no-bucket"),
            Err(DomainError::Bucket { .. })
        ));
        assert!(matches!(
            FailureDomain::parse("named:UPPER"),
            Err(DomainError::Named { .. })
        ));
    }

    #[test]
    fn two_members_of_one_provider_are_one_domain() {
        let a = member(
            "aws-a",
            ProviderKind::S3,
            "https://s3.eu-central-1.amazonaws.com",
            "one",
        );
        let b = member(
            "aws-b",
            ProviderKind::S3,
            "https://s3.us-east-1.amazonaws.com",
            "two",
        );
        let r2 = member("r2-a", ProviderKind::R2, "https://r2.example.com", "three");
        let a_domain = FailureDomain::derive(&a);
        let b_domain = FailureDomain::derive(&b);
        assert_eq!(a_domain.key(), "provider:aws");
        assert!(a_domain.same_domain(&b_domain));
        assert!(!a_domain.same_domain(&FailureDomain::derive(&r2)));
    }

    #[test]
    fn a_declared_label_wins_over_the_provider() {
        let mut a = member("aws-a", ProviderKind::S3, "https://s3.example.com", "one");
        a.failure_domain = Some(FailureDomain::Named("account-one".into()));
        let b = member("aws-b", ProviderKind::S3, "https://s3.example.com", "two");
        assert_eq!(FailureDomain::derive(&a).key(), "named:account-one");
        assert!(!FailureDomain::derive(&a).same_domain(&FailureDomain::derive(&b)));
        assert_eq!(
            DomainScope::Provider.distinct_key(&a).unwrap(),
            "named:account-one"
        );
    }

    #[test]
    fn scopes_derive_the_keys_they_promise() {
        let a = member("aws-a", ProviderKind::S3, "https://s3.example.com", "one");
        let b = member("aws-b", ProviderKind::S3, "https://s3.example.com", "two");
        assert_eq!(
            DomainScope::Provider.distinct_key(&a).unwrap(),
            "provider:aws"
        );
        assert_eq!(
            DomainScope::Bucket.distinct_key(&a).unwrap(),
            "bucket:s3.example.com/one"
        );
        assert_ne!(
            DomainScope::Bucket.distinct_key(&a),
            DomainScope::Bucket.distinct_key(&b),
            "different buckets are different bucket domains"
        );
        assert_eq!(DomainScope::Named.distinct_key(&a), None);
        assert_eq!(
            "bucket".parse::<DomainScope>().unwrap(),
            DomainScope::Bucket
        );
        assert!("providers".parse::<DomainScope>().is_err());
    }
}
