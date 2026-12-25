//! One configured member: where it is, what it holds, and what it admits about
//! itself.
//!
//! The flags here are not features, they are statements. `conditional_writes =
//! Confirmed` is the load requirement for taking new objects; a member without
//! it can still *hold* imported objects and serve reads, but placement will not
//! choose it, because a pool write always carries a condition and a member that
//! ignores `If-None-Match` would lose the lock silently.

use std::fmt;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::cost::Cost;
use crate::endpoint::{Endpoint, EndpointError, HostPolicy};
use crate::failure_domain::FailureDomain;
use crate::ids::{IdError, MemberId};
use crate::path::{PathError, is_normalized, normalize_prefix};
use crate::provider::ProviderKind;
use crate::runtime::MemberRuntime;

/// Multipart part ceiling every provider in this project enforces.
pub const PROVIDER_MAX_PARTS: u32 = 10_000;

/// How a member is joined to the pool.
#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
#[serde(rename_all = "lowercase")]
pub enum MemberMode {
    /// the pool owns the keys under the member's prefix.
    #[default]
    Managed,
    /// the member's own objects are mirrored into the pool; an edit goes back
    /// to the same member.
    Attach,
    /// the member's objects are adopted (or copied) into the pool layout.
    Import,
}

impl MemberMode {
    /// The label used in config and in status output.
    pub fn as_str(self) -> &'static str {
        match self {
            MemberMode::Managed => "managed",
            MemberMode::Attach => "attach",
            MemberMode::Import => "import",
        }
    }
}

impl fmt::Display for MemberMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// What an endpoint was confirmed to do with `If-Match` / `If-None-Match`.
///
/// Three states, never a bool: "nobody checked" is not "no".
#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
#[serde(rename_all = "lowercase")]
pub enum ConditionalWriteSupport {
    /// measured, and it honours conditions.
    Confirmed,
    /// measured, and it does not (or ignores them, which is worse).
    Unavailable,
    /// nobody checked.
    #[default]
    Unknown,
}

impl ConditionalWriteSupport {
    /// Whether this member may take a new object at all.
    pub fn is_confirmed(self) -> bool {
        self == ConditionalWriteSupport::Confirmed
    }

    /// The label used in config and in status output.
    pub fn as_str(self) -> &'static str {
        match self {
            ConditionalWriteSupport::Confirmed => "confirmed",
            ConditionalWriteSupport::Unavailable => "unavailable",
            ConditionalWriteSupport::Unknown => "unknown",
        }
    }
}

impl fmt::Display for ConditionalWriteSupport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A stable hash of `(provider, endpoint host)`, for binding a sealed
/// credential blob to the member it belongs to and for grouping members that
/// are really the same place.
///
/// FNV-1a over the failure-domain key: the same pair always produces the same
/// 64 bits on every platform and every Rust version, which is what makes it
/// usable in a stored blob.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct HostFingerprint(u64);

impl HostFingerprint {
    /// Fingerprint a domain key such as `provider:aws`.
    pub fn of_key(key: &str) -> Self {
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        for byte in key.as_bytes() {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        Self(hash)
    }

    /// The raw bits.
    pub fn as_u64(self) -> u64 {
        self.0
    }
}

impl fmt::Display for HostFingerprint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}

impl Serialize for HostFingerprint {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

/// Why a member spec was refused.
/// `#[error]` carries the message; the enum is exempt from per-variant docs.
#[allow(missing_docs)]
#[derive(Debug, Error, PartialEq, Eq)]
pub enum MemberError {
    #[error(transparent)]
    Endpoint(#[from] EndpointError),
    #[error(transparent)]
    Prefix(#[from] PathError),
    #[error(transparent)]
    Id(#[from] IdError),
    #[error(transparent)]
    Bucket(#[from] BucketError),
    #[error("region is empty")]
    EmptyRegion,
    #[error("region is {len} bytes, the limit is 64")]
    RegionTooLong { len: usize },
    #[error("region may only contain a-z, A-Z, 0-9, '-', '_' and '.': {region:?}")]
    RegionChar { region: String },
    #[error("max_parts is {parts}, it must be between 1 and {PROVIDER_MAX_PARTS}")]
    PartCeiling { parts: u32 },
    #[error("max_object_bytes is 0: the member could hold nothing")]
    ZeroObjectCeiling,
    #[error("currency {raw:?} is not three letters")]
    Currency { raw: String },
    #[error("prefix {prefix:?} is not normalized; store it as {normalized:?}")]
    PrefixNotNormalized { prefix: String, normalized: String },
}

/// Why a bucket name was refused.
/// `#[error]` carries the message; the enum is exempt from per-variant docs.
#[allow(missing_docs)]
#[derive(Debug, Error, PartialEq, Eq)]
pub enum BucketError {
    #[error("bucket name is empty")]
    Empty,
    #[error("bucket name is {len} bytes, it must be 3..=63")]
    Length { len: usize },
    #[error("bucket name contains a control character: {raw:?}")]
    ControlChar { raw: String },
    #[error("bucket name must start and end with a lower-case letter or digit: {raw:?}")]
    Edge { raw: String },
    #[error("bucket name may only contain a-z, 0-9, '.' and '-': {raw:?}")]
    Char { raw: String },
    #[error("bucket name must not contain two dots in a row: {raw:?}")]
    DoubleDot { raw: String },
}

/// An S3 bucket name, checked the way the service checks it.
///
/// The control-character rule is here even though the character rule already
/// covers it: a NUL in a bucket name has to be reported as a NUL, not as "an
/// unusual character", because that is the difference between a typo and a
/// truncated string.
pub fn validate_bucket(raw: &str) -> Result<(), BucketError> {
    if raw.is_empty() {
        return Err(BucketError::Empty);
    }
    if raw.chars().any(char::is_control) {
        return Err(BucketError::ControlChar {
            raw: raw.to_owned(),
        });
    }
    if !(3..=63).contains(&raw.len()) {
        return Err(BucketError::Length { len: raw.len() });
    }
    let bytes = raw.as_bytes();
    let edge_ok = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    if !edge_ok(bytes[0]) || !edge_ok(bytes[bytes.len() - 1]) {
        return Err(BucketError::Edge {
            raw: raw.to_owned(),
        });
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'-'))
    {
        return Err(BucketError::Char {
            raw: raw.to_owned(),
        });
    }
    if raw.contains("..") {
        return Err(BucketError::DoubleDot {
            raw: raw.to_owned(),
        });
    }
    Ok(())
}

/// One member of a pool, as configured.
///
/// Nothing here is a runtime fact: health, lifecycle and usage live in
/// [`MemberRuntime`] and in the catalog, so a config reload cannot pretend to
/// know them.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "MemberRepr")]
pub struct MemberSpec {
    /// the member's stable name.
    pub id: MemberId,
    /// which provider this is, as far as we know.
    pub provider: ProviderKind,
    /// the validated endpoint.
    pub endpoint: Endpoint,
    /// whether plain `http` was allowed for this member (loopback only).
    #[serde(default)]
    pub allow_insecure: bool,
    /// whether private addresses were allowed for this member.
    #[serde(default)]
    pub allow_private_addresses: bool,
    /// region label; `auto` is a real answer for R2.
    pub region: String,
    /// the bucket this member writes into.
    pub bucket: String,
    /// the normalized key prefix inside that bucket; `""` is the bucket root.
    pub prefix: String,
    /// managed, attach or import.
    pub mode: MemberMode,
    /// relative weight for the weighted strategy. `0` means "never by weight".
    pub weight: u32,
    /// the logical limit this pool will not exceed on this member.
    pub capacity_limit: Option<u64>,
    /// a declared failure domain; `None` derives one from the provider.
    pub failure_domain: Option<FailureDomain>,
    /// whether `If-Match` / `If-None-Match` were confirmed.
    pub conditional_writes: ConditionalWriteSupport,
    /// the largest object this member is declared to accept, if known.
    pub max_object_bytes: Option<u64>,
    /// how many parts a multipart upload may carry here (1..=10000).
    pub max_parts: u32,
    /// whether multipart uploads were confirmed.
    pub supports_multipart: bool,
    /// what the operator says this member costs.
    pub cost: Cost,
}

impl MemberSpec {
    /// A member with the honest defaults under the strict endpoint policy:
    /// managed, weight 1, 10000 parts, no declared limit, conditional writes
    /// unknown.
    pub fn new(
        id: MemberId,
        provider: ProviderKind,
        endpoint: Endpoint,
        region: impl Into<String>,
        bucket: impl Into<String>,
    ) -> Result<Self, MemberError> {
        Self::builder(id, provider, endpoint, HostPolicy::strict(), region, bucket).build()
    }

    /// Start a member under an explicit host policy.
    ///
    /// The two endpoint flags have to exist before the endpoint is judged, so
    /// this takes the [`HostPolicy`] up front and the caller fills the rest of
    /// the spec through [`MemberBuilder::spec_mut`], with one
    /// [`validate`](Self::validate) at [`MemberBuilder::build`]. `new` is this
    /// with the strict policy; building fields first and validating later would
    /// judge a private member under the strict default and refuse a LAN member
    /// that the operator described correctly.
    pub fn builder(
        id: MemberId,
        provider: ProviderKind,
        endpoint: Endpoint,
        policy: HostPolicy,
        region: impl Into<String>,
        bucket: impl Into<String>,
    ) -> MemberBuilder {
        MemberBuilder {
            spec: Self {
                id,
                provider,
                endpoint,
                allow_insecure: policy.allow_insecure,
                allow_private_addresses: policy.allow_private_addresses,
                region: region.into(),
                bucket: bucket.into(),
                prefix: String::new(),
                mode: MemberMode::Managed,
                weight: 1,
                capacity_limit: None,
                failure_domain: None,
                conditional_writes: ConditionalWriteSupport::Unknown,
                max_object_bytes: None,
                max_parts: PROVIDER_MAX_PARTS,
                supports_multipart: true,
                cost: Cost::default(),
            },
        }
    }

    /// The host policy this member was accepted under.
    pub fn host_policy(&self) -> HostPolicy {
        HostPolicy {
            allow_insecure: self.allow_insecure,
            allow_private_addresses: self.allow_private_addresses,
        }
    }

    /// Check everything about the spec that does not need the rest of the pool.
    pub fn validate(&self) -> Result<(), MemberError> {
        self.endpoint.revalidate(&self.host_policy())?;
        validate_bucket(&self.bucket)?;
        if self.region.is_empty() {
            return Err(MemberError::EmptyRegion);
        }
        if self.region.len() > 64 {
            return Err(MemberError::RegionTooLong {
                len: self.region.len(),
            });
        }
        if !self
            .region
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        {
            return Err(MemberError::RegionChar {
                region: self.region.clone(),
            });
        }
        if !is_normalized(&self.prefix) {
            let normalized = normalize_prefix(&self.prefix)?;
            return Err(MemberError::PrefixNotNormalized {
                prefix: self.prefix.clone(),
                normalized,
            });
        }
        if self.max_parts == 0 || self.max_parts > PROVIDER_MAX_PARTS {
            return Err(MemberError::PartCeiling {
                parts: self.max_parts,
            });
        }
        if self.max_object_bytes == Some(0) {
            return Err(MemberError::ZeroObjectCeiling);
        }
        Ok(())
    }

    /// The domain this member sits in.
    pub fn failure_domain(&self) -> FailureDomain {
        FailureDomain::derive(self)
    }

    /// The domain label, as a string.
    pub fn failure_domain_key(&self) -> String {
        self.failure_domain().key()
    }

    /// The fingerprint a sealed credential blob is bound to.
    pub fn host_fingerprint(&self) -> HostFingerprint {
        HostFingerprint::of_key(&self.failure_domain_key())
    }

    /// Whether this member may take new objects at all — the spec-level gate,
    /// independent of health. `conditional_writes = Confirmed` is required: a
    /// pool write always carries a condition, so a member that cannot honour
    /// one is read-only in the pool even when it is perfectly healthy.
    pub fn is_write_capable(&self) -> bool {
        self.conditional_writes.is_confirmed()
    }

    /// Whether a new object may land here right now: the spec allows it and the
    /// runtime says the member is healthy and attached.
    pub fn admits_new_objects(&self, runtime: &MemberRuntime) -> bool {
        self.is_write_capable() && runtime.may_take_new_objects()
    }

    /// The `(endpoint, bucket, prefix)` triple that must be unique in a pool.
    pub fn location_key(&self) -> (&str, &str, &str) {
        (self.endpoint.as_str(), &self.bucket, &self.prefix)
    }
}

/// A member being filled in before its single check.
///
/// The endpoint flags are fixed by [`MemberSpec::builder`] because a member's
/// endpoint is only valid relative to them. Set the remaining fields on
/// [`spec_mut`](MemberBuilder::spec_mut) and call [`build`](MemberBuilder::build)
/// once; that is the one place the whole spec is validated.
#[derive(Debug, Clone)]
pub struct MemberBuilder {
    spec: MemberSpec,
}

impl MemberBuilder {
    /// The spec while it is still unchecked: set the optional fields here.
    pub fn spec_mut(&mut self) -> &mut MemberSpec {
        &mut self.spec
    }

    /// Validate everything once, with the endpoint flags already in place.
    pub fn build(self) -> Result<MemberSpec, MemberError> {
        self.spec.validate()?;
        Ok(self.spec)
    }
}

/// The wire shape. Separate from the member so the endpoint string can be
/// judged against the flag that sits next to it instead of in another table.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MemberRepr {
    id: MemberId,
    provider: ProviderKind,
    endpoint: String,
    #[serde(default)]
    allow_insecure: bool,
    #[serde(default)]
    allow_private_addresses: bool,
    region: String,
    bucket: String,
    #[serde(default)]
    prefix: String,
    #[serde(default)]
    mode: MemberMode,
    #[serde(default = "default_weight")]
    weight: u32,
    #[serde(default)]
    capacity_limit: Option<u64>,
    #[serde(default)]
    failure_domain: Option<FailureDomain>,
    #[serde(default)]
    conditional_writes: ConditionalWriteSupport,
    #[serde(default)]
    max_object_bytes: Option<u64>,
    #[serde(default = "default_max_parts")]
    max_parts: u32,
    #[serde(default = "default_true")]
    supports_multipart: bool,
    #[serde(default)]
    cost: Cost,
}

fn default_weight() -> u32 {
    1
}

fn default_max_parts() -> u32 {
    PROVIDER_MAX_PARTS
}

fn default_true() -> bool {
    true
}

impl TryFrom<MemberRepr> for MemberSpec {
    type Error = MemberError;

    fn try_from(repr: MemberRepr) -> Result<Self, MemberError> {
        let policy = HostPolicy {
            allow_insecure: repr.allow_insecure,
            allow_private_addresses: repr.allow_private_addresses,
        };
        let spec = Self {
            id: repr.id,
            provider: repr.provider,
            endpoint: Endpoint::parse(&repr.endpoint, &policy)?,
            allow_insecure: repr.allow_insecure,
            allow_private_addresses: repr.allow_private_addresses,
            region: repr.region,
            bucket: repr.bucket,
            prefix: normalize_prefix(&repr.prefix)?,
            mode: repr.mode,
            weight: repr.weight,
            capacity_limit: repr.capacity_limit,
            failure_domain: repr.failure_domain,
            conditional_writes: repr.conditional_writes,
            max_object_bytes: repr.max_object_bytes,
            max_parts: repr.max_parts,
            supports_multipart: repr.supports_multipart,
            cost: repr.cost,
        };
        spec.validate()?;
        Ok(spec)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use super::*;
    use crate::health::MemberHealth;
    use crate::lifecycle::MemberLifecycle;

    fn endpoint(raw: &str) -> Endpoint {
        Endpoint::parse(raw, &HostPolicy::strict()).unwrap()
    }

    fn spec() -> MemberSpec {
        MemberSpec::new(
            MemberId::new("aws-primary").unwrap(),
            ProviderKind::S3,
            endpoint("https://s3.eu-central-1.amazonaws.com"),
            "eu-central-1",
            "projects",
        )
        .unwrap()
    }

    #[test]
    fn a_member_starts_with_honest_defaults() {
        let spec = spec();
        assert_eq!(spec.mode, MemberMode::Managed);
        assert_eq!(spec.weight, 1);
        assert_eq!(spec.max_parts, PROVIDER_MAX_PARTS);
        assert!(spec.supports_multipart);
        assert_eq!(spec.conditional_writes, ConditionalWriteSupport::Unknown);
        assert_eq!(spec.capacity_limit, None);
        assert!(!spec.is_write_capable(), "unknown is not confirmed");
    }

    #[test]
    fn only_confirmed_conditional_writes_make_a_member_write_capable() {
        let mut spec = spec();
        let runtime = MemberRuntime::attached(spec.id.clone());
        assert!(!spec.admits_new_objects(&runtime));
        spec.conditional_writes = ConditionalWriteSupport::Unavailable;
        assert!(!spec.is_write_capable());
        spec.conditional_writes = ConditionalWriteSupport::Confirmed;
        assert!(spec.is_write_capable());
        assert!(spec.admits_new_objects(&runtime));
        let offline = MemberRuntime::new(
            spec.id.clone(),
            MemberHealth::Offline,
            MemberLifecycle::Attached,
        );
        assert!(!spec.admits_new_objects(&offline));
    }

    #[test]
    fn bucket_names_follow_the_service_rules() {
        for good in ["abc", "my-projects", "a1.b2", "projects"] {
            assert!(validate_bucket(good).is_ok(), "{good}");
        }
        assert_eq!(validate_bucket(""), Err(BucketError::Empty));
        assert_eq!(validate_bucket("ab"), Err(BucketError::Length { len: 2 }));
        assert_eq!(
            validate_bucket(&"a".repeat(64)),
            Err(BucketError::Length { len: 64 })
        );
        assert_eq!(
            validate_bucket("MyBucket"),
            Err(BucketError::Edge {
                raw: "MyBucket".into()
            })
        );
        assert_eq!(
            validate_bucket("my_bucket"),
            Err(BucketError::Char {
                raw: "my_bucket".into()
            })
        );
        assert_eq!(
            validate_bucket("-bucket"),
            Err(BucketError::Edge {
                raw: "-bucket".into()
            })
        );
        assert_eq!(
            validate_bucket("bucket-"),
            Err(BucketError::Edge {
                raw: "bucket-".into()
            })
        );
        assert_eq!(
            validate_bucket("a..b"),
            Err(BucketError::DoubleDot { raw: "a..b".into() })
        );
        assert_eq!(
            validate_bucket("abc\u{0}"),
            Err(BucketError::ControlChar {
                raw: "abc\u{0}".into()
            })
        );
    }

    #[test]
    fn region_and_limits_are_checked() {
        let mut spec = spec();
        spec.region = String::new();
        assert_eq!(spec.validate(), Err(MemberError::EmptyRegion));
        spec.region = "eu central".into();
        assert_eq!(
            spec.validate(),
            Err(MemberError::RegionChar {
                region: "eu central".into()
            })
        );
        spec.region = "auto".into();
        spec.max_parts = 0;
        assert_eq!(spec.validate(), Err(MemberError::PartCeiling { parts: 0 }));
        spec.max_parts = 10_001;
        assert_eq!(
            spec.validate(),
            Err(MemberError::PartCeiling { parts: 10_001 })
        );
        spec.max_parts = PROVIDER_MAX_PARTS;
        spec.max_object_bytes = Some(0);
        assert_eq!(spec.validate(), Err(MemberError::ZeroObjectCeiling));
    }

    #[test]
    fn a_prefix_must_be_stored_normalized() {
        let mut spec = spec();
        spec.prefix = "workspace".into();
        assert_eq!(
            spec.validate(),
            Err(MemberError::PrefixNotNormalized {
                prefix: "workspace".into(),
                normalized: "workspace/".into()
            })
        );
        spec.prefix = "workspace/".into();
        assert!(spec.validate().is_ok());
    }

    #[test]
    fn a_private_member_needs_its_flag_at_load_too() {
        let mut spec = spec();
        spec.endpoint = Endpoint::parse(
            "https://192.168.1.20:9000",
            &HostPolicy::strict().with_private_addresses(),
        )
        .unwrap();
        assert_eq!(
            spec.validate(),
            Err(MemberError::Endpoint(EndpointError::PrivateAddress {
                host: "192.168.1.20".into()
            }))
        );
        spec.allow_private_addresses = true;
        assert!(spec.validate().is_ok());
    }

    #[test]
    fn the_builder_takes_the_policy_before_the_single_validation() {
        let policy = HostPolicy::strict().with_private_addresses();
        let endpoint = Endpoint::parse("https://192.168.1.20:9000", &policy).unwrap();
        let spec = MemberSpec::builder(
            MemberId::new("lan").unwrap(),
            ProviderKind::Minio,
            endpoint.clone(),
            policy,
            "auto",
            "lan-bucket",
        )
        .build()
        .unwrap();
        assert!(spec.allow_private_addresses);
        assert_eq!(spec.endpoint, endpoint);

        // the strict default still refuses a private endpoint, as `new` always did
        assert!(matches!(
            MemberSpec::new(
                MemberId::new("lan").unwrap(),
                ProviderKind::Minio,
                endpoint,
                "auto",
                "lan-bucket",
            ),
            Err(MemberError::Endpoint(EndpointError::PrivateAddress { .. }))
        ));
    }

    #[test]
    fn the_fingerprint_follows_provider_and_host_only() {
        let a = spec();
        let mut b = spec();
        b.bucket = "elsewhere".into();
        b.region = "us-east-1".into();
        assert_eq!(a.host_fingerprint(), b.host_fingerprint());
        assert_eq!(a.failure_domain_key(), "provider:aws");
        assert_eq!(a.host_fingerprint().to_string().len(), 16);
        let r2 = MemberSpec::new(
            MemberId::new("r2").unwrap(),
            ProviderKind::R2,
            endpoint("https://s3.eu-central-1.amazonaws.com"),
            "auto",
            "assets",
        )
        .unwrap();
        assert_ne!(a.host_fingerprint(), r2.host_fingerprint());
    }

    #[test]
    fn cost_figures_are_optional_but_visible() {
        let mut spec = spec();
        assert!(!spec.cost.has_figures());
        spec.cost.storage_per_gib_month_micros = 23_000;
        assert!(spec.cost.has_figures());
    }

    #[test]
    fn the_wire_shape_normalizes_and_validates() {
        let json = r#"{
            "id": "r2-primary",
            "provider": "r2",
            "endpoint": "https://r2.example.com/",
            "region": "auto",
            "bucket": "assets",
            "prefix": "s3drive",
            "conditional_writes": "confirmed",
            "capacity_limit": 1000
        }"#;
        let spec: MemberSpec = serde_json::from_str(json).unwrap();
        assert_eq!(spec.prefix, "s3drive/");
        assert_eq!(spec.endpoint.as_str(), "https://r2.example.com");
        assert!(spec.is_write_capable());
        assert_eq!(spec.max_parts, PROVIDER_MAX_PARTS);

        let round_trip = serde_json::to_string(&spec).unwrap();
        let again: MemberSpec = serde_json::from_str(&round_trip).unwrap();
        assert_eq!(again.prefix, "s3drive/");
        assert_eq!(again.failure_domain, None);

        let bad = r#"{"id":"x","provider":"s3","endpoint":"http://example.com",
            "region":"auto","bucket":"abc"}"#;
        assert!(serde_json::from_str::<MemberSpec>(bad).is_err());
    }
}
