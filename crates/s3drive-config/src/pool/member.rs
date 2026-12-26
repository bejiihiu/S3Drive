//! `[[pool.members]]`: one S3-compatible bucket in the pool, and its money.

use std::path::{Path, PathBuf};

use s3drive_pool::{
    ConditionalWriteSupport, Cost, Currency, Endpoint, FailureDomain, HostPolicy, MemberError,
    MemberId, MemberMode, MemberSpec, PROVIDER_MAX_PARTS, ProviderKind, normalize_prefix,
};
use serde::{Deserialize, Serialize, de};

use crate::byte_size::ByteSize;
use crate::capability::{Addressing, CapabilitiesConfig, CapabilityState};
use crate::error::ConfigError;

fn default_region() -> String {
    // same default a mount gets: a provider that does not model regions says so
    // with `auto`, and an AWS member states its own.
    "auto".to_owned()
}

fn default_weight() -> u32 {
    1
}

fn default_true() -> bool {
    true
}

/// Where a member's used-bytes figure comes from, when it has one.
///
/// The labels are the ones the catalog stores in `capacity.reported_source`, so
/// this enum is the typed source of that column rather than a second vocabulary.
/// `none` is the honest default: a provider that states nothing is not "zero".
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum UsageSource {
    /// nothing reports; the pool's own ledger is the number.
    #[default]
    None,
    /// CloudWatch `BucketSizeBytes`: daily, and inclusive of versions and
    /// unfinished multipart parts.
    Cloudwatch,
    /// R2 GraphQL storage analytics.
    R2Graphql,
    /// B2's storage usage API.
    B2Usage,
    /// the MinIO admin API.
    MinioAdmin,
}

impl UsageSource {
    /// The label the catalog stores.
    pub fn as_str(self) -> &'static str {
        match self {
            UsageSource::None => "none",
            UsageSource::Cloudwatch => "cloudwatch",
            UsageSource::R2Graphql => "r2-graphql",
            UsageSource::B2Usage => "b2-usage",
            UsageSource::MinioAdmin => "minio-admin",
        }
    }

    /// The source that can actually report for a provider.
    ///
    /// Anything else would be a knob that silently never reports -- the failure
    /// this layer exists to refuse. A custom endpoint states no usage at all.
    pub fn for_provider(provider: ProviderKind) -> Self {
        match provider {
            ProviderKind::S3 => UsageSource::Cloudwatch,
            ProviderKind::R2 => UsageSource::R2Graphql,
            ProviderKind::B2 => UsageSource::B2Usage,
            ProviderKind::Minio => UsageSource::MinioAdmin,
            ProviderKind::Custom => UsageSource::None,
        }
    }
}

/// `[pool.members.usage]`: where this member's reported usage comes from.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageSection {
    #[serde(default)]
    pub source: UsageSource,
}

/// A price from the document, in millionths of one currency unit.
///
/// The document writes money the way a price list does (`0.023`), and the pool
/// crate does arithmetic in integer micro-units because a float in a cost
/// comparison is a tie-break that is not reproducible. The rounding happens
/// here, once, at the boundary: `0.023` becomes `23_000`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Micros(pub u64);

/// Largest price accepted, in micro-units: a thousand million currency units.
///
/// Not a real price; it keeps the decimal conversion inside the range where an
/// `f64` still holds whole micro-units, so a typo cannot land on a number that
/// silently lost digits.
pub const MAX_PRICE_MICROS: u64 = 1_000_000_000_000_000;

impl Serialize for Micros {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_f64(self.0 as f64 / 1_000_000.0)
    }
}

impl<'de> Deserialize<'de> for Micros {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct PriceVisitor;

        impl de::Visitor<'_> for PriceVisitor {
            type Value = Micros;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str(
                    "a price such as 0.023, or a whole number of millionths of a currency unit",
                )
            }

            fn visit_f64<E: de::Error>(self, value: f64) -> Result<Self::Value, E> {
                if !value.is_finite() || value < 0.0 {
                    return Err(E::custom(format!(
                        "price {value} must be a non-negative number"
                    )));
                }
                let micros = (value * 1_000_000.0).round();
                if micros > MAX_PRICE_MICROS as f64 {
                    return Err(E::custom(format!("price {value} is out of range")));
                }
                Ok(Micros(micros as u64))
            }

            fn visit_i64<E: de::Error>(self, value: i64) -> Result<Self::Value, E> {
                u64::try_from(value).map(Micros).map_err(|_| {
                    E::custom(format!(
                        "price {value} is negative; write money as 0.023 or in millionths"
                    ))
                })
            }

            fn visit_u64<E: de::Error>(self, value: u64) -> Result<Self::Value, E> {
                if value > MAX_PRICE_MICROS {
                    return Err(E::custom(format!("price {value} is out of range")));
                }
                Ok(Micros(value))
            }
        }

        deserializer.deserialize_any(PriceVisitor)
    }
}

/// `[pool.members.cost]`: what the operator says this member costs.
///
/// A model, not a bill -- nothing here scrapes a price page. A member with no
/// figures says so, and a cost-aware strategy refuses to guess instead of
/// treating "unknown" as "free".
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CostSection {
    /// per GiB-month, as written in a price list (`0.023`).
    #[serde(default)]
    pub storage_per_gib_month: Micros,
    /// per thousand write requests.
    #[serde(default)]
    pub class_a_per_1k: Micros,
    /// per thousand read requests.
    #[serde(default)]
    pub class_b_per_1k: Micros,
    /// per GiB of egress. Zero is a real answer for R2 and B2.
    #[serde(default)]
    pub egress_per_gib: Micros,
    /// what the numbers above are denominated in.
    #[serde(default)]
    pub currency: Currency,
}

impl CostSection {
    fn to_cost(&self) -> Cost {
        Cost {
            storage_per_gib_month_micros: self.storage_per_gib_month.0,
            class_a_per_1k_micros: self.class_a_per_1k.0,
            class_b_per_1k_micros: self.class_b_per_1k.0,
            egress_per_gib_micros: self.egress_per_gib.0,
            currency: self.currency.clone(),
        }
    }
}

/// `[[pool.members]]`: one S3-compatible member of the pool.
///
/// No secrets, ever: `credentials_file` is the *path* of that member's sealed
/// DPAPI blob, exactly like `[mounts.<name>]` points at the installer's file.
/// The keys themselves live in the OS-protected store.
///
/// `allow_insecure` and `allow_private_addresses` are the two opt-ins the
/// endpoint policy requires: `http` only to a loopback host, and RFC1918 or
/// unique-local addresses only when the document says this really is a LAN pool
/// (a MinIO at home). Without them a self-hosted member could not be described
/// at all -- the policy refuses private addresses by default, on purpose.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolMember {
    /// the member's stable name; `[a-z0-9._-]`, at most 32 bytes.
    pub id: String,
    /// `s3`, `r2`, `b2`, `minio` or `custom` (`aws` is accepted for `s3`).
    pub provider: ProviderKind,
    /// the member's endpoint URL, judged by the endpoint policy.
    pub endpoint: String,
    #[serde(default = "default_region")]
    pub region: String,
    pub bucket: String,
    /// normalized key prefix inside the bucket; empty is the bucket root.
    #[serde(default)]
    pub prefix: String,
    /// `managed` (default) or `import`.
    #[serde(default, deserialize_with = "deserialize_member_mode")]
    pub mode: MemberMode,
    /// relative weight for the weighted strategy.
    #[serde(default = "default_weight")]
    pub weight: u32,
    /// the limit this pool will not exceed on this member.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capacity_limit: Option<ByteSize>,
    /// a declared failure domain (`provider:aws`, `bucket:host/name`,
    /// `named:label`); absent derives one from the provider.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_domain: Option<FailureDomain>,
    /// `auto` (default) or `path`; the adapter's request style.
    #[serde(default)]
    pub addressing: Addressing,
    /// read this member's keys from the installer's credential file.
    #[serde(default = "default_true")]
    pub use_installer_credentials: bool,
    /// full path of this member's sealed credential blob.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credentials_file: Option<PathBuf>,
    /// allow plain `http` (loopback only).
    #[serde(default)]
    pub allow_insecure: bool,
    /// allow RFC1918 and unique-local addresses.
    #[serde(default)]
    pub allow_private_addresses: bool,
    /// what this endpoint was confirmed to support.
    #[serde(default)]
    pub capabilities: CapabilitiesConfig,
    /// where a reported usage figure comes from.
    #[serde(default)]
    pub usage: UsageSection,
    /// the operator's cost model for this member.
    #[serde(default)]
    pub cost: CostSection,
}

impl PoolMember {
    /// The document path of one of this member's keys.
    pub(super) fn field(&self, suffix: &str) -> String {
        format!("pool.members.{}.{suffix}", self.id)
    }

    pub(super) fn validate(&self, index: usize) -> Result<(), ConfigError> {
        MemberId::new(&self.id).map_err(|error| {
            ConfigError::invalid(format!("pool.members.{index}.id"), error.to_string())
        })?;
        if self.mode == MemberMode::Import && self.prefix.is_empty() {
            return Err(ConfigError::invalid(
                self.field("mode"),
                "`mode = \"import\"` with an empty prefix would adopt a whole foreign bucket into \
                 the pool layout; name the prefix to import",
            ));
        }
        let expected = UsageSource::for_provider(self.provider);
        if self.usage.source != UsageSource::None && self.usage.source != expected {
            return Err(ConfigError::invalid(
                self.field("usage.source"),
                format!(
                    "`{}` cannot report usage for a {} member; {} is the source for that provider \
                     (or `none`)",
                    self.usage.source.as_str(),
                    self.provider,
                    expected.as_str()
                ),
            ));
        }
        validate_credentials(
            self.use_installer_credentials,
            self.credentials_file.as_deref(),
            &self.field("credentials_file"),
        )
    }

    pub(super) fn to_spec(&self, index: usize) -> Result<MemberSpec, ConfigError> {
        let id = MemberId::new(&self.id).map_err(|error| {
            ConfigError::invalid(format!("pool.members.{index}.id"), error.to_string())
        })?;
        let policy = HostPolicy {
            allow_insecure: self.allow_insecure,
            allow_private_addresses: self.allow_private_addresses,
        };
        let endpoint = Endpoint::parse(&self.endpoint, &policy)
            .map_err(|error| ConfigError::invalid(self.field("endpoint"), error.to_string()))?;
        // the policy goes in first so the endpoint is judged once, with the
        // member's own flags already in place; the rest is filled in and the
        // builder validates the whole spec exactly once.
        let mut builder = MemberSpec::builder(
            id,
            self.provider,
            endpoint,
            policy,
            self.region.clone(),
            self.bucket.clone(),
        );
        {
            let spec = builder.spec_mut();
            spec.prefix = normalize_prefix(&self.prefix)
                .map_err(|error| ConfigError::invalid(self.field("prefix"), error.to_string()))?;
            spec.mode = self.mode;
            spec.weight = self.weight;
            spec.capacity_limit = self.capacity_limit.map(ByteSize::as_bytes);
            spec.failure_domain = self.failure_domain.clone();
            spec.conditional_writes = match self.capabilities.conditional_writes {
                CapabilityState::Confirmed => ConditionalWriteSupport::Confirmed,
                CapabilityState::Unavailable => ConditionalWriteSupport::Unavailable,
                CapabilityState::Unknown => ConditionalWriteSupport::Unknown,
            };
            spec.max_object_bytes = None;
            spec.max_parts = PROVIDER_MAX_PARTS;
            // the member model has one bit for multipart: confirmed-or-assumed
            // is `true`, explicitly unavailable is `false`.
            spec.supports_multipart =
                !matches!(self.capabilities.multipart, CapabilityState::Unavailable);
            spec.cost = self.cost.to_cost();
        }
        builder.build().map_err(|error| {
            ConfigError::invalid(self.field(member_error_field(&error)), error.to_string())
        })
    }
}

/// Parse `mode` with the removal hint for `attach`: `managed` and `import` are
/// the only two modes left, and the old word names what to do instead.
fn deserialize_member_mode<'de, D>(deserializer: D) -> Result<MemberMode, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let raw = String::deserialize(deserializer)?;
    match raw.as_str() {
        "managed" => Ok(MemberMode::Managed),
        "import" => Ok(MemberMode::Import),
        "attach" => Err(serde::de::Error::custom(
            "`mode = \"attach\"` is removed: chunks are the only storage model; use \
             `mode = \"import\"` and `s3drive pool import` to ingest foreign objects as chunked \
             files",
        )),
        other => Err(serde::de::Error::custom(format!(
            "`{other:?}` is not a member mode; use \"managed\" or \"import\""
        ))),
    }
}

/// Which document key a member-level refusal is about.
fn member_error_field(error: &MemberError) -> &'static str {
    match error {
        MemberError::Endpoint(_) => "endpoint",
        MemberError::Bucket(_) => "bucket",
        MemberError::Prefix(_) | MemberError::PrefixNotNormalized { .. } => "prefix",
        MemberError::Id(_) => "id",
        MemberError::Currency { .. } => "cost.currency",
        MemberError::EmptyRegion
        | MemberError::RegionTooLong { .. }
        | MemberError::RegionChar { .. } => "region",
        MemberError::PartCeiling { .. } => "max_parts",
        MemberError::ZeroObjectCeiling => "max_object_bytes",
    }
}

/// The credential keys, checked the way `[mounts.<name>]` checks them: the key
/// file only exists on the path that reads it, and a relative path would
/// resolve against whatever directory the service happened to start in.
///
/// (The mount layer has the same three checks; they should become one helper
/// next time that file is opened.)
fn validate_credentials(
    use_installer_credentials: bool,
    path: Option<&Path>,
    field: &str,
) -> Result<(), ConfigError> {
    let Some(path) = path else {
        return Ok(());
    };
    if !use_installer_credentials {
        return Err(ConfigError::invalid(
            field,
            "only applies when use_installer_credentials is true; set that to true or drop the path",
        ));
    }
    if path.as_os_str().is_empty() {
        return Err(ConfigError::invalid(field, "path is empty"));
    }
    if !path.is_absolute() {
        return Err(ConfigError::invalid(
            field,
            format!(
                "{:?} must be a full path such as C:\\ProgramData\\S3Drive\\credentials.dpapi",
                path.display()
            ),
        ));
    }
    Ok(())
}
