//! The `[pool]` document: one federated volume, in text.
//!
//! The config layer has exactly two jobs here. It turns the document into the
//! pool crate's types ([`PoolConfig::to_pool`]), and it refuses a document whose
//! knobs nothing reads. Every rule about what a pool *is* -- unique members,
//! distinct failure domains, an affinity rule that names a real backend, a
//! virtual limit above what the members declare -- lives in `s3drive-pool`, so
//! the CLI, the catalog and this document cannot disagree about it. What this
//! module adds is the document *path* of the offending key
//! (`pool.rules.1.backend`, not "affinity needs a target"), because the person
//! reading the error has to edit a file.
//!
//! Section 8.2 of the federation design lists the keys that are refused. Most of
//! them are refused by `s3drive-pool`; the ones it cannot see are checked here:
//! a pool is catalog-addressed (`namespace`, `volume_size` and `optimistic` are
//! not settings), `import` without a prefix, a usage source that cannot report
//! for its provider, and the two cross-document collisions with
//! `[mounts.<name>]` (`name`, `drive_letter`), which [`crate::Config::validate`]
//! owns because only it sees both tables.
//!
//! One pool per document for now, so `[pool]` is a single table. Several would
//! turn the field into a map keyed by the pool name (`[pool.<name>]`) and the
//! drive-letter table would iterate it. Nothing here assumes it is the only
//! pool: the name lives *inside* the table, and this type touches no other part
//! of the document, so the change would be the field's type plus those two
//! collision checks.

use std::path::{Path, PathBuf};

use s3drive_pool::{
    CapacityMode, CapacityPolicy, ConditionalWriteSupport, Cost, Currency,
    DEFAULT_SNAPSHOT_EVERY_OPS, DomainScope, Endpoint, FailureDomain, HostPolicy, MemberError,
    MemberId, MemberMode, MemberSet, MemberSpec, MetadataPolicy, OnReplicaFailure,
    PROVIDER_MAX_PARTS, PlacementPolicy, Pool, PoolError, PoolId, ProviderKind, ReplicationPolicy,
    ReplicationRule, SpreadAxis, Strategy, normalize_prefix, validate_rule_paths,
};
use serde::{Deserialize, Serialize, de};

use crate::byte_size::ByteSize;
use crate::capability::{Addressing, CapabilitiesConfig, CapabilityState};
use crate::error::ConfigError;
use crate::mount::{ConsistencyMode, NamespaceMode};
use crate::shape::VolumeShape;

fn default_true() -> bool {
    true
}

fn default_weight() -> u32 {
    1
}

fn default_copies() -> u8 {
    1
}

fn default_snapshot_every() -> u32 {
    DEFAULT_SNAPSHOT_EVERY_OPS
}

fn default_region() -> String {
    // same default a mount gets: a provider that does not model regions says so
    // with `auto`, and an AWS member states its own.
    "auto".to_owned()
}

fn default_drive_letter() -> String {
    "S:".to_owned()
}

fn default_pool_consistency() -> ConsistencyMode {
    // a pool is always a managed (catalog-addressed) volume, and a managed
    // namespace has one writer. `optimistic` is refused below, so this is the
    // one honest default there is.
    ConsistencyMode::Exclusive
}

/// `[pool.capacity]`: where the total comes from.
///
/// `limit` is a byte size as written (`"500GB"`) and is refused outside
/// `mode = "virtual"` -- in quota mode the total is the sum of the members'
/// `capacity_limit`, and a knob nothing reads is the one thing this layer must
/// never ship.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapacitySection {
    /// `quota` (default), `provider` or `virtual`.
    #[serde(default)]
    pub mode: CapacityMode,
    /// the pool-wide total; `virtual` only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<ByteSize>,
    /// allow a virtual limit above what the members declare; `virtual` only.
    #[serde(default)]
    pub allow_overcommit: bool,
}

/// `[pool.placement]`: the default strategy and what `least-used`/`round-robin`
/// count. The directory rules live in `[[pool.rules]]`, at the pool level, which
/// is the shape the design writes.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlacementSection {
    /// the strategy used when no rule matches.
    #[serde(default)]
    pub default: Strategy,
    /// bytes (default) or object count.
    #[serde(default)]
    pub spread: SpreadAxis,
}

/// `[pool.replication]`: how many copies a path keeps and what a failed replica
/// does to the write.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplicationSection {
    #[serde(default = "default_copies")]
    pub default_copies: u8,
    #[serde(default)]
    pub failure_domain: DomainScope,
    #[serde(default)]
    pub on_replica_failure: OnReplicaFailure,
    #[serde(default)]
    pub rules: Vec<ReplicationRuleSection>,
}

impl Default for ReplicationSection {
    fn default() -> Self {
        let policy = ReplicationPolicy::default();
        Self {
            default_copies: policy.default_copies,
            failure_domain: policy.failure_domain,
            on_replica_failure: policy.on_replica_failure,
            rules: Vec::new(),
        }
    }
}

/// `[[pool.replication.rules]]`: one directory's copy policy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplicationRuleSection {
    /// normalized pool-relative prefix, e.g. `important/`.
    pub path: String,
    pub copies: u8,
    /// required once `copies > 1`: two copies with an unspecified domain is a
    /// coin flip.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_domain: Option<DomainScope>,
}

/// `[[pool.rules]]`: one directory's placement policy.
///
/// `backend` is the document key for an affinity target; `member` is accepted
/// too, because that is what the pool crate calls it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlacementRuleSection {
    /// normalized pool-relative prefix, e.g. `archive/`.
    pub path: String,
    pub strategy: Strategy,
    #[serde(default, alias = "member", skip_serializing_if = "Option::is_none")]
    pub backend: Option<String>,
}

/// `[pool.metadata]`: which member holds the control area, and what is written
/// there.
///
/// The control prefix itself is not a key: it is the pool's reserved prefix
/// (`.s3drive/`), which the pool crate owns and which every control object and
/// every reserved-rule decision is derived from. A document that tries to move
/// it would be moving the address of the lock.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetadataSection {
    /// the pinned control member. `control_member` is accepted as an alias.
    #[serde(alias = "control_member")]
    pub member: String,
    #[serde(default = "default_true")]
    pub journal: bool,
    #[serde(default = "default_true")]
    pub snapshots: bool,
    #[serde(default = "default_snapshot_every", alias = "snapshot_every_ops")]
    pub snapshot_every_mutations: u32,
}

impl MetadataSection {
    fn to_policy(&self) -> Result<MetadataPolicy, ConfigError> {
        let member = MemberId::new(&self.member)
            .map_err(|error| ConfigError::invalid("pool.metadata.member", error.to_string()))?;
        Ok(MetadataPolicy {
            control_member: member,
            journal: self.journal,
            snapshots: self.snapshots,
            snapshot_every_ops: self.snapshot_every_mutations,
        })
    }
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
    /// `managed` (default), `attach` or `import`.
    #[serde(default)]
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
    fn field(&self, suffix: &str) -> String {
        format!("pool.members.{}.{suffix}", self.id)
    }

    fn validate(&self, index: usize) -> Result<(), ConfigError> {
        MemberId::new(&self.id).map_err(|error| {
            ConfigError::invalid(format!("pool.members.{index}.id"), error.to_string())
        })?;
        if self.mode == MemberMode::Import && self.prefix.is_empty() {
            return Err(ConfigError::invalid(
                self.field("mode"),
                "`mode = \"import\"` with an empty prefix would adopt a whole foreign bucket into \
                 the pool layout; name the prefix to import. `attach` is the mode that mirrors a \
                 bucket where it already is",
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

    fn to_spec(&self, index: usize) -> Result<MemberSpec, ConfigError> {
        let id = MemberId::new(&self.id).map_err(|error| {
            ConfigError::invalid(format!("pool.members.{index}.id"), error.to_string())
        })?;
        let policy = HostPolicy {
            allow_insecure: self.allow_insecure,
            allow_private_addresses: self.allow_private_addresses,
        };
        let endpoint = Endpoint::parse(&self.endpoint, &policy)
            .map_err(|error| ConfigError::invalid(self.field("endpoint"), error.to_string()))?;
        // built directly rather than through `MemberSpec::new`, because `new`
        // validates the endpoint under the *strict* policy before there is any
        // way to say "this member really is on 192.168.1.0/24". The flags are
        // set here, then `validate` runs once, with them in place.
        let spec = MemberSpec {
            id,
            provider: self.provider,
            endpoint,
            allow_insecure: self.allow_insecure,
            allow_private_addresses: self.allow_private_addresses,
            region: self.region.clone(),
            bucket: self.bucket.clone(),
            prefix: normalize_prefix(&self.prefix)
                .map_err(|error| ConfigError::invalid(self.field("prefix"), error.to_string()))?,
            mode: self.mode,
            weight: self.weight,
            capacity_limit: self.capacity_limit.map(ByteSize::as_bytes),
            failure_domain: self.failure_domain.clone(),
            conditional_writes: match self.capabilities.conditional_writes {
                CapabilityState::Confirmed => ConditionalWriteSupport::Confirmed,
                CapabilityState::Unavailable => ConditionalWriteSupport::Unavailable,
                CapabilityState::Unknown => ConditionalWriteSupport::Unknown,
            },
            max_object_bytes: None,
            max_parts: PROVIDER_MAX_PARTS,
            // the member model has one bit for multipart: confirmed-or-assumed
            // is `true`, explicitly unavailable is `false`.
            supports_multipart: !matches!(
                self.capabilities.multipart,
                CapabilityState::Unavailable
            ),
            cost: self.cost.to_cost(),
        };
        spec.validate().map_err(|error| {
            ConfigError::invalid(self.field(member_error_field(&error)), error.to_string())
        })?;
        Ok(spec)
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

/// The `[pool]` table: one federated volume.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolConfig {
    /// the pool's name; also its catalog directory and the volume label.
    pub name: String,
    /// the drive letter `s3drive mount` uses unless told otherwise.
    #[serde(default = "default_drive_letter")]
    pub drive_letter: String,
    /// whether `s3drive mount --all` mounts the pool.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// `exclusive` (default) or `readonly`; `optimistic` is refused.
    #[serde(default = "default_pool_consistency")]
    pub consistency: ConsistencyMode,
    /// refused when present: a pool is catalog-addressed, never a path namespace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<NamespaceMode>,
    /// refused when present: the total comes from the capacity mode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volume_size: Option<ByteSize>,
    #[serde(default)]
    pub capacity: CapacitySection,
    #[serde(default)]
    pub placement: PlacementSection,
    #[serde(default)]
    pub replication: ReplicationSection,
    /// which member holds the control area. Required: a pool without one has no
    /// lock and no off-machine recovery.
    pub metadata: MetadataSection,
    #[serde(default)]
    pub rules: Vec<PlacementRuleSection>,
    #[serde(default)]
    pub members: Vec<PoolMember>,
}

impl PoolConfig {
    /// The drive letter normalized to upper case, for comparing volumes.
    pub fn normalized_drive_letter(&self) -> String {
        self.drive_letter.to_ascii_uppercase()
    }

    /// The member with this id, as written in the document.
    pub fn member(&self, id: &str) -> Option<&PoolMember> {
        self.members.iter().find(|member| member.id == id)
    }

    /// What the volume reports before a live capacity source says anything.
    ///
    /// `virtual` states it, `quota` sums what the members declare, and
    /// `provider` states nothing it could claim -- the ledger fills it in at
    /// mount, so `0` here is honest rather than a placeholder.
    pub fn static_capacity_claim(&self) -> u64 {
        match self.capacity.mode {
            CapacityMode::Virtual => self.capacity.limit.map(ByteSize::as_bytes).unwrap_or(0),
            CapacityMode::Quota => self
                .members
                .iter()
                .filter_map(|member| member.capacity_limit)
                .fold(0, |total, limit| total.saturating_add(limit.as_bytes())),
            CapacityMode::Provider => 0,
        }
    }

    /// The adapter-facing shape of the volume.
    ///
    /// A pool is always a managed, catalog-addressed volume, so `case_sensitive`
    /// is false and the serial inputs are the pool's name and nothing else. No
    /// synthetic endpoint or bucket is invented for the adapter: this is the
    /// whole reason [`VolumeShape`] exists instead of reusing `MountConfig`.
    ///
    /// The size here is the *claim*, not the live number: a pool's total and free
    /// come from the ledger through the adapter's capacity source, and this is
    /// what fills the gap between "mounted" and "the ledger has reported once".
    pub fn shape(&self) -> VolumeShape {
        VolumeShape {
            volume_size: self.static_capacity_claim(),
            read_only: matches!(self.consistency, ConsistencyMode::Readonly),
            case_sensitive: false,
            serial_scope: self.name.clone(),
            serial_prefix: String::new(),
        }
    }

    /// Check the document. Every refusal names the key it is about.
    ///
    /// The pool crate's own rules run last, through
    /// [`PoolConfig::to_pool`], so a document that loads is guaranteed to
    /// convert: the alternative is finding out at the first write.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.namespace.is_some() {
            return Err(ConfigError::invalid(
                "pool.namespace",
                "a pool is catalog-addressed, so `namespace` is not a setting: `native` would \
                 promise that the path is the key, and placement, moves and replication all break \
                 that promise. Remove the key",
            ));
        }
        if self.volume_size.is_some() {
            return Err(ConfigError::invalid(
                "pool.volume_size",
                "a pool's total comes from its capacity mode, not from a constant: use \
                 `[pool.capacity] limit` in virtual mode, or the members' `capacity_limit` in quota \
                 mode. Remove `volume_size`",
            ));
        }
        if matches!(self.consistency, ConsistencyMode::Optimistic) {
            return Err(ConfigError::invalid(
                "pool.consistency",
                "`optimistic` needs a namespace where the path is the key and the commit carries a \
                 write condition; a pool addresses objects by catalog id, so two writers would map \
                 one path to two keys and never see a conflict. Use `exclusive` (one writer, \
                 guarded by the pool lock) or `readonly`",
            ));
        }
        if let Err(message) = validate_drive_letter(&self.drive_letter) {
            return Err(ConfigError::invalid("pool.drive_letter", message));
        }
        if self.capacity.mode != CapacityMode::Virtual && self.capacity.limit.is_some() {
            return Err(ConfigError::invalid(
                "pool.capacity.limit",
                "`limit` belongs to `mode = \"virtual\"`; in quota mode the total is the sum of \
                 the members' `capacity_limit`. Remove the key or switch the mode",
            ));
        }
        if self.members.is_empty() {
            return Err(ConfigError::invalid(
                "pool.members",
                "a pool needs at least one `[[pool.members]]` table",
            ));
        }
        for (index, member) in self.members.iter().enumerate() {
            member.validate(index)?;
        }
        if self.capacity.mode == CapacityMode::Provider {
            // `provider` is a MinIO-shaped mode: it is the only provider that
            // states a per-bucket total, and the design refuses to let the mode
            // degrade silently into quota for everyone else. The runtime twin of
            // this rule is `s3drive_capacity::CapacityError::ModeNeedsProviderTotal`
            // (no member's `provider_total` is known), so a member that reaches
            // mount with no total still refuses there.
            if let Some(member) = self
                .members
                .iter()
                .find(|member| member.provider != ProviderKind::Minio)
            {
                return Err(ConfigError::invalid(
                    member.field("provider"),
                    format!(
                        "`mode = \"provider\"` takes the total from the provider, and this {} member \
                         states none; only a MinIO bucket quota does. Use `mode = \"quota\"`",
                        member.provider
                    ),
                ));
            }
        }
        for (index, rule) in self.rules.iter().enumerate() {
            check_rule_path(&rule.path, format!("pool.rules.{index}.path"))?;
        }
        for (index, rule) in self.replication.rules.iter().enumerate() {
            check_rule_path(&rule.path, format!("pool.replication.rules.{index}.path"))?;
        }
        self.to_pool().map(|_| ())
    }

    /// Convert into the pool crate's model, which is the single source of truth
    /// for what a pool is. Any refusal it produces is reported against the
    /// document key that caused it.
    pub fn to_pool(&self) -> Result<Pool, ConfigError> {
        let id = PoolId::new(&self.name)
            .map_err(|error| ConfigError::invalid("pool.name", error.to_string()))?;
        let mut specs = Vec::with_capacity(self.members.len());
        for (index, member) in self.members.iter().enumerate() {
            specs.push(member.to_spec(index)?);
        }
        let members = MemberSet::new(specs).map_err(|error| self.pool_error(&error.into()))?;
        let metadata = self.metadata.to_policy()?;
        let placement = PlacementPolicy {
            default_strategy: self.placement.default,
            spread: self.placement.spread,
            rules: self
                .rules
                .iter()
                .map(|rule| {
                    let member = rule
                        .backend
                        .as_deref()
                        .map(MemberId::new)
                        .transpose()
                        .map_err(|error| {
                            ConfigError::invalid(
                                format!("pool.rules.{}.backend", rule.path),
                                error.to_string(),
                            )
                        })?;
                    Ok::<_, ConfigError>(s3drive_pool::PathRule {
                        path: rule.path.clone(),
                        strategy: rule.strategy,
                        member,
                    })
                })
                .collect::<Result<Vec<_>, _>>()?,
        };
        let capacity = CapacityPolicy {
            mode: self.capacity.mode,
            limit: self.capacity.limit.map(ByteSize::as_bytes),
            allow_overcommit: self.capacity.allow_overcommit,
        };
        let replication = ReplicationPolicy {
            default_copies: self.replication.default_copies,
            failure_domain: self.replication.failure_domain,
            on_replica_failure: self.replication.on_replica_failure,
            rules: self
                .replication
                .rules
                .iter()
                .map(|rule| ReplicationRule {
                    path: rule.path.clone(),
                    copies: rule.copies,
                    failure_domain: rule.failure_domain,
                })
                .collect(),
        };
        let mut pool = Pool::new(id, members, metadata).map_err(|error| self.pool_error(&error))?;
        pool.capacity = capacity;
        pool.placement = placement;
        pool.replication = replication;
        pool.validate().map_err(|error| self.pool_error(&error))?;
        Ok(pool)
    }

    /// Turn a pool-crate refusal into a document error, naming the key.
    fn pool_error(&self, error: &PoolError) -> ConfigError {
        let path = match error {
            PoolError::Members(members) => self.members_error_path(members),
            PoolError::Capacity(capacity) => capacity_error_path(capacity),
            PoolError::Placement(placement) => self.placement_error_path(placement),
            PoolError::Replication(replication) => self.replication_error_path(replication),
            PoolError::Metadata(metadata) => match metadata {
                s3drive_pool::MetadataError::ControlMemberMissing { .. }
                | s3drive_pool::MetadataError::ControlMemberCannotCoordinate { .. } => {
                    "pool.metadata.member".to_owned()
                }
                _ => "pool.metadata".to_owned(),
            },
            PoolError::ReservedPrefix { .. } | PoolError::ReplicationRuleReserved { .. } => {
                "pool".to_owned()
            }
        };
        ConfigError::invalid(path, error.to_string())
    }

    fn members_error_path(&self, error: &s3drive_pool::MemberSetError) -> String {
        use s3drive_pool::MemberSetError;
        match error {
            MemberSetError::Member { id, .. } => format!("pool.members.{id}"),
            MemberSetError::Empty
            | MemberSetError::DuplicateMember { .. }
            | MemberSetError::DuplicateLocation { .. } => "pool.members".to_owned(),
        }
    }

    fn placement_error_path(&self, error: &s3drive_pool::PlacementError) -> String {
        use s3drive_pool::PlacementError;
        let rule_field = |index: usize, suffix: &str| match suffix {
            "" => format!("pool.rules.{index}"),
            field => format!("pool.rules.{index}.{field}"),
        };
        match error {
            PlacementError::AffinityWithoutBackend => self
                .rules
                .iter()
                .position(|rule| rule.strategy == Strategy::Affinity && rule.backend.is_none())
                .map_or_else(
                    || "pool.rules".to_owned(),
                    |index| rule_field(index, "backend"),
                ),
            PlacementError::AffinityTargetUnknown(id) => self
                .rules
                .iter()
                .position(|rule| rule.backend.as_deref() == Some(id.as_str()))
                .map_or_else(
                    || "pool.rules".to_owned(),
                    |index| rule_field(index, "backend"),
                ),
            PlacementError::BackendWithoutAffinity(path) => self
                .rules
                .iter()
                .position(|rule| &rule.path == path)
                .map_or_else(
                    || "pool.rules".to_owned(),
                    |index| rule_field(index, "backend"),
                ),
            PlacementError::ReservedPath(path) => self
                .rules
                .iter()
                .position(|rule| &rule.path == path)
                .map_or_else(
                    || "pool.rules".to_owned(),
                    |index| rule_field(index, "path"),
                ),
            PlacementError::AmbiguousRule(_)
            | PlacementError::InvalidPathPrefix(_)
            | PlacementError::CostDataMissing(_)
            | PlacementError::NoCandidate { .. } => "pool.rules".to_owned(),
        }
    }

    fn replication_error_path(&self, error: &s3drive_pool::ReplicationError) -> String {
        use s3drive_pool::ReplicationError;
        let rule_path = |path: &str| {
            self.replication
                .rules
                .iter()
                .position(|rule| rule.path == path)
                .map_or_else(
                    || "pool.replication.rules".to_owned(),
                    |index| format!("pool.replication.rules.{index}"),
                )
        };
        match error {
            ReplicationError::ZeroDefaultCopies
            | ReplicationError::FailWithoutCopies
            | ReplicationError::DefaultCopiesExceedDomains { .. } => "pool.replication".to_owned(),
            ReplicationError::ZeroRuleCopies { path }
            | ReplicationError::FailureDomainMissing { path }
            | ReplicationError::RuleCopiesExceedDomains { path, .. } => rule_path(path),
            ReplicationError::AmbiguousRule(_) | ReplicationError::InvalidPathPrefix { .. } => {
                "pool.replication.rules".to_owned()
            }
        }
    }
}

fn capacity_error_path(error: &s3drive_pool::CapacityError) -> String {
    use s3drive_pool::CapacityError;
    match error {
        CapacityError::ProviderWithLimit { .. }
        | CapacityError::VirtualWithoutLimit
        | CapacityError::ZeroVirtualLimit
        | CapacityError::Size(_) => "pool.capacity.limit".to_owned(),
        CapacityError::OvercommitOutsideVirtual { .. }
        | CapacityError::LimitAboveConfigured { .. } => "pool.capacity.allow_overcommit".to_owned(),
    }
}

fn check_rule_path(path: &str, field: String) -> Result<(), ConfigError> {
    // rule matching is literal prefix matching, so a glob would never match
    // anything and the rule would silently do nothing. The pool crate owns
    // normalization and duplicates; the glob is refused here because it is
    // always a document typo.
    if path.contains(['*', '?', '[', ']']) {
        return Err(ConfigError::invalid(
            field,
            format!(
                "rule path {path:?} looks like a glob; rules match a literal prefix, so it would never apply"
            ),
        ));
    }
    validate_rule_paths(std::iter::once(path))
        .map_err(|error| ConfigError::invalid(field, error.to_string()))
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

fn validate_drive_letter(letter: &str) -> Result<(), String> {
    let bytes = letter.as_bytes();
    if bytes.len() == 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        Ok(())
    } else {
        Err(format!("drive letter {letter:?} must look like \"S:\""))
    }
}
