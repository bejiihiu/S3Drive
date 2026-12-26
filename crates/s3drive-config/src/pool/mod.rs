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
//! Layout: this file is the table itself and its two conversions (to a [`Pool`],
//! to a [`VolumeShape`]); `sections` holds the sub-tables, `member` the
//! members and their money, `error_path` the map from a pool-crate refusal
//! back to the key that caused it.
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

mod chunks;
pub use chunks::{ChunkDedup, ChunkProtection, ChunksRuleSection, ChunksSection};

mod error_path;
mod member;
mod sections;

pub use member::{CostSection, MAX_PRICE_MICROS, Micros, PoolMember, UsageSection, UsageSource};
pub use sections::{
    CapacitySection, MetadataSection, PlacementRuleSection, PlacementSection,
    ReplicationRuleSection, ReplicationSection,
};

use s3drive_pool::{
    CapacityMode, CapacityPolicy, MemberSet, PlacementPolicy, Pool, PoolId, ReplicationPolicy,
    ReplicationRule, validate_rule_paths,
};
use serde::{Deserialize, Serialize};

use crate::byte_size::ByteSize;
use crate::error::ConfigError;
use crate::mount::{ConsistencyMode, NamespaceMode};
use crate::shape::VolumeShape;

fn default_true() -> bool {
    true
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

/// The `[pool]` table: one federated volume.
///
/// Unknown keys are refused at every level (`deny_unknown_fields`): this table
/// is hand-written and will grow, so a key this build does not read is a typo or
/// a leftover -- and pretending to honour it is the one thing a config must not
/// do. The keys the design documents but no merged type consumes yet
/// (`[pool.rebalancer]`, `[pool.retry]`, `[pool.multipart]`, `[pool.deadlines]`,
/// `[pool.capacity] refresh`, `[pool.metadata] prefix`) are therefore refused by
/// name until the wiring that reads them exists. The rebalancer's knobs are
/// deliberately flags on `pool rebalance` and `pool member drain` (documented
/// there); they have no document section and are not going to get one.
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
    /// the chunk storage policy; permanent, defaults apply when absent.
    #[serde(default)]
    pub chunks: ChunksSection,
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
            // this rule is
            // `s3drive_capacity::CapacityError::ModeNeedsProviderTotal` (no
            // member's `provider_total` is known), so a member that reaches mount
            // with no total still refuses there.
            if let Some(member) = self
                .members
                .iter()
                .find(|member| member.provider != s3drive_pool::ProviderKind::Minio)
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
        let pool = self.to_pool()?;
        self.chunks.validate(&pool.members)?;
        Ok(())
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
        let members = MemberSet::new(specs).map_err(|error| {
            ConfigError::invalid(error_path::members_path(&error), error.to_string())
        })?;
        let metadata = self.metadata.to_policy()?;
        let placement = PlacementPolicy {
            default_strategy: self.placement.default,
            spread: self.placement.spread,
            rules: self
                .rules
                .iter()
                .enumerate()
                .map(|(index, rule)| rule.to_rule(index))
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
        let protection = self.chunks.protection_policy();
        let mut pool =
            Pool::new(id, members, metadata).map_err(|error| document_error(self, &error))?;
        pool.capacity = capacity;
        pool.placement = placement;
        pool.replication = replication;
        pool.protection = protection;
        pool.validate()
            .map_err(|error| document_error(self, &error))?;
        Ok(pool)
    }
}

/// A pool-crate refusal as a document error naming the key it is about.
fn document_error(config: &PoolConfig, error: &s3drive_pool::PoolError) -> ConfigError {
    ConfigError::invalid(error_path::document_path(config, error), error.to_string())
}

pub(super) fn check_rule_path(path: &str, field: String) -> Result<(), ConfigError> {
    // rule matching is literal prefix matching, so a glob would never match
    // anything and the rule would silently do nothing. The pool crate owns
    // normalization and duplicates; the glob is refused here because it is
    // always a document typo.
    if path.contains(['*', '?', '[', ']']) {
        return Err(ConfigError::invalid(
            field,
            format!(
                "rule path {path:?} looks like a glob; rules match a literal prefix, so it would \
                 never apply"
            ),
        ));
    }
    validate_rule_paths(std::iter::once(path))
        .map_err(|error| ConfigError::invalid(field, error.to_string()))
}

fn validate_drive_letter(letter: &str) -> Result<(), String> {
    let bytes = letter.as_bytes();
    if bytes.len() == 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        Ok(())
    } else {
        Err(format!("drive letter {letter:?} must look like \"S:\""))
    }
}
