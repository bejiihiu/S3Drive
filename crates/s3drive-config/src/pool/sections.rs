//! The `[pool.<section>]` tables: capacity, placement, replication, metadata.
//!
//! Each one mirrors a type in `s3drive-pool` closely enough that the conversion
//! is a field-by-field move, plus the document-only parts: byte sizes as written
//! (`"500GB"`), and the keys the design lists but that are refused rather than
//! silently dropped.

use s3drive_pool::{
    DEFAULT_SNAPSHOT_EVERY_OPS, DomainScope, MemberId, MetadataPolicy, OnReplicaFailure, PathRule,
    SpreadAxis, Strategy,
};
use serde::{Deserialize, Serialize};

use crate::byte_size::ByteSize;
use crate::error::ConfigError;

fn default_true() -> bool {
    true
}

fn default_copies() -> u8 {
    1
}

fn default_snapshot_every() -> u32 {
    DEFAULT_SNAPSHOT_EVERY_OPS
}

/// `[pool.capacity]`: where the total comes from, and how much of every member is
/// kept back.
///
/// `limit` is a byte size as written (`"500GB"`) and is refused outside
/// `mode = "virtual"` -- in quota mode the total is the sum of the members'
/// `capacity_limit`, and a knob nothing reads is the one thing this layer must
/// never ship. `reserve` is a floor on every member's free figure: a member that
/// keeps more of its own keeps the larger of the two, so the pool-wide number can
/// only ever add to it.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapacitySection {
    /// `quota` (default), `provider` or `virtual`.
    #[serde(default)]
    pub mode: s3drive_pool::CapacityMode,
    /// the pool-wide total; `virtual` only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<ByteSize>,
    /// allow a virtual limit above what the members declare; `virtual` only.
    #[serde(default)]
    pub allow_overcommit: bool,
    /// bytes kept out of every member's free figure, so a pool never fills one to
    /// the last byte and then fails a multipart complete. Absent means no floor
    /// beyond each member's own `reserve_floor`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reserve: Option<ByteSize>,
}

impl CapacitySection {
    /// The pool-wide reserve floor in bytes; `0` when the document states none.
    pub fn reserve_bytes(&self) -> u64 {
        self.reserve.map_or(0, ByteSize::as_bytes)
    }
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

impl PlacementRuleSection {
    pub(super) fn to_rule(&self, index: usize) -> Result<PathRule, ConfigError> {
        let member = self
            .backend
            .as_deref()
            .map(MemberId::new)
            .transpose()
            .map_err(|error| {
                ConfigError::invalid(format!("pool.rules.{index}.backend"), error.to_string())
            })?;
        Ok(PathRule {
            path: self.path.clone(),
            strategy: self.strategy,
            member,
        })
    }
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
        let policy = s3drive_pool::ReplicationPolicy::default();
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
    pub(super) fn to_policy(&self) -> Result<MetadataPolicy, ConfigError> {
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
