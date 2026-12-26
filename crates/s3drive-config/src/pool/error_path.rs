//! Turning a pool-crate refusal into the document key that caused it.
//!
//! `s3drive-pool` refuses a description, not a document: it says "affinity needs
//! a member", not "line 41". The person reading the error has to find the line,
//! so every refusal is mapped back to a path -- by walking the rule or member
//! list the error is about. When an error cannot be tied to one entry (a
//! duplicate path, a rule list that is wrong as a whole) the table gets the
//! refusal, which is still the thing to look at.

use s3drive_pool::{
    CapacityError, MemberSetError, MetadataError, PathError, PlacementError, PoolError,
    ProtectionError, ReplicationError, RuleListError, Strategy,
};

use super::PoolConfig;
use super::chunks::ChunksSection;

/// The document path of the key a pool refusal is about.
pub(super) fn document_path(config: &PoolConfig, error: &PoolError) -> String {
    match error {
        PoolError::Members(members) => members_path(members),
        PoolError::Capacity(capacity) => capacity_path(capacity),
        PoolError::Placement(placement) => placement_path(config, placement),
        PoolError::Replication(replication) => replication_path(config, replication),
        PoolError::Metadata(metadata) => match metadata {
            MetadataError::ControlMemberMissing { .. }
            | MetadataError::ControlMemberCannotCoordinate { .. } => {
                "pool.metadata.member".to_owned()
            }
            MetadataError::ControlMemberNotAttached { .. }
            | MetadataError::JournalDisabled
            | MetadataError::SnapshotsDisabled
            | MetadataError::SnapshotsWithoutInterval => "pool.metadata".to_owned(),
        },
        // not reachable from the document (the reserved prefix is the pool
        // crate's, not a key), kept so the match stays exhaustive
        PoolError::ReservedPrefix { .. } | PoolError::ReplicationRuleReserved { .. } => {
            "pool".to_owned()
        }
        // a chunk key is derived from an id, never a document key; protection
        // refusals point at the chunk section key that caused them
        PoolError::ChunkKey(_) => "pool.chunks".to_owned(),
        PoolError::Protection(protection) => protection_path(&config.chunks, protection),
    }
}

/// Which `[pool.chunks]` key a protection-policy refusal is about.
pub(super) fn protection_path(chunks: &ChunksSection, error: &ProtectionError) -> String {
    match error {
        ProtectionError::Domains { protection, .. } => {
            if chunks.protection == *protection {
                "pool.chunks.protection".to_owned()
            } else {
                chunks
                    .rules
                    .iter()
                    .position(|rule| rule.protection == *protection)
                    .map_or_else(
                        || "pool.chunks.protection".to_owned(),
                        |index| format!("pool.chunks.rules.{index}.protection"),
                    )
            }
        }
        ProtectionError::RuleReserved { path, .. } => chunks
            .rules
            .iter()
            .position(|rule| rule.path == *path)
            .map_or_else(
                || "pool.chunks.rules".to_owned(),
                |index| format!("pool.chunks.rules.{index}.path"),
            ),
        ProtectionError::Path(error) => match error {
            RuleListError::Duplicate { path } => {
                let index = chunks
                    .rules
                    .iter()
                    .enumerate()
                    .filter(|(_, rule)| rule.path == *path)
                    .nth(1)
                    .map_or(0, |(index, _)| index);
                format!("pool.chunks.rules.{index}.path")
            }
            RuleListError::Path(path_error) => {
                let raw = match path_error {
                    PathError::TooLong { .. } => None,
                    PathError::ControlChar { path }
                    | PathError::Backslash { path }
                    | PathError::LeadingSlash { path }
                    | PathError::DotDot { path }
                    | PathError::EmptySegment { path }
                    | PathError::NotNormalized { path, .. } => Some(path.as_str()),
                };
                let index =
                    raw.and_then(|raw| chunks.rules.iter().position(|rule| rule.path == raw));
                index.map_or_else(
                    || "pool.chunks.rules.0.path".to_owned(),
                    |index| format!("pool.chunks.rules.{index}.path"),
                )
            }
        },
    }
}

pub(super) fn members_path(error: &MemberSetError) -> String {
    match error {
        MemberSetError::Member { id, .. } => format!("pool.members.{id}"),
        MemberSetError::Empty
        | MemberSetError::DuplicateMember { .. }
        | MemberSetError::DuplicateLocation { .. } => "pool.members".to_owned(),
    }
}

fn capacity_path(error: &CapacityError) -> String {
    match error {
        CapacityError::ProviderWithLimit { .. }
        | CapacityError::VirtualWithoutLimit
        | CapacityError::ZeroVirtualLimit
        | CapacityError::Size(_) => "pool.capacity.limit".to_owned(),
        CapacityError::OvercommitOutsideVirtual { .. }
        | CapacityError::LimitAboveConfigured { .. } => "pool.capacity.allow_overcommit".to_owned(),
    }
}

fn placement_path(config: &PoolConfig, error: &PlacementError) -> String {
    let rule = |index: usize, field: &str| format!("pool.rules.{index}.{field}");
    match error {
        PlacementError::AffinityWithoutBackend => config
            .rules
            .iter()
            .position(|rule| rule.strategy == Strategy::Affinity && rule.backend.is_none())
            .map_or_else(|| "pool.rules".to_owned(), |index| rule(index, "backend")),
        PlacementError::AffinityTargetUnknown(id) => config
            .rules
            .iter()
            .position(|rule| rule.backend.as_deref() == Some(id.as_str()))
            .map_or_else(|| "pool.rules".to_owned(), |index| rule(index, "backend")),
        PlacementError::BackendWithoutAffinity(path) => config
            .rules
            .iter()
            .position(|rule| &rule.path == path)
            .map_or_else(|| "pool.rules".to_owned(), |index| rule(index, "backend")),
        PlacementError::ReservedPath(path) => config
            .rules
            .iter()
            .position(|rule| &rule.path == path)
            .map_or_else(|| "pool.rules".to_owned(), |index| rule(index, "path")),
        PlacementError::AmbiguousRule(_)
        | PlacementError::InvalidPathPrefix(_)
        | PlacementError::CostDataMissing(_)
        | PlacementError::NoCandidate { .. } => "pool.rules".to_owned(),
        PlacementError::LatencyNeverMeasured => strategy_path(config, Strategy::LatencyAware),
        PlacementError::CostWithoutPrices => strategy_path(config, Strategy::CostAware),
        // piece requests name chunk ids, not document rules; nothing to point
        // at but the rules table itself
        PlacementError::InvalidChunkKey(_) => "pool.rules".to_owned(),
    }
}

/// The document key that asked for a strategy: the default, or the first rule using it.
fn strategy_path(config: &PoolConfig, strategy: Strategy) -> String {
    if config.placement.default == strategy {
        return "pool.placement.default".to_owned();
    }
    config
        .rules
        .iter()
        .position(|rule| rule.strategy == strategy)
        .map_or_else(
            || "pool.rules".to_owned(),
            |index| format!("pool.rules.{index}.strategy"),
        )
}

fn replication_path(config: &PoolConfig, error: &ReplicationError) -> String {
    let rule = |path: &str| {
        config
            .replication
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
        | ReplicationError::RuleCopiesExceedDomains { path, .. } => rule(path),
        ReplicationError::AmbiguousRule(_) | ReplicationError::InvalidPathPrefix { .. } => {
            "pool.replication.rules".to_owned()
        }
    }
}
