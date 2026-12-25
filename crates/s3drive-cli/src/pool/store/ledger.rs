//! The numbers a federated store asks for, taken from the pool's own ledger.
//!
//! There is no production `CapacitySource` anywhere else in the tree: the store's
//! write path asks for the numbers and the CLI is where the ledger lives, so this is
//! that answer. `used` is the larger of our ledger and the provider's figure, which
//! is what the capacity crate's own arithmetic does with the row.
//!
//! ## Why the rows are read once
//!
//! [`CapacitySource`] has no answer for "the ledger could not be read", and inventing
//! one here would be a source that lies about a number instead of failing the
//! command. So the rows are read while the store is assembled -- where a failure is
//! still a sentence with an exit code -- and the trait answers from that snapshot.
//! The verbs that care about live numbers (`rebalance`, `repair`, the drain) read
//! their own [`super::Store::facts`] anyway.

use std::sync::Arc;

use s3drive_capacity::{CapacityError, PoolLimits, PoolMember as CapacityMember};
use s3drive_catalog::federation::PoolCatalog;
use s3drive_pool::{MemberHealth, MemberLifecycle};

use super::super::catalog;
use crate::error::CliError;

/// One member's capacity numbers, as the federated store sees them.
pub(super) struct LedgerCapacity {
    limits: PoolLimits,
    members: Vec<CapacityMember>,
}

impl s3drive_federation::CapacitySource for LedgerCapacity {
    fn limits(&self) -> PoolLimits {
        self.limits.clone()
    }

    fn members(&self, _now_ms: u64) -> Result<Vec<CapacityMember>, CapacityError> {
        Ok(self.members.clone())
    }
}

/// One member's capacity rows, read straight from the ledger.
///
/// Read once, while the store is assembled: that is the only moment a failure is
/// still a sentence with an exit code instead of a number nobody can explain.
///
/// # Errors
///
/// a ledger or member table that will not be read, or a member id this build cannot
/// use (a hand-edited catalog).
pub(super) fn ledgers(
    catalog: &PoolCatalog,
    limits: &PoolLimits,
) -> Result<Arc<LedgerCapacity>, CliError> {
    let rows = catalog.member_capacities().map_err(|error| {
        CliError::message(format!(
            "the pool catalog's ledger could not be read: {error}"
        ))
    })?;
    let members = catalog.members().map_err(|error| {
        CliError::message(format!("the pool's members could not be read: {error}"))
    })?;
    let mut out = Vec::with_capacity(rows.len());
    for row in &rows {
        let Some(mut capacity) = row.as_capacity() else {
            return Err(CliError::message(format!(
                "the pool catalog holds member id {:?}, which this build cannot use",
                row.member_id
            )));
        };
        let member = members.iter().find(|member| member.id == row.member_id);
        capacity.limit = member.and_then(|member| member.capacity_limit);
        let health = member.map_or(MemberHealth::Offline, |member| {
            catalog::health_of(member).unwrap_or(MemberHealth::Offline)
        });
        let lifecycle = member.map_or(MemberLifecycle::Attached, |member| {
            catalog::lifecycle_of(member).unwrap_or(MemberLifecycle::Attached)
        });
        out.push(CapacityMember::new(capacity, health, lifecycle));
    }
    Ok(Arc::new(LedgerCapacity {
        limits: limits.clone(),
        members: out,
    }))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use s3drive_catalog::federation::PoolMeta;
    use s3drive_config::Config;
    use s3drive_pool::MemberHealth;

    use super::super::super::{capacity, fixtures};
    use super::*;

    /// The snapshot carries the ledger's rows and the document's limits: a member
    /// the catalog knows is in it, with its health and `capacity_limit`, which is
    /// what admission reads.
    #[test]
    fn the_snapshot_carries_the_ledger_and_the_documents_limits() {
        let dir = s3drive_testkit::TestDir::new("cli-pool-store-ledger");
        let config: Config = toml::from_str(&fixtures::pool_document()).unwrap();
        let pool = config.pool.clone().unwrap();
        let mut catalog =
            PoolCatalog::open(&dir.join("catalog.db"), PoolMeta::new("prod"), 1_000).unwrap();
        catalog
            .sync_members(&pool.to_pool().unwrap().members, 1_000)
            .unwrap();

        let snapshot = ledgers(&catalog, &capacity::limits(&pool)).unwrap();
        let members = s3drive_federation::CapacitySource::members(snapshot.as_ref(), 0).unwrap();
        assert_eq!(members.len(), 2, "both document members are in the ledger");
        assert_eq!(members[0].capacity.limit, Some(100 << 30));
        assert_eq!(members[0].health, MemberHealth::Healthy);
        assert_eq!(members[0].lifecycle, MemberLifecycle::Attached);
    }
}
