//! What the federated store answers, against the fake provider fleet.
//!
//! The fleet is a dev-dependency rather than a local mock on purpose: a member that
//! lies (ignores conditions, goes offline, serves wrong bytes) is exactly what a read
//! path has to survive, and `s3drive-fault-tests` already knows how to be that member
//! deterministically.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;

use s3drive_capacity::{CapacityError, CapacityPolicy, PoolLimits, PoolMember};
use s3drive_catalog::federation::{PoolCatalog, PoolMeta};
use s3drive_fault_tests::fleet::{Fleet, MemberProfile};
use s3drive_federation::{CapacitySource, CatalogHandle, FederatedStoreBuilder, StoreError};
use s3drive_pool::{
    Endpoint, HostPolicy, MemberId, MemberSet, MemberSpec, MetadataPolicy, Placement,
    PlacementCandidate, PlacementDecision, PlacementError, PlacementRequest, Pool, PoolId,
    ProviderKind,
};

const CONTROL: &str = "aws";

fn two_members() -> Vec<MemberProfile> {
    vec![
        MemberProfile::new("aws")
            .domain("aws-production")
            .conditional_writes(true)
            .multipart(true),
        MemberProfile::new("b2")
            .domain("backblaze-account")
            .conditional_writes(false)
            .multipart(true),
    ]
}

/// The control member honours conditions (the pool crate refuses a policy that says
/// otherwise) and declares a limit, so quota mode has a budget.
fn spec(id: &str) -> MemberSpec {
    // one endpoint and bucket per member: the pool crate refuses two members that
    // describe the same place, which is exactly right
    let endpoint = Endpoint::parse_strict(&format!("https://{id}.example.com")).unwrap();
    let mut spec = MemberSpec::builder(
        MemberId::new(id).unwrap(),
        ProviderKind::S3,
        endpoint,
        HostPolicy::strict(),
        "us-east-1",
        format!("s3drive-{id}"),
    )
    .build()
    .unwrap();
    spec.capacity_limit = Some(10 * 1024 * 1024 * 1024);
    if id == CONTROL {
        spec.conditional_writes = s3drive_pool::ConditionalWriteSupport::Confirmed;
    }
    spec
}

fn pool(specs: Vec<MemberSpec>) -> Pool {
    let metadata = MetadataPolicy::new(MemberId::new(CONTROL).unwrap());
    Pool::new(
        PoolId::new("test-pool").unwrap(),
        MemberSet::new(specs).unwrap(),
        metadata,
    )
    .unwrap()
}

fn catalog_handle() -> CatalogHandle {
    CatalogHandle::new(PoolCatalog::open_in_memory(PoolMeta::new("test-pool"), 1_000).unwrap())
}

/// Placement is not what these tests are about; the write path is the one that asks.
struct FirstCandidate;

impl Placement for FirstCandidate {
    fn choose(
        &self,
        _request: &PlacementRequest<'_>,
        candidates: &[PlacementCandidate],
    ) -> Result<PlacementDecision, PlacementError> {
        candidates
            .first()
            .map(|candidate| PlacementDecision::in_place(candidate.id.clone()))
            .ok_or(PlacementError::NoCandidate {
                reason: s3drive_pool::FilterMask::EMPTY,
                considered: 0,
            })
    }
}

/// Admission is the write path's question too; a read never asks it.
struct NoCapacity;

impl CapacitySource for NoCapacity {
    fn limits(&self) -> PoolLimits {
        PoolLimits::new(CapacityPolicy::quota())
    }

    fn members(&self, _now_ms: u64) -> Result<Vec<PoolMember>, CapacityError> {
        Ok(Vec::new())
    }
}

/// The store refuses a pool it cannot honour before a single key is routed.
///
/// Both halves matter: a described member with no adapter routes some keys nowhere, and
/// an adapter for a member nobody described is a bucket that would take writes this
/// pool does not account for.
#[test]
fn a_store_refuses_a_pool_it_cannot_honour() {
    let fleet = Fleet::builder(1).extend(two_members()).build();
    let specs: Vec<MemberSpec> = fleet.member_ids().iter().map(|id| spec(id)).collect();

    let missing = FederatedStoreBuilder::new(
        pool(specs.clone()),
        catalog_handle(),
        Arc::new(NoCapacity),
        Arc::new(FirstCandidate),
    )
    .member(spec("aws"), fleet.handle("aws"))
    .build();
    let Err(missing) = missing else {
        panic!("a pool with a member that has no adapter must not build");
    };
    assert!(
        matches!(missing, StoreError::MissingStore { ref member } if member == "b2"),
        "{missing}"
    );

    let unknown = FederatedStoreBuilder::new(
        pool(specs.clone()),
        catalog_handle(),
        Arc::new(NoCapacity),
        Arc::new(FirstCandidate),
    )
    .member(spec("aws"), fleet.handle("aws"))
    .member(spec("b2"), fleet.handle("b2"))
    .member(spec("minio"), fleet.handle("aws"))
    .build();
    let Err(unknown) = unknown else {
        panic!("a store for an undescribed member must not build");
    };
    assert!(
        matches!(unknown, StoreError::UnknownMember { ref member } if member == "minio"),
        "{unknown}"
    );
}
