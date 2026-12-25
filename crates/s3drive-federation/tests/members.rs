//! A store registers its pool before it routes anything.
//!
//! `locations.member_id` is a foreign key into `members`, and for a while nothing in the
//! crates wrote those rows: a fresh pool catalog accepted reads and refused its first
//! copy, while every test passed because the fixture inserted them by hand. Opening the
//! store is the one place a pool document reaches the catalog, so that is where the rows
//! come from now. These tests are the end-to-end proof, with a fresh catalog and not one
//! hand-written row.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;

use s3drive_capacity::{CapacityError, CapacityPolicy, PoolLimits, PoolMember};
use s3drive_catalog::federation::objects::{self, CommittedLocation, CommittedPut};
use s3drive_catalog::federation::{LocationRole, ObjectOrigin, PoolCatalog, PoolMeta};
use s3drive_fault_tests::fleet::{Fleet, MemberProfile};
use s3drive_federation::{
    CapacitySource, CatalogHandle, FederatedStore, FederatedStoreBuilder, StoreError,
};
use s3drive_pool::{
    Endpoint, HostPolicy, MemberId, MemberSet, MemberSpec, MetadataPolicy, Placement,
    PlacementCandidate, PlacementDecision, PlacementError, PlacementRequest, Pool, PoolId,
    ProviderKind,
};

const CONTROL: &str = "aws";
const NOW: u64 = 2_000;

fn spec(id: &str) -> MemberSpec {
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
    if id == CONTROL {
        // the pool crate refuses a metadata policy whose control member cannot coordinate
        spec.conditional_writes = s3drive_pool::ConditionalWriteSupport::Confirmed;
    }
    spec
}

fn pool(specs: Vec<MemberSpec>) -> Pool {
    Pool::new(
        PoolId::new("test-pool").unwrap(),
        MemberSet::new(specs).unwrap(),
        MetadataPolicy::new(MemberId::new(CONTROL).unwrap()),
    )
    .unwrap()
}

/// A catalog nobody has ever registered a member in.
fn fresh_catalog() -> CatalogHandle {
    CatalogHandle::new(PoolCatalog::open_in_memory(PoolMeta::new("test-pool"), 1_000).unwrap())
}

fn fleet() -> Fleet {
    Fleet::builder(3)
        .extend([
            MemberProfile::new("aws").conditional_writes(true),
            MemberProfile::new("b2"),
        ])
        .build()
}

fn open(catalog: CatalogHandle, fleet: &Fleet) -> FederatedStore {
    let specs: Vec<MemberSpec> = fleet.member_ids().iter().map(|id| spec(id)).collect();
    let mut builder = FederatedStoreBuilder::new(
        pool(specs),
        catalog,
        Arc::new(NoCapacity),
        Arc::new(FirstCandidate),
    );
    for (id, handle) in fleet.stores() {
        builder = builder.member(spec(&id), handle);
    }
    builder.build(NOW).unwrap()
}

/// One object, one copy on `member`, through the catalog's public commit path.
async fn commit(store: &FederatedStore, member: &str, key: &str) {
    let mut put = CommittedPut::new(key, 8, ObjectOrigin::Created, NOW + 1_000);
    put.copies_expected = 1;
    put.locations.push(CommittedLocation::new(
        member,
        format!("data/{member}/{key}"),
        LocationRole::Primary,
    ));
    store
        .catalog()
        .write(move |tx| objects::commit_put(tx, put).map_err(StoreError::from))
        .await
        .unwrap();
}

#[tokio::test]
async fn opening_a_store_registers_the_members_the_pool_declares() {
    let catalog = fresh_catalog();
    assert!(
        catalog
            .read(|inner| inner.members())
            .await
            .unwrap()
            .is_empty(),
        "a catalog nobody touched holds no members"
    );

    let store = open(catalog, &fleet());

    let rows = store.catalog().read(|inner| inner.members()).await.unwrap();
    let ids: Vec<&str> = rows.iter().map(|row| row.id.as_str()).collect();
    assert_eq!(ids, ["aws", "b2"], "the pool's members, in id order");
    for row in &rows {
        assert_eq!(
            row.health, "healthy",
            "a member nobody probed starts healthy"
        );
        assert_eq!(row.lifecycle, "attached");
        assert_eq!(row.added_at_ms, NOW, "the instant the store was opened");
    }
}

#[tokio::test]
async fn a_fresh_catalog_accepts_a_copy_once_the_store_is_open() {
    let store = open(fresh_catalog(), &fleet());
    commit(&store, "aws", "photos/fresh.jpg").await;

    let object = store
        .catalog()
        .read(|catalog| catalog.read(|conn| objects::object_get(conn, "photos/fresh.jpg")))
        .await
        .unwrap()
        .expect("the commit wrote the object row");
    assert_eq!(object.size, 8);
    assert_eq!(object.version, 1);
}

#[tokio::test]
async fn a_copy_for_a_member_nobody_registered_is_refused() {
    // the other half of the proof: with no store opened, the foreign key on
    // `locations.member_id` bites, which is exactly why registration had to exist
    let catalog = fresh_catalog();
    let mut put = CommittedPut::new("photos/orphan.jpg", 8, ObjectOrigin::Created, NOW);
    put.copies_expected = 1;
    put.locations.push(CommittedLocation::new(
        "aws",
        "data/aws/photos/orphan.jpg",
        LocationRole::Primary,
    ));
    let outcome = catalog
        .write(move |tx| objects::commit_put(tx, put).map_err(StoreError::from))
        .await;

    let error = outcome.unwrap_err().to_string();
    assert!(
        error.contains("FOREIGN KEY") || error.contains("not in the catalog"),
        "{error}"
    );
    assert!(
        catalog
            .read(|catalog| catalog.read(|conn| objects::object_get(conn, "photos/orphan.jpg")))
            .await
            .unwrap()
            .is_none(),
        "nothing was written"
    );
}

/// Placement is not what this file is about; the store refuses to be built without one.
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

/// Admission is the write path's question; nothing here commits through it.
struct NoCapacity;

impl CapacitySource for NoCapacity {
    fn limits(&self) -> PoolLimits {
        PoolLimits::new(CapacityPolicy::quota())
    }

    fn members(&self, _now_ms: u64) -> Result<Vec<PoolMember>, CapacityError> {
        Ok(Vec::new())
    }
}
