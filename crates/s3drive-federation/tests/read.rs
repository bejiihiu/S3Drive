//! What the federated store answers, against the fake provider fleet.
//!
//! The fleet is a dev-dependency rather than a local mock on purpose: a member that
//! lies (ignores conditions, goes offline, serves wrong bytes) is exactly what a read
//! path has to survive, and `s3drive-fault-tests` already knows how to be that member
//! deterministically.
//!
//! Every test builds the same three things: a catalog in memory, a pool over two or
//! three fleet members, and a store. `seed` writes bytes to a member and the catalog
//! row that points at them, which is what a completed put leaves behind.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;

use s3drive_capacity::{CapacityError, CapacityPolicy, PoolLimits, PoolMember};
use s3drive_catalog::federation::objects::{self, CommitOutcome, CommittedLocation, CommittedPut};
use s3drive_catalog::federation::{
    LocationRole, LocationState, ObjectOrigin, PoolCatalog, PoolMeta,
};
use s3drive_core::ObjectKey;
use s3drive_fault_tests::fleet::{FakeMember, Fleet, MemberProfile};
use s3drive_federation::{
    CapacitySource, CatalogHandle, FederatedStore, FederatedStoreBuilder, StoreError, router,
};
use s3drive_pool::{
    Endpoint, HostPolicy, MemberId, MemberSet, MemberSpec, MetadataPolicy, Placement,
    PlacementCandidate, PlacementDecision, PlacementError, PlacementRequest, Pool, PoolId,
    ProviderKind,
};

const CONTROL: &str = "aws";

/// A pool over fleet members, the catalog it routes through, and the fleet itself so a
/// test can make a member misbehave and read its call log back.
struct Harness {
    fleet: Fleet,
    store: FederatedStore,
}

impl Harness {
    async fn new(seed: u64, profiles: Vec<MemberProfile>) -> Self {
        let fleet = Fleet::builder(seed).extend(profiles).build();
        let specs: Vec<MemberSpec> = fleet.member_ids().iter().map(|id| spec(id)).collect();

        let catalog = catalog_handle();
        register_members(&catalog, specs.clone()).await;

        let mut builder = FederatedStoreBuilder::new(
            pool(specs),
            catalog,
            Arc::new(NoCapacity),
            Arc::new(FirstCandidate),
        );
        for (id, store) in fleet.stores() {
            builder = builder.member(spec(&id), store);
        }
        let store = builder.build().unwrap();
        Self { fleet, store }
    }

    /// The pool of [`two_members`]: `aws` (honours conditions) and `b2` (ignores them).
    async fn two(seed: u64) -> Self {
        Self::new(seed, two_members()).await
    }

    fn member(&self, id: &str) -> &FakeMember {
        self.fleet.member(id)
    }

    /// Bytes on a member plus the catalog row that points at them.
    ///
    /// `copies` are `(member, role)`; the first is the primary. Each location row
    /// records the member's own etag, which is what a translated condition sends back.
    async fn seed(
        &self,
        key: &str,
        bytes: &[u8],
        copies: &[(&str, LocationRole)],
    ) -> CommitOutcome {
        self.commit(key, bytes, copies, None).await
    }

    async fn commit(
        &self,
        key: &str,
        bytes: &[u8],
        copies: &[(&str, LocationRole)],
        checksum: Option<s3drive_catalog::federation::Checksum>,
    ) -> CommitOutcome {
        let mut put = CommittedPut::new(key, bytes.len() as u64, ObjectOrigin::Created, 2_000);
        put.checksum = checksum;
        put.copies_expected = copies.len() as u8;
        for (member, role) in copies {
            let etag = self.member(member).put_external(key, bytes);
            let mut location = CommittedLocation::new(*member, key, *role);
            location.member_etag = Some(etag);
            location.member_size = Some(bytes.len() as u64);
            location.state = LocationState::Present;
            put.locations.push(location);
        }
        self.store
            .catalog()
            .write(move |tx| objects::commit_put(tx, put).map_err(StoreError::from))
            .await
            .unwrap()
    }
}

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

/// Put the pool's member rows in the catalog.
///
/// `locations.member_id` is a foreign key into `members`, so a catalog without them
/// cannot hold a single copy. Nothing in the crates writes these rows yet — creating a
/// pool is the CLI's job — so a test that wants a routable catalog has to.
async fn register_members(catalog: &CatalogHandle, specs: Vec<MemberSpec>) {
    catalog
        .write(move |tx| {
            for spec in &specs {
                tx.execute(
                    "INSERT INTO members(id, provider, endpoint, region, bucket, prefix, mode, \
                     weight, capacity_limit, failure_domain, health, lifecycle, health_at_ms, \
                     added_at_ms) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
                    rusqlite::params![
                        spec.id.as_str(),
                        spec.provider.label(),
                        spec.endpoint.as_str(),
                        spec.region,
                        spec.bucket,
                        spec.prefix,
                        spec.mode.as_str(),
                        spec.weight,
                        spec.capacity_limit.map(|limit| limit as i64),
                        spec.failure_domain_key(),
                        s3drive_pool::MemberHealth::Healthy.as_str(),
                        s3drive_pool::MemberLifecycle::Attached.as_str(),
                        0_i64,
                        1_000_i64,
                    ],
                )?;
            }
            Ok::<(), StoreError>(())
        })
        .await
        .unwrap();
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

fn key(raw: &str) -> ObjectKey {
    ObjectKey::new(raw).unwrap()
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

/// A reserved key goes to the pinned control member whatever the catalog says, and the
/// question costs no member call.
///
/// This is the rule that keeps two mounts from picking two members for one lock object:
/// if the lock could follow placement, two writers in one managed namespace would both
/// believe they hold it.
#[tokio::test]
async fn a_control_key_resolves_to_the_pinned_member() {
    let harness = Harness::two(2).await;
    // the catalog is told the control key lives on b2 — a lie routing must not believe
    harness
        .seed(
            ".s3drive/locks/exclusive.json",
            b"held",
            &[("b2", LocationRole::Primary)],
        )
        .await;
    let asked_before = harness.fleet.total_requests();

    let route = router::route(&harness.store, &key(".s3drive/locks/exclusive.json"))
        .await
        .unwrap();
    let router::Route::Control(control) = route else {
        panic!("a reserved key is a control key, got {route:?}");
    };
    assert_eq!(control.member.as_str(), CONTROL);
    assert_eq!(control.physical_key, ".s3drive/locks/exclusive.json");
    assert_eq!(
        harness.fleet.total_requests(),
        asked_before,
        "routing is a catalog question; no member may be asked"
    );
}

/// A key the catalog does not know is absent, and asking a member would be both slow and
/// a lie: a member answers about its own namespace, which the pool does not own.
#[tokio::test]
async fn an_unknown_key_is_absent_without_asking_a_member() {
    let harness = Harness::two(3).await;
    harness
        .seed(
            "photos/2024.jpg",
            b"real bytes",
            &[("aws", LocationRole::Primary)],
        )
        .await;
    let asked_before = harness.fleet.total_requests();

    assert_eq!(
        router::route(&harness.store, &key("photos/2025.jpg"))
            .await
            .unwrap(),
        router::Route::Unknown
    );
    assert_eq!(harness.fleet.total_requests(), asked_before);
}

/// A live row routes to its copies, in the catalog's order, with the physical key and
/// the recorded member etag intact.
#[tokio::test]
async fn a_known_key_routes_to_its_copies() {
    let harness = Harness::two(4).await;
    harness
        .seed(
            "photos/2024.jpg",
            b"real bytes",
            &[
                ("aws", LocationRole::Primary),
                ("b2", LocationRole::Replica),
            ],
        )
        .await;

    let router::Route::Object(object) = router::route(&harness.store, &key("photos/2024.jpg"))
        .await
        .unwrap()
    else {
        panic!("a seeded key is an object");
    };
    assert_eq!(object.object.size, 10);
    assert_eq!(object.copies.len(), 2);
    assert_eq!(object.copies[0].member_id, "aws", "primary first");
    assert_eq!(object.copies[0].role, LocationRole::Primary);
    assert_eq!(object.copies[1].member_id, "b2");
    assert_eq!(object.copies[1].physical_key, "photos/2024.jpg");
    assert_eq!(
        object.copies[1].member_etag,
        harness.member("b2").object_etag("photos/2024.jpg"),
        "the catalog holds the provider's own etag for the condition"
    );
}
