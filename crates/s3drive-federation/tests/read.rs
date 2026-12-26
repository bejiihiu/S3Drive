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

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use s3drive_capacity::{CapacityError, CapacityPolicy, PoolLimits, PoolMember};
use s3drive_catalog::federation::objects::{self, CommitOutcome, CommittedLocation, CommittedPut};
use s3drive_catalog::federation::{
    Checksum as StoredChecksum, LocationRole, LocationState, ObjectOrigin, PoolCatalog, PoolMeta,
};
use s3drive_core::{ByteRange, Checksum, ChecksumAlgorithm, Etag, ObjectKey, ReadCondition};
use s3drive_fault_tests::fleet::{FakeMember, Fault, Fleet, MemberProfile};
use s3drive_federation::{
    CapacitySource, CatalogHandle, FederatedStore, FederatedStoreBuilder, StoreError, read, router,
};
use s3drive_pool::{
    Endpoint, HostPolicy, MemberHealth, MemberId, MemberSet, MemberSpec, MetadataPolicy, Placement,
    PlacementCandidate, PlacementDecision, PlacementError, PlacementRequest, Pool, PoolId,
    ProviderKind,
};
use s3drive_storage::{GetRangeRequest, HeadRequest, StorageError};
use s3drive_testkit::TestDir;
use tokio_util::sync::CancellationToken;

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

        // a fresh catalog and no member rows written by hand: opening the store is what
        // registers the pool, and the foreign key on `locations` is what proves it
        let catalog = catalog_handle();

        let mut builder = FederatedStoreBuilder::new(
            pool(specs),
            catalog,
            Arc::new(NoCapacity),
            Arc::new(FirstCandidate),
        );
        for (id, store) in fleet.stores() {
            builder = builder.member(spec(&id), store);
        }
        let store = builder.build(2_000).unwrap();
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

    /// As [`Harness::seed`], with the content checksum recorded — what a put does when
    /// the writer could hash the bytes, and what makes a whole-object read verifiable.
    async fn seed_with_checksum(
        &self,
        key: &str,
        bytes: &[u8],
        copies: &[(&str, LocationRole)],
    ) -> CommitOutcome {
        self.commit(key, bytes, copies, Some(sha256_entry(bytes)))
            .await
    }

    async fn commit(
        &self,
        key: &str,
        bytes: &[u8],
        copies: &[(&str, LocationRole)],
        checksum: Option<StoredChecksum>,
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
            .multipart(true)
            .checksums(vec![ChecksumAlgorithm::Sha256]),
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

fn key(raw: &str) -> ObjectKey {
    ObjectKey::new(raw).unwrap()
}

/// A whole-object read of the key most tests use.
fn open_ended() -> GetRangeRequest {
    GetRangeRequest::new(key("photos/2024.jpg"), ByteRange::open_ended(0))
}

fn cancel() -> CancellationToken {
    CancellationToken::new()
}

/// The catalog's spelling of one content checksum: the algorithm's wire form, which is
/// base64 for a sha256 digest.
fn sha256_entry(bytes: &[u8]) -> StoredChecksum {
    StoredChecksum {
        algorithm: "sha256".to_owned(),
        value: wire_sha256(bytes),
    }
}

/// The provider type for the same digest, as an outcome would carry it.
fn sha256_core(bytes: &[u8]) -> Checksum {
    Checksum::from_digest(ChecksumAlgorithm::Sha256, &sha256_raw(bytes)).unwrap()
}

fn sha256_raw(bytes: &[u8]) -> [u8; 32] {
    use sha2::Digest as _;
    sha2::Sha256::digest(bytes).into()
}

fn wire_sha256(bytes: &[u8]) -> String {
    sha256_core(bytes).value().to_owned()
}

/// The same digest in hex: a display form, and the shape a row written by a build that
/// spelled it differently carries.
fn hex_sha256(bytes: &[u8]) -> String {
    sha256_raw(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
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
    .build(2_000);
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
    .build(2_000);
    let Err(unknown) = unknown else {
        panic!("a store for an undescribed member must not build");
    };
    assert!(
        matches!(unknown, StoreError::UnknownMember { ref member } if member == "minio"),
        "{unknown}"
    );
}

// ---------------------------------------------------------------------------
// routing
// ---------------------------------------------------------------------------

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

// ---------------------------------------------------------------------------
// the read path
// ---------------------------------------------------------------------------

/// The revision a read hands back belongs to the pool, so it survives a member writing
/// new bytes underneath: the layer above compares revisions, and a provider etag would
/// make every move look like somebody else editing the file.
#[tokio::test]
async fn a_read_returns_the_pool_revision_not_the_member_etag() {
    let harness = Harness::two(5).await;
    harness
        .seed(
            "photos/2024.jpg",
            b"real bytes",
            &[("aws", LocationRole::Primary)],
        )
        .await;

    let first = read::get_range(&harness.store, open_ended(), cancel())
        .await
        .unwrap();
    assert_eq!(first.data, &b"real bytes"[..]);
    assert_eq!(
        first.revision.etag.as_ref().map(|etag| etag.as_str()),
        Some("\"p1\""),
        "the pool's own revision, quotes included"
    );
    assert_eq!(
        first.total_size,
        Some(10),
        "the catalog's size, not the member's"
    );
    let member_etag = harness.member("aws").object_etag("photos/2024.jpg");
    assert_ne!(
        first.revision.etag.as_ref().map(|etag| etag.as_str()),
        member_etag.as_deref(),
        "a provider etag never leaves the catalog"
    );

    // somebody writes the member directly: new etag, same catalog revision
    harness
        .member("aws")
        .put_external("photos/2024.jpg", b"real bytes");
    let second = read::get_range(&harness.store, open_ended(), cancel())
        .await
        .unwrap();
    assert_eq!(
        second.revision, first.revision,
        "the same object at the same catalog version reads under the same revision"
    );
}

/// A copy that answers `404` is skipped and the next one serves the bytes.
#[tokio::test]
async fn a_missing_primary_is_served_from_a_replica() {
    let harness = Harness::two(6).await;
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
    // the primary's copy vanishes on the read that looks for it: the member drops the
    // object and answers 404, which is what a lifecycle rule looks like from here
    harness.member("aws").expect_at_call(1, Fault::Vanish);

    let outcome = read::get_range(&harness.store, open_ended(), cancel())
        .await
        .unwrap();
    assert_eq!(outcome.data, &b"real bytes"[..]);
    assert_eq!(
        outcome.revision.etag.as_ref().map(|etag| etag.as_str()),
        Some("\"p1\"")
    );
    assert!(
        harness.member("aws").pending_faults().is_empty(),
        "the vanish fault has to have fired, or this test proves nothing"
    );
    assert_eq!(
        harness.member("b2").calls().len(),
        1,
        "the replica answered the read the primary could not"
    );
}

/// A condition carrying an etag this pool never issued is refused, and no member is
/// asked: forwarding it would send a condition a member might honour, and accepting it
/// would pin the caller to a copy that is about to move.
#[tokio::test]
async fn a_foreign_etag_in_a_condition_is_refused_not_forwarded() {
    let harness = Harness::two(7).await;
    harness
        .seed(
            "photos/2024.jpg",
            b"real bytes",
            &[("aws", LocationRole::Primary)],
        )
        .await;
    let asked_before = harness.fleet.total_requests();

    let mut request = open_ended();
    request.condition = ReadCondition::new(Some(Etag::new("\"e-42\"").unwrap()), None);
    match read::get_range(&harness.store, request, cancel()).await {
        Err(StorageError::InvalidRequest(reason)) => {
            assert!(reason.contains("not a pool revision"), "{reason}");
        }
        other => panic!("a provider etag must be refused, got {other:?}"),
    }
    assert_eq!(
        harness.fleet.total_requests(),
        asked_before,
        "the refusal happens before any member is asked"
    );

    // and a revision the object is not at is answered from the catalog too
    let mut stale = open_ended();
    stale.condition = ReadCondition::new(Some(Etag::new("\"p2\"").unwrap()), None);
    assert!(matches!(
        read::get_range(&harness.store, stale, cancel()).await,
        Err(StorageError::PreconditionFailed)
    ));
    assert_eq!(harness.fleet.total_requests(), asked_before);
}

/// A condition naming the current revision is checked against the catalog and then sent
/// to the member as *its* etag — the recorded one, which is what makes a copy that
/// changed underneath fail instead of being read as current.
#[tokio::test]
async fn a_matching_revision_is_forwarded_as_the_member_etag() {
    let harness = Harness::two(8).await;
    harness
        .seed(
            "photos/2024.jpg",
            b"real bytes",
            &[("aws", LocationRole::Primary)],
        )
        .await;
    // the member's copy changes without the catalog: the recorded etag is now stale
    harness
        .member("aws")
        .put_external("photos/2024.jpg", b"changed!");

    let mut request = open_ended();
    request.condition = ReadCondition::new(Some(Etag::new("\"p1\"").unwrap()), None);
    match read::get_range(&harness.store, request, cancel()).await {
        Err(StorageError::Unavailable { reason, .. }) => assert!(
            reason.contains("precondition"),
            "the member answered the forwarded etag: {reason}"
        ),
        other => panic!("a drifted copy must not serve a conditional read, got {other:?}"),
    }
    assert_eq!(harness.member("aws").calls().len(), 1);
}

/// A catalog digest in another spelling is refused before a byte is served, and the
/// refusal names both shapes. The alternative — accepting it because the bytes happen to
/// agree — is what let a real pool compare hex with base64 and call it a change.
#[tokio::test]
async fn a_catalog_digest_in_another_spelling_refuses_the_read() {
    let harness = Harness::two(11).await;
    let hex = hex_sha256(b"real bytes");
    harness
        .commit(
            "photos/2024.jpg",
            b"real bytes",
            &[("aws", LocationRole::Primary)],
            Some(StoredChecksum {
                algorithm: "sha256".to_owned(),
                value: hex.clone(),
            }),
        )
        .await;

    match read::get_range(&harness.store, open_ended(), cancel()).await {
        Err(StorageError::InvalidRequest(reason)) => {
            assert!(reason.contains(&hex), "the stored value is named: {reason}");
            assert!(
                reason.contains("base64 of a 32-byte SHA256 digest"),
                "and the shape it had to have: {reason}"
            );
        }
        other => panic!("a digest nobody can compare must fail closed, got {other:?}"),
    }
    assert_eq!(
        harness.member("aws").calls().len(),
        0,
        "the refusal happens before the member is asked"
    );
}

/// Wrong bytes are never handed up: with the catalog's checksum known, a copy that
/// serves them is skipped and the replica answers.
#[tokio::test]
async fn wrong_bytes_from_a_member_are_never_returned() {
    let harness = Harness::two(9).await;
    harness
        .seed_with_checksum(
            "photos/2024.jpg",
            b"real bytes",
            &[
                ("aws", LocationRole::Primary),
                ("b2", LocationRole::Replica),
            ],
        )
        .await;
    harness.member("aws").set_corrupt_reads(true);

    let outcome = read::get_range(&harness.store, open_ended(), cancel())
        .await
        .unwrap();
    assert_eq!(
        outcome.data,
        &b"real bytes"[..],
        "the corrupt copy must not be what the caller gets"
    );
    assert_eq!(
        outcome.checksum,
        Some(sha256_core(b"real bytes")),
        "the answer says what it verified against"
    );

    // and when there is nobody else to ask, a corrupt answer is a refusal, not bytes
    let lonely = Harness::new(
        10,
        vec![
            MemberProfile::new("aws")
                .domain("aws-production")
                .conditional_writes(true)
                .checksums(vec![ChecksumAlgorithm::Sha256]),
        ],
    )
    .await;
    lonely
        .seed_with_checksum(
            "photos/2024.jpg",
            b"real bytes",
            &[("aws", LocationRole::Primary)],
        )
        .await;
    lonely.member("aws").set_corrupt_reads(true);
    match read::get_range(&lonely.store, open_ended(), cancel()).await {
        Err(StorageError::Unavailable { reason, .. }) => {
            assert!(reason.contains("not the catalog's"), "{reason}");
        }
        other => panic!("a corrupt-only object must fail closed, got {other:?}"),
    }
}

/// The rule the crash injection proved was missing: a `404` from a member nobody can
/// prove is reachable is an outage, not a deletion. Only a reachable member's `404`
/// means the object is gone.
#[tokio::test]
async fn an_unreachable_members_not_found_is_not_absence() {
    let harness = Harness::two(11).await;
    harness
        .seed(
            "photos/2024.jpg",
            b"real bytes",
            &[("aws", LocationRole::Primary)],
        )
        .await;
    harness.member("aws").expect_at_call(1, Fault::Vanish);
    // the pool believes the member is not answering; it then answers 404 anyway
    harness
        .store
        .member(&MemberId::new("aws").unwrap())
        .unwrap()
        .set_health(MemberHealth::Offline);

    match read::get_range(&harness.store, open_ended(), cancel()).await {
        Err(StorageError::Unavailable { member, reason }) => {
            assert_eq!(member, "aws");
            assert!(reason.contains("not found"), "{reason}");
        }
        other => panic!("an unreachable member's 404 is not absence, got {other:?}"),
    }

    // the same 404 from a member the pool believes is healthy *is* absence
    let healthy = Harness::two(12).await;
    healthy
        .seed(
            "photos/2024.jpg",
            b"real bytes",
            &[("aws", LocationRole::Primary)],
        )
        .await;
    healthy.member("aws").expect_at_call(1, Fault::Vanish);
    match read::get_range(&healthy.store, open_ended(), cancel()).await {
        Err(StorageError::NotFound { key }) => assert_eq!(key.as_str(), "photos/2024.jpg"),
        other => panic!("a reachable member's 404 means the object is gone, got {other:?}"),
    }
}

/// `head` answers from the catalog under the pool revision, and still refuses when nobody
/// can reach a copy: a size nobody can read is not a useful answer.
#[tokio::test]
async fn head_answers_from_the_catalog_under_the_pool_revision() {
    let harness = Harness::two(13).await;
    harness
        .seed_with_checksum(
            "photos/2024.jpg",
            b"real bytes",
            &[
                ("aws", LocationRole::Primary),
                ("b2", LocationRole::Replica),
            ],
        )
        .await;

    let metadata = read::head(
        &harness.store,
        HeadRequest::new(key("photos/2024.jpg")),
        cancel(),
    )
    .await
    .unwrap();
    assert_eq!(metadata.key.as_str(), "photos/2024.jpg");
    assert_eq!(metadata.size, 10);
    assert_eq!(
        metadata.revision.etag.as_ref().map(|etag| etag.as_str()),
        Some("\"p1\"")
    );
    assert_eq!(metadata.checksum, Some(sha256_core(b"real bytes")));
    assert_eq!(
        metadata.last_modified,
        Some(SystemTime::UNIX_EPOCH + Duration::from_millis(2_000)),
        "the volume's own time, from the catalog"
    );

    // nobody can be reached: the catalog still knows the size, and that is not enough
    harness.member("aws").set_offline(true);
    harness.member("b2").set_offline(true);
    assert!(matches!(
        read::head(
            &harness.store,
            HeadRequest::new(key("photos/2024.jpg")),
            cancel()
        )
        .await,
        Err(StorageError::Unavailable { .. })
    ));
}

/// A control key is pinned, so its provider revision is the stable one and passes through
/// — that is what lets the exclusive lock release with the etag it created with.
#[tokio::test]
async fn a_control_key_keeps_the_provider_revision() {
    let harness = Harness::two(14).await;
    let lock_key = ".s3drive/locks/exclusive.json";
    let etag = harness
        .member("aws")
        .put_external(lock_key, b"{\"mount\":\"a\"}");

    let first = read::get_range(
        &harness.store,
        GetRangeRequest::new(key(lock_key), ByteRange::open_ended(0)),
        cancel(),
    )
    .await
    .unwrap();
    assert_eq!(
        first.revision.etag.as_ref().map(|etag| etag.as_str()),
        Some(etag.as_str()),
        "a pinned key's revision is the member's own"
    );
    assert_eq!(
        harness.member("b2").calls().len(),
        0,
        "control keys are pinned"
    );

    // and the condition goes through untouched: the pool would refuse an etag like this
    // on a movable object, and must not here
    let mut conditional = GetRangeRequest::new(key(lock_key), ByteRange::open_ended(0));
    conditional.condition = ReadCondition::new(Some(Etag::new(etag).unwrap()), None);
    let second = read::get_range(&harness.store, conditional, cancel())
        .await
        .unwrap();
    assert_eq!(second.data, &b"{\"mount\":\"a\"}"[..]);
}

// ---------------------------------------------------------------------------
// the read path feeds the same health mechanism the write path does
// ---------------------------------------------------------------------------

/// Count every `members.health` row update inside the catalog.
async fn install_health_counter(harness: &Harness) {
    harness
        .store
        .catalog()
        .write(|tx| {
            tx.execute_batch(
                "CREATE TABLE health_writes(n INTEGER);
                 INSERT INTO health_writes(n) VALUES (0);
                 CREATE TRIGGER count_health AFTER UPDATE OF health ON members
                 BEGIN UPDATE health_writes SET n = n + 1; END;",
            )?;
            Ok::<(), StoreError>(())
        })
        .await
        .unwrap();
}

async fn health_writes(harness: &Harness) -> i64 {
    harness
        .store
        .catalog()
        .read(|catalog| {
            catalog.read(|conn| {
                let n: i64 = conn.query_row("SELECT n FROM health_writes", [], |row| row.get(0))?;
                Ok(n)
            })
        })
        .await
        .unwrap()
}

async fn health_of(harness: &Harness, member: &str) -> String {
    let member = member.to_owned();
    harness
        .store
        .catalog()
        .read(move |catalog| {
            catalog.read(|conn| {
                let raw: String = conn.query_row(
                    "SELECT health FROM members WHERE id = ?1",
                    rusqlite::params![member],
                    |row| row.get(0),
                )?;
                Ok(raw)
            })
        })
        .await
        .unwrap()
}

/// A member that stays up under reads is healthy and costs no catalog write; one that
/// starts failing crosses the tracker's thresholds and is written degraded, then
/// offline — two row updates for two hundred failing reads, never one per read.
#[tokio::test]
async fn reads_feed_the_tracker_and_write_the_row_only_on_a_transition() {
    let harness = Harness::two(20).await;
    harness
        .seed(
            "photos/2024.jpg",
            b"real bytes",
            &[("aws", LocationRole::Primary)],
        )
        .await;
    let aws = MemberId::new("aws").unwrap();
    install_health_counter(&harness).await;

    for _ in 0..200 {
        read::get_range(&harness.store, open_ended(), cancel())
            .await
            .unwrap();
    }
    assert_eq!(health_of(&harness, "aws").await, "healthy");
    assert_eq!(
        health_writes(&harness).await,
        0,
        "a read is memory-only while the member stays healthy"
    );

    harness.member("aws").set_offline(true);
    for _ in 0..10 {
        assert!(matches!(
            read::get_range(&harness.store, open_ended(), cancel()).await,
            Err(StorageError::Unavailable { .. })
        ));
    }
    assert_eq!(
        health_of(&harness, "aws").await,
        "degraded",
        "the first threshold a run of faults crosses"
    );

    for _ in 0..200 {
        assert!(matches!(
            read::get_range(&harness.store, open_ended(), cancel()).await,
            Err(StorageError::Unavailable { .. })
        ));
    }
    assert_eq!(health_of(&harness, "aws").await, "offline");
    assert_eq!(
        health_writes(&harness).await,
        2,
        "degraded and offline are the only two transitions over 210 failing reads"
    );
    assert_eq!(
        harness.store.member(&aws).unwrap().health(),
        MemberHealth::Offline,
        "the in-memory mirror agrees with the row"
    );
}

/// `NotFound` is an answer from a member that is up: a reachable member's 404 never
/// moves health, and no health row is written however many of them the reader sees.
#[tokio::test]
async fn not_found_from_a_reachable_member_never_moves_its_health() {
    let harness = Harness::two(21).await;
    harness
        .seed(
            "photos/2024.jpg",
            b"real bytes",
            &[("aws", LocationRole::Primary)],
        )
        .await;
    let aws = MemberId::new("aws").unwrap();
    install_health_counter(&harness).await;
    harness.member("aws").expect_at_call(1, Fault::Vanish);

    assert!(matches!(
        read::get_range(&harness.store, open_ended(), cancel()).await,
        Err(StorageError::NotFound { .. })
    ));
    for _ in 0..50 {
        let _ = read::get_range(&harness.store, open_ended(), cancel()).await;
    }
    assert_eq!(health_of(&harness, "aws").await, "healthy");
    assert_eq!(
        harness.store.member(&aws).unwrap().health(),
        MemberHealth::Healthy
    );
    assert_eq!(
        health_writes(&harness).await,
        0,
        "an answered 404 is not a fault"
    );
}

/// A member that answers `412` (the recorded copy changed underneath) is also an
/// answer: the conditional read fails, and the row stays where it was.
#[tokio::test]
async fn a_precondition_answer_never_moves_health() {
    let harness = Harness::two(22).await;
    harness
        .seed(
            "photos/2024.jpg",
            b"real bytes",
            &[("aws", LocationRole::Primary)],
        )
        .await;
    install_health_counter(&harness).await;
    harness
        .member("aws")
        .put_external("photos/2024.jpg", b"changed!");
    let mut request = open_ended();
    request.condition = ReadCondition::new(Some(Etag::new("\"p1\"").unwrap()), None);
    assert!(matches!(
        read::get_range(&harness.store, request, cancel()).await,
        Err(StorageError::Unavailable { .. })
    ));
    assert_eq!(health_of(&harness, "aws").await, "healthy");
    assert_eq!(health_writes(&harness).await, 0);
}

/// `--readonly` takes no writer lock, so a reader's health transition write lands on a
/// catalog another process may be writing. The write is best effort: the read still
/// answers its bytes while the catalog is locked, the row keeps its old value, and the
/// clean close flushes the pending transition.
#[tokio::test]
async fn a_locked_catalog_never_fails_a_read_and_close_flushes_the_health_row() {
    let dir = TestDir::new("fed-read-health-locked");
    let path = dir.join("catalog.db");
    let shared = Arc::new(Mutex::new(
        PoolCatalog::open(&path, PoolMeta::new("test-pool"), 1_000).unwrap(),
    ));
    let catalog = CatalogHandle::from_shared(Arc::clone(&shared));
    // the failure path under test is "short busy timeout, give up", not five seconds
    catalog
        .read(|catalog| {
            catalog.read(|conn| {
                conn.busy_timeout(Duration::from_millis(25))?;
                Ok(())
            })
        })
        .await
        .unwrap();

    let fleet = Fleet::builder(23).extend(two_members()).build();
    let specs: Vec<MemberSpec> = fleet.member_ids().iter().map(|id| spec(id)).collect();
    let mut builder = FederatedStoreBuilder::new(
        pool(specs),
        catalog,
        Arc::new(NoCapacity),
        Arc::new(FirstCandidate),
    );
    for (id, store) in fleet.stores() {
        builder = builder.member(spec(&id), store);
    }
    let store = builder.build(2_000).unwrap();

    // one object on aws, and the member is marked offline in the row and in memory
    let bytes = b"real bytes";
    let etag = fleet.member("aws").put_external("photos/2024.jpg", bytes);
    let mut put = CommittedPut::new(
        "photos/2024.jpg",
        bytes.len() as u64,
        ObjectOrigin::Created,
        2_000,
    );
    put.copies_expected = 1;
    let mut location = CommittedLocation::new("aws", "photos/2024.jpg", LocationRole::Primary);
    location.member_etag = Some(etag);
    location.member_size = Some(bytes.len() as u64);
    location.state = LocationState::Present;
    put.locations.push(location);
    store
        .catalog()
        .write(move |tx| objects::commit_put(tx, put).map_err(StoreError::from))
        .await
        .unwrap();
    let aws = MemberId::new("aws").unwrap();
    store
        .member(&aws)
        .unwrap()
        .set_health(MemberHealth::Offline);
    store
        .catalog()
        .with_pool(|catalog| catalog.set_health("aws", MemberHealth::Offline, 2_100))
        .await
        .unwrap()
        .unwrap();

    // another process holds the pool's write lock
    let rival = rusqlite::Connection::open(&path).unwrap();
    rival.execute_batch("BEGIN IMMEDIATE;").unwrap();

    // the read answers, and the successful answers try to move the row back to healthy;
    // one success is not the tracker's recovery, so it takes three in a row
    for _ in 0..3 {
        let outcome = read::get_range(&store, open_ended(), cancel())
            .await
            .unwrap();
        assert_eq!(outcome.data, &bytes[..]);
        let row = store
            .catalog()
            .read(|catalog| catalog.member("aws"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            row.health, "offline",
            "the locked catalog kept its old answer; no transition was written"
        );
    }

    rival.execute_batch("ROLLBACK;").unwrap();
    drop(rival);
    store.close().await.unwrap();
    let row = store
        .catalog()
        .read(|catalog| catalog.member("aws"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row.health, "healthy",
        "the clean close flushed the transition the reads could not write"
    );
}
