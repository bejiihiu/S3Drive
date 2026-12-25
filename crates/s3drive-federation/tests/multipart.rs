//! Multipart uploads through the pool, against the fake provider fleet.
//!
//! The questions these tests answer, in the order the design asks them
//! (`design.md` §3.6): does one upload stay on one member, does a part cost the
//! member's ledger before it costs the wire, does a failed part keep the upload,
//! does a complete become visible only at the catalog commit, does an abort give
//! the bytes back exactly once, and does a resume after a crash continue the
//! upload the member still holds.
//!
//! Every test builds a catalog in memory, a pool over fleet members, and a store.
//! The window a crash would leave behind is reproduced by driving the member
//! directly — that is what a killed process leaves: bytes at the member, no
//! catalog commit.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use rusqlite::OptionalExtension as _;
use s3drive_capacity::{CapacityError, CapacityPolicy, PoolLimits, PoolMember};
use s3drive_catalog::federation::objects::{self, CommittedLocation, CommittedPut};
use s3drive_catalog::federation::{
    LocationRole, MultipartRow, ObjectOrigin, PoolCatalog, PoolMeta, multipart as upload_map,
};
use s3drive_core::{
    ChecksumAlgorithm, CompletedPart, Etag, ObjectKey, PartNumber, UploadId, WriteCondition,
};
use s3drive_fault_tests::fleet::{FakeMember, Fleet, Limits, MemberProfile};
use s3drive_federation::{
    CapacitySource, CatalogHandle, FederatedStore, FederatedStoreBuilder, StoreError, multipart,
    router,
};
use s3drive_pool::{
    Endpoint, FilterMask, HostPolicy, MemberHealth, MemberId, MemberLifecycle, MemberSet,
    MemberSpec, MetadataPolicy, Placement, PlacementCandidate, PlacementDecision, PlacementError,
    PlacementRequest, Pool, PoolId, ProviderKind,
};
use s3drive_storage::{
    AbortMultipartRequest, CompleteMultipartOutcome, CompleteMultipartRequest,
    CreateMultipartOutcome, CreateMultipartRequest, ListPartsRequest, ListUploadsRequest,
    ObjectStore, StorageError, UploadPartOutcome, UploadPartRequest,
};
use tokio_util::sync::CancellationToken;

const CONTROL: &str = "aws";

// ---------------------------------------------------------------------------
// the harness: a pool, a catalog, and the fleet that lies on demand
// ---------------------------------------------------------------------------

struct Harness {
    fleet: Fleet,
    store: FederatedStore,
}

/// What `create_multipart` handed back, taken apart for a test's own use.
struct Created {
    id: UploadId,
    member: MemberId,
    raw: String,
    key: String,
}

impl Harness {
    async fn new(seed: u64, profiles: Vec<MemberProfile>, placement: Arc<dyn Placement>) -> Self {
        Self::with_specs(seed, profiles, placement, None).await
    }

    /// One factory for every fixture: the specs are derived from the profiles, so
    /// a member that does not advertise multipart is also one the pool will not
    /// place a multipart object on.
    async fn with_specs(
        seed: u64,
        profiles: Vec<MemberProfile>,
        placement: Arc<dyn Placement>,
        max_parts: Option<u32>,
    ) -> Self {
        let fleet = Fleet::builder(seed).extend(profiles.clone()).build();
        let specs: Vec<MemberSpec> = fleet
            .member_ids()
            .iter()
            .map(|id| {
                let mut spec = spec_with(id, profile_of(&profiles, id));
                if let Some(cap) = max_parts {
                    spec.max_parts = cap;
                }
                spec
            })
            .collect();

        // the catalog is shared with the capacity source on purpose: placement and the
        // per-part room check have to read the same ledger the map writes
        let catalog = Arc::new(Mutex::new(
            PoolCatalog::open_in_memory(PoolMeta::new("test-pool"), 1_000).unwrap(),
        ));
        let handle = CatalogHandle::from_shared(Arc::clone(&catalog));
        register_members(&handle, specs.clone()).await;
        let limits: BTreeMap<String, u64> = specs
            .iter()
            .map(|spec| {
                (
                    spec.id.as_str().to_owned(),
                    spec.capacity_limit.unwrap_or(0),
                )
            })
            .collect();
        let capacity = Arc::new(Ledger {
            catalog: Arc::clone(&catalog),
            limits,
        });

        let mut builder =
            FederatedStoreBuilder::new(pool(specs.clone()), handle, capacity, placement);
        for (id, store) in fleet.stores() {
            let mut spec = spec_with(&id, profile_of(&profiles, &id));
            if let Some(cap) = max_parts {
                spec.max_parts = cap;
            }
            builder = builder.member(spec, store);
        }
        // the catalog opens at 1_000 and every member row is stamped `added_at_ms = 1_000`,
        // so the store opens at that same instant; the seeded objects are later
        let store = builder.build(1_000).unwrap();
        Self { fleet, store }
    }

    /// `aws` (honours conditions, the control member) and `b2` (a second bucket).
    async fn two(seed: u64) -> Self {
        Self::new(seed, two_members(), Arc::new(FirstCandidate)).await
    }

    fn member(&self, id: &str) -> &FakeMember {
        self.fleet.member(id)
    }

    async fn create(&self, key: &str) -> Created {
        let outcome = multipart::create_multipart(
            &self.store,
            CreateMultipartRequest::new(obj_key(key)),
            cancel(),
        )
        .await
        .expect("create_multipart");
        taken_apart(outcome, key)
    }

    async fn part(&self, upload: &Created, number: u32, data: &[u8]) -> UploadPartOutcome {
        self.try_part(upload, number, data)
            .await
            .expect("upload_part")
    }

    async fn try_part(
        &self,
        upload: &Created,
        number: u32,
        data: &[u8],
    ) -> Result<UploadPartOutcome, StorageError> {
        multipart::upload_part(
            &self.store,
            UploadPartRequest::new(
                obj_key(self.key_of(upload).as_str()),
                upload.id.clone(),
                part(number),
                Bytes::copy_from_slice(data),
            ),
            cancel(),
        )
        .await
    }

    /// The object key of an upload, read back from the catalog's own row.
    fn key_of(&self, upload: &Created) -> ObjectKey {
        obj_key(upload.key.as_str())
    }

    async fn complete(
        &self,
        upload: &Created,
        parts: &[(u32, Etag)],
        condition: WriteCondition,
    ) -> Result<CompleteMultipartOutcome, StorageError> {
        multipart::complete_multipart(
            &self.store,
            CompleteMultipartRequest {
                key: obj_key(upload.key.as_str()),
                upload_id: upload.id.clone(),
                parts: completed(parts),
                condition,
                checksum: None,
            },
            cancel(),
        )
        .await
    }

    async fn row(&self, upload: &Created) -> Option<MultipartRow> {
        let key = upload.id.as_str().to_owned();
        self.store
            .catalog()
            .read(move |catalog| catalog.read(|conn| upload_map::multipart_get(conn, &key)))
            .await
            .unwrap()
    }

    /// What the upload claims on its member right now, straight from the row.
    async fn pending_bytes(&self, upload: &Created) -> u64 {
        self.row(upload)
            .await
            .map(|row| row.bytes_reserved)
            .unwrap_or(0)
    }

    /// `indexed_used` and the plain reservation total for one member, as the
    /// ledger stores them.
    async fn ledger(&self, member: &str) -> (u64, u64) {
        let member = member.to_owned();
        self.store
            .catalog()
            .read(move |catalog| {
                catalog.read(|conn| {
                    let indexed: Option<i64> = conn
                        .query_row(
                            "SELECT indexed_used FROM capacity WHERE member_id = ?1",
                            rusqlite::params![member],
                            |row| row.get(0),
                        )
                        .optional()?;
                    let reserved: i64 = conn.query_row(
                        "SELECT COALESCE(SUM(bytes), 0) FROM reservations WHERE member_id = ?1",
                        rusqlite::params![member],
                        |row| row.get(0),
                    )?;
                    Ok((indexed.unwrap_or(0) as u64, reserved as u64))
                })
            })
            .await
            .unwrap()
    }

    async fn object(&self, key: &str) -> Option<s3drive_catalog::federation::ObjectRow> {
        let key = key.to_owned();
        self.store
            .catalog()
            .read(move |catalog| catalog.read(|conn| objects::object_get(conn, &key)))
            .await
            .unwrap()
    }
}

fn profile_of<'a>(profiles: &'a [MemberProfile], id: &str) -> &'a MemberProfile {
    profiles
        .iter()
        .find(|profile| profile.id() == id)
        .expect("a fleet member has a profile")
}

/// A pool spec for one fleet member: the profile's own limits, so a member that
/// refuses the fourth part is also one the pool knows has three.
fn spec_with(id: &str, profile: &MemberProfile) -> MemberSpec {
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
    spec.capacity_limit = Some(profile.configured_capacity());
    spec.supports_multipart = profile.multipart_supported();
    spec.max_parts = profile.limit_list().max_parts;
    // the pool only places a conditional write on a member that confirmed it
    if profile.honours_conditional_writes() {
        spec.conditional_writes = s3drive_pool::ConditionalWriteSupport::Confirmed;
    }
    spec
}

fn two_members() -> Vec<MemberProfile> {
    vec![
        MemberProfile::new("aws")
            .domain("aws-production")
            .capacity_bytes(4 * 1024 * 1024 * 1024)
            .conditional_writes(true)
            .multipart(true)
            .checksums(vec![ChecksumAlgorithm::Sha256]),
        MemberProfile::new("b2")
            .domain("backblaze-account")
            .capacity_bytes(4 * 1024 * 1024 * 1024)
            .conditional_writes(true)
            .multipart(true),
    ]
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

/// The `members` rows the schema requires: nothing but the CLI writes them yet,
/// and a catalog without them cannot hold a location or an upload.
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
                        MemberHealth::Healthy.as_str(),
                        MemberLifecycle::Attached.as_str(),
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

/// The pool's own numbers: the catalog's ledger, read the way the production source does.
///
/// `MemberCapacityRow::as_capacity` leaves the total empty on purpose — it comes from the
/// pool's mode, not from the ledger — so this fills it from the pool document.
struct Ledger {
    catalog: Arc<Mutex<PoolCatalog>>,
    limits: BTreeMap<String, u64>,
}

impl CapacitySource for Ledger {
    fn limits(&self) -> PoolLimits {
        PoolLimits::new(CapacityPolicy::quota())
    }

    fn members(&self, _now_ms: u64) -> Result<Vec<PoolMember>, CapacityError> {
        let rows = {
            let catalog = self
                .catalog
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            catalog.member_capacities().expect("the ledger answers")
        };
        Ok(rows
            .iter()
            .filter_map(|row| {
                let mut capacity = row.as_capacity()?;
                capacity.limit = self.limits.get(&row.member_id).copied();
                Some(PoolMember::new(
                    capacity,
                    MemberHealth::Healthy,
                    MemberLifecycle::Attached,
                ))
            })
            .collect())
    }
}

/// Placement is the write path's question; these tests ask the chooser to stay
/// out of the way and pick the first candidate in id order.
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
                reason: FilterMask::EMPTY,
                considered: 0,
            })
    }
}

/// Placement that sends `b/...` to `b2`, so one pool can hold two members'
/// uploads at once.
struct ByPrefix;

impl Placement for ByPrefix {
    fn choose(
        &self,
        request: &PlacementRequest<'_>,
        candidates: &[PlacementCandidate],
    ) -> Result<PlacementDecision, PlacementError> {
        let want = if request.key.as_str().starts_with("b/") {
            "b2"
        } else {
            "aws"
        };
        candidates
            .iter()
            .find(|candidate| candidate.id.as_str() == want)
            .map(|candidate| PlacementDecision::in_place(candidate.id.clone()))
            .ok_or(PlacementError::NoCandidate {
                reason: FilterMask::EMPTY,
                considered: candidates.len() as u16,
            })
    }
}

fn obj_key(raw: &str) -> ObjectKey {
    ObjectKey::new(raw).unwrap()
}

fn part(number: u32) -> PartNumber {
    PartNumber::new(number).unwrap()
}

fn completed(parts: &[(u32, Etag)]) -> Vec<CompletedPart> {
    parts
        .iter()
        .map(|(number, etag)| CompletedPart::new(part(*number), etag.clone()))
        .collect()
}

fn cancel() -> CancellationToken {
    CancellationToken::new()
}

fn taken_apart(outcome: CreateMultipartOutcome, key: &str) -> Created {
    let id = outcome.upload_id;
    let (member, raw) = upload_map::decode_upload_id(id.as_str()).expect("the pool's own codec");
    Created {
        id,
        member: MemberId::new(member).unwrap(),
        raw,
        key: key.to_owned(),
    }
}

// ---------------------------------------------------------------------------
// the lifecycle
// ---------------------------------------------------------------------------

/// One upload, one member, all the way to a committed object — and the ledger
/// exact at both ends of the trip.
#[tokio::test]
async fn a_whole_upload_lands_on_one_member_and_its_claim_ends_at_zero() {
    let harness = Harness::two(1).await;
    let key = "photos/2024.jpg";

    let upload = harness.create(key).await;
    assert_eq!(upload.member.as_str(), CONTROL, "the first candidate wins");
    assert!(
        upload.id.as_str().starts_with("fed1:aws:"),
        "the member travels in the id: {}",
        upload.id.as_str()
    );
    assert_eq!(
        harness.pending_bytes(&upload).await,
        1,
        "a started upload claims something, so the member is not overfilled silently"
    );

    let mut etags = Vec::new();
    for (number, chunk) in [(1u32, b"aaaa".as_slice()), (2, b"bbbb"), (3, b"cc")] {
        let outcome = harness.part(&upload, number, chunk).await;
        etags.push((number, outcome.etag));
    }
    assert_eq!(
        harness.pending_bytes(&upload).await,
        1 + 4 + 4 + 2,
        "each accepted part claims its bytes"
    );

    let parts = multipart::list_parts(
        &harness.store,
        ListPartsRequest::new(obj_key(key), upload.id.clone()),
        cancel(),
    )
    .await
    .expect("list_parts");
    assert_eq!(parts.parts.len(), 3);
    assert_eq!(parts.parts[0].size, 4);

    let done = harness
        .complete(&upload, &etags, WriteCondition::CreateNew)
        .await
        .expect("complete");
    assert_eq!(done.size, Some(10));
    assert_eq!(done.revision.etag, Some(Etag::new("\"p1\"").unwrap()));

    // the object is visible through the catalog, on the member the id named, with
    // the bytes the parts carried
    let route = router::route(&harness.store, &obj_key(key)).await.unwrap();
    let router::Route::Object(object) = route else {
        panic!("a committed upload is a pool object, got {route:?}");
    };
    assert_eq!(object.object.size, 10);
    assert_eq!(object.copies.len(), 1);
    assert_eq!(object.copies[0].member_id, CONTROL);
    assert_eq!(
        harness.member(CONTROL).object(key).as_deref(),
        Some(b"aaaabbbbcc".as_slice())
    );

    assert!(harness.row(&upload).await.is_none(), "the map let it go");
    assert_eq!(harness.pending_bytes(&upload).await, 0);
    assert_eq!(
        harness.ledger(CONTROL).await,
        (10, 0),
        "the commit turns the claim into indexed bytes exactly once"
    );
    assert_eq!(harness.member(CONTROL).upload_count(), 0);
}

/// A part whose id was rewritten to name another member is refused, and that
/// member is never called: a doctored id must not become a write somewhere else.
#[tokio::test]
async fn a_part_for_a_doctored_member_is_refused_without_asking_it() {
    let harness = Harness::two(2).await;
    let upload = harness.create("photos/2024.jpg").await;
    harness.part(&upload, 1, b"aaaa").await;

    let doctored = UploadId::new(format!("fed1:b2:{}", upload.raw)).unwrap();
    let before = harness.member("b2").requests();

    let error = multipart::upload_part(
        &harness.store,
        UploadPartRequest::new(
            obj_key("photos/2024.jpg"),
            doctored.clone(),
            part(2),
            Bytes::from_static(b"bbbb"),
        ),
        cancel(),
    )
    .await
    .expect_err("a part for an upload this pool does not hold is refused");
    assert!(
        matches!(error, StorageError::InvalidRequest(ref why) if why.contains("aws") && why.contains("b2")),
        "{error}"
    );
    assert_eq!(
        harness.member("b2").requests(),
        before,
        "the other member is never asked"
    );

    let etags = [(1, harness.part(&upload, 1, b"aaaa").await.etag)];
    let refused = multipart::complete_multipart(
        &harness.store,
        CompleteMultipartRequest {
            key: obj_key("photos/2024.jpg"),
            upload_id: doctored,
            parts: completed(&etags),
            condition: WriteCondition::CreateNew,
            checksum: None,
        },
        cancel(),
    )
    .await
    .expect_err("complete with a doctored id is refused too");
    assert!(
        matches!(
            refused,
            StorageError::InvalidRequest(_) | StorageError::NoSuchUpload(_)
        ),
        "{refused}"
    );
    assert_eq!(harness.member("b2").requests(), before);
}

/// A part past the ceiling the member declared is refused before anything is
/// sent: the pool knows the limit, so the wire never learns about part 4.
#[tokio::test]
async fn a_part_past_the_members_ceiling_is_refused_before_the_network() {
    let limits = Limits {
        max_parts: 3,
        ..Limits::default()
    };
    let profile = MemberProfile::new("aws")
        .domain("aws-production")
        .capacity_bytes(4 * 1024 * 1024 * 1024)
        .conditional_writes(true)
        .multipart(true)
        .limits(limits);
    let harness = Harness::with_specs(
        3,
        vec![profile],
        Arc::new(FirstCandidate),
        Some(limits.max_parts),
    )
    .await;

    let upload = harness.create("big.bin").await;
    for number in 1..=3 {
        harness.part(&upload, number, b"aa").await;
    }
    let before = harness.member(CONTROL).requests();

    let error = harness
        .try_part(&upload, 4, b"aa")
        .await
        .expect_err("part 4 is past the member's three");
    assert!(
        matches!(error, StorageError::InvalidRequest(ref why) if why.contains("part 4")),
        "{error}"
    );
    assert_eq!(
        harness.member(CONTROL).requests(),
        before,
        "the refusal costs no round trip"
    );
    assert_eq!(
        harness.pending_bytes(&upload).await,
        1 + 2 + 2 + 2,
        "the refused part claimed nothing"
    );
}

/// A part that failed keeps the upload and claims nothing: the repo's rule is
/// that a part failure is a retry, and that rule must not cost the ledger bytes
/// for parts nobody stored.
#[tokio::test]
async fn a_failed_part_keeps_the_upload_and_claims_nothing() {
    let harness = Harness::two(4).await;
    let upload = harness.create("photos/2024.jpg").await;
    harness.part(&upload, 1, b"aaaa").await;
    let claimed = harness.pending_bytes(&upload).await;

    harness.member(CONTROL).set_offline(true);
    let error = harness
        .try_part(&upload, 2, b"bbbb")
        .await
        .expect_err("an unreachable member fails the part");
    assert!(matches!(error, StorageError::Unavailable { .. }), "{error}");
    assert_eq!(
        harness.pending_bytes(&upload).await,
        claimed,
        "the failed part added nothing to the claim"
    );
    assert!(
        harness.row(&upload).await.is_some(),
        "the upload is still there to resume"
    );

    harness.member(CONTROL).set_offline(false);
    let second = harness.part(&upload, 2, b"bbbb").await;
    assert_eq!(
        harness.pending_bytes(&upload).await,
        claimed + 4,
        "the retry is what claims the bytes"
    );

    let etags = [
        (1, harness.part(&upload, 1, b"aaaa").await.etag),
        (2, second.etag),
    ];
    harness
        .complete(&upload, &etags, WriteCondition::CreateNew)
        .await
        .expect("the upload survived a failed part");
    assert_eq!(harness.ledger(CONTROL).await, (8, 0));
}

/// The window a killed process leaves: the member has the assembled object, the
/// catalog was never told. Before the commit the object is invisible, the claim
/// is still held, and only then does the catalog make it a file.
#[tokio::test]
async fn a_complete_that_lands_at_the_member_is_invisible_until_the_catalog_commits() {
    let harness = Harness::two(5).await;
    let key = "photos/2024.jpg";
    let upload = harness.create(key).await;
    let one = harness.part(&upload, 1, b"aaaa").await;
    let two = harness.part(&upload, 2, b"bbbb").await;

    // the member's own complete, exactly what the pool would have sent, and then the
    // process dies before the catalog transaction
    let at_member = harness
        .fleet
        .handle(CONTROL)
        .complete_multipart(
            CompleteMultipartRequest {
                key: obj_key(key),
                upload_id: UploadId::new(upload.raw.clone()).unwrap(),
                parts: completed(&[(1, one.etag), (2, two.etag)]),
                condition: WriteCondition::Unconditional,
                checksum: None,
            },
            cancel(),
        )
        .await
        .expect("the member assembles the object");
    assert!(
        at_member.size.is_none() || at_member.size == Some(8),
        "the member answers the size it chooses"
    );
    assert_eq!(
        harness.member(CONTROL).object(key).as_deref(),
        Some(b"aaaabbbb".as_slice())
    );

    assert!(
        matches!(
            router::route(&harness.store, &obj_key(key)).await.unwrap(),
            router::Route::Unknown
        ),
        "bytes nobody routed to are not a file"
    );
    assert!(harness.object(key).await.is_none());
    let row = harness
        .row(&upload)
        .await
        .expect("the row outlives the crash");
    assert_eq!(row.bytes_reserved, 9, "the claim is still held");

    // the settled form: aborting closes the row and gives the bytes back once
    multipart::abort_multipart(
        &harness.store,
        AbortMultipartRequest {
            key: obj_key(key),
            upload_id: upload.id.clone(),
        },
        cancel(),
    )
    .await
    .expect("abort");
    assert!(harness.row(&upload).await.is_none());
    assert_eq!(harness.pending_bytes(&upload).await, 0);
}

/// Abort gives the claim back exactly once, and a second abort — or one against
/// a member that stopped answering — is still a success for the pool.
#[tokio::test]
async fn an_abort_releases_the_claim_exactly_once() {
    let harness = Harness::two(6).await;
    let upload = harness.create("photos/2024.jpg").await;
    harness.part(&upload, 1, b"aaaa").await;
    assert_eq!(harness.pending_bytes(&upload).await, 5);

    multipart::abort_multipart(
        &harness.store,
        AbortMultipartRequest {
            key: obj_key("photos/2024.jpg"),
            upload_id: upload.id.clone(),
        },
        cancel(),
    )
    .await
    .expect("abort");
    assert_eq!(harness.pending_bytes(&upload).await, 0);
    assert_eq!(harness.member(CONTROL).upload_count(), 0);
    assert_eq!(
        harness.ledger(CONTROL).await,
        (0, 0),
        "nothing was committed and nothing is still promised"
    );

    // idempotent: the sweep may have been the one that ended it
    multipart::abort_multipart(
        &harness.store,
        AbortMultipartRequest {
            key: obj_key("photos/2024.jpg"),
            upload_id: upload.id.clone(),
        },
        cancel(),
    )
    .await
    .expect("a second abort is not an error");
    assert_eq!(harness.pending_bytes(&upload).await, 0);

    // and a member that went offline is reported, not fatal
    let second = harness.create("photos/2024-2.jpg").await;
    harness.part(&second, 1, b"aaaa").await;
    harness.member(CONTROL).set_offline(true);
    multipart::abort_multipart(
        &harness.store,
        AbortMultipartRequest {
            key: obj_key("photos/2024-2.jpg"),
            upload_id: second.id.clone(),
        },
        cancel(),
    )
    .await
    .expect("an unreachable member does not keep the pool's row alive");
    assert!(harness.row(&second).await.is_none());
    assert_eq!(harness.pending_bytes(&second).await, 0);
}

/// The resume path the fs engine uses: ask the member what it has, send only
/// what is missing, and land the object. No second upload is created.
#[tokio::test]
async fn a_resume_after_a_crash_keeps_going_from_the_parts_the_member_has() {
    let harness = Harness::two(7).await;
    let key = "photos/2024.jpg";
    let upload = harness.create(key).await;
    let one = harness.part(&upload, 1, b"aaaa").await;
    let two = harness.part(&upload, 2, b"bbbb").await;
    // (the writer dies here: parts 1 and 2 are at the member and in the map)

    let listed = multipart::list_parts(
        &harness.store,
        ListPartsRequest::new(obj_key(key), upload.id.clone()),
        cancel(),
    )
    .await
    .expect("list_parts");
    assert_eq!(
        listed
            .parts
            .iter()
            .map(|part| part.part_number.get())
            .collect::<Vec<_>>(),
        vec![1, 2]
    );
    let have: Vec<u32> = listed
        .parts
        .iter()
        .map(|part| part.part_number.get())
        .collect();

    // the engine sends only the missing part
    let mut etags = vec![(1, one.etag), (2, two.etag)];
    for number in 1..=3u32 {
        if !have.contains(&number) {
            etags.push((number, harness.part(&upload, number, b"cc").await.etag));
        }
    }
    harness
        .complete(&upload, &etags, WriteCondition::CreateNew)
        .await
        .expect("complete after resume");

    assert_eq!(harness.member(CONTROL).upload_count(), 0);
    assert_eq!(
        harness.member(CONTROL).object(key).as_deref(),
        Some(b"aaaabbbbcc".as_slice())
    );
    assert_eq!(
        harness.ledger(CONTROL).await,
        (10, 0),
        "the resumed upload charges the object once"
    );
}

/// A part re-sent after a lost response is accepted again — the map's claim is an
/// aggregate, so the upload may look bigger while it runs — and the committed
/// ledger still counts the object exactly once.
#[tokio::test]
async fn a_part_resent_after_a_lost_response_does_not_double_charge_the_ledger() {
    let harness = Harness::two(8).await;
    let key = "photos/2024.jpg";
    let upload = harness.create(key).await;
    harness.part(&upload, 1, b"aaaa").await;
    harness.part(&upload, 2, b"bbbb").await;

    // the same part number again: the response to the first one was lost, so the caller
    // cannot know it landed
    let again = harness.part(&upload, 1, b"aaaa").await;
    let listed = multipart::list_parts(
        &harness.store,
        ListPartsRequest::new(obj_key(key), upload.id.clone()),
        cancel(),
    )
    .await
    .expect("list_parts");
    assert_eq!(
        listed.parts.len(),
        2,
        "the member replaces part 1 instead of adding a second one"
    );
    assert_eq!(
        harness.pending_bytes(&upload).await,
        1 + 4 + 4 + 4,
        "the map's claim is an aggregate, so the re-sent part grows it again — an \
         overstatement the upload ends with"
    );

    harness
        .complete(
            &upload,
            &[
                (1, again.etag),
                (2, harness.part(&upload, 2, b"bbbb").await.etag),
            ],
            WriteCondition::CreateNew,
        )
        .await
        .expect("complete");
    assert_eq!(
        harness.ledger(CONTROL).await,
        (8, 0),
        "the object is charged once, whatever the parts cost in flight"
    );
    assert_eq!(
        harness.member(CONTROL).object(key).as_deref(),
        Some(b"aaaabbbb".as_slice())
    );
}

/// A member that forgot the upload is not a pool error: the caller restarts from
/// its staged bytes, and the stale row is replaced instead of blocking the new
/// upload.
#[tokio::test]
async fn a_member_that_forgot_the_upload_means_a_restart_without_leaking_the_claim() {
    let harness = Harness::two(9).await;
    let key = "photos/2024.jpg";
    let upload = harness.create(key).await;
    harness.part(&upload, 1, b"aaaa").await;

    harness.member(CONTROL).expire_uploads();
    let error = harness
        .try_part(&upload, 2, b"bbbb")
        .await
        .expect_err("the member no longer knows this upload");
    assert!(matches!(error, StorageError::NoSuchUpload(_)), "{error}");
    assert_eq!(
        harness.pending_bytes(&upload).await,
        5,
        "a part the member refused claims nothing; the old claim is still the row's"
    );

    // the engine restarts: a new create for the same key replaces the dead row
    let restarted = harness.create(key).await;
    assert_ne!(
        restarted.raw, upload.raw,
        "a restart is a new upload at the member"
    );
    assert!(harness.row(&upload).await.is_none(), "the old row is gone");
    assert_eq!(
        harness.pending_bytes(&restarted).await,
        1,
        "the replacement claims one byte, not the dead upload's five"
    );

    let mut etags = Vec::new();
    for (number, chunk) in [(1u32, b"aaaa".as_slice()), (2, b"bbbb")] {
        etags.push((number, harness.part(&restarted, number, chunk).await.etag));
    }
    harness
        .complete(&restarted, &etags, WriteCondition::CreateNew)
        .await
        .expect("the restarted upload lands");
    assert_eq!(harness.ledger(CONTROL).await, (8, 0));
}

/// The pool's condition is checked from the catalog, not from the member: a
/// member that ignores complete conditions cannot publish a write the pool
/// refused.
#[tokio::test]
async fn the_pools_condition_catches_a_drift_a_member_would_ignore() {
    // the member advertises conditional writes but does not honour a condition on
    // complete, which is exactly the case the pool cannot delegate
    let profile = MemberProfile::new("aws")
        .domain("aws-production")
        .capacity_bytes(4 * 1024 * 1024 * 1024)
        .conditional_writes(true)
        .conditional_complete(Some(false))
        .multipart(true);
    let harness = Harness::with_specs(10, vec![profile], Arc::new(FirstCandidate), None).await;
    let key = "photos/2024.jpg";

    // a first revision exists, so the object can drift under the upload
    let first = harness.create(key).await;
    let one = harness.part(&first, 1, b"aaaa").await;
    harness
        .complete(&first, &[(1, one.etag)], WriteCondition::CreateNew)
        .await
        .expect("the first revision");
    assert_eq!(harness.object(key).await.unwrap().version, 1);

    // an upload that started over revision 1
    let upload = harness.create(key).await;
    let row = harness.row(&upload).await.unwrap();
    assert_eq!(row.expected_version, Some(1));
    let two = harness.part(&upload, 1, b"bbbb").await;

    // somebody committed revision 2 in the meantime (the pool's own put path)
    let mut put = CommittedPut::new(key, 8, ObjectOrigin::Created, 2_000);
    put.condition = WriteCondition::MatchEtag(Etag::new("\"p1\"").unwrap());
    let etag = harness.member(CONTROL).put_external(key, b"cccccccc");
    let mut location = CommittedLocation::new(CONTROL, key, LocationRole::Primary);
    location.member_etag = Some(etag);
    put.locations.push(location);
    harness
        .store
        .catalog()
        .write(move |tx| objects::commit_put(tx, put).map_err(StoreError::from))
        .await
        .expect("the drift");

    let before = harness.member(CONTROL).requests();
    let error = harness
        .complete(&upload, &[(1, two.etag)], WriteCondition::Unconditional)
        .await
        .expect_err("the upload started over revision 1, the object is at 2");
    assert!(
        matches!(error, StorageError::PreconditionFailed),
        "the pool's own condition answers, not the member's: {error}"
    );
    assert_eq!(
        harness.member(CONTROL).requests(),
        before,
        "the refusal costs no round trip"
    );
    assert!(
        harness.row(&upload).await.is_none(),
        "a refused complete forgets the upload"
    );
    assert_eq!(harness.pending_bytes(&upload).await, 0);
    assert_eq!(
        harness.object(key).await.unwrap().version,
        2,
        "the committed revision is untouched"
    );
}

/// A complete the member refuses releases the claim and forgets the row: nothing
/// keeps promising bytes nobody stored.
#[tokio::test]
async fn a_refused_complete_releases_everything() {
    let harness = Harness::two(11).await;
    let key = "photos/2024.jpg";
    let upload = harness.create(key).await;
    let one = harness.part(&upload, 1, b"aaaa").await;
    harness.part(&upload, 2, b"bbbb").await;

    harness.member(CONTROL).set_complete_conflicts(true);
    let error = harness
        .complete(&upload, &[(1, one.etag)], WriteCondition::CreateNew)
        .await
        .expect_err("the member refuses the complete");
    assert!(
        matches!(error, StorageError::ConditionalConflict),
        "{error}"
    );
    assert!(harness.row(&upload).await.is_none());
    assert_eq!(harness.ledger(CONTROL).await, (0, 0));
    assert!(
        harness.object(key).await.is_none(),
        "a refused complete is not an object"
    );
}

/// A part whose bytes no longer fit the member is refused before the wire: the
/// claim is what keeps a 40 GiB upload from overfilling a member part by part.
#[tokio::test]
async fn a_part_that_no_longer_fits_is_refused_before_the_network() {
    let profile = MemberProfile::new("aws")
        .domain("aws-production")
        .capacity_bytes(10)
        .conditional_writes(true)
        .multipart(true);
    let harness = Harness::with_specs(12, vec![profile], Arc::new(FirstCandidate), None).await;

    let upload = harness.create("photos/2024.jpg").await;
    harness.part(&upload, 1, b"aaaaaaaa").await; // 8 bytes + the 1-byte start claim
    let before = harness.member(CONTROL).requests();

    let error = harness
        .try_part(&upload, 2, b"bbbbbbbb")
        .await
        .expect_err("the member has one byte left");
    assert!(
        matches!(error, StorageError::InsufficientCapacity { ref member, .. } if member == CONTROL),
        "{error}"
    );
    assert_eq!(harness.member(CONTROL).requests(), before);
}

// ---------------------------------------------------------------------------
// listing
// ---------------------------------------------------------------------------

/// `list_uploads` on a pool is a fan-out: two members' uploads become one page with the
/// pool's own ids, and a walk one page at a time reaches each member once.
#[tokio::test]
async fn list_uploads_merges_two_members_into_one_bounded_page() {
    let harness = Harness::new(13, two_members(), Arc::new(ByPrefix)).await;
    let first = harness.create("a/one.bin").await;
    let second = harness.create("a/two.bin").await;
    let third = harness.create("b/three.bin").await;
    assert_eq!(first.member.as_str(), "aws");
    assert_eq!(third.member.as_str(), "b2");
    assert_eq!(harness.member("b2").upload_count(), 1);

    // the whole pool in one page, in (member, that member's order)
    let page = multipart::list_uploads(&harness.store, ListUploadsRequest::new(), cancel())
        .await
        .expect("list_uploads");
    assert_eq!(page.uploads.len(), 3);
    assert!(!page.is_truncated);
    let ids: Vec<String> = page
        .uploads
        .iter()
        .map(|upload| upload.upload_id.as_str().to_owned())
        .collect();
    assert_eq!(
        ids,
        vec![
            first.id.as_str().to_owned(),
            second.id.as_str().to_owned(),
            third.id.as_str().to_owned()
        ],
        "merged in member order, and each id is the pool's own"
    );

    // and a prefix narrows the fan-out
    let page = multipart::list_uploads(
        &harness.store,
        ListUploadsRequest {
            prefix: Some("a/".to_owned()),
            ..ListUploadsRequest::new()
        },
        cancel(),
    )
    .await
    .expect("list_uploads with a prefix");
    assert_eq!(page.uploads.len(), 2);
    assert!(
        page.uploads
            .iter()
            .all(|upload| upload.key.as_str().starts_with("a/"))
    );
}

/// A page of one, carried across two members: the token says where to continue, and the
/// walk ends instead of asking the same member for the same page forever.
#[tokio::test]
async fn a_one_upload_page_walks_across_members_and_terminates() {
    let harness = Harness::new(15, two_members(), Arc::new(ByPrefix)).await;
    let first = harness.create("a/one.bin").await;
    let second = harness.create("b/three.bin").await;
    assert_eq!(harness.member("aws").upload_count(), 1);
    assert_eq!(harness.member("b2").upload_count(), 1);

    let mut seen: Vec<String> = Vec::new();
    let mut request = ListUploadsRequest {
        max_uploads: 1,
        ..ListUploadsRequest::new()
    };
    let mut pages = 0;
    loop {
        pages += 1;
        assert!(pages < 6, "the walk must terminate");
        let page = multipart::list_uploads(&harness.store, request.clone(), cancel())
            .await
            .expect("list_uploads");
        seen.extend(
            page.uploads
                .iter()
                .map(|upload| upload.upload_id.as_str().to_owned()),
        );
        if !page.is_truncated {
            break;
        }
        assert!(
            page.next_key_marker.is_some(),
            "a truncated page names where to continue"
        );
        request.key_marker = page.next_key_marker;
        request.upload_id_marker = page.next_upload_id_marker;
    }
    assert_eq!(
        seen,
        vec![first.id.as_str().to_owned(), second.id.as_str().to_owned()],
        "each upload once, in member order"
    );
}

/// A member that replays the page it was shown cannot make the walk endless: the pool
/// skips what it already returned and moves on.
#[tokio::test]
async fn a_member_that_replays_its_page_cannot_make_the_walk_loop() {
    let harness = Harness::two(16).await;
    let first = harness.create("photos/one.jpg").await;
    harness.create("photos/two.jpg").await;

    let mut seen: Vec<String> = Vec::new();
    let mut request = ListUploadsRequest {
        max_uploads: 1,
        ..ListUploadsRequest::new()
    };
    let mut pages = 0;
    loop {
        pages += 1;
        assert!(
            pages < 6,
            "a member that ignores the marker would loop a naive walk"
        );
        let page = multipart::list_uploads(&harness.store, request.clone(), cancel())
            .await
            .expect("list_uploads");
        seen.extend(
            page.uploads
                .iter()
                .map(|upload| upload.upload_id.as_str().to_owned()),
        );
        if !page.is_truncated {
            break;
        }
        request.key_marker = page.next_key_marker;
        request.upload_id_marker = page.next_upload_id_marker;
    }
    assert_eq!(
        seen,
        vec![first.id.as_str().to_owned()],
        "the replayed upload is not visited twice, and the walk stops instead of spinning"
    );
}

/// An id from another build of the codec is refused, never half-understood, and
/// costs no member call.
#[tokio::test]
async fn an_id_from_another_pool_version_is_refused() {
    let harness = Harness::two(14).await;
    let before = harness.member(CONTROL).requests();

    let foreign = UploadId::new("fed2:aws:aws-u0").unwrap();
    let error = multipart::upload_part(
        &harness.store,
        UploadPartRequest::new(
            obj_key("photos/2024.jpg"),
            foreign.clone(),
            part(1),
            Bytes::from_static(b"aaaa"),
        ),
        cancel(),
    )
    .await
    .expect_err("a version this build does not know is refused");
    assert!(matches!(error, StorageError::InvalidRequest(_)), "{error}");

    for id in ["aws-u0", "fed1:", "fed1:aws", "fed1:AWS!:u0"] {
        let id = UploadId::new(id).unwrap();
        let error = multipart::list_parts(
            &harness.store,
            ListPartsRequest::new(obj_key("photos/2024.jpg"), id),
            cancel(),
        )
        .await
        .expect_err("a malformed id is refused");
        assert!(matches!(error, StorageError::InvalidRequest(_)), "{error}");
    }

    let error = multipart::abort_multipart(
        &harness.store,
        AbortMultipartRequest {
            key: obj_key("photos/2024.jpg"),
            upload_id: foreign,
        },
        cancel(),
    )
    .await
    .expect_err("abort refuses it too");
    assert!(matches!(error, StorageError::InvalidRequest(_)), "{error}");

    assert_eq!(harness.member(CONTROL).requests(), before);
}
