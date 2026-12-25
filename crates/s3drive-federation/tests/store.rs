//! The assembled store, through the seam and nothing else.
//!
//! Every other test file in this crate calls one module. This one holds the thing the engine
//! actually holds — `&dyn ObjectStore` — and walks whole lives through it: a file from put to
//! delete, a multipart upload from create to complete. Three properties are what make the
//! assembly worth testing apart from its parts:
//!
//! - **the catalog and the ledger agree after every call.** A commit that records an object
//!   without moving `capacity.indexed_used` is a number the adapter would show to Windows as
//!   free space, so each step asserts that the stored number and the sum over the location
//!   rows are the same number — the check `PoolCatalog::reconcile` makes — and that it is the
//!   size the namespace says it is;
//! - **what the seam promises is what the fleet sees.** `capabilities()` is answered once at
//!   construction and the engine never probes, so a claim (`conditional_writes`) is tested by
//!   looking at the members' call logs, not by reading the claim back;
//! - **a cancelled token costs nothing.** One test fires a token before every method and
//!   asserts the fleet's request count did not move: a dispatcher thread waiting on a dead
//!   request must not turn into a member round trip.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;
use s3drive_capacity::{CapacityError, CapacityPolicy, MemberCapacity, PoolLimits, PoolMember};
use s3drive_catalog::federation::control::{ControlArea, MacKey};
use s3drive_catalog::federation::objects;
use s3drive_catalog::federation::{
    JournalState, LocationRole, LocationState, ObjectRow, PoolCatalog, PoolMeta,
};
use s3drive_core::{
    ByteRange, ChecksumAlgorithm, CompletedPart, Etag, ObjectKey, PartNumber, UploadId,
    WriteCondition,
};
use s3drive_fault_tests::fleet::{FakeMember, Fleet, MemberProfile, Method};
use s3drive_federation::{
    CapacitySource, CatalogHandle, FederatedStore, FederatedStoreBuilder, StoreError,
};
use s3drive_pool::{
    ConditionalWriteSupport as PoolConditionalWriteSupport, DomainScope, Endpoint, FilterMask,
    HostPolicy, MemberHealth, MemberId, MemberLifecycle, MemberSet, MemberSpec, MetadataPolicy,
    Placement, PlacementCandidate, PlacementDecision, PlacementError, PlacementRequest, Pool,
    PoolId, ProviderKind, ReplicationPolicy,
};
use s3drive_storage::{
    AbortMultipartRequest, Capabilities, CompleteMultipartRequest, ConditionalWriteSupport,
    CopyRequest, CreateMultipartRequest, DeleteRequest, GetRangeRequest, HeadRequest,
    ListPartsRequest, ListRequest, ListUploadsRequest, ObjectStore, PutRequest, StorageError,
    UploadPartRequest,
};
use tokio_util::sync::CancellationToken;

const CONTROL: &str = "aws";
const SECOND: &str = "b2";
const NOW: u64 = 2_000;

/// A pool over the fake fleet, opened the way the composition root opens one.
struct Harness {
    fleet: Fleet,
    store: FederatedStore,
}

/// What a test wants the pool to be.
struct Shape {
    /// How many copies the replication policy asks for.
    copies: u8,
    /// The member placement picks when it has the choice.
    prefer: &'static str,
    /// Make the non-preferred member's adapter ignore conditional writes while its pool
    /// document claims they are confirmed — the liar a second lock has to catch.
    second_ignores_conditions: bool,
    /// `[pool.metadata] snapshot_every_mutations`.
    snapshot_every: u32,
}

impl Default for Shape {
    fn default() -> Self {
        Self {
            copies: 1,
            prefer: CONTROL,
            second_ignores_conditions: false,
            snapshot_every: 5_000,
        }
    }
}

impl Harness {
    async fn new(seed: u64, shape: Shape) -> Self {
        Self::open(seed, shape, false).await
    }

    /// The same store, with the off-machine control area the composition root gives it.
    async fn with_control(seed: u64, shape: Shape) -> Self {
        Self::open(seed, shape, true).await
    }

    async fn open(seed: u64, shape: Shape, control: bool) -> Self {
        let mut second = MemberProfile::new(SECOND)
            .domain("backblaze-account")
            .conditional_writes(!shape.second_ignores_conditions)
            .multipart(true)
            // no checksums, no server-side copy: the two fields the pool takes as an
            // intersection have something to intersect
            .copy(false);
        if shape.second_ignores_conditions {
            second = second.conditional_complete(Some(false));
        }
        let fleet = Fleet::builder(seed)
            .extend([
                MemberProfile::new(CONTROL)
                    .domain("aws-production")
                    .conditional_writes(true)
                    .multipart(true)
                    .copy(true)
                    .checksums(vec![ChecksumAlgorithm::Sha256]),
                second,
            ])
            .build();

        let specs: Vec<MemberSpec> = fleet
            .member_ids()
            .iter()
            .map(|id| spec(id.as_str()))
            .collect();
        let catalog = PoolCatalog::open_in_memory(PoolMeta::new("test-pool"), NOW - 1_000).unwrap();
        let epoch = catalog.epoch().to_owned();
        let mut builder = FederatedStoreBuilder::new(
            pool(&shape, specs.clone()),
            CatalogHandle::new(catalog),
            Arc::new(Ledger::of(&specs)),
            Arc::new(Chooser {
                prefer: shape.prefer,
            }),
        );
        if control {
            // the control member's own adapter, exactly as `engine::pool::open` hands it:
            // the federated store lists from the catalog, and these records are not
            // catalog objects
            let store = fleet
                .stores()
                .into_iter()
                .find(|(id, _)| id == CONTROL)
                .map(|(_, store)| store)
                .unwrap();
            let area = ControlArea::new(store, ".s3drive", epoch, MacKey::new([7_u8; 32])).unwrap();
            builder = builder.control(Arc::new(area));
        }
        for (id, handle) in fleet.stores() {
            builder = builder.member(spec(&id), handle);
        }
        let store = builder.build(NOW).unwrap();
        Self { fleet, store }
    }

    fn member(&self, id: &str) -> &FakeMember {
        self.fleet.member(id)
    }

    /// How often one member was asked to do one thing.
    fn calls(&self, id: &str, method: Method) -> usize {
        self.member(id)
            .calls()
            .iter()
            .filter(|call| call.method == method)
            .count()
    }

    /// One key's row and copies, straight from the catalog.
    async fn rows(
        &self,
        key: &str,
    ) -> (
        Option<ObjectRow>,
        Vec<s3drive_catalog::federation::LocationRow>,
    ) {
        let lookup = key.to_owned();
        self.store
            .catalog()
            .read(move |catalog| {
                catalog.read(|conn| {
                    let row = objects::object_get(conn, &lookup)?;
                    let copies = objects::locations_of(conn, &lookup)?;
                    Ok((row, copies))
                })
            })
            .await
            .unwrap()
    }

    /// The ledger's own number for a member, and what its location rows add up to.
    ///
    /// The second is the check `PoolCatalog::reconcile` makes: a mismatch is drift, and drift
    /// means the number Windows would show as free space is not the number the rows explain.
    async fn ledger(&self, member: &str) -> (u64, u64) {
        let member = member.to_owned();
        self.store
            .catalog()
            .read(move |catalog| {
                catalog.read(|conn| {
                    let stored: i64 = conn.query_row(
                        "SELECT COALESCE((SELECT indexed_used FROM capacity WHERE member_id = ?1), 0)",
                        rusqlite::params![member],
                        |row| row.get(0),
                    )?;
                    let derived: i64 = conn.query_row(
                        "SELECT COALESCE(SUM(COALESCE(l.member_size, o.size)), 0)
                           FROM locations l JOIN objects o ON o.key = l.object_key
                          WHERE l.member_id = ?1",
                        rusqlite::params![member],
                        |row| row.get(0),
                    )?;
                    Ok((stored as u64, derived as u64))
                })
            })
            .await
            .unwrap()
    }

    /// The stored and derived numbers agree — for every member the catalog knows.
    async fn assert_ledger_agrees(&self) {
        for id in self.fleet.member_ids() {
            let (stored, derived) = self.ledger(&id).await;
            assert_eq!(
                stored, derived,
                "member {id}: the ledger says {stored} bytes and the location rows add up to \
                 {derived}; the engine would show the difference to Windows as free space"
            );
        }
    }

    /// One member's traffic summed over every day: puts, gets, deletes, bytes written,
    /// bytes read.
    async fn traffic(&self, member: &str) -> (u64, u64, u64, u64, u64) {
        let member = member.to_owned();
        self.store
            .catalog()
            .read(move |catalog| {
                catalog.read(|conn| {
                    conn.query_row(
                        "SELECT COALESCE(SUM(puts), 0), COALESCE(SUM(gets), 0),
                                COALESCE(SUM(deletes), 0), COALESCE(SUM(bytes_written), 0),
                                COALESCE(SUM(bytes_read), 0)
                           FROM counters_daily WHERE member_id = ?1",
                        rusqlite::params![member],
                        |row| {
                            Ok((
                                row.get::<_, i64>(0)? as u64,
                                row.get::<_, i64>(1)? as u64,
                                row.get::<_, i64>(2)? as u64,
                                row.get::<_, i64>(3)? as u64,
                                row.get::<_, i64>(4)? as u64,
                            ))
                        },
                    )
                    .map_err(Into::into)
                })
            })
            .await
            .unwrap()
    }
}

fn key(raw: &str) -> ObjectKey {
    ObjectKey::new(raw).unwrap()
}

fn part(number: u32) -> PartNumber {
    PartNumber::new(number).unwrap()
}

fn cancel() -> CancellationToken {
    CancellationToken::new()
}

fn creating(raw: &str, bytes: &[u8]) -> PutRequest {
    let mut request = PutRequest::new(key(raw), Bytes::copy_from_slice(bytes));
    request.condition = WriteCondition::CreateNew;
    request
}

fn whole(raw: &str) -> GetRangeRequest {
    GetRangeRequest::new(key(raw), ByteRange::open_ended(0))
}

fn etag_of(etag: Option<Etag>) -> Option<String> {
    etag.map(|etag| etag.as_str().to_owned())
}

/// A pool spec for one fleet member.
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
    spec.capacity_limit = Some(10 * 1024 * 1024 * 1024);
    // the control member has to coordinate, and every member the pool writes to always
    // carries a condition — so a document that claims the liar honours one is exactly the
    // case where the adapter's own matrix has to be the second lock
    spec.conditional_writes = PoolConditionalWriteSupport::Confirmed;
    spec
}

fn pool(shape: &Shape, specs: Vec<MemberSpec>) -> Pool {
    let mut metadata = MetadataPolicy::new(MemberId::new(CONTROL).unwrap());
    metadata.snapshot_every_ops = shape.snapshot_every;
    let mut pool = Pool::new(
        PoolId::new("test-pool").unwrap(),
        MemberSet::new(specs).unwrap(),
        metadata,
    )
    .unwrap();
    if shape.copies > 1 {
        pool.replication = ReplicationPolicy {
            default_copies: shape.copies,
            // two buckets, one provider kind: the scope has to be one that distinguishes them
            failure_domain: DomainScope::Bucket,
            ..ReplicationPolicy::single_copy()
        };
    }
    pool
}

/// Placement that picks a named member and never the same member twice for one object.
struct Chooser {
    prefer: &'static str,
}

impl Placement for Chooser {
    fn choose(
        &self,
        request: &PlacementRequest<'_>,
        candidates: &[PlacementCandidate],
    ) -> Result<PlacementDecision, PlacementError> {
        let free = |candidate: &&PlacementCandidate| !request.exclude.contains(&candidate.id);
        let preferred = candidates
            .iter()
            .find(|candidate| candidate.id.as_str() == self.prefer && free(candidate))
            .or_else(|| candidates.iter().find(free));
        preferred
            .map(|candidate| PlacementDecision::in_place(candidate.id.clone()))
            .ok_or(PlacementError::NoCandidate {
                reason: FilterMask::EMPTY,
                considered: 0,
            })
    }
}

/// The pool's capacity arithmetic, over the members the document describes.
///
/// A mounted pool reads these rows from the catalog's ledger; what the store needs from the
/// source here is a total per member, and the write path's own commits are what move the
/// real number.
struct Ledger {
    members: Vec<PoolMember>,
    limits: PoolLimits,
}

impl Ledger {
    fn of(specs: &[MemberSpec]) -> Self {
        let members = specs
            .iter()
            .map(|spec| {
                let capacity = MemberCapacity {
                    limit: spec.capacity_limit,
                    ..MemberCapacity::new(spec.id.clone())
                };
                PoolMember::new(capacity, MemberHealth::Healthy, MemberLifecycle::Attached)
            })
            .collect();
        Self {
            members,
            limits: PoolLimits::new(CapacityPolicy::quota()),
        }
    }
}

impl CapacitySource for Ledger {
    fn limits(&self) -> PoolLimits {
        self.limits.clone()
    }

    fn members(&self, _now_ms: u64) -> Result<Vec<PoolMember>, CapacityError> {
        Ok(self.members.clone())
    }
}

// ---------------------------------------------------------------------------
// a file's whole life
// ---------------------------------------------------------------------------

/// One file, from `put` to `delete`, with the catalog and the ledger agreeing at every step.
#[tokio::test]
async fn a_file_lives_its_whole_life_through_the_seam() {
    let harness = Harness::new(1, Shape::default()).await;
    // the shape the engine holds: a trait object, not the concrete store
    let seam: &dyn ObjectStore = &harness.store;

    // --- put ---
    let written = seam
        .put(creating("docs/a.txt", b"hello"), cancel())
        .await
        .unwrap();
    assert_eq!(written.key.as_str(), "docs/a.txt");
    assert_eq!(etag_of(written.revision.etag), Some("\"p1\"".to_owned()));
    assert_eq!(written.size, 5);
    assert!(
        written.checksum.is_some(),
        "a put records the digest it computed"
    );

    let (row, copies) = harness.rows("docs/a.txt").await;
    let row = row.expect("the put committed the object row");
    assert_eq!(row.state.as_str(), "live");
    assert_eq!(row.version, 1);
    assert_eq!(row.size, 5);
    assert_eq!(row.copies_expected, 1);
    assert_eq!(copies.len(), 1);
    assert_eq!(copies[0].role, LocationRole::Primary);
    assert_eq!(copies[0].physical_key, "docs/a.txt");
    assert_eq!(
        copies[0].state,
        LocationState::Unverified,
        "a put is not a verification"
    );
    assert!(copies[0].member_etag.is_some(), "the member's etag is kept");
    let holder = copies[0].member_id.clone();
    assert_eq!(
        harness.ledger(&holder).await,
        (5, 5),
        "the commit moved the ledger and the row explains the number"
    );
    assert_eq!(
        harness.member(&holder).object("docs/a.txt").as_deref(),
        Some(&b"hello"[..])
    );
    harness.assert_ledger_agrees().await;

    // --- get_range, whole object and a slice ---
    let read = seam.get_range(whole("docs/a.txt"), cancel()).await.unwrap();
    assert_eq!(&read.data[..], b"hello");
    assert_eq!(etag_of(read.revision.etag), Some("\"p1\"".to_owned()));
    assert_eq!(
        read.total_size,
        Some(5),
        "the catalog's size, so EOF is not guessed"
    );
    assert!(read.checksum.is_some(), "a whole-object read is checked");

    let slice = seam
        .get_range(
            GetRangeRequest::new(key("docs/a.txt"), ByteRange::new(1, 3).unwrap()),
            cancel(),
        )
        .await
        .unwrap();
    assert_eq!(&slice.data[..], b"ell");
    assert!(
        slice.checksum.is_none(),
        "a slice is not described by a whole-object digest"
    );

    // --- head ---
    let head = seam
        .head(HeadRequest::new(key("docs/a.txt")), cancel())
        .await
        .unwrap();
    assert_eq!(head.size, 5);
    assert_eq!(etag_of(head.revision.etag), Some("\"p1\"".to_owned()));
    assert!(head.checksum.is_some());

    // --- list_page ---
    let page = seam
        .list_page(
            ListRequest {
                prefix: "docs/".to_owned(),
                delimiter: None,
                max_keys: 10,
                continuation_token: None,
            },
            cancel(),
        )
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 1);
    let entry = &page.entries[0];
    assert_eq!(entry.key.as_str(), "docs/a.txt");
    assert_eq!(entry.size, 5);
    assert_eq!(
        etag_of(entry.revision.etag.clone()),
        Some("\"p1\"".to_owned()),
        "the page carries the pool revision, not the member's etag"
    );
    assert!(!page.is_truncated);

    // --- copy ---
    let copied = seam
        .copy(
            CopyRequest::new(key("docs/a.txt"), key("docs/b.txt")),
            cancel(),
        )
        .await
        .unwrap();
    assert_eq!(copied.key.as_str(), "docs/b.txt");
    assert_eq!(etag_of(copied.revision.etag), Some("\"p1\"".to_owned()));
    let (row, copies) = harness.rows("docs/b.txt").await;
    assert_eq!(row.expect("the copy committed").size, 5);
    assert_eq!(copies.len(), 1);
    assert_eq!(
        harness.ledger(&holder).await,
        (10, 10),
        "a second object on the same member adds exactly its bytes"
    );
    harness.assert_ledger_agrees().await;

    // --- delete, twice, and the namespace is empty at the end ---
    seam.delete(DeleteRequest::new(key("docs/b.txt")), cancel())
        .await
        .unwrap();
    let (row, copies) = harness.rows("docs/b.txt").await;
    let row = row.expect("a deleted key keeps its row");
    assert_eq!(row.state.as_str(), "deleted");
    assert_eq!(row.version, 1, "a delete is not new content");
    assert!(copies.is_empty(), "a reachable copy leaves no row behind");
    assert_eq!(harness.ledger(&holder).await, (5, 5));
    harness.assert_ledger_agrees().await;

    seam.delete(DeleteRequest::new(key("docs/a.txt")), cancel())
        .await
        .unwrap();
    assert_eq!(
        harness.ledger(&holder).await,
        (0, 0),
        "every byte this file held is given back"
    );
    harness.assert_ledger_agrees().await;
    assert!(
        harness.member(&holder).object("docs/a.txt").is_none(),
        "the bytes left the bucket with the row"
    );
    assert!(
        matches!(
            seam.get_range(whole("docs/a.txt"), cancel()).await,
            Err(StorageError::NotFound { .. })
        ),
        "a tombstone does not read as a file"
    );
}

// ---------------------------------------------------------------------------
// a multipart upload's whole life
// ---------------------------------------------------------------------------

/// One large object, created, parted, completed and read back — through the seam only.
#[tokio::test]
async fn a_multipart_upload_lives_its_whole_life_through_the_seam() {
    let harness = Harness::new(2, Shape::default()).await;
    let seam: &dyn ObjectStore = &harness.store;

    let created = seam
        .create_multipart(CreateMultipartRequest::new(key("media/big.bin")), cancel())
        .await
        .unwrap();
    let upload_id = created.upload_id.clone();
    assert!(
        upload_id.as_str().starts_with("fed1:"),
        "the member travels in the id: {}",
        upload_id.as_str()
    );

    let mut etags = Vec::new();
    for (number, chunk) in [(1u32, b"aaaa".as_slice()), (2, b"bbbbb")] {
        let outcome = seam
            .upload_part(
                UploadPartRequest::new(
                    key("media/big.bin"),
                    upload_id.clone(),
                    part(number),
                    Bytes::copy_from_slice(chunk),
                ),
                cancel(),
            )
            .await
            .unwrap();
        etags.push((part(number), outcome.etag));
    }

    let listed = seam
        .list_parts(
            ListPartsRequest::new(key("media/big.bin"), upload_id.clone()),
            cancel(),
        )
        .await
        .unwrap();
    assert_eq!(listed.parts.len(), 2, "both parts reached the member");

    // the upload is the pool's claim on those bytes, and it is not a file yet
    let mut before = harness.rows("media/big.bin").await;
    assert!(before.0.is_none(), "an open upload is not an object");
    before.1.clear();

    let completed = seam
        .complete_multipart(
            CompleteMultipartRequest {
                key: key("media/big.bin"),
                upload_id: upload_id.clone(),
                parts: etags
                    .into_iter()
                    .map(|(number, etag)| CompletedPart::new(number, etag))
                    .collect(),
                condition: WriteCondition::CreateNew,
                checksum: None,
            },
            cancel(),
        )
        .await
        .unwrap();
    assert_eq!(etag_of(completed.revision.etag), Some("\"p1\"".to_owned()));
    assert_eq!(
        completed.size,
        Some(9),
        "the size comes from the member that assembled it"
    );

    let (row, copies) = harness.rows("media/big.bin").await;
    let row = row.expect("the complete committed the object");
    assert_eq!(row.size, 9);
    assert_eq!(row.version, 1);
    assert_eq!(copies.len(), 1);
    assert_eq!(copies[0].state, LocationState::Unverified);
    let holder = copies[0].member_id.clone();
    assert_eq!(
        harness.ledger(&holder).await,
        (9, 9),
        "the claim became indexed bytes exactly once"
    );
    harness.assert_ledger_agrees().await;

    let read = seam
        .get_range(whole("media/big.bin"), cancel())
        .await
        .unwrap();
    assert_eq!(&read.data[..], b"aaaabbbbb".as_slice());
    assert_eq!(read.total_size, Some(9));

    // the map let the upload go, so an abort of the same id is a no-op rather than an error
    seam.abort_multipart(
        AbortMultipartRequest {
            key: key("media/big.bin"),
            upload_id,
        },
        cancel(),
    )
    .await
    .unwrap();
    assert_eq!(harness.member(&holder).upload_count(), 0);

    // and the whole namespace of open uploads is empty
    let uploads = seam
        .list_uploads(ListUploadsRequest::new(), cancel())
        .await
        .unwrap();
    assert!(uploads.uploads.is_empty());
}

// ---------------------------------------------------------------------------
// what the store promises
// ---------------------------------------------------------------------------

/// `capabilities()` is the fleet's matrix, assembled — every field a rule, not a hope.
#[tokio::test]
async fn capabilities_are_the_fleets_matrix() {
    let harness = Harness::new(3, Shape::default()).await;
    let caps: &Capabilities = harness.store.capabilities();

    assert_eq!(
        caps.conditional_writes,
        ConditionalWriteSupport::Confirmed,
        "both members honour conditions"
    );
    assert_eq!(
        caps.conditional_complete,
        ConditionalWriteSupport::Confirmed,
        "an unprobed complete inherits the put answer"
    );
    assert!(
        caps.multipart,
        "one member that can take an upload is enough"
    );
    assert!(
        caps.checksums.is_empty(),
        "the second member declares no checksums, so the intersection is empty - a read \
         verifies where the bytes are"
    );
    assert!(
        !caps.copy,
        "the store's copy is a read and a write, so it claims no server-side copy"
    );
    assert!(!caps.versioning, "the pool owns the revision");
    assert!(!caps.path_style, "addressing is a fact about one endpoint");
}

/// A conditional write is never sent to a member that ignores conditions, even when the pool
/// document claims otherwise: the adapter's own matrix is the second lock.
#[tokio::test]
async fn a_conditional_write_never_reaches_a_member_that_ignores_conditions() {
    let harness = Harness::new(
        4,
        Shape {
            copies: 1,
            // the liar has more room, so placement reaches for it first
            prefer: SECOND,
            second_ignores_conditions: true,
            ..Shape::default()
        },
    )
    .await;
    let seam: &dyn ObjectStore = &harness.store;
    assert_eq!(
        harness.store.capabilities().conditional_writes,
        ConditionalWriteSupport::Confirmed,
        "the pool may still claim it, because it can route one"
    );

    let refused = seam.put(creating("docs/a.txt", b"x"), cancel()).await;
    let error = refused.expect_err("the liar must not receive a guarded write");
    assert!(
        matches!(error, StorageError::Unavailable { ref member, .. } if member == SECOND),
        "{error}"
    );
    assert_eq!(
        harness.calls(SECOND, Method::Put),
        0,
        "the refusal happens before the bytes are offered"
    );
    assert_eq!(harness.calls(CONTROL, Method::Put), 0);
    assert!(
        harness.rows("docs/a.txt").await.0.is_none(),
        "nothing was committed"
    );
}

/// The other half of the same rule: where the condition *is* honoured, the promise is not
/// empty — the write lands and the second create-new is refused by the member itself.
#[tokio::test]
async fn a_conditional_write_lands_where_the_condition_is_honoured() {
    let harness = Harness::new(5, Shape::default()).await;
    let seam: &dyn ObjectStore = &harness.store;

    let first = seam
        .put(creating("docs/a.txt", b"one"), cancel())
        .await
        .unwrap();
    assert_eq!(etag_of(first.revision.etag), Some("\"p1\"".to_owned()));
    assert_eq!(harness.calls(CONTROL, Method::Put), 1);

    let second = seam.put(creating("docs/a.txt", b"two"), cancel()).await;
    assert!(
        matches!(second, Err(StorageError::PreconditionFailed)),
        "create-new over a live object is refused, got {second:?}"
    );
    assert_eq!(
        harness
            .rows("docs/a.txt")
            .await
            .0
            .expect("still live")
            .version,
        1,
        "the refused write left no new revision"
    );
}

// ---------------------------------------------------------------------------
// cancellation
// ---------------------------------------------------------------------------

/// A token that already fired costs nothing: every method answers `Cancelled` and the fleet
/// is not asked anything.
#[tokio::test]
async fn every_method_honours_a_token_that_already_fired() {
    // two copies, so the delete/paths have real work to skip
    let harness = Harness::new(
        6,
        Shape {
            copies: 2,
            ..Shape::default()
        },
    )
    .await;
    let seam: &dyn ObjectStore = &harness.store;
    let cancelled = CancellationToken::new();
    cancelled.cancel();

    let token = || cancelled.clone();
    let upload = UploadId::new("fed1:aws:raw-upload").unwrap();
    let refused = vec![
        matches!(
            seam.get_range(whole("docs/a.txt"), token()).await,
            Err(StorageError::Cancelled)
        ),
        matches!(
            seam.put(creating("docs/a.txt", b"x"), token()).await,
            Err(StorageError::Cancelled)
        ),
        matches!(
            seam.head(HeadRequest::new(key("docs/a.txt")), token())
                .await,
            Err(StorageError::Cancelled)
        ),
        matches!(
            seam.list_page(ListRequest::new("docs/"), token()).await,
            Err(StorageError::Cancelled)
        ),
        matches!(
            seam.delete(DeleteRequest::new(key("docs/a.txt")), token())
                .await,
            Err(StorageError::Cancelled)
        ),
        matches!(
            seam.copy(
                CopyRequest::new(key("docs/a.txt"), key("docs/b.txt")),
                token()
            )
            .await,
            Err(StorageError::Cancelled)
        ),
        matches!(
            seam.create_multipart(CreateMultipartRequest::new(key("docs/big")), token())
                .await,
            Err(StorageError::Cancelled)
        ),
        matches!(
            seam.upload_part(
                UploadPartRequest::new(key("docs/big"), upload.clone(), part(1), Bytes::new()),
                token()
            )
            .await,
            Err(StorageError::Cancelled)
        ),
        matches!(
            seam.complete_multipart(
                CompleteMultipartRequest {
                    key: key("docs/big"),
                    upload_id: upload.clone(),
                    parts: Vec::new(),
                    condition: WriteCondition::CreateNew,
                    checksum: None,
                },
                token()
            )
            .await,
            Err(StorageError::Cancelled)
        ),
        matches!(
            seam.abort_multipart(
                AbortMultipartRequest {
                    key: key("docs/big"),
                    upload_id: upload.clone(),
                },
                token()
            )
            .await,
            Err(StorageError::Cancelled)
        ),
        matches!(
            seam.list_parts(ListPartsRequest::new(key("docs/big"), upload), token())
                .await,
            Err(StorageError::Cancelled)
        ),
        matches!(
            seam.list_uploads(ListUploadsRequest::new(), token()).await,
            Err(StorageError::Cancelled)
        ),
    ];

    assert_eq!(
        refused,
        vec![true; 12],
        "every call of the seam answers Cancelled, in order: {refused:?}"
    );
    assert_eq!(
        harness.fleet.total_requests(),
        0,
        "a cancelled call costs no member request, no catalog row and no clock read"
    );
    assert!(harness.rows("docs/a.txt").await.0.is_none());
}

// ---------------------------------------------------------------------------
// delete, with a copy nobody can reach
// ---------------------------------------------------------------------------

/// A copy on a member that is not answering is *kept*: the key is tombstoned, the reachable
/// copy is deleted, and the offline one stays in the catalog as `unverified` so its bytes stay
/// in the ledger instead of becoming orphans no row can name again.
#[tokio::test]
async fn a_delete_keeps_a_copy_it_cannot_reach() {
    let harness = Harness::new(
        7,
        Shape {
            copies: 2,
            ..Shape::default()
        },
    )
    .await;
    let seam: &dyn ObjectStore = &harness.store;

    let written = seam
        .put(creating("photos/2024.jpg", b"real bytes"), cancel())
        .await
        .unwrap();
    assert_eq!(etag_of(written.revision.etag), Some("\"p1\"".to_owned()));
    let (_, copies) = harness.rows("photos/2024.jpg").await;
    let members: Vec<String> = copies.iter().map(|copy| copy.member_id.clone()).collect();
    assert_eq!(members, vec![CONTROL.to_owned(), SECOND.to_owned()]);
    assert_eq!(harness.ledger(CONTROL).await, (10, 10));
    assert_eq!(harness.ledger(SECOND).await, (10, 10));

    // the second member stops answering; the pool learns it from a probe, not from here
    harness
        .store
        .member(&MemberId::new(SECOND).unwrap())
        .expect("the pool holds both members")
        .set_health(MemberHealth::Offline);
    let asked_before = harness.member(SECOND).requests();

    seam.delete(DeleteRequest::new(key("photos/2024.jpg")), cancel())
        .await
        .unwrap();

    // the namespace says gone, and the reachable copy is gone with it
    let (row, copies) = harness.rows("photos/2024.jpg").await;
    let row = row.expect("a delete keeps the row as a tombstone");
    assert_eq!(row.state.as_str(), "deleted");
    assert_eq!(row.version, 1);
    assert!(
        harness.member(CONTROL).object("photos/2024.jpg").is_none(),
        "the reachable copy was deleted at its member"
    );

    // the unreachable one is kept, and it is not claimed to be verified
    assert_eq!(copies.len(), 1, "one copy row survives the tombstone");
    assert_eq!(copies[0].member_id, SECOND);
    assert_eq!(
        copies[0].state,
        LocationState::Unverified,
        "nobody looked at those bytes since the delete"
    );
    assert_eq!(
        harness.member(SECOND).object("photos/2024.jpg").as_deref(),
        Some(&b"real bytes"[..]),
        "the bytes are still in that bucket, because nobody could ask"
    );
    assert_eq!(
        harness.member(SECOND).requests(),
        asked_before,
        "a member that cannot answer is not asked at all"
    );

    // the ledger still counts what that bucket really holds, and agrees with the rows
    assert_eq!(
        harness.ledger(CONTROL).await,
        (0, 0),
        "the deleted copy's bytes are given back"
    );
    assert_eq!(
        harness.ledger(SECOND).await,
        (10, 10),
        "the kept copy's bytes are still counted: that bucket really has less room"
    );
    harness.assert_ledger_agrees().await;

    // the key is not readable, and the kept copy is not routable either
    assert!(matches!(
        seam.get_range(whole("photos/2024.jpg"), cancel()).await,
        Err(StorageError::NotFound { .. })
    ));

    // the journal holds the truth about the copy that was never deleted
    let key_name = "photos/2024.jpg".to_owned();
    let states: Vec<String> = harness
        .store
        .catalog()
        .read(move |catalog| {
            catalog.read(|conn| {
                let mut statement = conn.prepare(
                    "SELECT state FROM journal WHERE object_key = ?1 AND op = 'delete' \
                     ORDER BY state",
                )?;
                let rows = statement
                    .query_map(rusqlite::params![key_name], |row| row.get::<_, String>(0))?;
                let mut states = Vec::new();
                for row in rows {
                    states.push(row?);
                }
                Ok(states)
            })
        })
        .await
        .unwrap();
    assert_eq!(
        states,
        vec!["committed".to_owned(), "failed".to_owned()],
        "the reachable delete settled; the unreachable one is open for a sweep"
    );

    // and the ledger the pool would show is a map, not a guess
    let numbers: BTreeMap<String, (u64, u64)> = {
        let mut map = BTreeMap::new();
        for id in harness.fleet.member_ids() {
            map.insert(id.clone(), harness.ledger(&id).await);
        }
        map
    };
    assert_eq!(numbers[CONTROL], (0, 0));
    assert_eq!(numbers[SECOND], (10, 10));
}

/// The store refuses a pool it cannot honour before it routes anything — the construction
/// door the assembly added, kept honest by `StoreError` and not by a panic.
#[tokio::test]
async fn a_pool_missing_an_adapter_is_refused_at_construction() {
    let fleet = Fleet::builder(8)
        .extend([MemberProfile::new(CONTROL).conditional_writes(true)])
        .build();
    let specs = vec![spec(CONTROL)];
    let catalog = CatalogHandle::new(
        PoolCatalog::open_in_memory(PoolMeta::new("test-pool"), NOW - 1_000).unwrap(),
    );
    let mut other = specs.clone();
    other.push(spec("ghost"));

    let builder = FederatedStoreBuilder::new(
        pool(&Shape::default(), other),
        catalog,
        Arc::new(Ledger::of(&specs)),
        Arc::new(Chooser { prefer: CONTROL }),
    );
    let built = builder
        .member(spec(CONTROL), fleet.handle(CONTROL))
        .build(NOW);
    match built {
        Ok(_) => panic!("a pool that names a member with no adapter is not a store"),
        Err(StoreError::MissingStore { member }) => assert_eq!(member, "ghost"),
        Err(other) => panic!("expected MissingStore, got {other}"),
    }
}

// ---------------------------------------------------------------------------
// the day's traffic
// ---------------------------------------------------------------------------

/// Puts and deletes are counted in the transaction that commits them; reads are held
/// in memory and added by the next commit — never a transaction per read.
///
/// Before this wiring, `counters_daily` had no writer at all and `pool analytics`
/// could never fill its history.
#[tokio::test]
async fn traffic_is_counted_in_the_commit_and_reads_ride_the_next_one() {
    let harness = Harness::new(21, Shape::default()).await;
    assert_eq!(harness.traffic(CONTROL).await, (0, 0, 0, 0, 0));

    let seam: &dyn ObjectStore = &harness.store;
    seam.put(creating("docs/a.txt", b"hello"), cancel())
        .await
        .unwrap();
    let (puts, gets, _, written, read) = harness.traffic(CONTROL).await;
    assert_eq!(
        (puts, written),
        (1, 5),
        "the commit counted the put and its bytes"
    );
    assert_eq!((gets, read), (0, 0), "nothing was read yet");

    seam.get_range(whole("docs/a.txt"), cancel()).await.unwrap();
    let (_, gets, _, _, read) = harness.traffic(CONTROL).await;
    assert_eq!(
        (gets, read),
        (0, 0),
        "a read costs no transaction: the count sits in memory"
    );

    // the next commit carries the read, in its own transaction
    seam.put(creating("docs/b.txt", b"world!"), cancel())
        .await
        .unwrap();
    let (puts, gets, _, written, read) = harness.traffic(CONTROL).await;
    assert_eq!((puts, written), (2, 11));
    assert_eq!((gets, read), (1, 5), "the next commit flushed the read");

    seam.delete(DeleteRequest::new(key("docs/a.txt")), cancel())
        .await
        .unwrap();
    let (_, _, deletes, _, _) = harness.traffic(CONTROL).await;
    assert_eq!(deletes, 1, "the delete was counted with its commit");
}

/// Below the snapshot interval nothing reads the counters back into a snapshot — and a
/// clean close flushes what memory still holds.
#[tokio::test]
async fn a_clean_close_flushes_the_reads_that_no_commit_carried() {
    let harness = Harness::new(22, Shape::default()).await;
    let seam: &dyn ObjectStore = &harness.store;
    seam.put(creating("docs/a.txt", b"hello"), cancel())
        .await
        .unwrap();
    seam.get_range(whole("docs/a.txt"), cancel()).await.unwrap();
    assert_eq!(
        harness.traffic(CONTROL).await.1,
        0,
        "still in memory before the close"
    );
    harness.store.close().await.unwrap();
    assert_eq!(
        harness.traffic(CONTROL).await.1,
        1,
        "the clean close added the day's reads to the catalog"
    );
}

// ---------------------------------------------------------------------------
// the control area
// ---------------------------------------------------------------------------

/// A committed operation leaves one signed record in the bucket.
///
/// Before this wiring existed, `ControlArea::write_record` had no production caller:
/// the off-machine copy of the journal was a library with tests and nothing else. The
/// store now records what it commits, one record per operation.
#[tokio::test]
async fn a_committed_put_leaves_a_control_record() {
    let harness = Harness::with_control(11, Shape::default()).await;
    let area = Arc::clone(harness.store.control_area().expect("a control area"));
    assert!(
        area.records_since(0, cancel()).await.unwrap().is_empty(),
        "a fresh area holds no record"
    );

    harness
        .store
        .put(creating("docs/a.txt", b"hello"), cancel())
        .await
        .unwrap();

    let records = area.records_since(0, cancel()).await.unwrap();
    assert_eq!(records.len(), 1, "one record for the operation");
    assert_eq!(
        records[0].rows.len(),
        1,
        "carrying the commit's journal row"
    );
    assert_eq!(records[0].rows[0].object_key, "docs/a.txt");
    assert_eq!(records[0].rows[0].state, JournalState::Committed);

    // a delete is an operation too, and its record carries its own row
    harness
        .store
        .delete(DeleteRequest::new(key("docs/a.txt")), cancel())
        .await
        .unwrap();
    let records = area.records_since(0, cancel()).await.unwrap();
    assert_eq!(records.len(), 2, "one record per committed operation");
    assert!(records[1].seq > records[0].seq, "the chain moves forward");
}

/// The snapshot fires where the document says it does, and again on a clean close.
#[tokio::test]
async fn the_snapshot_interval_and_the_clean_close_both_land_a_snapshot() {
    // the interval is one operation, so the first commit reaches it
    let interval = Shape {
        snapshot_every: 1,
        ..Shape::default()
    };
    let harness = Harness::with_control(12, interval).await;
    let area = Arc::clone(harness.store.control_area().expect("a control area"));
    assert!(area.latest_snapshot(cancel()).await.unwrap().is_none());
    harness
        .store
        .put(creating("docs/a.txt", b"hello"), cancel())
        .await
        .unwrap();
    let snapshot = area
        .latest_snapshot(cancel())
        .await
        .unwrap()
        .expect("the interval fired");
    assert!(snapshot.seq >= 1, "the snapshot is past the first commit");

    // below the threshold nothing fires, and the clean close is what writes it
    let harness = Harness::with_control(13, Shape::default()).await;
    let area = Arc::clone(harness.store.control_area().expect("a control area"));
    harness
        .store
        .put(creating("docs/b.txt", b"hello"), cancel())
        .await
        .unwrap();
    assert!(
        area.latest_snapshot(cancel()).await.unwrap().is_none(),
        "one commit is far below the default interval"
    );
    harness.store.close().await.unwrap();
    assert!(
        area.latest_snapshot(cancel()).await.unwrap().is_some(),
        "a clean close writes the snapshot"
    );
}
