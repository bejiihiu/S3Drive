//! What a federated listing and a copy answer, against the fake provider fleet.
//!
//! The fleet is a dev-dependency rather than a local mock on purpose: a member that lies
//! (ignores conditions, goes offline, serves wrong bytes) is what a listing must never
//! consult and what a copy must survive, and `s3drive-fault-tests` already knows how to be
//! that member deterministically. Two things every test here leans on:
//!
//! - the **call log** of every member, so "the listing asked nobody" and "the copy moved
//!   bytes server-side" are assertions about what really happened, not about what the code
//!   intended;
//! - a **counting chooser**, so "no placement decision was taken" is a number and not a
//!   comment.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use s3drive_capacity::{CapacityError, CapacityPolicy, MemberCapacity, PoolLimits, PoolMember};
use s3drive_catalog::federation::objects::{self, CommittedLocation, CommittedPut};
use s3drive_catalog::federation::{
    LocationRole, LocationState, ObjectOrigin, PoolCatalog, PoolMeta,
};
use s3drive_core::{ChecksumAlgorithm, ObjectKey, WriteCondition};
use s3drive_fault_tests::fleet::{FakeMember, Fleet, MemberProfile, Method};
use s3drive_federation::{
    CapacitySource, CatalogHandle, FederatedStore, FederatedStoreBuilder, StoreError, listing,
};
use s3drive_pool::{
    ConditionalWriteSupport, Endpoint, FilterMask, HostPolicy, MemberHealth, MemberId,
    MemberLifecycle, MemberSet, MemberSpec, MetadataPolicy, Placement, PlacementCandidate,
    PlacementDecision, PlacementError, PlacementRequest, Pool, PoolId, ProviderKind,
};
use s3drive_storage::{CopyRequest, ListPageOutcome, ListRequest, StorageError};
use tokio_util::sync::CancellationToken;

const CONTROL: &str = "aws";

/// A pool over fleet members, the catalog it lists from and writes through, and the fleet
/// itself so a test can read a member's call log back.
struct Harness {
    fleet: Fleet,
    store: FederatedStore,
    chooser: Arc<CountingChooser>,
}

impl Harness {
    async fn new(seed: u64, target: &'static str) -> Self {
        let fleet = Fleet::builder(seed).extend(members()).build();
        let specs: Vec<MemberSpec> = fleet.member_ids().iter().map(|id| spec(id)).collect();

        let catalog = catalog_handle();
        register_members(&catalog, specs.clone()).await;

        let chooser = Arc::new(CountingChooser::new(target));
        let mut builder = FederatedStoreBuilder::new(
            pool(specs.clone()),
            catalog,
            Arc::new(Ledger::of(&specs)),
            chooser.clone(),
        );
        for (id, store) in fleet.stores() {
            builder = builder.member(spec(&id), store);
        }
        // every fixture row in this file is stamped 2_000, so the store opens at the same instant
        let store = builder.build(2_000).unwrap();
        Self {
            fleet,
            store,
            chooser,
        }
    }

    fn member(&self, id: &str) -> &FakeMember {
        self.fleet.member(id)
    }

    /// Bytes on a member plus the catalog rows that point at them: what a completed put
    /// leaves behind.
    async fn seed(&self, key: &str, bytes: &[u8], copies: &[(&str, LocationRole)]) -> u64 {
        let mut put = CommittedPut::new(key, bytes.len() as u64, ObjectOrigin::Created, 2_000);
        put.copies_expected = copies.len() as u8;
        for (member, role) in copies {
            let etag = self.member(member).put_external(key, bytes);
            put.locations.push(location(
                member,
                key,
                *role,
                Some(etag),
                Some(bytes.len() as u64),
            ));
        }
        commit(self.store.catalog(), put).await
    }

    /// A live object whose bytes are not on the member any more: the file exists in the
    /// namespace, and only a read will tell the truth about its copies.
    async fn seed_without_bytes(&self, key: &str, size: u64, member: &str) -> u64 {
        let mut put = CommittedPut::new(key, size, ObjectOrigin::Created, 2_000);
        put.locations
            .push(location(member, key, LocationRole::Primary, None, None));
        commit(self.store.catalog(), put).await
    }

    /// A key the catalog knows and has marked deleted.
    async fn tombstone(&self, key: &str) {
        let owned = key.to_owned();
        self.store
            .catalog()
            .write(move |tx| {
                objects::commit_delete(tx, &owned, &WriteCondition::Unconditional, 3_000)
                    .map_err(StoreError::from)
            })
            .await
            .unwrap();
    }

    /// Every page of one listing, with a hard cap so a broken cursor fails the test instead
    /// of hanging it.
    async fn walk(
        &self,
        prefix: &str,
        delimiter: Option<&str>,
        max_keys: u32,
    ) -> Vec<ListPageOutcome> {
        let mut pages = Vec::new();
        let mut token: Option<String> = None;
        for _ in 0..20 {
            let page = listing::list_page(
                &self.store,
                ListRequest {
                    prefix: prefix.to_owned(),
                    delimiter: delimiter.map(str::to_owned),
                    max_keys,
                    continuation_token: token.clone(),
                },
                cancel(),
            )
            .await
            .unwrap();
            let next = page.next_continuation_token.clone();
            pages.push(page);
            match next {
                Some(_) => {}
                None => return pages,
            }
            token = next;
        }
        panic!("a listing that never ended: {} pages", pages.len());
    }
}

/// Placement that picks a named member and counts how often it was asked.
///
/// A count is the honest form of "no placement decision was taken": a copy of a key the
/// catalog does not know must fail before anybody chooses a member, and `0` says so.
struct CountingChooser {
    target: &'static str,
    calls: AtomicUsize,
}

impl CountingChooser {
    fn new(target: &'static str) -> Self {
        Self {
            target,
            calls: AtomicUsize::new(0),
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl Placement for CountingChooser {
    fn choose(
        &self,
        _request: &PlacementRequest<'_>,
        candidates: &[PlacementCandidate],
    ) -> Result<PlacementDecision, PlacementError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        candidates
            .iter()
            .find(|candidate| candidate.id.as_str() == self.target)
            .or_else(|| candidates.first())
            .map(|candidate| PlacementDecision::in_place(candidate.id.clone()))
            .ok_or(PlacementError::NoCandidate {
                reason: FilterMask::EMPTY,
                considered: 0,
            })
    }
}

/// The catalog's capacity arithmetic, over the members the pool describes.
///
/// A real mount reads these rows from the pool catalog's ledger; a test that is about
/// listing and copying only needs them to exist, with a limit, so admission has a budget.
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

/// Both members honour conditions, so both are write-eligible: the interesting question
/// here is where a copy lands, not whether a member may take it.
fn members() -> Vec<MemberProfile> {
    vec![
        MemberProfile::new("aws")
            .domain("aws-production")
            .conditional_writes(true)
            .multipart(true)
            .copy(true)
            .checksums(vec![ChecksumAlgorithm::Sha256]),
        MemberProfile::new("b2")
            .domain("backblaze-account")
            .conditional_writes(true)
            .multipart(true)
            .copy(true),
    ]
}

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
    spec.conditional_writes = ConditionalWriteSupport::Confirmed;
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

fn location(
    member: &str,
    key: &str,
    role: LocationRole,
    etag: Option<String>,
    size: Option<u64>,
) -> CommittedLocation {
    let mut location = CommittedLocation::new(member, key, role);
    location.member_etag = etag;
    location.member_size = size;
    location.state = LocationState::Present;
    location
}

async fn commit(catalog: &CatalogHandle, put: CommittedPut) -> u64 {
    catalog
        .write(move |tx| objects::commit_put(tx, put).map_err(StoreError::from))
        .await
        .unwrap()
        .version
}

/// `locations.member_id` is a foreign key into `members`, and nothing in the crates writes
/// those rows yet, so a test that wants a routable catalog has to.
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

fn cancel() -> CancellationToken {
    CancellationToken::new()
}

/// The keys one page reported, entries and collapsed prefixes together, in the page's own
/// order.
fn units(page: &ListPageOutcome) -> Vec<String> {
    let mut units: Vec<String> = page
        .entries
        .iter()
        .map(|entry| entry.key.as_str().to_owned())
        .collect();
    units.extend(page.common_prefixes.iter().cloned());
    units
}

// ---------------------------------------------------------------------------
// listing
// ---------------------------------------------------------------------------

/// An empty pool lists an empty page, and the seam's own validation still runs first.
#[tokio::test]
async fn an_empty_catalog_lists_one_empty_page() {
    let harness = Harness::new(1, CONTROL).await;

    let page = listing::list_page(&harness.store, ListRequest::default(), cancel())
        .await
        .unwrap();
    assert!(page.entries.is_empty());
    assert!(page.common_prefixes.is_empty());
    assert!(!page.is_truncated);
    assert_eq!(page.next_continuation_token, None);

    let too_many = ListRequest {
        max_keys: 0,
        ..ListRequest::default()
    };
    assert!(matches!(
        listing::list_page(&harness.store, too_many, cancel()).await,
        Err(StorageError::InvalidRequest(_))
    ));
}

/// A delimiter turns a directory into one common prefix, and a prefix keeps the page inside
/// one directory: this is what a first-level listing looks like, not a thousand files.
#[tokio::test]
async fn a_delimiter_collapses_a_directory_into_prefixes() {
    let harness = Harness::new(2, CONTROL).await;
    for key in [
        "photos/a.jpg",
        "photos/b.jpg",
        "photos/2024/c.jpg",
        "docs/d.txt",
        "top.txt",
    ] {
        harness
            .seed(key, b"x", &[("aws", LocationRole::Primary)])
            .await;
    }

    let pages = harness.walk("", Some("/"), 100).await;
    let page = &pages[0];
    assert_eq!(pages.len(), 1);
    assert_eq!(
        units(page),
        vec![
            "top.txt".to_owned(),
            "docs/".to_owned(),
            "photos/".to_owned()
        ],
        "one file at the root, then the directories, ordered by key"
    );
    assert_eq!(
        page.common_prefixes,
        vec!["docs/".to_owned(), "photos/".to_owned()],
        "the directories, and no files"
    );

    // inside one directory: the files it holds plus the one directory below it
    let pages = harness.walk("photos/", Some("/"), 100).await;
    let page = &pages[0];
    let keys: Vec<&str> = page
        .entries
        .iter()
        .map(|entry| entry.key.as_str())
        .collect();
    assert_eq!(keys, vec!["photos/a.jpg", "photos/b.jpg"]);
    assert_eq!(page.common_prefixes, vec!["photos/2024/".to_owned()]);
    assert!(page.entries.iter().all(|entry| entry.size == 1));
    assert!(
        page.entries
            .iter()
            .all(|entry| entry.revision.etag.as_ref().map(|etag| etag.as_str()) == Some("\"p1\"")),
        "every entry carries the pool revision, not a member etag"
    );
}

/// A page that lands exactly on `max_keys` is the whole listing; one more key makes the page
/// truncated and hands out the last key as the cursor.
#[tokio::test]
async fn a_page_boundary_lands_exactly_on_max_keys() {
    let harness = Harness::new(3, CONTROL).await;
    for index in 0..4 {
        let key = format!("k{index}");
        harness
            .seed(&key, b"x", &[("aws", LocationRole::Primary)])
            .await;
    }

    let page = listing::list_page(
        &harness.store,
        ListRequest {
            prefix: String::new(),
            delimiter: None,
            max_keys: 4,
            continuation_token: None,
        },
        cancel(),
    )
    .await
    .unwrap();
    assert_eq!(page.entries.len(), 4);
    assert!(!page.is_truncated, "four keys fit four slots");
    assert_eq!(page.next_continuation_token, None);

    let extra = format!("k{}", 4);
    harness
        .seed(&extra, b"x", &[("aws", LocationRole::Primary)])
        .await;
    let page = listing::list_page(
        &harness.store,
        ListRequest {
            prefix: String::new(),
            delimiter: None,
            max_keys: 4,
            continuation_token: None,
        },
        cancel(),
    )
    .await
    .unwrap();
    assert_eq!(page.entries.len(), 4);
    assert!(page.is_truncated);
    assert_eq!(
        page.next_continuation_token,
        Some(format!("{}k3", listing::TOKEN_PREFIX)),
        "the cursor is the last key the page returned"
    );
}

/// Three pages over one catalog, with keys inserted between two of them: the cursor is a
/// key, so nothing is repeated and nothing already returned is skipped.
#[tokio::test]
async fn a_walk_survives_an_insert_between_two_pages() {
    let harness = Harness::new(4, CONTROL).await;
    for index in 1..=6 {
        let key = format!("a{index}");
        harness
            .seed(&key, b"x", &[("aws", LocationRole::Primary)])
            .await;
    }

    let first = listing::list_page(
        &harness.store,
        ListRequest {
            prefix: String::new(),
            delimiter: None,
            max_keys: 2,
            continuation_token: None,
        },
        cancel(),
    )
    .await
    .unwrap();
    assert_eq!(units(&first), vec!["a1", "a2"]);

    // one key behind the cursor, one in front of it
    harness
        .seed("a0", b"x", &[("aws", LocationRole::Primary)])
        .await;
    harness
        .seed("a25", b"x", &[("aws", LocationRole::Primary)])
        .await;

    let mut seen = units(&first);
    let mut token = first.next_continuation_token.clone();
    let mut pages = 1;
    while let Some(next) = token {
        let page = listing::list_page(
            &harness.store,
            ListRequest {
                prefix: String::new(),
                delimiter: None,
                max_keys: 2,
                continuation_token: Some(next),
            },
            cancel(),
        )
        .await
        .unwrap();
        seen.extend(units(&page));
        token = page.next_continuation_token.clone();
        pages += 1;
        assert!(pages < 10, "the walk must end");
    }

    assert_eq!(
        pages, 4,
        "a1..a6 and a2.5 at two per page, a0 behind the cursor"
    );
    let mut unique = seen.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(unique.len(), seen.len(), "no key came back twice: {seen:?}");
    for key in ["a3", "a4", "a5", "a6"] {
        assert!(seen.iter().any(|unit| unit == key), "{key} was skipped");
    }
    assert_eq!(
        seen.iter().filter(|unit| *unit == "a25").count(),
        1,
        "a key inserted in front of the cursor is seen once"
    );
    assert!(
        !seen.iter().any(|unit| unit == "a0"),
        "a key inserted behind the cursor belongs to a later listing, not this walk"
    );
}

/// Two listings of an unchanged catalog are the same pages, key for key.
#[tokio::test]
async fn two_listings_of_an_unchanged_catalog_agree() {
    let harness = Harness::new(5, CONTROL).await;
    for key in ["one", "two", "three"] {
        harness
            .seed(key, b"x", &[("aws", LocationRole::Primary)])
            .await;
    }
    let first = harness.walk("", None, 2).await;
    let second = harness.walk("", None, 2).await;
    assert_eq!(first.len(), second.len());
    for (left, right) in first.iter().zip(second.iter()) {
        assert_eq!(units(left), units(right));
        assert_eq!(left.next_continuation_token, right.next_continuation_token);
    }
}

/// A tombstone is not a file: the catalog keeps the row so "never existed" stays tellable
/// apart from "deleted", and the listing shows neither.
#[tokio::test]
async fn a_tombstone_is_not_listed() {
    let harness = Harness::new(6, CONTROL).await;
    harness
        .seed("alive", b"x", &[("aws", LocationRole::Primary)])
        .await;
    harness
        .seed("gone", b"x", &[("aws", LocationRole::Primary)])
        .await;
    harness.tombstone("gone").await;

    let pages = harness.walk("", None, 10).await;
    assert_eq!(units(&pages[0]), vec!["alive"]);
}

/// A key the catalog does not know never appears, whatever is sitting in a member's bucket.
#[tokio::test]
async fn a_key_the_catalog_does_not_know_is_not_listed() {
    let harness = Harness::new(7, CONTROL).await;
    harness
        .seed("known", b"x", &[("aws", LocationRole::Primary)])
        .await;
    harness.member("aws").put_external("unknown", b"bytes");

    let pages = harness.walk("", None, 10).await;
    assert_eq!(units(&pages[0]), vec!["known"]);
}

/// An object whose copies are all gone is still a file in the namespace: the listing says it
/// exists and a read is what tells the truth about the bytes.
#[tokio::test]
async fn an_object_with_no_readable_copy_still_lists() {
    let harness = Harness::new(8, CONTROL).await;
    let version = harness.seed_without_bytes("orphan", 42, "aws").await;
    assert_eq!(version, 1);
    assert_eq!(harness.member("aws").object("orphan"), None);

    let pages = harness.walk("", None, 10).await;
    let entry = &pages[0].entries[0];
    assert_eq!(entry.key.as_str(), "orphan");
    assert_eq!(entry.size, 42);
}

/// A cursor this store did not issue, and a well-formed cursor naming a key this pool never
/// held, are both refused: "start over" is an endless listing.
#[tokio::test]
async fn a_foreign_token_is_refused() {
    let harness = Harness::new(9, CONTROL).await;
    harness
        .seed("here", b"x", &[("aws", LocationRole::Primary)])
        .await;

    for token in ["repeat-token", "", "fed1:"] {
        let refused = listing::list_page(
            &harness.store,
            ListRequest {
                prefix: String::new(),
                delimiter: None,
                max_keys: 10,
                continuation_token: Some(token.to_owned()),
            },
            cancel(),
        )
        .await;
        assert!(
            matches!(refused, Err(StorageError::InvalidRequest(_))),
            "{token:?} must be refused, got {refused:?}"
        );
    }

    let foreign = format!("{}never-written", listing::TOKEN_PREFIX);
    let refused = listing::list_page(
        &harness.store,
        ListRequest {
            prefix: String::new(),
            delimiter: None,
            max_keys: 10,
            continuation_token: Some(foreign),
        },
        cancel(),
    )
    .await;
    assert!(
        matches!(refused, Err(StorageError::InvalidRequest(_))),
        "a cursor naming no row of this pool must be refused, got {refused:?}"
    );
}

/// A page is a catalog question: no member is asked for one, ever.
#[tokio::test]
async fn a_listing_asks_no_member_anything() {
    let harness = Harness::new(10, CONTROL).await;
    for key in ["photos/a.jpg", "photos/b.jpg", "docs/c.txt"] {
        harness
            .seed(key, b"x", &[("aws", LocationRole::Primary)])
            .await;
    }
    let asked_before = harness.fleet.total_requests();

    harness.walk("", Some("/"), 2).await;
    harness.walk("photos/", None, 1).await;

    assert_eq!(
        harness.fleet.total_requests(),
        asked_before,
        "listing is a catalog read; a member call would be a merge of foreign namespaces"
    );
    assert!(harness.member("aws").calls().is_empty());
    assert!(harness.member("b2").calls().is_empty());
}

// ---------------------------------------------------------------------------
// copy
// ---------------------------------------------------------------------------

/// A page that ends on a common prefix does not report that prefix again on the next page:
/// the group's remaining keys are consumed for free, and the cursor remembers it sits inside
/// a group it already reported.
#[tokio::test]
async fn a_page_that_ends_on_a_prefix_does_not_repeat_it() {
    let harness = Harness::new(16, CONTROL).await;
    for index in 0..5 {
        let key = format!("dir/file{index}");
        harness
            .seed(&key, b"x", &[("aws", LocationRole::Primary)])
            .await;
    }
    harness
        .seed("other.txt", b"x", &[("aws", LocationRole::Primary)])
        .await;

    let pages = harness.walk("", Some("/"), 1).await;
    assert_eq!(pages.len(), 2, "one directory then one file");
    assert_eq!(units(&pages[0]), vec!["dir/".to_owned()]);
    assert_eq!(units(&pages[1]), vec!["other.txt".to_owned()]);
    let mut seen: Vec<String> = pages.iter().flat_map(units).collect();
    seen.sort();
    seen.dedup();
    let total: usize = pages.iter().map(|page| units(page).len()).sum();
    assert_eq!(seen.len(), total, "no unit came back twice");
}

/// A cursor that sits inside a collapsed group means that group was already reported, so
/// resuming there does not hand the same common prefix out twice.
///
/// A walk this store minted never lands mid-group (the remaining keys of a group are consumed
/// for free before a page may stop), but a cursor is only checked against the catalog, so a
/// caller can hand back any key it was given. The rule is about the cursor, not about who
/// wrote it.
#[tokio::test]
async fn a_cursor_inside_a_group_does_not_repeat_its_prefix() {
    let harness = Harness::new(17, CONTROL).await;
    for index in 0..3 {
        let key = format!("dir/file{index}");
        harness
            .seed(&key, b"x", &[("aws", LocationRole::Primary)])
            .await;
    }
    harness
        .seed("other.txt", b"x", &[("aws", LocationRole::Primary)])
        .await;

    let page = listing::list_page(
        &harness.store,
        ListRequest {
            prefix: String::new(),
            delimiter: Some("/".to_owned()),
            max_keys: 10,
            continuation_token: Some(format!("{}dir/file1", listing::TOKEN_PREFIX)),
        },
        cancel(),
    )
    .await
    .unwrap();
    assert_eq!(
        units(&page),
        vec!["other.txt".to_owned()],
        "the directory was already reported above this cursor"
    );
}

/// A copy inside one member's bucket still travels through this process: the store never asks
/// a member to copy server-side (`CopyObject` is a fact about one bucket, and a pool has
/// several), so one read of the source and one write of the destination is the whole story —
/// and the write is the same `write::put` any other put takes.
#[tokio::test]
async fn a_copy_inside_one_member_reads_and_writes() {
    let harness = Harness::new(11, "b2").await;
    harness
        .seed(
            "photos/a.jpg",
            b"real bytes",
            &[("b2", LocationRole::Primary)],
        )
        .await;

    let outcome = listing::copy(
        &harness.store,
        CopyRequest::new(
            ObjectKey::new("photos/a.jpg").unwrap(),
            ObjectKey::new("photos/b.jpg").unwrap(),
        ),
        cancel(),
    )
    .await
    .unwrap();
    assert_eq!(outcome.key.as_str(), "photos/b.jpg");
    assert_eq!(
        outcome.revision.etag.map(|etag| etag.as_str().to_owned()),
        Some("\"p1\"".to_owned()),
        "a copy is a new object at its first pool revision"
    );

    assert_eq!(
        harness.member("b2").object("photos/b.jpg").as_deref(),
        Some(&b"real bytes"[..]),
        "the bytes are on the member the write chose"
    );
    let calls = harness.member("b2").calls();
    let reads = calls
        .iter()
        .filter(|call| call.method == Method::GetRange)
        .count();
    let writes = calls
        .iter()
        .filter(|call| call.method == Method::Put)
        .count();
    assert_eq!(reads, 1, "the source was read exactly once");
    assert_eq!(writes, 1, "the destination was written exactly once");
    assert!(
        calls.iter().all(|call| call.method != Method::Copy),
        "no member is asked to copy: there is no single bucket for this store"
    );
    assert!(
        harness.member("aws").calls().is_empty(),
        "nothing that holds no copy of the source is touched"
    );

    let (row, locations) = catalog_rows(&harness, "photos/b.jpg").await;
    let row = row.expect("the copy is in the catalog");
    assert_eq!(row.version, 1);
    assert_eq!(row.size, 10);
    assert_eq!(row.copies_expected, 1);
    assert_eq!(locations.len(), 1);
    assert_eq!(locations[0].member_id, "b2");
    assert_eq!(locations[0].physical_key, "photos/b.jpg");
    assert_eq!(locations[0].role, LocationRole::Primary);
    assert_eq!(locations[0].state, LocationState::Unverified);
    assert!(
        locations[0].member_etag.is_some(),
        "the member's own etag is recorded"
    );
}

/// A copy across two members reads the source through the read path and writes the
/// destination where placement put it — there is no server-side copy between providers.
#[tokio::test]
async fn a_copy_across_members_reads_and_writes() {
    let harness = Harness::new(12, "b2").await;
    harness
        .seed(
            "docs/a.txt",
            b"nine bytes",
            &[("aws", LocationRole::Primary)],
        )
        .await;

    let outcome = listing::copy(
        &harness.store,
        CopyRequest::new(
            ObjectKey::new("docs/a.txt").unwrap(),
            ObjectKey::new("docs/b.txt").unwrap(),
        ),
        cancel(),
    )
    .await
    .unwrap();
    assert_eq!(outcome.key.as_str(), "docs/b.txt");
    assert_eq!(harness.chooser.calls(), 1, "a new key is placed once");

    assert_eq!(
        harness.member("b2").object("docs/b.txt").as_deref(),
        Some(&b"nine bytes"[..]),
        "the destination landed on the member placement chose"
    );
    assert_eq!(
        harness.member("aws").object("docs/b.txt"),
        None,
        "the destination is not also on the source's member"
    );
    assert!(
        harness
            .member("aws")
            .calls()
            .iter()
            .any(|call| call.method == Method::GetRange),
        "the source copy was read"
    );
    assert!(
        harness
            .member("aws")
            .calls()
            .iter()
            .all(|call| call.method != Method::Copy),
        "a bucket is never asked to copy from another bucket"
    );

    let (row, locations) = catalog_rows(&harness, "docs/b.txt").await;
    assert_eq!(row.expect("the copy is in the catalog").version, 1);
    assert_eq!(locations.len(), 1);
    assert_eq!(locations[0].member_id, "b2");
}

/// A `CreateNew` copy onto a live destination is refused before anything is touched: no
/// byte, no stream, no new revision, and the destination keeps its bytes.
#[tokio::test]
async fn a_copy_onto_a_live_destination_is_refused() {
    let harness = Harness::new(13, CONTROL).await;
    harness
        .seed(
            "source.txt",
            b"new bytes",
            &[("aws", LocationRole::Primary)],
        )
        .await;
    let version = harness
        .seed(
            "target.txt",
            b"old bytes",
            &[("aws", LocationRole::Primary)],
        )
        .await;
    let asked_before = harness.fleet.total_requests();

    let mut request = CopyRequest::new(
        ObjectKey::new("source.txt").unwrap(),
        ObjectKey::new("target.txt").unwrap(),
    );
    request.condition = WriteCondition::CreateNew;
    let refused = listing::copy(&harness.store, request, cancel()).await;

    assert!(
        matches!(refused, Err(StorageError::PreconditionFailed)),
        "a create-new copy must not replace a live object, got {refused:?}"
    );
    assert_eq!(
        harness.member("aws").object("target.txt").as_deref(),
        Some(&b"old bytes"[..]),
        "the destination still holds what it held"
    );
    assert_eq!(
        harness.fleet.total_requests(),
        asked_before,
        "the refusal is a catalog answer, not a write that was undone"
    );
    let (row, _) = catalog_rows(&harness, "target.txt").await;
    assert_eq!(row.expect("target is live").version, version);
}

/// A copy of a key the catalog does not know is `NotFound`, and nobody is asked to place it.
#[tokio::test]
async fn a_copy_of_a_missing_source_is_absent_without_a_placement() {
    let harness = Harness::new(14, CONTROL).await;
    let asked_before = harness.fleet.total_requests();

    let missing = listing::copy(
        &harness.store,
        CopyRequest::new(
            ObjectKey::new("no/such/file").unwrap(),
            ObjectKey::new("copy").unwrap(),
        ),
        cancel(),
    )
    .await;

    assert!(
        matches!(missing, Err(StorageError::NotFound { .. })),
        "a missing source is absent, got {missing:?}"
    );
    assert_eq!(
        harness.chooser.calls(),
        0,
        "a source the catalog does not know is not placed anywhere"
    );
    assert_eq!(harness.fleet.total_requests(), asked_before);
}

/// An overwrite goes back to the destination's current primary, not wherever placement would
/// send a new object: moving a live key would invalidate the revision every open handle has.
#[tokio::test]
async fn a_copy_over_a_live_destination_keeps_its_member() {
    let harness = Harness::new(15, "b2").await;
    harness
        .seed(
            "source.txt",
            b"source bytes",
            &[("aws", LocationRole::Primary)],
        )
        .await;
    harness
        .seed(
            "target.txt",
            b"old bytes",
            &[("aws", LocationRole::Primary)],
        )
        .await;
    let asked_before = harness.chooser.calls();

    let mut request = CopyRequest::new(
        ObjectKey::new("source.txt").unwrap(),
        ObjectKey::new("target.txt").unwrap(),
    );
    request.condition = WriteCondition::MatchRevision(s3drive_federation::revision::revision_of(1));
    let outcome = listing::copy(&harness.store, request, cancel())
        .await
        .unwrap();

    assert_eq!(
        harness.chooser.calls(),
        asked_before,
        "an overwrite is not a placement decision"
    );
    assert_eq!(
        outcome.revision.etag.map(|etag| etag.as_str().to_owned()),
        Some("\"p2\"".to_owned()),
        "new content, so the revision moves"
    );
    assert_eq!(
        harness.member("aws").object("target.txt").as_deref(),
        Some(&b"source bytes"[..]),
        "the bytes came back to the member that already held the key"
    );
    assert_eq!(harness.member("b2").object("target.txt"), None);
}

/// The two rows a key has, read straight from the catalog: what a copy committed.
async fn catalog_rows(
    harness: &Harness,
    key: &str,
) -> (
    Option<s3drive_catalog::federation::ObjectRow>,
    Vec<s3drive_catalog::federation::LocationRow>,
) {
    let lookup = key.to_owned();
    harness
        .store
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
