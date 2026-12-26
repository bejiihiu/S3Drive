//! What the recovery pass decides, against the fake provider fleet and a real catalog.
//!
//! The shape is the same as `tests/read.rs`: a catalog in memory, a pool over fleet
//! members, and a store. On top of it a fixture seeds *intents* — the rows a crash leaves
//! behind — plus the bytes a member actually holds, because those two halves are the whole
//! input of the pass. Every test then runs [`recovery::recover`] and asserts on the report
//! and on the catalog rows it left.
//!
//! The member is always asked one question, `head(dst_member, dst_physical)`, so a test
//! controls the answer by writing the key to the fleet (bytes landed) or not (nothing
//! landed). Reachability is the store's observed runtime state, set with `set_health`.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::sync::Arc;

use rusqlite::OptionalExtension as _;
use rusqlite::params;
use s3drive_capacity::{CapacityError, CapacityPolicy, PoolLimits, PoolMember};
use s3drive_catalog::federation::journal::{self, NewIntent};
use s3drive_catalog::federation::multipart::{self, MultipartBegin};
use s3drive_catalog::federation::objects::{self, CommittedLocation, CommittedPut};
use s3drive_catalog::federation::{
    JournalOp, JournalRow, JournalState, LocationRole, LocationRow, MultipartRow, ObjectOrigin,
    ObjectRow, PoolCatalog, PoolMeta,
};
use s3drive_core::{ObjectKey, WriteCondition};
use s3drive_fault_tests::fleet::{FakeMember, Fleet, MemberProfile};
use s3drive_federation::recovery::{self, Decision, RecoveryReport};
use s3drive_federation::{
    CapacitySource, CatalogHandle, FederatedStore, FederatedStoreBuilder, StoreError,
};
use s3drive_pool::{
    Endpoint, HostPolicy, MemberHealth, MemberId, MemberSet, MemberSpec, MetadataPolicy, Placement,
    PlacementCandidate, PlacementDecision, PlacementError, PlacementRequest, Pool, PoolId,
    ProviderKind,
};
use s3drive_storage::{CreateMultipartRequest, ObjectStore};
use tokio_util::sync::CancellationToken;

/// When the fixture's intents were written.
const NOW: u64 = 1_000_000;
/// The freshness window recovery passes as `now - grace`.
const GRACE: u64 = 60_000;
/// A run long after `NOW`, so every intent is outside the live window.
const LATER: u64 = NOW + 10 * GRACE;

const CONTROL: &str = "aws";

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
        // the store is opened at the fixture's own clock, the same instant its intents carry
        let store = builder.build(NOW).unwrap();
        Self { fleet, store }
    }

    async fn two(seed: u64) -> Self {
        Self::new(seed, two_members()).await
    }

    fn member(&self, id: &str) -> &FakeMember {
        self.fleet.member(id)
    }

    async fn run_at(&self, now_ms: u64) -> RecoveryReport {
        recovery::recover(
            &self.store,
            now_ms - GRACE,
            now_ms,
            CancellationToken::new(),
        )
        .await
        .unwrap()
    }

    async fn seed(&self, intent: NewIntent) -> u64 {
        self.store
            .catalog()
            .write(move |tx| {
                journal::begin_intent(tx, intent, NOW)
                    .map_err(|error| StoreError::CatalogTask(error.to_string()))
            })
            .await
            .unwrap()
    }

    /// A claim the dead writer left behind. Written straight into `reservations` because
    /// the ledger's `reserve` needs `&mut PoolCatalog` and the store keeps it behind a
    /// mutex; the recovery pass only ever reads `seq`/`object_key`, which this sets.
    async fn claim(&self, member: &str, key: &str, bytes: u64, seq: u64) {
        self.claim_at(member, key, bytes, seq, NOW).await;
    }

    /// The same, with the claim's own `touched_at_ms`: a future stamp is how a claim
    /// whose writer used a skewed clock looks to the ledger.
    async fn claim_at(&self, member: &str, key: &str, bytes: u64, seq: u64, touched_at: u64) {
        let member = member.to_owned();
        let key = key.to_owned();
        self.store
            .catalog()
            .write(move |tx| {
                tx.execute(
                    "INSERT INTO reservations(id, member_id, object_key, seq, bytes,
                         created_at_ms, touched_at_ms)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                    params![
                        format!("claim-{seq}"),
                        member,
                        key,
                        i64::try_from(seq).unwrap(),
                        i64::try_from(bytes).unwrap(),
                        i64::try_from(NOW).unwrap(),
                        i64::try_from(touched_at).unwrap(),
                    ],
                )?;
                Ok(())
            })
            .await
            .unwrap();
    }

    /// The ids of the claims still in the ledger, in id order.
    async fn claims(&self) -> Vec<String> {
        self.store
            .catalog()
            .read(|catalog| {
                catalog.read(|conn| {
                    let mut statement = conn.prepare("SELECT id FROM reservations ORDER BY id")?;
                    let rows = statement.query_map([], |row| row.get::<_, String>(0))?;
                    let mut ids = Vec::new();
                    for id in rows {
                        ids.push(id?);
                    }
                    Ok(ids)
                })
            })
            .await
            .unwrap()
    }

    async fn commit(&self, put: CommittedPut) {
        self.store
            .catalog()
            .write(move |tx| objects::commit_put(tx, put).map_err(StoreError::from))
            .await
            .unwrap();
    }

    async fn begin_multipart(
        &self,
        upload_key: &str,
        object_key: &str,
        member: &str,
        physical: &str,
        bytes: u64,
    ) {
        let upload_key = upload_key.to_owned();
        let object_key = object_key.to_owned();
        let member = member.to_owned();
        let physical = physical.to_owned();
        self.store
            .catalog()
            .write(move |tx| {
                multipart::multipart_begin(
                    tx,
                    MultipartBegin::new(&upload_key, &object_key, &member, &physical, bytes),
                    NOW,
                )
                .map(|_| ())
                .map_err(|error| StoreError::CatalogTask(error.to_string()))
            })
            .await
            .unwrap();
    }

    async fn journal(&self, seq: u64) -> JournalRow {
        self.store
            .catalog()
            .read(move |catalog| {
                catalog.read(|conn| {
                    let mut statement = conn.prepare("SELECT * FROM journal WHERE seq = ?1")?;
                    let mut rows = statement.query(params![i64::try_from(seq).unwrap()])?;
                    let row = rows.next()?.expect("the journal row is still there");
                    JournalRow::from_row(row)
                })
            })
            .await
            .unwrap()
    }

    async fn object(&self, key: &str) -> Option<ObjectRow> {
        let key = key.to_owned();
        self.store
            .catalog()
            .read(move |catalog| catalog.read(|conn| objects::object_get(conn, &key)))
            .await
            .unwrap()
    }

    async fn locations(&self, key: &str) -> Vec<LocationRow> {
        let key = key.to_owned();
        self.store
            .catalog()
            .read(move |catalog| catalog.read(|conn| objects::locations_of(conn, &key)))
            .await
            .unwrap()
    }

    async fn multipart_row(&self, upload_key: &str) -> Option<MultipartRow> {
        let upload_key = upload_key.to_owned();
        self.store
            .catalog()
            .read(move |catalog| catalog.read(|conn| multipart::multipart_get(conn, &upload_key)))
            .await
            .unwrap()
    }

    async fn reservations_for(&self, key: &str) -> u64 {
        let key = key.to_owned();
        self.count(
            "SELECT COUNT(*) FROM reservations WHERE object_key = ?1",
            Some(key),
        )
        .await
    }

    async fn total_reservations(&self) -> u64 {
        self.count("SELECT COUNT(*) FROM reservations", None).await
    }

    async fn indexed_used(&self, member: &str) -> u64 {
        let member = member.to_owned();
        self.store
            .catalog()
            .read(move |catalog| {
                catalog.read(|conn| {
                    let stored: Option<i64> = conn
                        .query_row(
                            "SELECT indexed_used FROM capacity WHERE member_id = ?1",
                            params![member],
                            |row| row.get(0),
                        )
                        .optional()?;
                    Ok(stored.unwrap_or(0))
                })
            })
            .await
            .unwrap()
            .try_into()
            .unwrap()
    }

    async fn pool_seq(&self) -> u64 {
        self.store
            .catalog()
            .read(|catalog| {
                catalog.read(|conn| {
                    let seq: i64 =
                        conn.query_row("SELECT seq FROM pool_state WHERE id = 1", [], |row| {
                            row.get(0)
                        })?;
                    Ok(seq)
                })
            })
            .await
            .unwrap()
            .try_into()
            .unwrap()
    }

    async fn count(&self, sql: &'static str, key: Option<String>) -> u64 {
        self.store
            .catalog()
            .read(move |catalog| {
                catalog.read(|conn| {
                    let count: i64 = match key {
                        Some(key) => conn.query_row(sql, params![key], |row| row.get(0))?,
                        None => conn.query_row(sql, [], |row| row.get(0))?,
                    };
                    Ok(count)
                })
            })
            .await
            .unwrap()
            .try_into()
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

/// A `place` intent: bytes about to go to `physical` on `member`.
fn place(key: &str, member: &str, physical: &str, bytes: u64) -> NewIntent {
    NewIntent::new(JournalOp::Place, key)
        .destination(member)
        .destination_physical(physical)
        .sized(bytes)
}

fn offline(harness: &Harness, member: &str) {
    harness
        .store
        .member(&MemberId::new(member).unwrap())
        .unwrap()
        .set_health(MemberHealth::Offline);
}

// ---------------------------------------------------------------------------
// matrix row 1: after the intent, before the member write
// ---------------------------------------------------------------------------

#[tokio::test]
async fn an_intent_whose_bytes_never_left_is_abandoned_and_its_claim_released() {
    let harness = Harness::two(1).await;
    let seq = harness.seed(place("docs/a", "aws", "data/docs/a", 8)).await;
    harness.claim("aws", "docs/a", 8, seq).await;
    assert_eq!(harness.reservations_for("docs/a").await, 1);

    let report = harness.run_at(LATER).await;

    assert_eq!(report.abandoned, 1, "{report:?}");
    assert_eq!(report.items[0].decision, Decision::Abandoned);
    assert_eq!(harness.journal(seq).await.state, JournalState::Abandoned);
    assert_eq!(
        harness.reservations_for("docs/a").await,
        0,
        "a rollback gives the claim back"
    );
    assert!(harness.object("docs/a").await.is_none());
    assert!(harness.locations("docs/a").await.is_empty());
}

// ---------------------------------------------------------------------------
// matrix row 3: after the member write, before the catalog commit
// ---------------------------------------------------------------------------

#[tokio::test]
async fn bytes_that_landed_before_the_crash_are_committed() {
    let harness = Harness::two(2).await;
    let seq = harness.seed(place("docs/a", "aws", "data/docs/a", 8)).await;
    harness
        .member("aws")
        .put_external("data/docs/a", b"12345678");

    let report = harness.run_at(LATER).await;

    assert_eq!(report.committed, 1, "{report:?}");
    assert_eq!(report.items[0].decision, Decision::Committed);
    let object = harness.object("docs/a").await.expect("committed");
    assert_eq!(object.version, 1);
    assert_eq!(object.size, 8);
    let locations = harness.locations("docs/a").await;
    assert_eq!(locations.len(), 1);
    assert_eq!(locations[0].member_id, "aws");
    assert_eq!(locations[0].physical_key, "data/docs/a");
    assert_eq!(harness.indexed_used("aws").await, 8);
    assert_eq!(
        harness.pool_seq().await,
        seq,
        "a commit moves the snapshot watermark"
    );
    assert_eq!(harness.journal(seq).await.state, JournalState::Committed);
}

// ---------------------------------------------------------------------------
// a destination holding somebody else's object
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_foreign_object_at_the_destination_is_flagged_and_left_in_place() {
    let harness = Harness::two(3).await;
    let seq = harness.seed(place("docs/a", "aws", "data/docs/a", 8)).await;
    harness
        .member("aws")
        .put_external("data/docs/a", &[b'x'; 4_096]);

    let report = harness.run_at(LATER).await;

    assert_eq!(report.failed, 1, "{report:?}");
    assert_eq!(report.items[0].decision, Decision::Failed);
    let row = harness.journal(seq).await;
    assert_eq!(
        row.state,
        JournalState::Pending,
        "a flagged intent stays open for a human"
    );
    assert_eq!(row.attempts, 1, "the pass counted itself against the row");
    assert!(harness.object("docs/a").await.is_none());
    assert_eq!(
        harness.member("aws").object("data/docs/a").unwrap().len(),
        4_096,
        "somebody else's object was not touched"
    );
}

// ---------------------------------------------------------------------------
// the unreachable-404 rule (the crash injection's finding 2)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_404_from_an_unreachable_member_leaves_the_intent_pending_and_keeps_the_claim() {
    let harness = Harness::two(4).await;
    let seq = harness.seed(place("docs/a", "aws", "data/docs/a", 8)).await;
    harness.claim("aws", "docs/a", 8, seq).await;
    // the member is known not to be answering; that is exactly the case a broker or a
    // wrong region produces, and a 404 from it means nothing
    offline(&harness, "aws");

    let report = harness.run_at(LATER).await;

    assert_eq!(report.left_pending, 1, "{report:?}");
    assert_eq!(report.abandoned, 0);
    assert_eq!(report.items[0].decision, Decision::LeftPending);
    assert_eq!(harness.journal(seq).await.state, JournalState::Pending);
    assert_eq!(
        harness.reservations_for("docs/a").await,
        1,
        "the claim is not handed to another writer while the bytes may exist"
    );
}

// ---------------------------------------------------------------------------
// two intents, one key: the revision arbitrates
// ---------------------------------------------------------------------------

#[tokio::test]
async fn two_open_intents_for_one_key_settle_into_one_revision() {
    let harness = Harness::two(5).await;
    let older = harness.seed(place("docs/a", "aws", "data/older", 8)).await;
    let newer = harness.seed(place("docs/a", "aws", "data/newer", 9)).await;
    harness
        .member("aws")
        .put_external("data/older", b"12345678");
    harness
        .member("aws")
        .put_external("data/newer", b"123456789");

    let report = harness.run_at(LATER).await;

    assert_eq!(report.committed, 1, "{report:?}");
    assert_eq!(report.abandoned, 1, "{report:?}");
    let object = harness.object("docs/a").await.expect("one object");
    assert_eq!(object.version, 1, "one revision, not two");
    assert_eq!(object.size, 8, "the older writer's bytes");
    let locations = harness.locations("docs/a").await;
    assert_eq!(locations.len(), 1);
    assert_eq!(locations[0].physical_key, "data/older");
    assert_eq!(
        harness.indexed_used("aws").await,
        8,
        "one copy is accounted"
    );
    assert_eq!(harness.journal(older).await.state, JournalState::Committed);
    assert_eq!(harness.journal(newer).await.state, JournalState::Abandoned);
}

// ---------------------------------------------------------------------------
// matrix row 7: a replica that landed, and an orphan nobody claims
// ---------------------------------------------------------------------------

#[tokio::test]
async fn an_orphan_is_adopted_and_a_foreign_key_is_reported_not_deleted() {
    let harness = Harness::two(6).await;
    let object_key = "photos/2024.jpg";
    let bytes = b"12345678";
    // the object already exists with its primary on b2
    harness
        .member("b2")
        .put_external("data/b2/photos/2024.jpg", bytes);
    let mut put = CommittedPut::new(object_key, 8, ObjectOrigin::Created, NOW);
    put.condition = WriteCondition::CreateNew;
    let mut location =
        CommittedLocation::new("b2", "data/b2/photos/2024.jpg", LocationRole::Primary);
    location.member_size = Some(8);
    put.locations = vec![location];
    harness.commit(put).await;

    // a replica write landed on aws but never reached the catalog
    harness
        .member("aws")
        .put_external("data/aws/photos/2024.jpg", bytes);
    harness
        .seed(
            NewIntent::new(JournalOp::Replicate, object_key)
                .source("b2")
                .source_physical("data/b2/photos/2024.jpg")
                .destination("aws")
                .destination_physical("data/aws/photos/2024.jpg")
                .sized(8),
        )
        .await;
    // and a key nobody's catalog row names
    harness.member("aws").put_external("stray/key", b"junk");

    let report = harness.run_at(LATER).await;

    assert_eq!(report.adopted, 1, "{report:?}");
    assert_eq!(report.orphans, 1, "{report:?}");
    assert_eq!(
        harness.locations(object_key).await.len(),
        2,
        "the replica's bytes got a name"
    );
    assert_eq!(report.orphan_keys[0].physical_key, "stray/key");
    assert!(
        harness.member("aws").object("stray/key").is_some(),
        "an orphan is reported, never deleted"
    );
}

// ---------------------------------------------------------------------------
// matrix rows 5 and 6: a move that already landed / already swapped
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_move_whose_destination_holds_the_bytes_is_swapped() {
    let harness = Harness::two(7).await;
    let object_key = "videos/take.mp4";
    let bytes = b"0123456789";
    // the object lives on aws (source)
    harness.member("aws").put_external("data/a/take.mp4", bytes);
    let mut put = CommittedPut::new(object_key, 10, ObjectOrigin::Created, NOW);
    put.condition = WriteCondition::CreateNew;
    let mut location = CommittedLocation::new("aws", "data/a/take.mp4", LocationRole::Primary);
    location.member_size = Some(10);
    put.locations = vec![location];
    harness.commit(put).await;
    // the mover copied the bytes to b2 and died before the swap
    harness.member("b2").put_external("data/b/take.mp4", bytes);
    let seq = harness
        .seed(
            NewIntent::new(JournalOp::Move, object_key)
                .source("aws")
                .source_physical("data/a/take.mp4")
                .destination("b2")
                .destination_physical("data/b/take.mp4")
                .sized(10),
        )
        .await;

    let report = harness.run_at(LATER).await;

    assert_eq!(report.committed, 1, "{report:?}");
    let locations = harness.locations(object_key).await;
    assert_eq!(locations.len(), 1);
    assert_eq!(locations[0].member_id, "b2");
    assert_eq!(locations[0].physical_key, "data/b/take.mp4");
    assert_eq!(
        harness.object(object_key).await.unwrap().version,
        1,
        "a move does not move the revision"
    );
    assert_eq!(harness.journal(seq).await.state, JournalState::Committed);
}

// ---------------------------------------------------------------------------
// multipart leftovers
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_stale_upload_the_member_forgot_is_ended_and_one_it_knows_is_reported() {
    let harness = Harness::two(8).await;
    // the member really knows this one
    let created = harness
        .member("aws")
        .create_multipart(
            CreateMultipartRequest::new(key("big.bin")),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let known = multipart::encode_upload_id("aws", created.upload_id.as_str()).unwrap();
    harness
        .begin_multipart(&known, "big.bin", "aws", "data/big.bin", 100)
        .await;
    // the catalog believes in this one; the member never heard of it
    let forgotten = multipart::encode_upload_id("aws", "aws-u999").unwrap();
    harness
        .begin_multipart(&forgotten, "other.bin", "aws", "data/other.bin", 50)
        .await;

    let report = harness.run_at(LATER).await;

    assert_eq!(report.uploads_ended, 1, "{report:?}");
    assert_eq!(report.uploads_reported, 1, "{report:?}");
    assert!(
        harness.multipart_row(&known).await.is_some(),
        "the upload the member still holds is reported, never aborted blindly"
    );
    assert_eq!(
        harness.multipart_row(&forgotten).await,
        None,
        "the upload the member forgot is ended, and its claim released"
    );
}

// ---------------------------------------------------------------------------
// idempotency
// ---------------------------------------------------------------------------

#[tokio::test]
async fn three_passes_settle_once_and_change_nothing_after() {
    let harness = Harness::two(9).await;
    harness
        .seed(place("docs/live", "aws", "data/live", 4))
        .await;
    harness.member("aws").put_external("data/live", b"data");
    harness
        .seed(place("docs/gone", "aws", "data/gone", 4))
        .await;

    let first = harness.run_at(LATER).await;
    assert_eq!(first.committed, 1, "{first:?}");
    assert_eq!(first.abandoned, 1, "{first:?}");
    let settled = snapshot(&harness).await;

    let second = harness.run_at(LATER).await;
    assert_eq!(second.intents_seen, 0, "{second:?}");
    assert_eq!(second.committed, 0);
    assert_eq!(second.abandoned, 0);
    assert_eq!(second.orphans, 0, "{second:?}");
    assert_eq!(
        snapshot(&harness).await,
        settled,
        "a second pass is a no-op"
    );

    let third = harness.run_at(LATER).await;
    assert_eq!(third.intents_seen, 0, "{third:?}");
    assert_eq!(snapshot(&harness).await, settled, "and a third is too");
}

/// The rows a pass can move, in a shape two runs can be compared by.
async fn snapshot(harness: &Harness) -> (Option<u64>, Vec<(String, String)>, u64, u64) {
    let version = harness
        .object("docs/live")
        .await
        .map(|object| object.version);
    let locations: Vec<(String, String)> = harness
        .locations("docs/live")
        .await
        .into_iter()
        .map(|location| (location.member_id, location.physical_key))
        .collect();
    (
        version,
        locations,
        harness.total_reservations().await,
        harness.pool_seq().await,
    )
}

// ---------------------------------------------------------------------------
// cancellation
// ---------------------------------------------------------------------------

#[tokio::test]
async fn cancellation_stops_the_walk_before_a_half_decision() {
    let harness = Harness::two(10).await;
    let commit_seq = harness
        .seed(place("docs/live", "aws", "data/live", 4))
        .await;
    harness.member("aws").put_external("data/live", b"data");
    let gone_seq = harness
        .seed(place("docs/gone", "aws", "data/gone", 4))
        .await;

    let token = CancellationToken::new();
    token.cancel();
    let report = recovery::recover(&harness.store, LATER - GRACE, LATER, token)
        .await
        .unwrap();

    assert!(report.cancelled);
    assert_eq!(
        report.intents_seen, 0,
        "the token stopped it before the first row"
    );
    assert_eq!(report.committed, 0);
    assert_eq!(report.abandoned, 0);
    assert_eq!(
        harness.journal(commit_seq).await.state,
        JournalState::Pending,
        "an intent the pass never reached is exactly as it was"
    );
    assert_eq!(harness.journal(gone_seq).await.state, JournalState::Pending);
    assert!(harness.object("docs/live").await.is_none());
}

// ---------------------------------------------------------------------------
// health: what recovery saw, and what it was never in a position to see
// ---------------------------------------------------------------------------

async fn set_catalog_health(harness: &Harness, member: &str, health: MemberHealth) {
    let member = member.to_owned();
    harness
        .store
        .catalog()
        .with_pool(move |catalog| catalog.set_health(&member, health, NOW))
        .await
        .unwrap()
        .unwrap();
}

async fn catalog_health(harness: &Harness, member: &str) -> String {
    let member = member.to_owned();
    harness
        .store
        .catalog()
        .read(move |catalog| {
            catalog.read(|conn| {
                let raw: String = conn.query_row(
                    "SELECT health FROM members WHERE id = ?1",
                    params![member],
                    |row| row.get(0),
                )?;
                Ok(raw)
            })
        })
        .await
        .unwrap()
}

/// A member the pass skipped as unreachable keeps the state it had. Not asking is not
/// an answer, so a pure recovery pass never writes a member healthy by omission.
#[tokio::test]
async fn recovery_does_not_heal_a_member_it_never_asked() {
    let harness = Harness::two(62).await;
    let seq = harness.seed(place("docs/a", "aws", "data/docs/a", 8)).await;
    harness
        .member("aws")
        .put_external("data/docs/a", b"12345678");
    offline(&harness, "aws");
    set_catalog_health(&harness, "aws", MemberHealth::Offline).await;

    let report = harness.run_at(LATER).await;

    assert_eq!(report.left_pending, 1, "{report:?}");
    assert_eq!(report.items[0].decision, Decision::LeftPending);
    assert_eq!(
        catalog_health(&harness, "aws").await,
        "offline",
        "the pass never asked the member, so it has nothing new to say about it"
    );
    assert_eq!(
        harness
            .store
            .member(&MemberId::new("aws").unwrap())
            .unwrap()
            .health(),
        MemberHealth::Offline
    );
    assert_eq!(harness.journal(seq).await.state, JournalState::Pending);
}

/// Orphan claims do not shrink `Free` forever: the pass expires the stale ones and
/// leaves a claim stamped in the future alone.
///
/// Before this wiring, `PoolCatalog::expire` had tests and no production caller, so a
/// reservation whose writer never came back held its room for as long as the pool
/// existed.
#[tokio::test]
async fn a_stale_reservation_is_released_and_a_future_stamped_one_survives() {
    use s3drive_catalog::federation::ledger::RESERVATION_TTL_MS;

    let harness = Harness::two(61).await;
    // the dead writer's claim, last touched at NOW
    harness.claim("aws", "docs/stale.bin", 100, 1).await;
    // a claim whose clock ran ahead of this machine's
    let beyond_ttl = NOW + RESERVATION_TTL_MS + 1;
    harness
        .claim_at("aws", "docs/future.bin", 100, 2, beyond_ttl + 60_000)
        .await;
    assert_eq!(harness.claims().await.len(), 2);

    let report = harness.run_at(beyond_ttl).await;
    assert_eq!(
        report.reservations_expired, 1,
        "the stale claim is the one released: {report:?}"
    );
    assert_eq!(
        harness.claims().await,
        vec!["claim-2".to_owned()],
        "the future-stamped claim survives, and the stale one is gone"
    );
}
