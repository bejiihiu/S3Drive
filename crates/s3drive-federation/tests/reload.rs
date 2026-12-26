//! Reloading a pool's member set and policy through the seam, without a live mount.
//!
//! One fake fleet of three members, a real `PlacementEngine`, an in-memory
//! catalog and a capacity source whose rows follow the document the way the
//! catalog-backed one does. Every test drives the store the way a mount would:
//! mostly through `ObjectStore` calls, with a reloader that answers when the
//! document "changed".

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use s3drive_capacity::{CapacityError, CapacityPolicy, MemberCapacity, PoolLimits, PoolMember};
use s3drive_catalog::federation::objects;
use s3drive_catalog::federation::{LocationRow, PoolCatalog, PoolMeta};
use s3drive_core::{ObjectKey, WriteCondition};
use s3drive_fault_tests::fleet::{Fleet, MemberProfile};
use s3drive_federation::{
    CapacitySource, CatalogHandle, FederatedStore, FederatedStoreBuilder, ObjectPathResolver,
    PlacementFactory, PoolDocument, PoolReloader, ReloadError,
};
use s3drive_placement::PlacementEngine;
use s3drive_pool::{
    ConditionalWriteSupport, Endpoint, HostPolicy, MemberId, MemberLifecycle, MemberSet,
    MemberSpec, MetadataPolicy, PathRule, Placement, Pool, PoolId, ProviderKind,
};
use s3drive_storage::{ObjectStore, PutRequest, StorageError};
use tokio_util::sync::CancellationToken;

const CONTROL: &str = "aws";
const SECOND: &str = "b2";
const THIRD: &str = "cold";
const NOW: u64 = 5_000;

fn id(raw: &str) -> MemberId {
    MemberId::new(raw).unwrap()
}

fn key(raw: &str) -> ObjectKey {
    ObjectKey::new(raw).unwrap()
}

fn creating(raw: &str, bytes: &[u8]) -> PutRequest {
    let mut request = PutRequest::new(key(raw), Bytes::copy_from_slice(bytes));
    request.condition = WriteCondition::CreateNew;
    request
}

/// A pool spec for one fleet member, with an optional own ceiling.
fn spec_with(id: &str, limit: Option<u64>) -> MemberSpec {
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
    spec.capacity_limit = limit;
    spec.conditional_writes = ConditionalWriteSupport::Confirmed;
    spec
}

fn spec(id: &str) -> MemberSpec {
    spec_with(id, Some(1_000))
}

fn pool_of(specs: Vec<MemberSpec>) -> Pool {
    Pool::new(
        PoolId::new("test-pool").unwrap(),
        MemberSet::new(specs).unwrap(),
        MetadataPolicy::new(id(CONTROL)),
    )
    .unwrap()
}

/// The placement chooser a reload rebuilds: the real engine, on the policy and
/// epoch of the pool it is handed.
struct Engines;

impl PlacementFactory for Engines {
    fn build(&self, pool: &Pool) -> Result<Arc<dyn Placement>, String> {
        let engine = PlacementEngine::new(pool.placement.clone())
            .map_err(|error| error.to_string())?
            .with_reserved_prefix(&pool.reserved_prefix)
            .map_err(|error| error.to_string())?
            .with_control_member(pool.metadata.control_member.clone())
            .with_epoch(pool.epoch);
        Ok(Arc::new(engine))
    }
}

/// The path of a key is the key itself: a placement rule test has something to match.
struct KeyIsPath;

impl ObjectPathResolver for KeyIsPath {
    fn path_of(&self, key: &ObjectKey) -> Option<String> {
        Some(key.as_str().to_owned())
    }
}

/// Capacity rows that follow the document the way the catalog-backed view does:
/// a reload updates every member's ceiling, adds a row for a new member and
/// marks a removed member detached with no ceiling.
struct TestCapacity {
    inner: Mutex<CapInner>,
}

struct CapInner {
    members: Vec<PoolMember>,
    limits: PoolLimits,
}

impl TestCapacity {
    fn new(specs: &[MemberSpec], policy: CapacityPolicy) -> Self {
        let members = specs
            .iter()
            .map(|spec| {
                PoolMember::new(
                    MemberCapacity {
                        limit: spec.capacity_limit,
                        ..MemberCapacity::new(spec.id.clone())
                    },
                    s3drive_pool::MemberHealth::Healthy,
                    MemberLifecycle::Attached,
                )
            })
            .collect();
        Self {
            inner: Mutex::new(CapInner {
                members,
                limits: PoolLimits::new(policy),
            }),
        }
    }

    fn set_used(&self, member: &str, used: u64) {
        let mut inner = self.inner.lock().unwrap();
        let row = inner
            .members
            .iter_mut()
            .find(|row| row.capacity.id.as_str() == member)
            .unwrap();
        row.capacity.indexed_used = used;
    }

    fn eligible(&self) -> Vec<String> {
        let inner = self.inner.lock().unwrap();
        inner
            .members
            .iter()
            .filter(|row| row.write_eligible())
            .map(|row| row.capacity.id.as_str().to_owned())
            .collect()
    }
}

impl CapacitySource for TestCapacity {
    fn limits(&self) -> PoolLimits {
        self.inner.lock().unwrap().limits.clone()
    }

    fn reconfigure(&self, pool: &Pool, limits: &PoolLimits) {
        let mut inner = self.inner.lock().unwrap();
        inner.limits = limits.clone();
        for spec in pool.members.iter() {
            match inner
                .members
                .iter_mut()
                .find(|row| row.capacity.id == spec.id)
            {
                Some(row) => {
                    row.capacity.limit = spec.capacity_limit;
                    row.health = s3drive_pool::MemberHealth::Healthy;
                    row.lifecycle = MemberLifecycle::Attached;
                }
                None => inner.members.push(PoolMember::new(
                    MemberCapacity {
                        limit: spec.capacity_limit,
                        ..MemberCapacity::new(spec.id.clone())
                    },
                    s3drive_pool::MemberHealth::Healthy,
                    MemberLifecycle::Attached,
                )),
            }
        }
        for row in inner.members.iter_mut() {
            if pool.member(&row.capacity.id).is_none() {
                row.capacity.limit = None;
                row.lifecycle = MemberLifecycle::Detached;
            }
        }
    }

    fn members(&self, _now_ms: u64) -> Result<Vec<PoolMember>, CapacityError> {
        Ok(self.inner.lock().unwrap().members.clone())
    }
}

/// A reloader the test scripts: answers `None` until armed, then hands over one
/// document (or one error), and records what was announced.
struct ScriptedReloader {
    next: Mutex<Option<Result<Option<PoolDocument>, String>>>,
    calls: AtomicUsize,
    notes: Mutex<Vec<String>>,
}

impl ScriptedReloader {
    fn new() -> Self {
        Self {
            next: Mutex::new(None),
            calls: AtomicUsize::new(0),
            notes: Mutex::new(Vec::new()),
        }
    }

    fn arm(&self, answer: Result<Option<PoolDocument>, String>) {
        *self.next.lock().unwrap() = Some(answer);
    }

    fn notes(&self) -> Vec<String> {
        self.notes.lock().unwrap().clone()
    }
}

impl PoolReloader for ScriptedReloader {
    fn reload(&self) -> Result<Option<PoolDocument>, String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.next.lock().unwrap().take().unwrap_or(Ok(None))
    }

    fn announce(&self, note: &str) {
        self.notes.lock().unwrap().push(note.to_owned());
    }
}

/// A resolver that fires a reload the first time the planner asks for a path.
struct ReloadOnPath {
    trigger: Mutex<Option<PoolDocument>>,
    store: Mutex<Option<std::sync::Weak<FederatedStore>>>,
    fired: AtomicBool,
}

impl ObjectPathResolver for ReloadOnPath {
    fn path_of(&self, key: &ObjectKey) -> Option<String> {
        if !self.fired.swap(true, Ordering::SeqCst) {
            let document = self.trigger.lock().unwrap().take();
            let store = self
                .store
                .lock()
                .unwrap()
                .as_ref()
                .and_then(std::sync::Weak::upgrade);
            if let (Some(document), Some(store)) = (document, store) {
                store.apply_reload(document, NOW).unwrap();
            }
        }
        Some(key.as_str().to_owned())
    }
}

struct Harness {
    fleet: Fleet,
    catalog: Arc<Mutex<PoolCatalog>>,
    capacity: Arc<TestCapacity>,
    adapters: BTreeMap<String, Arc<dyn ObjectStore>>,
    store: Arc<FederatedStore>,
}

impl Harness {
    /// A store over `aws` and `b2`, built the way the composition root builds one.
    fn open(pool: Pool) -> Self {
        let fleet = Fleet::builder(11)
            .extend([
                MemberProfile::new(CONTROL)
                    .domain("aws-account")
                    .conditional_writes(true)
                    .multipart(true),
                MemberProfile::new(SECOND)
                    .domain("b2-account")
                    .conditional_writes(true)
                    .multipart(true),
                MemberProfile::new(THIRD)
                    .domain("cold-account")
                    .conditional_writes(true)
                    .multipart(true),
            ])
            .build();
        let catalog = Arc::new(Mutex::new(
            PoolCatalog::open_in_memory(PoolMeta::new("test-pool"), NOW - 1_000).unwrap(),
        ));
        let handle = CatalogHandle::from_shared(Arc::clone(&catalog));
        let initial_specs: Vec<MemberSpec> = pool.members.iter().cloned().collect();
        let capacity = Arc::new(TestCapacity::new(&initial_specs, pool.capacity.clone()));
        let placement = Engines.build(&pool).unwrap();
        let adapters: BTreeMap<String, Arc<dyn ObjectStore>> = fleet.stores().into_iter().collect();
        let mut builder = FederatedStoreBuilder::new(pool, handle, capacity.clone(), placement)
            .placement_factory(Arc::new(Engines))
            .paths(Arc::new(KeyIsPath));
        for spec in &initial_specs {
            let adapter = Arc::clone(adapters.get(spec.id.as_str()).unwrap());
            builder = builder.member(spec.clone(), adapter);
        }
        let store = Arc::new(builder.build(NOW).unwrap());
        Self {
            fleet,
            catalog,
            capacity,
            adapters,
            store,
        }
    }

    fn adapter(&self, member: &str) -> Arc<dyn ObjectStore> {
        Arc::clone(self.adapters.get(member).unwrap())
    }

    /// A candidate document for `pool`: one adapter per member it names.
    fn document(&self, pool: Pool) -> PoolDocument {
        let members = pool
            .members
            .iter()
            .map(|spec| (spec.clone(), self.adapter(spec.id.as_str())))
            .collect();
        PoolDocument {
            limits: PoolLimits::new(pool.capacity.clone()),
            pool,
            members,
        }
    }

    fn epoch(&self) -> u64 {
        self.store.pool().epoch
    }

    fn catalog_epoch(&self) -> u64 {
        self.catalog
            .lock()
            .unwrap()
            .pool_state()
            .unwrap()
            .membership_epoch
    }

    async fn put(&self, raw: &str, bytes: &[u8]) -> Result<(), StorageError> {
        self.store
            .put(creating(raw, bytes), CancellationToken::new())
            .await
            .map(|_| ())
    }

    async fn locations(&self, raw: &str) -> Vec<LocationRow> {
        let lookup = raw.to_owned();
        self.store
            .catalog()
            .read(move |catalog| catalog.read(|conn| objects::locations_of(conn, &lookup)))
            .await
            .unwrap()
    }

    /// Which member the catalog says holds `raw`.
    async fn holder(&self, raw: &str) -> String {
        let rows = self.locations(raw).await;
        assert_eq!(rows.len(), 1, "one copy expected for {raw}: {rows:?}");
        rows[0].member_id.clone()
    }

    fn count(&self, member: &str) -> usize {
        self.fleet.member(member).object_count()
    }
}

fn names(ids: &[MemberId]) -> Vec<&str> {
    ids.iter().map(|id| id.as_str()).collect()
}

/// A member added to a running pool takes the next write, and the old members
/// still serve what they hold. The store's reloader is the TTL trigger: the
/// first put arms it, the second put rides the window and lands on the new one.
#[tokio::test]
async fn a_reloader_that_adds_a_member_puts_the_next_write_there() {
    let harness = Harness::open(pool_of(vec![spec(CONTROL), spec(SECOND)]));
    let reloader = Arc::new(ScriptedReloader::new());
    harness.store.set_reloader(reloader.clone());
    harness.store.set_reload_every_ms(0);

    // before the reload: a write lands on one of the two original members
    harness.put("old/a", b"hello").await.unwrap();
    let old_holder = harness.holder("old/a").await;
    assert!(old_holder == CONTROL || old_holder == SECOND);
    assert_eq!(harness.epoch(), 1);
    assert_eq!(harness.catalog_epoch(), 1);

    // the old members have no room left, the new one does
    harness.capacity.set_used(CONTROL, 1_000);
    harness.capacity.set_used(SECOND, 1_000);
    let added = pool_of(vec![spec(CONTROL), spec(SECOND), spec(THIRD)]);
    reloader.arm(Ok(Some(harness.document(added))));

    harness.put("new/b", b"world!").await.unwrap();
    assert_eq!(
        harness.holder("new/b").await,
        THIRD,
        "the new write lands on the member the reload added"
    );
    assert_eq!(harness.count(THIRD), 1);
    assert_eq!(harness.epoch(), 2, "one membership epoch bump");
    assert_eq!(harness.catalog_epoch(), 2);
    let report = harness.store.last_reload().unwrap();
    assert!(report.applied);
    assert_eq!(names(&report.added), [THIRD]);
    assert_eq!(report.previous_epoch, 1);
    assert_eq!(report.epoch, 2);
    assert!(
        reloader
            .notes()
            .iter()
            .any(|note| note.contains("added cold")),
        "the operator is told what changed: {:?}",
        reloader.notes()
    );

    // and the old member still answers for what it holds
    let read = harness
        .store
        .get_range(
            s3drive_storage::GetRangeRequest::new(
                key("old/a"),
                s3drive_core::ByteRange::open_ended(0),
            ),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(&read.data[..], b"hello");
    assert!(harness.count(&old_holder) >= 1);
}

/// Dropping a member that still holds copies is refused, names the member, and
/// leaves every bit of state alone.
#[tokio::test]
async fn a_removed_member_with_locations_is_refused_and_nothing_changes() {
    let mut initial = pool_of(vec![spec(CONTROL), spec(SECOND)]);
    initial.placement.rules = vec![PathRule::affinity("keep/", id(SECOND))];
    let harness = Harness::open(initial);
    harness.put("keep/a", b"precious").await.unwrap();
    let holder = harness.holder("keep/a").await;
    assert_eq!(holder, SECOND);

    let dropped = pool_of(vec![spec(CONTROL)]);
    let error = harness
        .store
        .apply_reload(harness.document(dropped), NOW)
        .unwrap_err();
    assert!(matches!(error, ReloadError::Catalog(_)), "{error}");
    assert!(
        error.to_string().contains(holder.as_str()),
        "the refusal names the member: {error}"
    );

    assert_eq!(harness.store.members().count(), 2, "the old set stays");
    assert_eq!(harness.epoch(), 1, "no epoch bump on a refused reload");
    assert_eq!(
        harness.catalog_epoch(),
        1,
        "the catalog's epoch did not move"
    );
    let row = harness
        .catalog
        .lock()
        .unwrap()
        .member(&holder)
        .unwrap()
        .unwrap();
    assert_eq!(row.lifecycle, "attached", "the member was not detached");
    assert_eq!(harness.store.last_reload(), None);

    // the old set still works
    harness.put("keep/b", b"still here").await.unwrap();
    let read = harness
        .store
        .get_range(
            s3drive_storage::GetRangeRequest::new(
                key("keep/a"),
                s3drive_core::ByteRange::open_ended(0),
            ),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(&read.data[..], b"precious");
}

/// A member with no copies left disappears from the fleet, from the eligible
/// candidates and from the catalog's attached set.
#[tokio::test]
async fn a_removed_empty_member_disappears_from_candidates() {
    let mut initial = pool_of(vec![spec(CONTROL), spec(SECOND)]);
    initial.placement.rules = vec![PathRule::affinity("on-aws/", id(CONTROL))];
    let harness = Harness::open(initial);

    harness.put("on-aws/one", b"x").await.unwrap();
    assert_eq!(harness.holder("on-aws/one").await, CONTROL);
    assert_eq!(harness.count(SECOND), 0, "b2 holds nothing");

    let kept = pool_of(vec![spec(CONTROL)]);
    let report = harness
        .store
        .apply_reload(harness.document(kept), NOW)
        .unwrap();
    assert!(report.applied);
    assert_eq!(names(&report.removed), [SECOND]);
    assert_eq!(report.epoch, 2);

    assert_eq!(harness.store.members().count(), 1);
    assert!(harness.store.member(&id(SECOND)).is_none());
    assert!(!harness.capacity.eligible().contains(&SECOND.to_owned()));
    let row = harness
        .catalog
        .lock()
        .unwrap()
        .member(SECOND)
        .unwrap()
        .unwrap();
    assert_eq!(row.lifecycle, "detached");

    // the next write only has the remaining member to choose from
    harness.put("on-aws/two", b"y").await.unwrap();
    assert_eq!(harness.holder("on-aws/two").await, CONTROL);
    assert_eq!(harness.count(SECOND), 0);
}

/// A raised member ceiling in the document is the ceiling the very next write
/// is admitted against.
#[tokio::test]
async fn a_changed_limit_is_enforced_immediately() {
    let harness = Harness::open(pool_of(vec![
        spec_with(CONTROL, Some(1_000)),
        spec_with(SECOND, Some(1_000)),
    ]));
    harness.put("small/a", &[7u8; 300]).await.unwrap();

    let lowered = vec![spec_with(CONTROL, Some(400)), spec_with(SECOND, Some(400))];
    let pool = pool_of(lowered);
    let report = harness
        .store
        .apply_reload(harness.document(pool), NOW)
        .unwrap();
    assert!(report.applied);
    assert_eq!(names(&report.changed), [CONTROL, SECOND]);

    // 300 + 500 would fit under the old 1000-byte ceilings; under 400 it does not
    let refused = harness.put("big/two", &[1u8; 500]).await.unwrap_err();
    assert!(
        matches!(refused, StorageError::InsufficientCapacity { .. }),
        "500 bytes must not fit under the new 400-byte ceiling: {refused:?}"
    );
    // and the new ceiling is not a broken pool: a write that fits still lands
    harness.put("small/b", &[1u8; 100]).await.unwrap();
}

/// A changed placement rule is the rule the next placement uses.
#[tokio::test]
async fn a_changed_placement_rule_is_used_by_the_next_placement() {
    let mut initial = pool_of(vec![spec(CONTROL), spec(SECOND)]);
    initial.placement.rules = vec![PathRule::affinity("docs/", id(SECOND))];
    let harness = Harness::open(initial);
    harness.put("docs/one", b"1").await.unwrap();
    assert_eq!(harness.holder("docs/one").await, SECOND);

    let mut moved = pool_of(vec![spec(CONTROL), spec(SECOND)]);
    moved.placement.rules = vec![PathRule::affinity("docs/", id(CONTROL))];
    let report = harness
        .store
        .apply_reload(harness.document(moved), NOW)
        .unwrap();
    assert!(report.applied);
    assert!(report.placement_changed);
    assert_eq!(report.epoch, 2);
    assert_eq!(harness.catalog_epoch(), 2);

    harness.put("docs/two", b"2").await.unwrap();
    assert_eq!(
        harness.holder("docs/two").await,
        CONTROL,
        "the next placement follows the new rule"
    );
    // the old object did not move
    assert_eq!(harness.holder("docs/one").await, SECOND);
}

/// One effective change, one bump; a document that matches what runs changes
/// nothing and bumps nothing.
#[tokio::test]
async fn the_epoch_moves_exactly_once_per_effective_change() {
    let two = pool_of(vec![spec(CONTROL), spec(SECOND)]);
    let harness = Harness::open(two.clone());
    assert_eq!(harness.epoch(), 1);
    assert_eq!(harness.catalog_epoch(), 1);

    // the document says exactly what runs: no write, no bump
    let same = harness
        .store
        .apply_reload(harness.document(two.clone()), NOW)
        .unwrap();
    assert!(!same.applied);
    assert_eq!(same.epoch, 1);
    assert_eq!(harness.epoch(), 1);
    assert_eq!(harness.catalog_epoch(), 1);

    // add a member: one bump
    let three = pool_of(vec![spec(CONTROL), spec(SECOND), spec(THIRD)]);
    let added = harness
        .store
        .apply_reload(harness.document(three.clone()), NOW)
        .unwrap();
    assert!(added.applied);
    assert_eq!(added.epoch, 2);
    assert_eq!(harness.epoch(), 2);
    assert_eq!(harness.catalog_epoch(), 2);

    // the same new document again: nothing happens, no second bump
    let again = harness
        .store
        .apply_reload(harness.document(three), NOW)
        .unwrap();
    assert!(!again.applied);
    assert_eq!(again.epoch, 2);
    assert_eq!(harness.epoch(), 2);
    assert_eq!(harness.catalog_epoch(), 2);

    // drop the empty member: one more bump
    let dropped = harness
        .store
        .apply_reload(harness.document(two), NOW)
        .unwrap();
    assert!(dropped.applied);
    assert_eq!(dropped.epoch, 3);
    assert_eq!(harness.epoch(), 3);
    assert_eq!(harness.catalog_epoch(), 3);
}

/// A document that cannot replace the running one (renamed pool, missing
/// adapter, control member moved) is refused and leaves the old set working.
#[tokio::test]
async fn an_invalid_document_leaves_the_old_set_working() {
    let harness = Harness::open(pool_of(vec![spec(CONTROL), spec(SECOND)]));
    harness.put("before/a", b"ok").await.unwrap();

    // a renamed pool is a different catalog
    let mut renamed = pool_of(vec![spec(CONTROL), spec(SECOND), spec(THIRD)]);
    renamed.id = PoolId::new("another-pool").unwrap();
    let error = harness
        .store
        .apply_reload(harness.document(renamed), NOW)
        .unwrap_err();
    assert!(matches!(error, ReloadError::Document(_)), "{error}");
    assert!(error.to_string().contains("another-pool"), "{error}");

    // a member the document names and has no adapter for
    let three = pool_of(vec![spec(CONTROL), spec(SECOND), spec(THIRD)]);
    let mut missing = harness.document(three);
    missing
        .members
        .retain(|(spec, _)| spec.id.as_str() != THIRD);
    let error = harness.store.apply_reload(missing, NOW).unwrap_err();
    assert!(matches!(error, ReloadError::Document(_)), "{error}");
    assert!(error.to_string().contains(THIRD), "{error}");

    // a control member that moved to another bucket
    let mut moved_control = pool_of(vec![spec(CONTROL), spec(SECOND), spec(THIRD)]);
    moved_control.metadata.control_member = id(SECOND);
    let error = harness
        .store
        .apply_reload(harness.document(moved_control), NOW)
        .unwrap_err();
    assert!(matches!(error, ReloadError::Document(_)), "{error}");

    assert_eq!(harness.store.members().count(), 2);
    assert_eq!(harness.epoch(), 1);
    assert_eq!(harness.catalog_epoch(), 1);

    // the old set still answers and still takes writes
    harness.put("after/a", b"still ok").await.unwrap();
    let read = harness
        .store
        .get_range(
            s3drive_storage::GetRangeRequest::new(
                key("before/a"),
                s3drive_core::ByteRange::open_ended(0),
            ),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(&read.data[..], b"ok");
}

/// A reloader that returns an error (invalid document, missing keys) is a
/// refusal the operator hears once; the old set keeps working.
#[tokio::test]
async fn a_reloader_error_is_announced_once_and_keeps_the_old_set() {
    let harness = Harness::open(pool_of(vec![spec(CONTROL), spec(SECOND)]));
    let reloader = Arc::new(ScriptedReloader::new());
    harness.store.set_reloader(reloader.clone());
    harness.store.set_reload_every_ms(0);

    reloader.arm(Err("member \"cold\" has no sealed key file".to_owned()));
    harness.put("a", b"1").await.unwrap();
    assert_eq!(harness.store.members().count(), 2);
    assert_eq!(harness.epoch(), 1);

    // the same refusal on the next window is not repeated to the operator
    reloader.arm(Err("member \"cold\" has no sealed key file".to_owned()));
    harness.put("b", b"2").await.unwrap();
    let notes = reloader.notes();
    assert_eq!(notes.len(), 1, "one refusal, one line: {notes:?}");
    assert!(notes[0].contains("cold"), "{notes:?}");
    assert!(notes[0].contains("unchanged"), "{notes:?}");

    // and the old set still reads its objects
    let read = harness
        .store
        .get_range(
            s3drive_storage::GetRangeRequest::new(key("a"), s3drive_core::ByteRange::open_ended(0)),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(&read.data[..], b"1");
}

/// A reload that slips in while a placement decision is being made invalidates
/// that decision: the write is planned again under the new epoch and the new
/// rule instead of landing on the member the old pool chose.
#[tokio::test]
async fn a_stale_placement_decision_is_planned_again_under_the_new_epoch() {
    let initial = pool_of(vec![spec(CONTROL), spec(SECOND)]);
    let fleet = Fleet::builder(11)
        .extend([
            MemberProfile::new(CONTROL)
                .domain("aws-account")
                .conditional_writes(true)
                .multipart(true),
            MemberProfile::new(SECOND)
                .domain("b2-account")
                .conditional_writes(true)
                .multipart(true),
            MemberProfile::new(THIRD)
                .domain("cold-account")
                .conditional_writes(true)
                .multipart(true),
        ])
        .build();
    let catalog = Arc::new(Mutex::new(
        PoolCatalog::open_in_memory(PoolMeta::new("test-pool"), NOW - 1_000).unwrap(),
    ));
    let initial_specs: Vec<MemberSpec> = initial.members.iter().cloned().collect();
    let capacity = Arc::new(TestCapacity::new(&initial_specs, initial.capacity.clone()));
    let adapters: BTreeMap<String, Arc<dyn ObjectStore>> = fleet.stores().into_iter().collect();
    let resolver = Arc::new(ReloadOnPath {
        trigger: Mutex::new(None),
        store: Mutex::new(None),
        fired: AtomicBool::new(false),
    });
    let mut builder = FederatedStoreBuilder::new(
        initial.clone(),
        CatalogHandle::from_shared(Arc::clone(&catalog)),
        capacity.clone(),
        Engines.build(&initial).unwrap(),
    )
    .placement_factory(Arc::new(Engines))
    .paths(resolver.clone());
    for spec in initial.members.iter() {
        let adapter = Arc::clone(adapters.get(spec.id.as_str()).unwrap());
        builder = builder.member(spec.clone(), adapter);
    }
    let store = Arc::new(builder.build(NOW).unwrap());

    // arm the resolver: the first path lookup applies a reload that adds `cold`
    // with an affinity rule that sends "new/" there
    let mut added = pool_of(vec![spec(CONTROL), spec(SECOND), spec(THIRD)]);
    added.placement.rules = vec![PathRule::affinity("new/", id(THIRD))];
    let document = PoolDocument {
        limits: PoolLimits::new(added.capacity.clone()),
        members: added
            .members
            .iter()
            .map(|spec| {
                (
                    spec.clone(),
                    Arc::clone(adapters.get(spec.id.as_str()).unwrap()),
                )
            })
            .collect(),
        pool: added,
    };
    *resolver.trigger.lock().unwrap() = Some(document);
    *resolver.store.lock().unwrap() = Some(Arc::downgrade(&store));

    store
        .put(creating("new/file", b"payload"), CancellationToken::new())
        .await
        .unwrap();

    assert!(resolver.fired.load(Ordering::SeqCst));
    assert_eq!(store.pool().epoch, 2, "the reload moved the epoch");
    let holder: String = store
        .catalog()
        .read(|catalog| catalog.read(|conn| objects::locations_of(conn, "new/file")))
        .await
        .unwrap()
        .first()
        .map(|row| row.member_id.clone())
        .unwrap();
    assert_eq!(
        holder, THIRD,
        "the stale decision was replaced by one taken under the new epoch"
    );
}

/// A reload after a copy committed does not rewrite it where it lies; the next
/// write follows the new rule.
#[tokio::test]
async fn a_reload_after_a_write_keeps_the_committed_copy_where_it_was() {
    let mut initial = pool_of(vec![spec(CONTROL), spec(SECOND)]);
    initial.placement.rules = vec![PathRule::affinity("in/", id(SECOND))];
    let harness = Harness::open(initial.clone());

    let mut moved = pool_of(vec![spec(CONTROL), spec(SECOND)]);
    moved.placement.rules = vec![PathRule::affinity("in/", id(CONTROL))];
    harness.put("in/first", b"x").await.unwrap();
    assert_eq!(harness.holder("in/first").await, SECOND);

    harness
        .store
        .apply_reload(harness.document(moved), NOW)
        .unwrap();
    assert_eq!(
        harness.holder("in/first").await,
        SECOND,
        "the copy committed under the old rule is not rewritten by a reload"
    );
    harness.put("in/second", b"y").await.unwrap();
    assert_eq!(harness.holder("in/second").await, CONTROL);
}
