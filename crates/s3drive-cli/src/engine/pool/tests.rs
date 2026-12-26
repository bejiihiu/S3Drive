//! The pool's assembly, over a fake member fleet: no live mount, no network.
//!
//! Every test here builds the same three things the mount path builds -- a
//! catalog, a fleet of members and the capacity view -- and then asks one
//! question of the result. The members are [`FakeMember`]s: they implement the
//! whole `ObjectStore` seam, and a test can leave the catalog exactly as a crash
//! would.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use s3drive_capacity::CapacityMode;
use s3drive_catalog::federation::journal::{self, NewIntent};
use s3drive_catalog::federation::objects::{CommittedLocation, CommittedPut, commit_put};
use s3drive_catalog::federation::{JournalOp, LocationRole, ObjectOrigin, PoolCatalog, PoolMeta};
use s3drive_config::pool::PoolMember as MemberEntry;
use s3drive_config::{ByteSize, Config, PoolConfig};
use s3drive_core::{ByteRange, ObjectKey, WriteCondition};
use s3drive_fault_tests::fleet::{FakeMember, MemberProfile};
use s3drive_federation::CapacitySource as _;
use s3drive_namespace::ManagedConfig;
use s3drive_pool::{MemberHealth, MemberId};
use s3drive_storage::{GetRangeRequest, ObjectStore, PutRequest, StorageError};
use s3drive_testkit::TestDir;
use s3drive_winfsp::volume::VolumeCapacity as _;
use tokio_util::sync::CancellationToken;

use super::{Adapters, Capacity, DocumentReloader, IndexPaths, Member, open_catalog, open_intents};
use crate::engine::Layout;
use crate::error::CliError;
use crate::recovery::Recovery;

/// The instant every test stamps its catalog with.
const NOW: u64 = 1_000_000;

/// A pool of two members, each with `limit` bytes (or none at all).
fn document(limit: Option<u64>) -> PoolConfig {
    let limit = limit.map_or_else(String::new, |bytes| format!("capacity_limit = {bytes}\n"));
    let text = format!(
        r#"
name = "bulk"
drive_letter = "U:"
consistency = "exclusive"

[capacity]
mode = "quota"

[metadata]
member = "aws"

[[members]]
id = "aws"
provider = "s3"
endpoint = "https://s3.example.com"
bucket = "pool-aws"
{limit}
[members.capabilities]
conditional_writes = "confirmed"

[[members]]
id = "cold"
provider = "s3"
endpoint = "https://s3.example.com"
bucket = "pool-cold"
{limit}
[members.capabilities]
conditional_writes = "confirmed"
"#
    );
    let document: PoolConfig = toml::from_str(&text).unwrap();
    document.validate().unwrap();
    document
}

/// The pool-wide reserve the document states is a floor on every member's free
/// figure, so it has to reach the limits the arithmetic takes — not sit in the
/// document as a knob nothing reads.
#[test]
fn the_pool_reserve_reaches_the_limits() {
    let mut document = document(Some(1 << 20));
    assert_eq!(super::limits_of(&document).reserve, 0, "no key, no floor");
    document.capacity.reserve = Some(ByteSize::from_bytes(4096));
    assert_eq!(super::limits_of(&document).reserve, 4096);
}

struct Fixture {
    catalog_path: std::path::PathBuf,
    catalog: Arc<Mutex<PoolCatalog>>,
    aws: Arc<FakeMember>,
    cold: Arc<FakeMember>,
    capacity: Arc<Capacity>,
    store: s3drive_federation::FederatedStore,
    /// Last field on purpose: the catalog's connection has to be dropped before
    /// the directory can be removed on Windows (`os error 32` otherwise).
    dir: TestDir,
}

impl Fixture {
    fn new(limit: Option<u64>) -> Self {
        Self::with_profiles(
            limit,
            MemberProfile::new("aws").domain("aws"),
            MemberProfile::new("cold").domain("cold"),
        )
    }

    /// The same fixture, with the members' own behaviour chosen by the test — a fake
    /// member can be told its bucket is nearly full, which is what a write path that has
    /// to mark a member `full` needs.
    fn with_profiles(
        limit: Option<u64>,
        aws_profile: MemberProfile,
        cold_profile: MemberProfile,
    ) -> Self {
        let document = document(limit);
        let pool = document.to_pool().unwrap();
        let dir = TestDir::new("cli-pool-mount");
        let catalog_path = dir.join("pools/bulk/catalog.db");
        let catalog = open_catalog(&catalog_path, "bulk", NOW).unwrap();

        let aws = Arc::new(FakeMember::new(aws_profile));
        let cold = Arc::new(FakeMember::new(cold_profile));
        let fleet = vec![
            Member {
                spec: pool.member(&id("aws")).unwrap().clone(),
                store: Arc::clone(&aws) as Arc<dyn ObjectStore>,
            },
            Member {
                spec: pool.member(&id("cold")).unwrap().clone(),
                store: Arc::clone(&cold) as Arc<dyn ObjectStore>,
            },
        ];
        let capacity = Arc::new(Capacity::new(
            Arc::clone(&catalog),
            &pool,
            super::limits_of(&document),
        ));
        let paths = Arc::new(IndexPaths::new(&ManagedConfig::default()));
        let store = super::build(
            pool,
            Arc::clone(&catalog),
            Arc::clone(&capacity),
            &fleet,
            paths,
            None,
            NOW,
        )
        .unwrap();
        Self {
            catalog_path,
            catalog,
            aws,
            cold,
            capacity,
            store,
            dir,
        }
    }

    fn fake(&self, member: &str) -> &FakeMember {
        match member {
            "aws" => self.aws.as_ref(),
            "cold" => self.cold.as_ref(),
            other => panic!("the fixture has no member {other}"),
        }
    }

    /// One object through the seam, the way a commit would write it.
    async fn put(&self, key: &str, bytes: &[u8]) {
        self.store
            .put(put_request(key, bytes), CancellationToken::new())
            .await
            .unwrap();
    }

    /// As [`Self::put`], keeping the refusal the pool gave.
    async fn put_err(&self, key: &str, bytes: &[u8]) -> s3drive_storage::StorageError {
        self.store
            .put(put_request(key, bytes), CancellationToken::new())
            .await
            .unwrap_err()
    }

    /// Put an object's bytes on one member and the catalog row that points at them —
    /// what a completed write leaves behind, without the placement question.
    fn seed_on(&self, member: &str, key: &str, bytes: &[u8]) {
        let etag = self.fake(member).put_external(key, bytes);
        let mut put = CommittedPut::new(key, bytes.len() as u64, ObjectOrigin::Created, NOW);
        put.copies_expected = 1;
        let mut location = CommittedLocation::new(member, key, LocationRole::Primary);
        location.member_etag = Some(etag);
        location.member_size = Some(bytes.len() as u64);
        put.locations.push(location);
        self.catalog
            .lock()
            .unwrap()
            .write(|tx| commit_put(tx, put))
            .unwrap();
    }

    /// Record a member's health the way a probe or the write path would.
    fn set_health(&self, member: &str, health: MemberHealth) {
        self.catalog
            .lock()
            .unwrap()
            .set_health(member, health, NOW)
            .unwrap();
    }

    /// A member's health as the catalog spells it.
    fn health(&self, member: &str) -> String {
        self.catalog
            .lock()
            .unwrap()
            .member(member)
            .unwrap()
            .unwrap()
            .health
    }

    /// The wreckage a crash leaves: an intent that was written and never
    /// finished, on a key no member holds.
    fn leave_an_open_intent(&self) {
        self.catalog
            .lock()
            .unwrap()
            .write(|tx| {
                journal::begin_intent(
                    tx,
                    NewIntent::new(JournalOp::Place, "objects/one")
                        .sized(400)
                        .destination("aws")
                        .destination_physical("objects/one"),
                    NOW,
                )
            })
            .unwrap();
    }

    /// How many members the catalog's registry knows.
    fn registered(&self) -> usize {
        self.catalog.lock().unwrap().members().unwrap().len()
    }
}

fn id(raw: &str) -> MemberId {
    MemberId::new(raw).unwrap()
}

/// A pool write request: the caller's condition is `CreateNew`, which every fake member
/// here honours.
fn put_request(key: &str, bytes: &[u8]) -> PutRequest {
    let mut request = PutRequest::new(ObjectKey::new(key).unwrap(), Bytes::copy_from_slice(bytes));
    request.condition = WriteCondition::CreateNew;
    request
}

fn config() -> Config {
    Config::default()
}

/// The document reaches the store: one adapter per member, all of them
/// registered in the catalog the store routes through.
#[test]
fn a_pool_document_becomes_a_store_over_every_member() {
    let fixture = Fixture::new(Some(1_000));
    assert_eq!(fixture.store.members().count(), 2);
    // `build` is the door that registers members; `locations.member_id` is a
    // foreign key into this table, so a pool that could not register itself
    // would refuse its first copy
    assert_eq!(fixture.registered(), 2);

    tokio::runtime::Runtime::new().unwrap().block_on(async {
        fixture.put("objects/one", &[7u8; 400]).await;
        // one copy, on one member -- never the same key on both
        assert_eq!(fixture.aws.object_count() + fixture.cold.object_count(), 1);
    });
}

/// The number Windows shows as free is the admission budget, not the total: the
/// two are equal only on an empty pool, which is exactly the lie a fixed source
/// would tell forever.
#[test]
fn the_capacity_view_reports_the_budget_and_not_the_total() {
    let fixture = Fixture::new(Some(1_000));
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        fixture.put("objects/one", &[7u8; 400]).await;

        // 2 members x 1000 bytes promised, 400 used: total 2000, free 1600.
        // The view is read first because the atomics are refreshed by a store
        // call or by a query older than the refresh window -- which is the whole
        // rule: no timer, and never a number from the future.
        let view = fixture.capacity.view(NOW).unwrap();
        assert_eq!(view.totals.total, Some(2_000));
        assert_eq!(view.totals.free, 1_600);
        assert_eq!(view.totals.used, 400);
        assert_eq!(fixture.capacity.total(), 2_000);
        assert_eq!(fixture.capacity.free(), 1_600);
    });
}

/// A pool that states no total shows `0` free and says why, once, at mount. It
/// never shows the members' bytes as free space: nothing promised them.
#[test]
fn a_pool_without_a_total_states_zero_free_and_warns() {
    let fixture = Fixture::new(None);
    assert_eq!(fixture.capacity.total(), 0, "no total was stated");
    assert_eq!(fixture.capacity.free(), 0, "no total means no promise");

    let notices = super::super::pool_notices("bulk", &fixture.capacity, false, NOW).unwrap();
    let text = notices.join("");
    assert!(
        text.contains("no member of pool bulk states a capacity_limit"),
        "{text}"
    );
    assert!(text.contains("0 bytes free"), "{text}");
    assert!(
        text.contains("pool member update bulk"),
        "the warning says how to fix it: {text}"
    );
}

/// A member the document points at a key file that is not there is refused by
/// name and with the path: signing as somebody else is a data-loss bug, so this
/// never falls back to whatever the SDK chain finds.
#[test]
fn a_member_whose_sealed_keys_are_missing_is_refused_by_name() {
    let dir = TestDir::new("cli-pool-mount-keys");
    let mut document = document(Some(1_000));
    let missing = dir.join("credentials/aws.dpapi");
    document.members[0].credentials_file = Some(missing.clone());
    let pool = document.to_pool().unwrap();

    let error = match super::members(&document, &pool, &config(), dir.path(), &super::Providers) {
        Err(error) => error,
        Ok(_) => panic!("a member with no key file must be refused"),
    };
    let text = error.to_string();
    assert!(text.contains("aws"), "{text}");
    assert!(text.contains(&missing.display().to_string()), "{text}");
    assert!(text.contains("use_installer_credentials"), "{text}");
    assert_eq!(
        error.exit_code(),
        crate::EXIT_INCOMPLETE_STEPS,
        "a pool that cannot be assembled exits 4, never as a mounted volume"
    );
}

/// A journal row an earlier mount left open is what the recovery pass is for:
/// it runs before the drive letter exists, and it settles the row.
#[test]
fn recovery_settles_the_pool_journal_before_the_volume_exists() {
    let fixture = Fixture::new(Some(1_000));
    fixture.leave_an_open_intent();
    assert_eq!(open_intents(&fixture.catalog_path).unwrap(), 1);

    let runtime = tokio::runtime::Runtime::new().unwrap();
    // the pass settles what nobody has touched for a minute, so "now" is the
    // real clock and the intent above is old by then
    let report = runtime
        .block_on(super::super::pool_settle(
            &fixture.store,
            crate::pool::now_ms(),
            &CancellationToken::new(),
        ))
        .unwrap();
    assert!(report.contains("1 intent(s) seen"), "{report}");
    assert_eq!(
        open_intents(&fixture.catalog_path).unwrap(),
        0,
        "the journal is settled"
    );
}

/// A catalog that will not open is exit 4 with the path in the message: the
/// mount stops there, because a pool with no catalog addresses nothing.
#[test]
fn a_catalog_that_will_not_open_is_an_exit_four_failure() {
    let dir = TestDir::new("cli-pool-mount-badcatalog");
    let path = dir.join("pools/bulk/catalog.db");
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, b"this is not a sqlite file").unwrap();

    let error = open_catalog(&path, "bulk", NOW).unwrap_err();
    let text = error.to_string();
    assert!(text.contains(&path.display().to_string()), "{text}");
    assert!(text.contains("could not be opened"), "{text}");
    assert_eq!(error.exit_code(), crate::EXIT_INCOMPLETE_STEPS);
}

/// `--readonly` settles nothing, so a catalog an earlier mount left
/// half-written is refused by count instead of being mounted over.
#[test]
fn a_read_only_mount_refuses_a_catalog_with_unsettled_work() {
    let fixture = Fixture::new(Some(1_000));
    fixture.leave_an_open_intent();

    let document = document(Some(1_000));
    let layout = Layout::under(fixture.dir.path());
    // the catalog the mount would open is the fixture's, so point the layout at
    // the same file
    let error = crate::engine::Prepared::new(
        "bulk",
        &document,
        &config(),
        &layout,
        true,
        NOW,
        std::path::Path::new("unused.toml"),
    )
    .err()
    .expect("a read-only mount over an open journal is refused");
    let text = error.to_string();
    assert!(text.contains("1 unfinished operation"), "{text}");
    assert!(text.contains("--readonly"), "{text}");
    assert_eq!(error.exit_code(), crate::EXIT_INCOMPLETE_STEPS);
}

/// The pool's file tree never lives under the prefix the pool reserves for
/// control objects.
///
/// Everything under `.s3drive/` is routed to the pinned control member by the
/// pool's own rules, so a data key there would land every object of every pool
/// on one member and placement would decide nothing. This pins the two prefixes
/// apart, because the failure is invisible until somebody looks at where the
/// bytes went.
#[test]
fn the_pool_file_tree_sits_beside_the_reserved_prefix() {
    let document = document(Some(1_000));
    let pool = document.to_pool().unwrap();
    let namespace = super::pool_namespace().unwrap();
    let data = namespace.data_key(s3drive_namespace::EntryId::root());
    assert!(
        !pool.is_reserved(&data),
        "{data} is a control key, so every pool object would land on the control member"
    );
    assert!(!namespace.service_prefix().starts_with('.'));
}

#[test]
fn a_virtual_pool_claims_the_limit_the_operator_set() {
    let mut document = document(Some(1_000));
    document.capacity.mode = CapacityMode::Virtual;
    document.capacity.limit = Some(ByteSize::from_bytes(700));
    // nothing is registered in this in-memory catalog, so the overcommit check
    // (a claim above what the members declare) has nothing to compare against:
    // the operator said so, and the mode is exercised for its arithmetic
    document.capacity.allow_overcommit = true;
    document.validate().unwrap();
    let pool = document.to_pool().unwrap();
    let catalog = Arc::new(Mutex::new(
        PoolCatalog::open_in_memory(PoolMeta::new("bulk"), NOW).unwrap(),
    ));
    let capacity = Capacity::new(Arc::clone(&catalog), &pool, super::limits_of(&document));
    let view = capacity.view(NOW).unwrap();
    assert_eq!(view.totals.total, Some(700), "the claim is the total");
    assert_eq!(capacity.total(), 700);
    // `free` is 0 here because this catalog has no members registered, and a
    // pool with no member has no room: the arithmetic is the catalog's, and the
    // budget test above is the one with bytes in it
    assert_eq!(view.totals.free, 0);
}

/// A read-only mount brings nothing up: it is the CLI's `Recovery::Off` pass and
/// no lock, which is why the "unsettled catalog" refusal above is the only safe
/// answer for a dirty one.
#[test]
fn a_read_only_mount_settles_nothing() {
    let fixture = Fixture::new(Some(1_000));
    fixture.leave_an_open_intent();
    // the mount path turns `--readonly` into "settle nothing"; the count is what
    // it refuses on, and this is the same count
    assert_eq!(open_intents(&fixture.catalog_path).unwrap(), 1);
    assert!(!Recovery::Off.settles());
}

/// A member that refuses a write for space is `full` in the catalog, and the next
/// placement stops offering it — the refusal names the member, so the operator can see
/// which one went full.
#[test]
fn a_write_refused_for_space_marks_the_member_full_and_placement_skips_it() {
    // aws is at its own ceiling: every put is refused `InsufficientCapacity`
    let fixture = Fixture::with_profiles(
        Some(1_000),
        MemberProfile::new("aws").domain("aws").capacity_bytes(10),
        MemberProfile::new("cold").domain("cold"),
    );
    // the pool starts knowing only aws can take this write; cold is out until it comes back
    fixture.set_health("cold", MemberHealth::Offline);

    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let first = fixture.put_err("objects/one", &[7u8; 400]).await;
        assert!(
            matches!(
                first,
                s3drive_storage::StorageError::InsufficientCapacity { ref member, .. }
                    if member == "aws"
            ),
            "the refusal names the full member: {first:?}"
        );
        assert_eq!(
            fixture.health("aws"),
            "full",
            "the refusal is the catalog's fact, not just the store's memory"
        );

        // cold comes back and the retry has to land there, not on the full member
        fixture.set_health("cold", MemberHealth::Healthy);
        fixture.put("objects/one", &[7u8; 400]).await;
        assert_eq!(fixture.aws.object_count(), 0, "aws is skipped");
        assert_eq!(fixture.cold.object_count(), 1, "the retry lands on cold");
    });
}

/// An offline member stops being offered space in the capacity view, and the volume's
/// free number drops by its share — but the bytes it still holds stay counted as used.
#[test]
fn an_offline_member_stops_offering_space_but_still_counts_its_bytes() {
    let fixture = Fixture::new(Some(1_000));
    // one object on aws, written behind the seam like a completed put
    fixture.seed_on("aws", "objects/one", &[7u8; 400]);
    fixture.set_health("aws", MemberHealth::Offline);

    let view = fixture.capacity.view(NOW).unwrap();
    assert_eq!(view.totals.total, Some(2_000), "total does not shrink");
    assert_eq!(
        view.totals.used, 400,
        "the bytes are still there, so they are used"
    );
    assert_eq!(
        view.totals.free, 1_000,
        "only cold's free space is reachable; aws offers nothing"
    );
    assert_eq!(fixture.capacity.free(), 1_000);
    let eligible: Vec<_> = view.write_eligible().cloned().collect();
    assert_eq!(eligible, [id("cold")]);
}

/// A pool whose members are all offline shows `0` free (not a fake number) and a create
/// says why — naming an offline member — instead of failing with a made-up "disk full".
#[test]
fn a_pool_with_every_member_offline_shows_zero_free_and_says_why() {
    let fixture = Fixture::new(Some(1_000));
    fixture.seed_on("aws", "objects/one", &[7u8; 400]);
    fixture.set_health("aws", MemberHealth::Offline);
    fixture.set_health("cold", MemberHealth::Offline);

    let view = fixture.capacity.view(NOW).unwrap();
    assert_eq!(
        view.totals.free, 0,
        "nothing is reachable, so nothing is free"
    );
    assert_eq!(view.totals.total, Some(2_000));
    assert_eq!(view.totals.used, 400);
    assert_eq!(fixture.capacity.free(), 0);

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let error = runtime.block_on(fixture.put_err("objects/two", &[7u8; 10]));
    assert!(
        matches!(error, s3drive_storage::StorageError::Unavailable { .. }),
        "an unreachable pool is not a full one: {error:?}"
    );
    assert!(
        error.to_string().contains("offline"),
        "the refusal says the member is offline: {error}"
    );
}

/// A read-only volume never takes the writer lock: its own read path notices a member
/// that starts failing, the row goes degraded then offline, and the free space the
/// volume advertises drops by that member's share — with no catalog write per read.
#[test]
fn reads_take_a_failing_member_offline_and_free_drops() {
    let fixture = Fixture::new(Some(1_000));
    fixture.seed_on("aws", "objects/one", &[7u8; 400]);
    fixture
        .catalog
        .lock()
        .unwrap()
        .write(|tx| {
            tx.execute_batch(
                "CREATE TABLE health_writes(n INTEGER);
                 INSERT INTO health_writes(n) VALUES (0);
                 CREATE TRIGGER count_health AFTER UPDATE OF health ON members
                 BEGIN UPDATE health_writes SET n = n + 1; END;",
            )?;
            Ok::<(), rusqlite::Error>(())
        })
        .unwrap();
    let writes = || -> i64 {
        fixture
            .catalog
            .lock()
            .unwrap()
            .read(|conn| Ok(conn.query_row("SELECT n FROM health_writes", [], |row| row.get(0))?))
            .unwrap()
    };
    let request = || {
        GetRangeRequest::new(
            ObjectKey::new("objects/one").unwrap(),
            ByteRange::open_ended(0),
        )
    };

    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        // the member is up: a hundred reads keep it healthy and write no row
        for _ in 0..100 {
            fixture
                .store
                .get_range(request(), CancellationToken::new())
                .await
                .unwrap();
        }
        assert_eq!(fixture.health("aws"), "healthy");
        assert_eq!(writes(), 0, "a healthy read costs no catalog write");
        assert_eq!(fixture.capacity.view(NOW).unwrap().totals.free, 1_600);

        // then it starts failing: the tracker's thresholds move the row, and the
        // volume's free number drops by aws's share
        fixture.fake("aws").set_offline(true);
        for _ in 0..10 {
            assert!(matches!(
                fixture
                    .store
                    .get_range(request(), CancellationToken::new())
                    .await,
                Err(StorageError::Unavailable { .. })
            ));
        }
        assert_eq!(fixture.health("aws"), "degraded");

        for _ in 0..200 {
            let _ = fixture
                .store
                .get_range(request(), CancellationToken::new())
                .await;
        }
        assert_eq!(fixture.health("aws"), "offline");
        let view = fixture.capacity.view(NOW).unwrap();
        assert_eq!(
            view.totals.free, 1_000,
            "only cold's share is advertised; the dead member offers nothing"
        );
        assert_eq!(view.totals.used, 400, "its bytes are still accounted for");
        assert_eq!(
            writes(),
            2,
            "degraded and offline are the only two transitions over 310 reads"
        );
    });
}

// ---------------------------------------------------------------------------
// reloading the document under a running store
// ---------------------------------------------------------------------------

/// A pool document in the shape the reload test edits: `use_installer_credentials`
/// is stated per member so a fake adapter never needs a sealed key file.
fn reloadable_document(members: &[(&str, u64, bool)]) -> String {
    let mut text = String::from(
        "[pool]\nname = \"bulk\"\ndrive_letter = \"U:\"\nconsistency = \"exclusive\"\n\n\
         [pool.capacity]\nmode = \"quota\"\n\n[pool.metadata]\nmember = \"aws\"\n",
    );
    for (member, limit, installer) in members {
        text.push_str(&format!(
            "\n[[pool.members]]\nid = \"{member}\"\nprovider = \"s3\"\n\
             endpoint = \"https://{member}.example.com\"\nbucket = \"pool-{member}\"\n\
             capacity_limit = {limit}\nuse_installer_credentials = {installer}\n\
             [pool.members.capabilities]\nconditional_writes = \"confirmed\"\n"
        ));
    }
    text
}

/// Member adapters looked up by id: the reload asks for one per `[[pool.members]]`
/// table and a missing id is the "member without keys" the reload must name.
struct FakeAdapters {
    by_id: Mutex<BTreeMap<String, Arc<dyn ObjectStore>>>,
}

impl FakeAdapters {
    fn new() -> Self {
        Self {
            by_id: Mutex::new(BTreeMap::new()),
        }
    }

    fn add(&self, member: &str, store: Arc<dyn ObjectStore>) {
        self.by_id.lock().unwrap().insert(member.to_owned(), store);
    }
}

impl Adapters for FakeAdapters {
    fn store(
        &self,
        entry: &MemberEntry,
        _config: &Config,
        _data_dir: &std::path::Path,
    ) -> Result<Arc<dyn ObjectStore>, CliError> {
        self.by_id
            .lock()
            .unwrap()
            .get(&entry.id)
            .cloned()
            .ok_or_else(|| {
                CliError::PoolMount(format!(
                    "member {:?} has no sealed keys in this test",
                    entry.id
                ))
            })
    }
}

/// `pool member add` (and every document edit) reaches a running store through
/// the document reader on the reload window: the added member takes the next
/// write, the changed limits are enforced at once, the old member still answers,
/// and an edit naming a member with no keys is refused without disturbing the set.
#[test]
fn a_running_pool_reloads_the_document_and_places_new_writes_on_the_added_member() {
    let dir = TestDir::new("cli-pool-reload");
    let config_path = dir.join("config.toml");
    let initial = reloadable_document(&[("aws", 1_000, false), ("cold", 1_000, false)]);
    std::fs::write(&config_path, &initial).unwrap();
    let config = Config::from_toml_str(&initial).unwrap();
    let pool_document = config.pool.clone().unwrap();
    let layout = Layout::under(dir.path());

    let aws = Arc::new(FakeMember::new(MemberProfile::new("aws").domain("aws")));
    let cold = Arc::new(FakeMember::new(MemberProfile::new("cold").domain("cold")));
    let third = Arc::new(FakeMember::new(MemberProfile::new("third").domain("third")));
    let adapters = Arc::new(FakeAdapters::new());
    adapters.add("aws", Arc::clone(&aws) as Arc<dyn ObjectStore>);
    adapters.add("cold", Arc::clone(&cold) as Arc<dyn ObjectStore>);

    let assembly = super::open(
        "bulk",
        &pool_document,
        &config,
        &layout,
        NOW,
        adapters.as_ref(),
    )
    .unwrap();
    let store = Arc::clone(assembly.store());
    let reloader = Arc::new(DocumentReloader::new(
        config_path.clone(),
        "bulk",
        layout.clone(),
        adapters.clone(),
    ));
    store.set_reloader(reloader);
    store.set_reload_every_ms(0);

    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        store
            .put(put_request("old/a", b"hello"), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(store.pool().epoch, 1);
        assert_eq!(store.catalog().membership_epoch().unwrap(), 1);

        // the operator edits the document: the two old members are capped to 1
        // byte (less than they already hold) and a third member joins with room
        adapters.add("third", Arc::clone(&third) as Arc<dyn ObjectStore>);
        std::fs::write(
            &config_path,
            reloadable_document(&[
                ("aws", 1, false),
                ("cold", 1, false),
                ("third", 1_000, false),
            ]),
        )
        .unwrap();

        // the next store call rides the window and picks the document up
        store
            .put(put_request("new/b", &[7u8; 10]), CancellationToken::new())
            .await
            .unwrap();

        let rows = store
            .catalog()
            .read(|catalog| {
                catalog
                    .read(|conn| s3drive_catalog::federation::objects::locations_of(conn, "new/b"))
            })
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].member_id, "third",
            "the new write lands on the member the reload added"
        );
        assert_eq!(third.object_count(), 1);
        assert_eq!(store.pool().epoch, 2, "one membership epoch bump");
        assert_eq!(store.catalog().membership_epoch().unwrap(), 2);
        let report = store.last_reload().unwrap();
        assert!(report.applied);
        assert_eq!(report.epoch, 2);
        assert!(
            report.added.iter().any(|member| member.as_str() == "third"),
            "{report:?}"
        );
        // the changed limits reached the live capacity view: the old members report
        // the 1-byte ceiling and the pool total is the new one (1 + 1 + 1000)
        let view = assembly.capacity().view(NOW).unwrap();
        assert_eq!(view.member(&id("aws")).unwrap().capacity.limit, Some(1));
        assert_eq!(
            view.member(&id("third")).unwrap().capacity.limit,
            Some(1_000)
        );
        assert_eq!(view.totals.total, Some(1_002));

        // the old object is still served by the member that holds it
        let read = store
            .get_range(
                GetRangeRequest::new(ObjectKey::new("old/a").unwrap(), ByteRange::open_ended(0)),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(&read.data[..], b"hello");

        // an edit adding a member with no usable keys is refused by name and the
        // set that runs keeps serving
        std::fs::write(
            &config_path,
            reloadable_document(&[
                ("aws", 1, false),
                ("cold", 1, false),
                ("third", 1_000, false),
                ("fourth", 1_000, true),
            ]),
        )
        .unwrap();
        store
            .put(put_request("new/c", &[1u8; 5]), CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(
            store.members().count(),
            3,
            "the refused reload changed nothing"
        );
        assert_eq!(store.pool().epoch, 2, "and bumped no epoch");
        assert!(store.member(&id("fourth")).is_none());
        assert_eq!(store.catalog().membership_epoch().unwrap(), 2);
        assert_eq!(third.object_count(), 2, "the old set took the write");
    });
}
