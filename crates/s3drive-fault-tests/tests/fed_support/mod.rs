//! A federated pool as the product assembles one: several members of the fake
//! fleet, a **real** catalog file, the real chooser, and the capacity arithmetic
//! reading the catalog's own ledger.
//!
//! Every piece of this subsystem was tested alone. The job of this module is to
//! put them in one object so a test can say "run a hundred operations through
//! the trait and tell me, after each one, whether the four places agree":
//!
//! - the catalog's location rows against the bytes the members really hold;
//! - `capacity.indexed_used` against the sum of those rows (`reconcile`);
//! - the reservation table against the calls that are still in flight;
//! - the listing against the live keys the model says exist.
//!
//! Nothing here is production code and nothing sleeps: the members run on one
//! logical clock and every "random" choice comes from a seed the failing test
//! prints.

#![allow(dead_code, clippy::unwrap_used, clippy::expect_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use s3drive_capacity::{CapacityError, CapacityPolicy, PoolLimits, PoolMember};
use s3drive_catalog::federation::{
    JournalRow, LocationRow, LocationState, ObjectRow, PoolCatalog, PoolMeta, objects,
};
use s3drive_core::{ByteRange, ChecksumAlgorithm, ObjectKey, UploadId, WriteCondition};
use s3drive_fault_tests::fleet::{FakeMember, Fleet, MemberProfile, Method};
use s3drive_federation::{CapacitySource, CatalogHandle, FederatedStore, FederatedStoreBuilder};
use s3drive_placement::PlacementEngine;
use s3drive_pool::{
    ConditionalWriteSupport, Endpoint, HostPolicy, MemberHealth, MemberId, MemberLifecycle,
    MemberSet, MemberSpec, MetadataPolicy, Pool, PoolId, ProviderKind,
};
use s3drive_storage::{
    AbortMultipartRequest, CompleteMultipartOutcome, CompleteMultipartRequest, CopyOutcome,
    CopyRequest, CreateMultipartOutcome, CreateMultipartRequest, DeleteRequest, GetRangeOutcome,
    GetRangeRequest, HeadRequest, ListPageOutcome, ListPartsOutcome, ListPartsRequest, ListRequest,
    ListUploadsRequest, ObjectMetadata, ObjectStore, PutRequest, StorageError, UploadPartRequest,
};
use s3drive_testkit::TestDir;
use tokio_util::sync::CancellationToken;

/// The member the pool pins for control objects and takes the first placement
/// decision from when everything else is equal.
pub const CONTROL: &str = "aws";

/// The instant every fixture opens its catalog at. The store stamps that number
/// on the members it registers, so a reopened catalog sees the same pool.
pub const NOW: u64 = 1_000;

/// One gibibyte of declared member capacity.
pub const GIB: u64 = 1 << 30;

/// A key the pool keeps to itself; a member's own keys under it are not the
/// catalog's business and are excluded from every "who holds what" count.
pub fn reserved_prefix() -> &'static str {
    ".s3drive/"
}

// ---------------------------------------------------------------------------
// the fixture
// ---------------------------------------------------------------------------

/// A fleet, a pool document and a directory a catalog file lives in.
pub struct Fixture {
    /// The members, on one logical clock.
    pub fleet: Arc<Fleet>,
    /// The pool's own description of those members.
    pub specs: Vec<MemberSpec>,
    /// The document the store is built from.
    pub pool: Pool,
    /// What each member's health is said to be, as the capacity view reports it.
    ///
    /// The rows the store's arithmetic reads are the *observed* ones, which is
    /// why a test that takes a member offline has to say so here as well as on
    /// the member itself: those are the two facts the product has.
    pub health: Arc<Mutex<BTreeMap<String, MemberHealth>>>,
    dir: TestDir,
}

/// The fleet the soak and the flap tests share: four members that all honour
/// conditions and multipart, with different declared capacities so placement
/// has a reason to choose.
pub fn four_profiles() -> Vec<MemberProfile> {
    vec![
        MemberProfile::new("aws")
            .domain("aws-production")
            .capacity_bytes(500 * GIB)
            .conditional_writes(true)
            .multipart(true)
            .checksums(vec![ChecksumAlgorithm::Sha256]),
        MemberProfile::new("r2")
            .domain("cloudflare-account")
            .capacity_bytes(900 * GIB)
            .conditional_writes(true)
            .multipart(true),
        MemberProfile::new("b2")
            .domain("backblaze-account")
            .capacity_bytes(700 * GIB)
            .conditional_writes(true)
            .multipart(true),
        MemberProfile::new("minio")
            .domain("self-hosted")
            .capacity_bytes(300 * GIB)
            .conditional_writes(true)
            .multipart(true),
    ]
}

impl Fixture {
    /// A fixture over `profiles`, with a catalog file of its own.
    pub fn new(tag: &str, seed: u64, profiles: Vec<MemberProfile>) -> Self {
        let fleet = Arc::new(Fleet::builder(seed).extend(profiles).build());
        let mut health = BTreeMap::new();
        let specs: Vec<MemberSpec> = fleet
            .member_ids()
            .iter()
            .map(|id| {
                health.insert(id.clone(), MemberHealth::Healthy);
                let capacity = fleet.member(id).configured_capacity();
                spec(id, if capacity == 0 { 10 * GIB } else { capacity })
            })
            .collect();
        let pool = pool(&specs);
        Self {
            fleet,
            specs,
            pool,
            health: Arc::new(Mutex::new(health)),
            dir: TestDir::new(tag),
        }
    }

    /// The four-member example: `aws`, `r2`, `b2`, `minio`.
    pub fn four(tag: &str, seed: u64) -> Self {
        Self::new(tag, seed, four_profiles())
    }

    /// Where the catalog file lives.
    pub fn path(&self) -> PathBuf {
        self.dir.path().join("catalog.db")
    }

    /// The directory the catalog and anything the test keeps beside it live in.
    pub fn dir(&self) -> &Path {
        self.dir.path()
    }

    /// A second connection to the catalog file, the way a CLI process beside a
    /// mount has one. Nothing is shared but the file.
    pub fn rival(&self) -> PoolCatalog {
        PoolCatalog::open(&self.path(), PoolMeta::new("test-pool"), NOW).unwrap()
    }

    /// One open session: a catalog on the file and the store built over the
    /// fleet's members. Dropping it is what a process death looks like.
    pub fn session(&self) -> Session {
        self.session_with(|_id, store| store)
    }

    /// A session whose member stores are wrapped, so a test can stand between
    /// the store and a member without touching either. The wrapper sees the
    /// member id, so one wrapper can be armed for one member only.
    pub fn session_with(
        &self,
        wrap: impl Fn(&str, Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore>,
    ) -> Session {
        let shared = Arc::new(Mutex::new(self.rival()));
        let handle = CatalogHandle::from_shared(Arc::clone(&shared));
        let capacity = Arc::new(CatalogCapacity {
            shared: Arc::clone(&shared),
            limits: self
                .specs
                .iter()
                .map(|spec| (spec.id.as_str().to_owned(), spec.capacity_limit))
                .collect(),
            health: Arc::clone(&self.health),
        });
        let placement = Arc::new(
            PlacementEngine::new(self.pool.placement.clone())
                .unwrap()
                .with_reserved_prefix(&self.pool.reserved_prefix)
                .unwrap()
                .with_control_member(MemberId::new(CONTROL).unwrap()),
        );
        let mut builder =
            FederatedStoreBuilder::new(self.pool.clone(), handle, capacity, placement);
        let mut stores: BTreeMap<String, Arc<dyn ObjectStore>> = BTreeMap::new();
        for (id, store) in self.fleet.stores() {
            let spec = self
                .specs
                .iter()
                .find(|spec| spec.id.as_str() == id)
                .cloned()
                .unwrap();
            let store = wrap(&id, store);
            stores.insert(id.clone(), Arc::clone(&store));
            builder = builder.member(spec, store);
        }
        let store = builder.build(NOW).unwrap();
        Session {
            store,
            shared,
            stores,
            fleet: Arc::clone(&self.fleet),
            health: Arc::clone(&self.health),
        }
    }

    /// A member, for reading its bytes and its call log.
    pub fn member(&self, id: &str) -> &FakeMember {
        self.fleet.member(id)
    }

    /// Tell the pool that one member is down (or back): the member refuses every
    /// call, the capacity view stops offering it, and the store's own record of
    /// its health follows, which is what the read path and recovery gate on.
    pub fn set_down(&self, session: &Session, id: &str, down: bool) {
        self.fleet.member(id).set_offline(down);
        *self.health.lock().unwrap().get_mut(id).unwrap() = if down {
            MemberHealth::Offline
        } else {
            MemberHealth::Healthy
        };
        let member = session.store.member(&MemberId::new(id).unwrap()).unwrap();
        member.set_health(if down {
            MemberHealth::Offline
        } else {
            MemberHealth::Healthy
        });
    }
}

/// A pool spec for one member of the fleet.
pub fn spec(id: &str, capacity_limit: u64) -> MemberSpec {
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
    spec.capacity_limit = Some(capacity_limit);
    spec.conditional_writes = ConditionalWriteSupport::Confirmed;
    spec
}

/// The pool document: one copy by default, the control member pinned.
pub fn pool(specs: &[MemberSpec]) -> Pool {
    let metadata = MetadataPolicy::new(MemberId::new(CONTROL).unwrap());
    Pool::new(
        PoolId::new("test-pool").unwrap(),
        MemberSet::new(specs.to_vec()).unwrap(),
        metadata,
    )
    .unwrap()
}

/// The pool's numbers, read from the catalog's own ledger at call time.
///
/// This is the production shape: `pool status`, the volume's free figure and
/// admission all read the same rows, so a test that puts bytes through the seam
/// and then asks for a view is asking the question Windows asks.
struct CatalogCapacity {
    shared: Arc<Mutex<PoolCatalog>>,
    limits: BTreeMap<String, Option<u64>>,
    health: Arc<Mutex<BTreeMap<String, MemberHealth>>>,
}

impl CapacitySource for CatalogCapacity {
    fn limits(&self) -> PoolLimits {
        PoolLimits::new(CapacityPolicy::quota())
    }

    fn members(&self, _now_ms: u64) -> Result<Vec<PoolMember>, CapacityError> {
        let rows = {
            let catalog = self.shared.lock().unwrap_or_else(PoisonError::into_inner);
            catalog
                .member_capacities()
                .expect("the catalog answers its own ledger")
        };
        let health = self.health.lock().unwrap_or_else(PoisonError::into_inner);
        Ok(rows
            .iter()
            .filter_map(|row| {
                let mut capacity = row.as_capacity()?;
                capacity.limit = self.limits.get(&row.member_id).copied().flatten();
                let state = health
                    .get(&row.member_id)
                    .copied()
                    .unwrap_or(MemberHealth::Healthy);
                Some(PoolMember::new(capacity, state, MemberLifecycle::Attached))
            })
            .collect())
    }
}

// ---------------------------------------------------------------------------
// one open session
// ---------------------------------------------------------------------------

/// The store, the catalog file behind it, and the fleet it writes to.
pub struct Session {
    /// The assembled store. Every operation goes through it as a trait object,
    /// the way the engine holds one.
    pub store: FederatedStore,
    /// The catalog connection the store uses; a test reads rows through it.
    pub shared: Arc<Mutex<PoolCatalog>>,
    /// The member stores the pool was built with — wrapped ones included, so a
    /// test that stands between the store and a member can also hand the same
    /// wrapped member to the rebalancer's move context.
    pub stores: BTreeMap<String, Arc<dyn ObjectStore>>,
    /// The members.
    pub fleet: Arc<Fleet>,
    /// What the capacity view says about each member's health.
    pub health: Arc<Mutex<BTreeMap<String, MemberHealth>>>,
}

impl Session {
    /// A move context over the same catalog and the same (wrapped) members.
    ///
    /// The drain path is the other writer of this pool, and the crash matrix is the one
    /// decision procedure for both — so a test that kills a move and then runs
    /// recovery must use both against one catalog.
    pub fn move_ctx(
        &self,
        options: s3drive_rebalancer::MoveOptions,
    ) -> s3drive_rebalancer::MoveCtx {
        let mut ctx = s3drive_rebalancer::MoveCtx::new(Arc::clone(&self.shared), options);
        for (id, store) in &self.stores {
            ctx = ctx.with_member(id.clone(), Arc::clone(store));
        }
        ctx
    }
}

impl Session {
    /// The store as the engine sees it.
    pub fn seam(&self) -> &dyn ObjectStore {
        &self.store
    }

    /// Read one closure against the catalog, with sqlite's own errors.
    pub fn q<T>(&self, f: impl FnOnce(&rusqlite::Connection) -> rusqlite::Result<T>) -> T {
        self.qf(|conn| f(conn).map_err(Into::into))
    }

    /// Read one closure against the catalog, with the catalog's own errors.
    pub fn qf<T>(
        &self,
        f: impl FnOnce(&rusqlite::Connection) -> s3drive_catalog::federation::Result<T>,
    ) -> T {
        let catalog = self.shared.lock().unwrap_or_else(PoisonError::into_inner);
        catalog.read(f).unwrap()
    }

    /// The watermark the snapshot writer would stamp.
    pub fn seq(&self) -> u64 {
        self.shared
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .seq()
            .unwrap()
    }

    /// `PoolCatalog::reconcile`, as the drift report a `pool verify` shows.
    pub fn reconcile(&self) -> s3drive_catalog::federation::ledger::ReconcileReport {
        self.shared
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .reconcile()
            .unwrap()
    }

    /// Every object row the catalog keeps, live and tombstoned.
    pub fn object_rows(&self) -> Vec<ObjectRow> {
        self.qf(|conn| {
            let mut statement = conn.prepare("SELECT * FROM objects ORDER BY key")?;
            let mut rows = statement.query([])?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                out.push(ObjectRow::from_row(row)?);
            }
            Ok(out)
        })
    }

    /// Every live object row, in key order.
    pub fn live_objects(&self) -> Vec<ObjectRow> {
        self.object_rows()
            .into_iter()
            .filter(|row| !row.is_deleted())
            .collect()
    }

    /// Every location row of one key.
    pub fn locations_of(&self, key: &str) -> Vec<LocationRow> {
        self.qf(|conn| objects::locations_of(conn, key))
    }

    /// Every location row in the catalog, in key/member order.
    pub fn all_locations(&self) -> Vec<LocationRow> {
        self.qf(|conn| {
            let mut statement =
                conn.prepare("SELECT * FROM locations ORDER BY object_key, member_id")?;
            let mut rows = statement.query([])?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                out.push(LocationRow::from_row(row)?);
            }
            Ok(out)
        })
    }

    /// How many claims the ledger holds right now.
    pub fn reservations(&self) -> u64 {
        self.q(|conn| {
            conn.query_row("SELECT COUNT(*) FROM reservations", [], |row| {
                row.get::<_, i64>(0)
            })
            .map(|count| count as u64)
        })
    }

    /// The claims themselves, for a message that says which one leaked.
    pub fn reservation_rows(&self) -> Vec<(String, String, u64)> {
        self.q(|conn| {
            let mut statement =
                conn.prepare("SELECT id, object_key, bytes FROM reservations ORDER BY id")?;
            let rows = statement.query_map([], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get::<_, i64>(2)? as u64))
            })?;
            rows.collect()
        })
    }

    /// Journal rows that are not terminal, regardless of how fresh they are.
    pub fn open_intents_all(&self) -> Vec<JournalRow> {
        self.qf(|conn| {
            let mut statement = conn.prepare(
                "SELECT * FROM journal WHERE state NOT IN ('committed', 'abandoned') ORDER BY seq",
            )?;
            let mut rows = statement.query([])?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                out.push(JournalRow::from_row(row)?);
            }
            Ok(out)
        })
    }

    /// Every journal row of one key, oldest first.
    pub fn journal_of(&self, key: &str) -> Vec<JournalRow> {
        self.qf(|conn| {
            let mut statement =
                conn.prepare("SELECT * FROM journal WHERE object_key = ?1 ORDER BY seq")?;
            let mut rows = statement.query([key])?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                out.push(JournalRow::from_row(row)?);
            }
            Ok(out)
        })
    }

    /// Every upload row the catalog holds, in upload-key order.
    pub fn upload_rows(&self) -> Vec<s3drive_catalog::federation::MultipartRow> {
        self.qf(|conn| {
            let mut statement = conn.prepare("SELECT * FROM multipart ORDER BY upload_key")?;
            let mut rows = statement.query([])?;
            let mut out = Vec::new();
            while let Some(row) = rows.next()? {
                out.push(s3drive_catalog::federation::MultipartRow::from_row(row)?);
            }
            Ok(out)
        })
    }

    /// The upload row of one key, if the catalog holds one.
    pub fn upload_row(&self, key: &str) -> Option<s3drive_catalog::federation::MultipartRow> {
        self.upload_rows()
            .into_iter()
            .find(|row| row.object_key == key)
    }

    /// The catalog's `indexed_used` for one member, as stored.
    pub fn indexed_used(&self, member: &str) -> u64 {
        self.q(|conn| {
            use rusqlite::OptionalExtension as _;
            conn.query_row(
                "SELECT indexed_used FROM capacity WHERE member_id = ?1",
                [member],
                |row| row.get::<_, i64>(0),
            )
            .optional()
            .map(|value| value.unwrap_or(0) as u64)
        })
    }

    /// One member of the fleet.
    pub fn member(&self, id: &str) -> &FakeMember {
        self.fleet.member(id)
    }

    /// How often one member answered one method, the fault-injected calls
    /// included.
    pub fn calls(&self, id: &str, method: Method) -> usize {
        self.member(id)
            .calls()
            .iter()
            .filter(|call| call.method == method)
            .count()
    }

    /// The etag the member gave a physical key, when it holds one.
    pub fn etag_at(&self, member: &str, physical: &str) -> Option<String> {
        self.member(member).object_etag(physical)
    }
}

// ---------------------------------------------------------------------------
// the invariants this pass exists for
// ---------------------------------------------------------------------------

/// One thing that is wrong, with enough names to fix it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Violation {
    /// which invariant
    pub rule: &'static str,
    /// what the catalog says
    pub found: String,
    /// what the members or the model say
    pub expected: String,
}

impl std::fmt::Display for Violation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}: found {}, expected {}",
            self.rule, self.found, self.expected
        )
    }
}

impl Session {
    /// **Rows point at the bytes they claim.**
    ///
    /// For every copy of a live object the catalog calls `present` or
    /// `unverified`, the member must hold that physical key and must hold the
    /// size the row accounts for. A row whose bytes are gone is a read that
    /// promises a file and gets nothing; a row whose size is wrong is a ledger
    /// that charges for what is not there.
    ///
    /// No member call is involved: the fleet's own state is read directly, so the
    /// check still works on a member that answers nothing.
    pub fn rows_point_at_bytes(&self) -> Vec<Violation> {
        let mut out = Vec::new();
        let live: BTreeMap<String, ObjectRow> = self
            .live_objects()
            .into_iter()
            .map(|row| (row.key.clone(), row))
            .collect();
        for copy in self.all_locations() {
            let Some(object) = live.get(&copy.object_key) else {
                continue;
            };
            if !matches!(
                copy.state,
                LocationState::Present | LocationState::Unverified
            ) {
                continue;
            }
            let member = self.fleet.member(&copy.member_id);
            match member.object(&copy.physical_key) {
                None => out.push(Violation {
                    rule: "a catalog row points at no bytes",
                    found: format!(
                        "{} -> {}:{} ({:?})",
                        copy.object_key, copy.member_id, copy.physical_key, copy.state
                    ),
                    expected: "the member holds that physical key".to_owned(),
                }),
                Some(bytes) => {
                    let accounted = copy.accounted_size(object.size);
                    if bytes.len() as u64 != accounted {
                        out.push(Violation {
                            rule: "a catalog row claims a size its bytes do not have",
                            found: format!(
                                "{} -> {}:{} is {} bytes",
                                copy.object_key,
                                copy.member_id,
                                copy.physical_key,
                                bytes.len()
                            ),
                            expected: format!("{accounted} bytes"),
                        });
                    }
                }
            }
        }
        out
    }

    /// **The catalog's copy count is the member's object count.**
    ///
    /// Per member: the number of location rows equals the number of keys the member
    /// really holds. A mismatch in one direction is an orphan nobody will ever read; in
    /// the other, a file that reads as present and is not.
    ///
    /// Every row counts, whatever the object's state: a delete a member refused keeps the
    /// copy row under the tombstone on purpose (the bytes are still in that bucket, and
    /// dropping the row would take them out of the ledger and out of every name), so a
    /// check that only counted live objects would report the honest case as a violation
    /// and miss the dishonest one — a delete that dropped the row while the bytes stayed.
    ///
    /// The count comes from the member's own state, not from a listing, so a
    /// member that is down is still counted — its bytes are there whether or not
    /// it answers today. The pool's own reserved prefix is the one exception: it
    /// is written outside the catalog on purpose, and no fixture here writes one
    /// while the accounting is being checked.
    pub fn location_count_matches_members(&self) -> Vec<Violation> {
        let mut out = Vec::new();
        let copies = self.all_locations();
        for id in self.fleet.member_ids() {
            let named: Vec<&LocationRow> =
                copies.iter().filter(|copy| copy.member_id == id).collect();
            let member = self.fleet.member(&id);
            let held = member.object_count();
            if held != named.len() {
                let named_keys: BTreeSet<&str> = named
                    .iter()
                    .map(|copy| copy.physical_key.as_str())
                    .collect();
                out.push(Violation {
                    rule: "the catalog's copies are the member's objects",
                    found: format!(
                        "{id}: {} row(s) for {held} object(s); rows name {named_keys:?}",
                        named.len()
                    ),
                    expected: format!("{held} row(s), one per object"),
                });
            }
        }
        out
    }

    /// **The ledger is the rows.** `capacity.indexed_used` per member equals the
    /// sum the location rows explain — the check `reconcile` makes.
    pub fn ledger_agrees(&self) -> Vec<Violation> {
        let report = self.reconcile();
        report
            .drifted()
            .map(|row| Violation {
                rule: "the ledger is the sum of the location rows",
                found: format!("{}: stored {}", row.member_id, row.stored),
                expected: format!("derived {}", row.derived),
            })
            .collect()
    }

    /// **No claim survives the call that made it.** An operation that finished —
    /// committed, or refused — has released its reservation; only a call that is
    /// still in flight, or a process that died, may leave one.
    pub fn no_claims_left(&self) -> Vec<Violation> {
        let rows = self.reservation_rows();
        if rows.is_empty() {
            return Vec::new();
        }
        vec![Violation {
            rule: "a finished operation leaves no claim",
            found: format!("{} claim(s): {rows:?}", rows.len()),
            expected: "none".to_owned(),
        }]
    }

    /// **No intent is left open** once everything settled.
    pub fn no_open_intents(&self) -> Vec<Violation> {
        let rows = self.open_intents_all();
        if rows.is_empty() {
            return Vec::new();
        }
        vec![Violation {
            rule: "a settled operation leaves no open intent",
            found: rows
                .iter()
                .map(|row| format!("seq {} {} {:?}", row.seq, row.object_key, row.state))
                .collect::<Vec<_>>()
                .join(", "),
            expected: "no pending/applied/failed rows".to_owned(),
        }]
    }

    /// The whole set: every cheap invariant, in the order a report reads best.
    /// Member-side counts stay separate because they scan every location row.
    pub fn cheap_invariants(&self) -> Vec<Violation> {
        let mut out = self.ledger_agrees();
        out.extend(self.no_claims_left());
        out.extend(self.no_open_intents());
        out
    }

    /// The same, plus the two that compare the catalog with the members.
    pub fn all_invariants(&self) -> Vec<Violation> {
        let mut out = self.cheap_invariants();
        out.extend(self.rows_point_at_bytes());
        out.extend(self.location_count_matches_members());
        out
    }
}

// ---------------------------------------------------------------------------
// listing through the trait
// ---------------------------------------------------------------------------

impl Session {
    /// Every key the store lists under `prefix`, walking the continuation token
    /// exactly as the engine would. A token that never advances is an error, not
    /// an infinite loop.
    pub async fn listing(&self, prefix: &str) -> Result<Vec<String>, StorageError> {
        let mut keys = Vec::new();
        let mut token: Option<String> = None;
        let mut pages = 0usize;
        loop {
            pages += 1;
            assert!(pages < 1_000, "the listing did not terminate");
            let page = self
                .seam()
                .list_page(
                    ListRequest {
                        prefix: prefix.to_owned(),
                        delimiter: None,
                        max_keys: 100,
                        continuation_token: token.clone(),
                    },
                    CancellationToken::new(),
                )
                .await?;
            for entry in &page.entries {
                keys.push(entry.key.as_str().to_owned());
            }
            match page.next_continuation_token {
                Some(next) if Some(&next) != token.as_ref() => token = Some(next),
                Some(_) => {
                    return Err(StorageError::InvalidRequest(
                        "the listing repeated its continuation token".to_owned(),
                    ));
                }
                None => break,
            }
        }
        Ok(keys)
    }

    /// Read a whole object through the trait, as the engine's cache miss does.
    pub async fn read(&self, key: &ObjectKey) -> Result<GetRangeOutcome, StorageError> {
        self.seam()
            .get_range(
                GetRangeRequest::new(key.clone(), ByteRange::open_ended(0)),
                CancellationToken::new(),
            )
            .await
    }

    /// `head` through the trait.
    pub async fn head(&self, key: &ObjectKey) -> Result<ObjectMetadata, StorageError> {
        self.seam()
            .head(HeadRequest::new(key.clone()), CancellationToken::new())
            .await
    }

    /// `put` through the trait.
    pub async fn put(
        &self,
        request: PutRequest,
    ) -> Result<s3drive_storage::PutOutcome, StorageError> {
        self.seam().put(request, CancellationToken::new()).await
    }

    /// `delete` through the trait.
    pub async fn delete(&self, request: DeleteRequest) -> Result<(), StorageError> {
        self.seam().delete(request, CancellationToken::new()).await
    }

    /// `copy` through the trait.
    pub async fn copy(&self, request: CopyRequest) -> Result<CopyOutcome, StorageError> {
        self.seam().copy(request, CancellationToken::new()).await
    }

    /// `create_multipart` through the trait.
    pub async fn create_multipart(
        &self,
        key: &ObjectKey,
    ) -> Result<CreateMultipartOutcome, StorageError> {
        self.seam()
            .create_multipart(
                CreateMultipartRequest::new(key.clone()),
                CancellationToken::new(),
            )
            .await
    }

    /// `upload_part` through the trait.
    pub async fn upload_part(
        &self,
        key: &ObjectKey,
        upload: &UploadId,
        number: u32,
        data: &[u8],
    ) -> Result<s3drive_storage::UploadPartOutcome, StorageError> {
        self.seam()
            .upload_part(
                UploadPartRequest::new(
                    key.clone(),
                    upload.clone(),
                    s3drive_core::PartNumber::new(number).unwrap(),
                    Bytes::copy_from_slice(data),
                ),
                CancellationToken::new(),
            )
            .await
    }

    /// `complete_multipart` through the trait.
    pub async fn complete_multipart(
        &self,
        key: &ObjectKey,
        upload: &UploadId,
        parts: Vec<s3drive_core::CompletedPart>,
        condition: WriteCondition,
    ) -> Result<CompleteMultipartOutcome, StorageError> {
        let mut request = CompleteMultipartRequest::new(key.clone(), upload.clone(), parts);
        request.condition = condition;
        self.seam()
            .complete_multipart(request, CancellationToken::new())
            .await
    }

    /// `abort_multipart` through the trait.
    pub async fn abort_multipart(
        &self,
        key: &ObjectKey,
        upload: &UploadId,
    ) -> Result<(), StorageError> {
        self.seam()
            .abort_multipart(
                AbortMultipartRequest {
                    key: key.clone(),
                    upload_id: upload.clone(),
                },
                CancellationToken::new(),
            )
            .await
    }

    /// `list_parts` through the trait.
    pub async fn list_parts(
        &self,
        key: &ObjectKey,
        upload: &UploadId,
    ) -> Result<ListPartsOutcome, StorageError> {
        self.seam()
            .list_parts(
                ListPartsRequest::new(key.clone(), upload.clone()),
                CancellationToken::new(),
            )
            .await
    }

    /// `list_uploads` through the trait.
    pub async fn list_uploads(&self) -> Result<Vec<s3drive_storage::ListedUpload>, StorageError> {
        self.seam()
            .list_uploads(ListUploadsRequest::new(), CancellationToken::new())
            .await
            .map(|outcome| outcome.uploads)
    }
}

/// A `ListPageOutcome` the tests can read without naming the type path twice.
pub type Page = ListPageOutcome;

// ---------------------------------------------------------------------------
// small helpers
// ---------------------------------------------------------------------------

/// An object key, panicking with the raw text when it is not one.
pub fn key(raw: &str) -> ObjectKey {
    ObjectKey::new(raw).unwrap()
}

/// A create-new put of `bytes`.
pub fn creating(raw: &str, bytes: &[u8]) -> PutRequest {
    let mut request = PutRequest::new(key(raw), Bytes::copy_from_slice(bytes));
    request.condition = WriteCondition::CreateNew;
    request
}

/// An unconditional put of `bytes`.
pub fn overwriting(raw: &str, bytes: &[u8]) -> PutRequest {
    PutRequest::new(key(raw), Bytes::copy_from_slice(bytes))
}

/// An unconditional whole-object read.
pub fn whole(raw: &str) -> GetRangeRequest {
    GetRangeRequest::new(key(raw), ByteRange::open_ended(0))
}

/// Deterministic bytes: same seed and length, same payload everywhere.
pub fn payload(seed: u64, len: usize) -> Vec<u8> {
    s3drive_fault_tests::support::payload_of(seed, len as u64)
}

/// The host clock in milliseconds, the way the store's own `now_ms` reads it.
///
/// The seam's request carries no time, so the write path stamps its rows from
/// the host clock. A test that wants a recovery pass to see a row as stale has
/// to move the *frame* past it, not the row.
pub fn host_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or(0)
}

/// The catalog's checksum of one payload: `sha256:<base64>`, the shape the write
/// path records.
pub fn sha256_entry(data: &[u8]) -> s3drive_catalog::federation::Checksum {
    use sha2::Digest as _;
    let digest = sha2::Sha256::digest(data);
    s3drive_catalog::federation::Checksum::parse(&format!(
        "sha256:{}",
        s3drive_utils::base64_encode(&digest)
    ))
    .unwrap()
}

/// The limit a claim is taken against: one member's declared total, no reserve.
pub fn member_limit(total: u64) -> s3drive_catalog::federation::ledger::MemberLimit {
    s3drive_catalog::federation::ledger::MemberLimit::of(total)
}

/// The journal state of one row, by name, for a message that has to be readable.
pub fn state_name(row: &JournalRow) -> String {
    format!("{:?}", row.state)
}

/// Is this store error one of "the member is not there"?
pub fn is_unavailable(error: &StorageError) -> bool {
    matches!(error, StorageError::Unavailable { .. })
}

/// Is this store error "the object is not there"?
pub fn is_not_found(error: &StorageError) -> bool {
    matches!(error, StorageError::NotFound { .. })
}

/// Assert a set of invariants, printing every violation at once: a soak that
/// stops at the first one hides the shape of the damage.
#[track_caller]
pub fn assert_clean(violations: Vec<Violation>, step: usize, seed: u64) {
    if violations.is_empty() {
        return;
    }
    let body = violations
        .iter()
        .map(|violation| format!("  - {violation}"))
        .collect::<Vec<_>>()
        .join("\n");
    panic!(
        "{} invariant violation(s) at step {step} (seed {seed}):\n{body}",
        violations.len()
    );
}

// ---------------------------------------------------------------------------
// a member that dies at one exact call
// ---------------------------------------------------------------------------

/// Where the process stops, or which call is replaced by a death.
///
/// The store has no hook and must not get one, so the "crash" is a member that
/// either cancels the caller's token at a chosen moment (the operation returns
/// `Cancelled` after the work it had already done is on the member) or refuses
/// the call the way a dead endpoint does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stop {
    /// The call never reaches the member.
    Refuse,
    /// The bytes are stored, and *then* the token fires: the member holds the
    /// object and the store never learns it.
    LandThenDie,
    /// The multipart complete lands, then the token fires.
    CompleteThenDie,
    /// The part with this number lands, then the token fires.
    PartThenDie(u32),
}

/// One member wrapped so a test can kill the process at one call: the first call
/// that matches `stop` fires, later calls behave normally, so the recovery pass
/// of the same test sees a healthy member.
pub struct Kill {
    inner: Arc<dyn ObjectStore>,
    stop: Stop,
    cancel: CancellationToken,
    fired: std::sync::atomic::AtomicBool,
    parts: std::sync::atomic::AtomicU32,
    calls: std::sync::atomic::AtomicU64,
}

impl Kill {
    /// Wrap `inner` so the first `stop` may happen.
    pub fn new(inner: Arc<dyn ObjectStore>, stop: Stop) -> Arc<Self> {
        Arc::new(Self {
            inner,
            stop,
            cancel: CancellationToken::new(),
            fired: std::sync::atomic::AtomicBool::new(false),
            parts: std::sync::atomic::AtomicU32::new(0),
            calls: std::sync::atomic::AtomicU64::new(0),
        })
    }

    /// The token this wrapper fires.
    pub fn token(&self) -> CancellationToken {
        self.cancel.clone()
    }

    /// How many calls the wrapper has forwarded.
    pub fn calls(&self) -> u64 {
        self.calls.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn fires(&self, wanted: Stop) -> bool {
        self.stop == wanted && !self.fired.swap(true, std::sync::atomic::Ordering::SeqCst)
    }

    fn next_part(&self) -> u32 {
        self.parts.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1
    }
}

/// One member that parks a call until the test lets it go.
///
/// A snapshot has to be taken *while* something is in flight, and a sleep would be
/// a coin toss. This makes the window exact: the write says "I am here", waits, the
/// test snapshots, then lets it finish.
pub struct Pause {
    inner: Arc<dyn ObjectStore>,
    handshake: Arc<Handshake>,
    armed: std::sync::atomic::AtomicBool,
}

/// The two-way signal between a parked call and the test.
///
/// Both edges are a flag *and* a notification, in the order the `Notify` docs
/// prescribe (`notified()` first, then the flag), so a signal that lands before the
/// other side starts waiting is not lost.
pub struct Handshake {
    started: tokio::sync::Notify,
    release: tokio::sync::Notify,
    reached_flag: std::sync::atomic::AtomicBool,
    open_flag: std::sync::atomic::AtomicBool,
}

impl Handshake {
    /// A fresh handshake, for a test that wraps several members on one signal.
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            started: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            reached_flag: std::sync::atomic::AtomicBool::new(false),
            open_flag: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// Wait until a parked call reached its member.
    pub async fn reached(&self) {
        let notified = self.started.notified();
        if self.reached_flag.load(std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        notified.await;
    }

    /// Let every parked call go, now and later.
    pub fn open(&self) {
        self.open_flag
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.release.notify_waiters();
    }

    async fn park(&self) {
        self.reached_flag
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.started.notify_waiters();
        let waited = self.release.notified();
        if self.open_flag.load(std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        waited.await;
    }
}

impl Pause {
    /// Wrap `inner`. Nothing is parked until [`Self::arm`] is called, so the setup
    /// writes of a test go through untouched.
    pub fn new(inner: Arc<dyn ObjectStore>) -> (Arc<Self>, Arc<Handshake>) {
        let handshake = Handshake::new();
        let wrapper = Self::sharing(inner, Arc::clone(&handshake));
        (wrapper, handshake)
    }

    /// Wrap `inner` on a handshake its siblings share, so one "go" releases
    /// whichever member the pool happened to choose.
    pub fn sharing(inner: Arc<dyn ObjectStore>, handshake: Arc<Handshake>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            handshake,
            armed: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// Park the next `put` only.
    pub fn arm(&self) {
        self.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

impl ObjectStore for Pause {
    fn capabilities(&self) -> &s3drive_storage::Capabilities {
        self.inner.capabilities()
    }

    fn get_range<'a>(
        &'a self,
        request: GetRangeRequest,
        cancel: CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<GetRangeOutcome, StorageError>> {
        self.inner.get_range(request, cancel)
    }

    fn put<'a>(
        &'a self,
        request: PutRequest,
        cancel: CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<s3drive_storage::PutOutcome, StorageError>> {
        let inner = Arc::clone(&self.inner);
        let handshake = Arc::clone(&self.handshake);
        let armed = self.armed.swap(false, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async move {
            if armed {
                handshake.park().await;
            }
            inner.put(request, cancel).await
        })
    }

    fn head<'a>(
        &'a self,
        request: HeadRequest,
        cancel: CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<ObjectMetadata, StorageError>> {
        self.inner.head(request, cancel)
    }

    fn list_page<'a>(
        &'a self,
        request: ListRequest,
        cancel: CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<ListPageOutcome, StorageError>> {
        self.inner.list_page(request, cancel)
    }

    fn delete<'a>(
        &'a self,
        request: DeleteRequest,
        cancel: CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<(), StorageError>> {
        self.inner.delete(request, cancel)
    }

    fn copy<'a>(
        &'a self,
        request: CopyRequest,
        cancel: CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<CopyOutcome, StorageError>> {
        self.inner.copy(request, cancel)
    }

    fn create_multipart<'a>(
        &'a self,
        request: CreateMultipartRequest,
        cancel: CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<CreateMultipartOutcome, StorageError>> {
        self.inner.create_multipart(request, cancel)
    }

    fn upload_part<'a>(
        &'a self,
        request: UploadPartRequest,
        cancel: CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<s3drive_storage::UploadPartOutcome, StorageError>>
    {
        self.inner.upload_part(request, cancel)
    }

    fn complete_multipart<'a>(
        &'a self,
        request: CompleteMultipartRequest,
        cancel: CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<CompleteMultipartOutcome, StorageError>> {
        self.inner.complete_multipart(request, cancel)
    }

    fn abort_multipart<'a>(
        &'a self,
        request: AbortMultipartRequest,
        cancel: CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<(), StorageError>> {
        self.inner.abort_multipart(request, cancel)
    }

    fn list_parts<'a>(
        &'a self,
        request: ListPartsRequest,
        cancel: CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<ListPartsOutcome, StorageError>> {
        self.inner.list_parts(request, cancel)
    }

    fn list_uploads<'a>(
        &'a self,
        request: ListUploadsRequest,
        cancel: CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<s3drive_storage::ListUploadsOutcome, StorageError>>
    {
        self.inner.list_uploads(request, cancel)
    }
}

impl ObjectStore for Kill {
    fn capabilities(&self) -> &s3drive_storage::Capabilities {
        self.inner.capabilities()
    }

    fn get_range<'a>(
        &'a self,
        request: GetRangeRequest,
        cancel: CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<GetRangeOutcome, StorageError>> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.get_range(request, cancel)
    }

    fn put<'a>(
        &'a self,
        request: PutRequest,
        cancel: CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<s3drive_storage::PutOutcome, StorageError>> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.fires(Stop::Refuse) {
            return Box::pin(async {
                Err(StorageError::Unavailable {
                    member: "(killed)".to_owned(),
                    reason: "the process died before the write".to_owned(),
                })
            });
        }
        let inner = Arc::clone(&self.inner);
        let fire = self.fires(Stop::LandThenDie);
        let token = self.cancel.clone();
        Box::pin(async move {
            let outcome = inner.put(request, cancel).await?;
            if fire {
                token.cancel();
            }
            Ok(outcome)
        })
    }

    fn head<'a>(
        &'a self,
        request: HeadRequest,
        cancel: CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<ObjectMetadata, StorageError>> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.head(request, cancel)
    }

    fn list_page<'a>(
        &'a self,
        request: ListRequest,
        cancel: CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<ListPageOutcome, StorageError>> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.list_page(request, cancel)
    }

    fn delete<'a>(
        &'a self,
        request: DeleteRequest,
        cancel: CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<(), StorageError>> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.delete(request, cancel)
    }

    fn copy<'a>(
        &'a self,
        request: CopyRequest,
        cancel: CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<CopyOutcome, StorageError>> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.copy(request, cancel)
    }

    fn create_multipart<'a>(
        &'a self,
        request: CreateMultipartRequest,
        cancel: CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<CreateMultipartOutcome, StorageError>> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.create_multipart(request, cancel)
    }

    fn upload_part<'a>(
        &'a self,
        request: UploadPartRequest,
        cancel: CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<s3drive_storage::UploadPartOutcome, StorageError>>
    {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let number = self.next_part();
        let inner = Arc::clone(&self.inner);
        let fire = self.fires(Stop::PartThenDie(number));
        let token = self.cancel.clone();
        Box::pin(async move {
            let outcome = inner.upload_part(request, cancel).await?;
            if fire {
                token.cancel();
            }
            Ok(outcome)
        })
    }

    fn complete_multipart<'a>(
        &'a self,
        request: CompleteMultipartRequest,
        cancel: CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<CompleteMultipartOutcome, StorageError>> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let inner = Arc::clone(&self.inner);
        let fire = self.fires(Stop::CompleteThenDie);
        let token = self.cancel.clone();
        Box::pin(async move {
            let outcome = inner.complete_multipart(request, cancel).await?;
            if fire {
                token.cancel();
            }
            Ok(outcome)
        })
    }

    fn abort_multipart<'a>(
        &'a self,
        request: AbortMultipartRequest,
        cancel: CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<(), StorageError>> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.abort_multipart(request, cancel)
    }

    fn list_parts<'a>(
        &'a self,
        request: ListPartsRequest,
        cancel: CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<ListPartsOutcome, StorageError>> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.list_parts(request, cancel)
    }

    fn list_uploads<'a>(
        &'a self,
        request: ListUploadsRequest,
        cancel: CancellationToken,
    ) -> s3drive_storage::BoxFuture<'a, Result<s3drive_storage::ListUploadsOutcome, StorageError>>
    {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.list_uploads(request, cancel)
    }
}
